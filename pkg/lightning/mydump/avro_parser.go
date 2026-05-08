// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mydump

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/zeropool"
)

// ColumnTransformer converts a raw Avro value (already union-unwrapped to its
// inner type, or nil for null) into a TiDB datum.
type ColumnTransformer func(value any) (types.Datum, error)

// AvroParserOptions configures an AvroParser. Transformers map lower-cased
// Avro field names to custom converters; fields not in the map use the
// default Avro->Datum table.
type AvroParserOptions struct {
	Transformers map[string]ColumnTransformer
}

// AvroParser parses Avro OCF files for import.
type AvroParser struct {
	reader    io.ReadCloser
	ocfReader *goavro.OCFReader

	columnNames []string
	fields      []fieldDecoder

	rowPool  *zeropool.Pool[[]types.Datum]
	lastRow  Row
	readRows int64

	logger log.Logger
	path   string
}

// fieldDecoder caches per-field information derived from the OCF schema.
type fieldDecoder struct {
	name        string // lower-cased Avro field name
	innerName   string // Avro type name used in [null, T] union maps (e.g. "long", "string")
	typeKind    avroType
	nullable    bool
	transformer ColumnTransformer
}

type avroType uint8

const (
	avroTypeUnknown avroType = iota
	avroTypeBoolean
	avroTypeInt
	avroTypeLong
	avroTypeFloat
	avroTypeDouble
	avroTypeString
	avroTypeBytes
	avroTypeTimestampMicros
	avroTypeTimestampMillis
)

// NewAvroParser opens an Avro OCF reader and builds the per-column decoders.
func NewAvroParser(
	ctx context.Context,
	store storeapi.Storage,
	reader storeapi.ReadSeekCloser,
	path string,
	opts AvroParserOptions,
) (*AvroParser, error) {
	ocfReader, err := goavro.NewOCFReader(reader)
	if err != nil {
		return nil, errors.Annotatef(err, "avro: %s: open OCF", path)
	}

	codec := ocfReader.Codec()
	if codec == nil {
		return nil, errors.Errorf("avro: %s: OCF has no codec", path)
	}

	fields, columns, err := parseAvroRecordSchema(codec.Schema(), opts.Transformers)
	if err != nil {
		return nil, errors.Annotatef(err, "avro: %s: parse schema", path)
	}

	pool := zeropool.New[[]types.Datum](func() []types.Datum {
		return make([]types.Datum, 0, len(fields))
	})

	return &AvroParser{
		reader:      reader,
		ocfReader:   ocfReader,
		columnNames: columns,
		fields:      fields,
		rowPool:     &pool,
		logger:      log.L(),
		path:        path,
	}, nil
}

// --- Parser interface (stubs; real bodies arrive in later tasks) ---

// Pos returns the number of rows already handled and the current row ID.
func (p *AvroParser) Pos() (pos int64, rowID int64) { return p.readRows, p.lastRow.RowID }

// SetPos seeks to a position. Not yet implemented for Avro.
func (p *AvroParser) SetPos(pos int64, rowID int64) error {
	return errors.New("avro: SetPos not yet implemented")
}

// ScannedPos returns the current file reader pointer location.
func (p *AvroParser) ScannedPos() (int64, error) { return 0, nil }

// Close closes the underlying reader.
func (p *AvroParser) Close() error {
	if p.reader == nil {
		return nil
	}
	return p.reader.Close()
}

// ReadRow reads the next record from the Avro file. Stub returns io.EOF.
func (p *AvroParser) ReadRow() error { return io.EOF }

// LastRow returns the most recently read row.
func (p *AvroParser) LastRow() Row { return p.lastRow }

// RecycleRow returns a row's backing slice to the pool for reuse.
func (p *AvroParser) RecycleRow(row Row) {
	if row.Row != nil {
		p.rowPool.Put(row.Row[:0])
	}
}

// Columns returns the lower-case column names for the current file.
func (p *AvroParser) Columns() []string { return p.columnNames }

// SetColumns overrides the column list.
func (p *AvroParser) SetColumns(cols []string) { p.columnNames = cols }

// SetLogger replaces the parser's logger.
func (p *AvroParser) SetLogger(l log.Logger) { p.logger = l }

// SetRowID sets the row ID for the next row to be produced.
func (p *AvroParser) SetRowID(rowID int64) { p.lastRow.RowID = rowID }

// --- Schema introspection helpers ---

type avroSchemaJSON struct {
	Type   string          `json:"type"`
	Name   string          `json:"name"`
	Fields []avroFieldJSON `json:"fields"`
}

type avroFieldJSON struct {
	Name string          `json:"name"`
	Type json.RawMessage `json:"type"`
}

func parseAvroRecordSchema(schemaJSON string, transformers map[string]ColumnTransformer) ([]fieldDecoder, []string, error) {
	var schema avroSchemaJSON
	if err := json.Unmarshal([]byte(schemaJSON), &schema); err != nil {
		return nil, nil, errors.Annotate(err, "decode schema")
	}
	if schema.Type != "record" {
		return nil, nil, errors.Errorf("expected root type=record, got %q", schema.Type)
	}

	fields := make([]fieldDecoder, 0, len(schema.Fields))
	columns := make([]string, 0, len(schema.Fields))
	for _, f := range schema.Fields {
		name := strings.ToLower(f.Name)
		fd, err := decodeFieldType(name, f.Type)
		if err != nil {
			return nil, nil, errors.Annotatef(err, "field %q", f.Name)
		}
		fd.transformer = transformers[name]
		fields = append(fields, fd)
		columns = append(columns, name)
	}
	return fields, columns, nil
}

// decodeFieldType inspects an Avro field's "type" JSON. Supported shapes:
//   - string        e.g. "long"
//   - object        e.g. {"type":"long","logicalType":"timestamp-micros"}
//   - 2-elem array  e.g. ["null","long"] or ["long","null"]
//
// Multi-branch unions (3+ elements, or no "null") are rejected.
func decodeFieldType(fieldName string, raw json.RawMessage) (fieldDecoder, error) {
	// 2-elem nullable union?
	var union []json.RawMessage
	if err := json.Unmarshal(raw, &union); err == nil {
		if len(union) != 2 {
			return fieldDecoder{}, errors.Errorf("only [null, T] unions are supported, got %d branches", len(union))
		}
		var nullSeen bool
		var inner json.RawMessage
		for _, branch := range union {
			var s string
			if err := json.Unmarshal(branch, &s); err == nil && s == "null" {
				nullSeen = true
				continue
			}
			inner = branch
		}
		if !nullSeen {
			return fieldDecoder{}, errors.Errorf("non-null union not supported: %s", string(raw))
		}
		fd, err := decodeFieldType(fieldName, inner)
		if err != nil {
			return fieldDecoder{}, err
		}
		fd.nullable = true
		return fd, nil
	}

	// Bare type name?
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return fieldDecoder{
			name:      fieldName,
			innerName: s,
			typeKind:  classifyAvroPhysical(s),
			nullable:  false,
		}, nil
	}

	// Object form
	var obj struct {
		Type        string `json:"type"`
		LogicalType string `json:"logicalType"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return fieldDecoder{}, errors.Annotate(err, "decode field type")
	}
	kind := classifyAvroPhysical(obj.Type)
	if obj.LogicalType != "" && obj.Type == "long" {
		switch obj.LogicalType {
		case "timestamp-micros":
			kind = avroTypeTimestampMicros
		case "timestamp-millis":
			kind = avroTypeTimestampMillis
		default:
			return fieldDecoder{}, errors.Errorf("unsupported logical type %q on physical %q", obj.LogicalType, obj.Type)
		}
	} else if obj.LogicalType != "" {
		return fieldDecoder{}, errors.Errorf("unsupported logical type %q on physical %q", obj.LogicalType, obj.Type)
	}
	return fieldDecoder{
		name:      fieldName,
		innerName: obj.Type,
		typeKind:  kind,
		nullable:  false,
	}, nil
}

func classifyAvroPhysical(t string) avroType {
	switch t {
	case "boolean":
		return avroTypeBoolean
	case "int":
		return avroTypeInt
	case "long":
		return avroTypeLong
	case "float":
		return avroTypeFloat
	case "double":
		return avroTypeDouble
	case "string":
		return avroTypeString
	case "bytes", "fixed":
		return avroTypeBytes
	default:
		return avroTypeUnknown
	}
}
