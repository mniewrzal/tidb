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
	stderrors "errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/pingcap/tidb/pkg/util/zeropool"
)

// Sentinel errors for schema rejections, suitable for errors.Is matching.
// User-facing messages still include the offending field/type for actionable
// diagnostics; the wrapped sentinel lets callers switch on category without
// parsing prose.
var (
	// ErrNonRecordRoot is returned when the OCF schema root is not a record.
	ErrNonRecordRoot = stderrors.New("avro: root schema is not a record")
	// ErrUnsupportedUnion is returned for [T1, T2, T3] or [T1, T2] without null.
	ErrUnsupportedUnion = stderrors.New("avro: only [null, T] unions are supported")
	// ErrUnsupportedLogicalType is returned for logical types the parser does
	// not yet handle (e.g. decimal, date, time-millis, time-micros, uuid).
	ErrUnsupportedLogicalType = stderrors.New("avro: unsupported logical type")
	// ErrUnsupportedAvroType is returned for complex types (record/array/map/enum)
	// that have no default Datum conversion and no ColumnTransformer registered.
	ErrUnsupportedAvroType = stderrors.New("avro: unsupported Avro type")
)

// ColumnTransformer converts a raw Avro value (already union-unwrapped to its
// inner type, or nil for null) into a TiDB datum.
type ColumnTransformer func(value any) (types.Datum, error)

// AvroParserOptions configures an AvroParser. Transformers map lower-cased
// Avro field names to custom converters; fields not in the map use the
// default Avro->Datum table.
//
// Loc is the session time.Location used to project Avro UTC-instant
// timestamps (timestamp-{micros,millis}) into clock components for
// mysql.TypeTimestamp Datums. The downstream TiDB row encoder re-interprets
// those clock components in its session time_zone before storing UTC, so the
// parser must produce them in that same location to round-trip the original
// instant. When nil, defaults to timeutil.SystemLocation() — matching both
// the parquet parser and the kv encoder's own default.
type AvroParserOptions struct {
	Transformers map[string]ColumnTransformer
	Loc          *time.Location
}

// AvroParser parses Avro OCF files for import.
type AvroParser struct {
	reader    io.ReadCloser
	ocfReader *goavro.OCFReader

	columnNames []string
	fields      []fieldDecoder

	rowPool        *zeropool.Pool[[]types.Datum]
	lastRow        Row
	readRows       int64
	totalReadBytes int64

	loc *time.Location

	logger log.Logger
	path   string
}

// fieldDecoder caches per-field information derived from the OCF schema.
type fieldDecoder struct {
	name        string // lower-cased Avro field name (used for Columns())
	goavroName  string // original-case Avro field name as goavro returns it in record maps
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
	store storage.ExternalStorage,
	reader storage.ReadSeekCloser,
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

	loc := opts.Loc
	if loc == nil {
		loc = timeutil.SystemLocation()
	}

	return &AvroParser{
		reader:      reader,
		ocfReader:   ocfReader,
		columnNames: columns,
		fields:      fields,
		rowPool:     &pool,
		loc:         loc,
		logger:      log.L(),
		path:        path,
	}, nil
}

// --- Parser interface (stubs; real bodies arrive in later tasks) ---

// Pos returns the number of rows already handled and the current row ID.
func (p *AvroParser) Pos() (pos int64, rowID int64) { return p.readRows, p.lastRow.RowID }

// SetPos seeks to a position by reading and discarding rows until p.readRows
// equals pos, then sets the base row ID. It cannot rewind. This matches the
// "read and discard" contract used by other parser implementations (e.g. Parquet).
//
// goavro v2 does not expose a block-level Skip API, so each discarded row runs
// through the full decode + transformer pipeline. Production resume of a
// partially-imported Avro chunk at row N pays O(N) work — acceptable today
// because Lightning checkpoints reset chunk_process to the engine boundary on
// restart, but worth revisiting if mid-chunk resume becomes common.
func (p *AvroParser) SetPos(pos int64, rowID int64) error {
	if pos < p.readRows {
		return errors.Errorf("avro: %s: cannot rewind from row %d to %d", p.path, p.readRows, pos)
	}
	for p.readRows < pos {
		if err := p.ReadRow(); err != nil {
			return errors.Annotatef(err, "avro: %s: SetPos skip", p.path)
		}
		p.RecycleRow(p.lastRow)
	}
	p.lastRow.RowID = rowID
	return nil
}

// ScannedPos returns the total bytes consumed by ReadRow so far. This drives
// progress metrics in chunk_process; Parquet does the same.
func (p *AvroParser) ScannedPos() (int64, error) { return p.totalReadBytes, nil }

// Close closes the underlying reader. Safe to call more than once;
// subsequent ReadRow calls return io.EOF rather than panicking.
func (p *AvroParser) Close() error {
	if p.reader == nil {
		return nil
	}
	err := p.reader.Close()
	p.reader = nil
	p.ocfReader = nil
	return err
}

// ReadRow reads the next record from the Avro file.
// The returned row (accessed via LastRow) shares its backing slice with the
// parser's internal pool. After RecycleRow or the next ReadRow call, the
// previously returned row is no longer valid — callers must not retain
// references to it across ReadRow boundaries.
func (p *AvroParser) ReadRow() error {
	if p.ocfReader == nil {
		return io.EOF
	}
	if !p.ocfReader.Scan() {
		if err := p.ocfReader.Err(); err != nil {
			return errors.Annotatef(err, "avro: %s: scan", p.path)
		}
		return io.EOF
	}

	rec, err := p.ocfReader.Read()
	if err != nil {
		return errors.Annotatef(err, "avro: %s: read row %d", p.path, p.readRows)
	}
	recMap, ok := rec.(map[string]any)
	if !ok {
		return errors.Errorf("avro: %s: row %d: expected map record, got %T", p.path, p.readRows, rec)
	}

	row := p.acquireRow()
	for i, fd := range p.fields {
		raw, present := recMap[fd.goavroName]
		if !present || raw == nil {
			row[i].SetNull()
			continue
		}

		// Unwrap [null, T] union: goavro returns map[string]any{<wrapKey>: v}
		// where wrapKey is the inner type's name. For primitives that's the bare
		// type ("long"), for logical types the compound form ("long.timestamp-micros"),
		// and for named complex types (fixed/enum/record) the declared type name —
		// which we don't always know. Since goavro always produces a single-entry
		// wrapper map for unions, extract by cardinality rather than by key.
		if fd.nullable {
			if m, ok := raw.(map[string]any); ok && len(m) == 1 {
				for _, v := range m {
					raw = v
				}
			}
		}

		if fd.transformer != nil {
			d, err := fd.transformer(raw)
			if err != nil {
				return errors.Annotatef(err, "avro: %s: row %d: field %q transformer", p.path, p.readRows, fd.name)
			}
			row[i] = d
			continue
		}

		if err := defaultDatumFromAvro(fd, raw, p.loc, &row[i]); err != nil {
			return errors.Annotatef(err, "avro: %s: row %d: field %q", p.path, p.readRows, fd.name)
		}
	}

	sz := estimateRowSize(row)
	p.lastRow.RowID++
	p.lastRow.Row = row
	p.lastRow.Length = sz
	p.totalReadBytes += int64(sz)
	p.readRows++
	return nil
}

func (p *AvroParser) acquireRow() []types.Datum {
	row := p.rowPool.Get()
	if cap(row) < len(p.fields) {
		row = make([]types.Datum, len(p.fields))
	} else {
		row = row[:len(p.fields)]
		for i := range row {
			row[i] = types.Datum{}
		}
	}
	return row
}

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
		return nil, nil, fmt.Errorf("%w: got %q", ErrNonRecordRoot, schema.Type)
	}

	fields := make([]fieldDecoder, 0, len(schema.Fields))
	columns := make([]string, 0, len(schema.Fields))
	for _, f := range schema.Fields {
		name := strings.ToLower(f.Name)
		fd, err := decodeFieldType(name, f.Type)
		if err != nil {
			return nil, nil, errors.Annotatef(err, "field %q", f.Name)
		}
		fd.goavroName = f.Name
		fd.transformer = transformers[name]
		// Reject unsupported complex/named types (record, array, map, enum) at
		// schema-parse time unless the caller registered a ColumnTransformer
		// for the field. This matches the design's fail-fast contract: the
		// import job errors before consuming any rows, rather than surprising
		// the operator with a per-row error mid-stream.
		if fd.typeKind == avroTypeUnknown && fd.transformer == nil {
			return nil, nil, fmt.Errorf("%w: field %q has type %q; register a ColumnTransformer to handle it",
				ErrUnsupportedAvroType, f.Name, fd.innerName)
		}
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
			return fieldDecoder{}, fmt.Errorf("%w: got %d branches", ErrUnsupportedUnion, len(union))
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
			return fieldDecoder{}, fmt.Errorf("%w: non-null union %s", ErrUnsupportedUnion, string(raw))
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
	// innerName is the key goavro uses when wrapping a nullable-union value as
	// map[string]any{innerName: value}. For logical types goavro uses the
	// compound "physical.logicalType" form (e.g. "long.timestamp-micros").
	innerName := obj.Type
	if obj.LogicalType != "" {
		if obj.Type != "long" {
			return fieldDecoder{}, fmt.Errorf("%w: %q on physical %q", ErrUnsupportedLogicalType, obj.LogicalType, obj.Type)
		}
		switch obj.LogicalType {
		case "timestamp-micros":
			kind = avroTypeTimestampMicros
			innerName = "long.timestamp-micros"
		case "timestamp-millis":
			kind = avroTypeTimestampMillis
			innerName = "long.timestamp-millis"
		default:
			return fieldDecoder{}, fmt.Errorf("%w: %q on physical %q", ErrUnsupportedLogicalType, obj.LogicalType, obj.Type)
		}
	}
	return fieldDecoder{
		name:      fieldName,
		innerName: innerName,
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

// avroLogicalTimestamp normalises a raw timestamp-{micros,millis} value into a
// time.Time projected onto loc. Avro timestamp-{micros,millis} are UTC
// instants; we project them into the caller's session location so that when
// FromGoTime extracts clock components for a mysql.TypeTimestamp Datum, the
// downstream encoder's session-tz interpretation round-trips the original
// instant. goavro v2 decodes these as time.Time; the int64 branch is a
// fallback for raw/undecorated values surfacing from custom codecs.
func avroLogicalTimestamp(raw any, fromInt func(int64) time.Time, loc *time.Location) (time.Time, error) {
	switch v := raw.(type) {
	case time.Time:
		return v.In(loc), nil
	case int64:
		return fromInt(v).In(loc), nil
	default:
		return time.Time{}, errors.Errorf("expected time.Time or int64 for timestamp, got %T", raw)
	}
}

// defaultDatumFromAvro converts a raw goavro value to a TiDB Datum using the
// field's type metadata. It handles all primitive Avro physical types and the
// supported timestamp logical types; unknown/complex types must use a
// ColumnTransformer. loc is used only for timestamp logical types — see
// avroLogicalTimestamp for the rationale.
func defaultDatumFromAvro(fd fieldDecoder, raw any, loc *time.Location, dst *types.Datum) error {
	switch fd.typeKind {
	case avroTypeBoolean:
		b, ok := raw.(bool)
		if !ok {
			return errors.Errorf("expected bool, got %T", raw)
		}
		if b {
			dst.SetInt64(1)
		} else {
			dst.SetInt64(0)
		}
	case avroTypeInt:
		v, ok := raw.(int32)
		if !ok {
			return errors.Errorf("expected int32, got %T", raw)
		}
		dst.SetInt64(int64(v))
	case avroTypeLong:
		v, ok := raw.(int64)
		if !ok {
			return errors.Errorf("expected int64, got %T", raw)
		}
		dst.SetInt64(v)
	case avroTypeFloat:
		v, ok := raw.(float32)
		if !ok {
			return errors.Errorf("expected float32, got %T", raw)
		}
		dst.SetFloat32(v)
	case avroTypeDouble:
		v, ok := raw.(float64)
		if !ok {
			return errors.Errorf("expected float64, got %T", raw)
		}
		dst.SetFloat64(v)
	case avroTypeString:
		v, ok := raw.(string)
		if !ok {
			if b, ok2 := raw.([]byte); ok2 {
				v = string(b)
			} else {
				return errors.Errorf("expected string, got %T", raw)
			}
		}
		dst.SetString(v, "utf8mb4_bin")
	case avroTypeBytes:
		v, ok := raw.([]byte)
		if !ok {
			return errors.Errorf("expected []byte, got %T", raw)
		}
		dst.SetBytes(v)
	case avroTypeTimestampMicros:
		t, err := avroLogicalTimestamp(raw, time.UnixMicro, loc)
		if err != nil {
			return err
		}
		dst.SetMysqlTime(types.NewTime(types.FromGoTime(t), mysql.TypeTimestamp, types.MaxFsp))
	case avroTypeTimestampMillis:
		t, err := avroLogicalTimestamp(raw, time.UnixMilli, loc)
		if err != nil {
			return err
		}
		dst.SetMysqlTime(types.NewTime(types.FromGoTime(t), mysql.TypeTimestamp, types.MaxFsp))
	default:
		return errors.Errorf("no default converter for type %q (logical %v); register a ColumnTransformer", fd.innerName, fd.typeKind)
	}
	return nil
}
