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
	"io"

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
// In this skeleton, schema introspection is a no-op; Task 6 fills it in.
func NewAvroParser(
	ctx context.Context,
	store storeapi.Storage,
	reader storeapi.ReadSeekCloser,
	path string,
	opts AvroParserOptions,
) (*AvroParser, error) {
	pool := zeropool.New[[]types.Datum](func() []types.Datum {
		return make([]types.Datum, 0, 16)
	})
	return &AvroParser{
		reader:  reader,
		path:    path,
		rowPool: &pool,
		logger:  log.L(),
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
