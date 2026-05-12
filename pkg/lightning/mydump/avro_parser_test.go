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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// TestAvroParserImplementsParser is a compile-time check that *AvroParser
// satisfies the Parser interface.
func TestAvroParserImplementsParser(t *testing.T) {
	var _ Parser = (*AvroParser)(nil)
}

// writeAvroFixture writes an OCF file containing the given records under the
// given schema, returns its path.
func writeAvroFixture(t *testing.T, dir, name, schemaJSON string, records []map[string]any) string {
	t.Helper()
	path := filepath.Join(dir, name)
	f, err := os.Create(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()

	w, err := goavro.NewOCFWriter(goavro.OCFConfig{W: f, Schema: schemaJSON})
	require.NoError(t, err)
	for _, r := range records {
		require.NoError(t, w.Append([]any{r}))
	}
	return path
}

// openAvroParserForTest is a convenience wrapper around NewAvroParser using a
// local storage.ExternalStorage rooted at dir.
func openAvroParserForTest(t *testing.T, dir, path string, opts AvroParserOptions) (*AvroParser, func()) {
	t.Helper()
	ctx := context.Background()
	store, err := storage.NewLocalStorage(dir)
	require.NoError(t, err)
	reader, err := store.Open(ctx, filepath.Base(path), nil)
	require.NoError(t, err)
	p, err := NewAvroParser(ctx, store, reader, filepath.Base(path), opts)
	require.NoError(t, err)
	return p, func() { require.NoError(t, p.Close()) }
}

func TestAvroParserColumnsFlat(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "Row",
		"fields": [
			{"name": "id", "type": "long"},
			{"name": "name", "type": "string"},
			{"name": "Active", "type": "boolean"}
		]
	}`
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, nil)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.Equal(t, []string{"id", "name", "active"}, p.Columns())
}

func TestAvroParserRejectsNonRecordRoot(t *testing.T) {
	_, _, err := parseAvroRecordSchema(`{"type":"long"}`, nil)
	require.Error(t, err)
	require.Regexp(t, `root type=record`, err.Error())
}

func TestAvroParserRejectsMultiBranchUnion(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":["null","long","string"]}
	]}`
	_, _, err := parseAvroRecordSchema(schema, nil)
	require.Error(t, err)
	require.Regexp(t, `\[null, T\] unions`, err.Error())
}

func TestAvroParserRejectsNonNullUnion(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":["long","string"]}
	]}`
	_, _, err := parseAvroRecordSchema(schema, nil)
	require.Error(t, err)
	require.Regexp(t, `non-null union`, err.Error())
}

func TestAvroParserReadRowPrimitives(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"b","type":"boolean"},
			{"name":"i","type":"int"},
			{"name":"l","type":"long"},
			{"name":"f","type":"float"},
			{"name":"d","type":"double"},
			{"name":"s","type":"string"},
			{"name":"y","type":"bytes"},
			{"name":"opt_l","type":["null","long"]},
			{"name":"opt_s","type":["null","string"]}
		]
	}`
	records := []map[string]any{
		{
			"b": true, "i": int32(7), "l": int64(42),
			"f": float32(1.5), "d": float64(2.25),
			"s": "hello", "y": []byte{0x01, 0x02},
			"opt_l": map[string]any{"long": int64(100)},
			"opt_s": nil,
		},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.NoError(t, p.ReadRow())
	row := p.LastRow().Row
	require.Len(t, row, 9)

	require.Equal(t, int64(1), row[0].GetInt64())
	require.Equal(t, int64(7), row[1].GetInt64())
	require.Equal(t, int64(42), row[2].GetInt64())
	require.InDelta(t, float32(1.5), row[3].GetFloat32(), 1e-6)
	require.InDelta(t, float64(2.25), row[4].GetFloat64(), 1e-9)
	require.Equal(t, "hello", row[5].GetString())
	require.Equal(t, []byte{0x01, 0x02}, row[6].GetBytes())
	require.Equal(t, int64(100), row[7].GetInt64())
	require.True(t, row[8].IsNull())

	require.ErrorIs(t, p.ReadRow(), io.EOF)
}

func TestAvroParserReadRowTimestamp(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"created_at","type":{"type":"long","logicalType":"timestamp-micros"}},
			{"name":"expires_at","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
			{"name":"updated_at","type":{"type":"long","logicalType":"timestamp-millis"}}
		]
	}`
	records := []map[string]any{
		{
			"created_at": int64(1_700_000_000_000_000), // 2023-11-14T22:13:20Z in micros
			"expires_at": nil,
			"updated_at": int64(1_700_000_000_000), // same instant in millis
		},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()
	require.NoError(t, p.ReadRow())

	row := p.LastRow().Row
	require.Len(t, row, 3)

	mt0 := row[0].GetMysqlTime()
	require.Equal(t, "2023-11-14 22:13:20.000000", mt0.String())
	require.Equal(t, mysql.TypeTimestamp, mt0.Type())
	require.Equal(t, types.MaxFsp, mt0.Fsp())

	require.True(t, row[1].IsNull())

	mt2 := row[2].GetMysqlTime()
	require.Equal(t, "2023-11-14 22:13:20.000000", mt2.String())
	require.Equal(t, mysql.TypeTimestamp, mt2.Type())
	require.Equal(t, types.MaxFsp, mt2.Fsp())
}

func TestAvroParserTransformerOverride(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"raw_id","type":"bytes"},
			{"name":"normal","type":"long"}
		]
	}`
	records := []map[string]any{
		{"raw_id": []byte{0x01, 0x02, 0x03, 0x04}, "normal": int64(99)},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	called := 0
	opts := AvroParserOptions{
		Transformers: map[string]ColumnTransformer{
			"raw_id": func(value any) (types.Datum, error) {
				called++
				b, ok := value.([]byte)
				require.True(t, ok)
				var d types.Datum
				d.SetString(fmt.Sprintf("0x%x", b), "utf8mb4_bin")
				return d, nil
			},
		},
	}

	p, cleanup := openAvroParserForTest(t, dir, path, opts)
	defer cleanup()
	require.NoError(t, p.ReadRow())

	require.Equal(t, 1, called)
	row := p.LastRow().Row
	require.Equal(t, "0x01020304", row[0].GetString())
	require.Equal(t, int64(99), row[1].GetInt64())
}

func TestAvroParserTransformerError(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`
	records := []map[string]any{{"x": int64(1)}}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	wantErr := fmt.Errorf("boom")
	opts := AvroParserOptions{
		Transformers: map[string]ColumnTransformer{
			"x": func(value any) (types.Datum, error) { return types.Datum{}, wantErr },
		},
	}
	p, cleanup := openAvroParserForTest(t, dir, path, opts)
	defer cleanup()

	err := p.ReadRow()
	require.Error(t, err)
	require.ErrorIs(t, err, wantErr)
	require.Regexp(t, `field "x" transformer`, err.Error())
}

func TestAvroParserSchemaErrorUnknownLogical(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"d","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
	]}`
	_, _, err := parseAvroRecordSchema(schema, nil)
	require.Error(t, err)
	require.Regexp(t, `unsupported logical type "decimal"`, err.Error())
}

func TestAvroParserRowErrorUnknownPhysical(t *testing.T) {
	fd := fieldDecoder{name: "x", innerName: "weird", typeKind: avroTypeUnknown}
	var d types.Datum
	err := defaultDatumFromAvro(fd, "anything", &d)
	require.Error(t, err)
	require.Regexp(t, `register a ColumnTransformer`, err.Error())
}

func TestAvroParserSetPosSkipsRows(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`
	records := []map[string]any{
		{"x": int64(10)}, {"x": int64(20)}, {"x": int64(30)},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	// Skip the first 2 rows; rowID base = 5.
	require.NoError(t, p.SetPos(2, 5))
	require.NoError(t, p.ReadRow())

	row := p.LastRow()
	require.Equal(t, int64(30), row.Row[0].GetInt64())
	require.Equal(t, int64(6), row.RowID)

	pos, rowID := p.Pos()
	require.Equal(t, int64(3), pos)
	require.Equal(t, int64(6), rowID)
}

// TestAvroParserSetPosRoundTrip verifies that resuming via SetPos yields
// identical rows to reading from the start. A SetPos off-by-one would pass
// the simpler "skip 2 of 3" test but fail this row-by-row equivalence check.
func TestAvroParserSetPosRoundTrip(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":"long"},
		{"name":"s","type":"string"}
	]}`
	records := []map[string]any{
		{"x": int64(10), "s": "alpha"},
		{"x": int64(20), "s": "beta"},
		{"x": int64(30), "s": "gamma"},
		{"x": int64(40), "s": "delta"},
		{"x": int64(50), "s": "epsilon"},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	// Read all rows from a baseline parser.
	baseline, baselineCleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer baselineCleanup()
	var baselineRows []struct {
		x int64
		s string
	}
	for {
		err := baseline.ReadRow()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		r := baseline.LastRow().Row
		baselineRows = append(baselineRows, struct {
			x int64
			s string
		}{r[0].GetInt64(), r[1].GetString()})
	}
	require.Len(t, baselineRows, 5)

	// For each possible resume point, open a fresh parser, SetPos to that
	// point, and verify subsequent rows match baseline tail.
	for skip := int64(0); skip <= 5; skip++ {
		t.Run(fmt.Sprintf("skip_%d", skip), func(t *testing.T) {
			p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
			defer cleanup()

			require.NoError(t, p.SetPos(skip, 100))
			pos, rowID := p.Pos()
			require.Equal(t, skip, pos)
			require.Equal(t, int64(100), rowID)

			for i := skip; i < int64(len(baselineRows)); i++ {
				require.NoError(t, p.ReadRow())
				r := p.LastRow().Row
				require.Equal(t, baselineRows[i].x, r[0].GetInt64(), "row %d x", i)
				require.Equal(t, baselineRows[i].s, r[1].GetString(), "row %d s", i)
			}
			require.ErrorIs(t, p.ReadRow(), io.EOF)
		})
	}
}

func TestAvroParserRecycleRow(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`
	records := []map[string]any{{"x": int64(1)}, {"x": int64(2)}}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.NoError(t, p.ReadRow())
	first := p.LastRow()
	p.RecycleRow(first)

	require.NoError(t, p.ReadRow())
	second := p.LastRow()
	require.Len(t, second.Row, 1)
	require.Equal(t, int64(2), second.Row[0].GetInt64())
}

// TestAvroParserRecycleRowReusesBuffer verifies that RecycleRow actually returns
// the row's slice to the pool — a no-op RecycleRow would force fresh allocation
// each ReadRow and fail the SameSlice assertion. Also verifies that values from
// the prior row do not bleed through into the next row when string/bytes fields
// take different shapes.
func TestAvroParserRecycleRowReusesBuffer(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":"long"},
		{"name":"s","type":"string"},
		{"name":"y","type":"bytes"},
		{"name":"opt","type":["null","long"]}
	]}`
	records := []map[string]any{
		{"x": int64(1), "s": "first-row-string", "y": []byte{0xAA, 0xBB},
			"opt": map[string]any{"long": int64(999)}},
		{"x": int64(2), "s": "second", "y": []byte{0xCC},
			"opt": nil},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.NoError(t, p.ReadRow())
	first := p.LastRow()
	firstBacking := &first.Row[0]
	require.Equal(t, int64(1), first.Row[0].GetInt64())
	require.Equal(t, "first-row-string", first.Row[1].GetString())
	require.Equal(t, []byte{0xAA, 0xBB}, first.Row[2].GetBytes())
	require.Equal(t, int64(999), first.Row[3].GetInt64())

	p.RecycleRow(first)

	require.NoError(t, p.ReadRow())
	second := p.LastRow()
	require.Equal(t, int64(2), second.Row[0].GetInt64())
	require.Equal(t, "second", second.Row[1].GetString())
	require.Equal(t, []byte{0xCC}, second.Row[2].GetBytes())
	require.True(t, second.Row[3].IsNull(), "previous row's opt=999 must not bleed through into the new null cell")

	// The recycled slice should be reused: the second row's first datum lives
	// at the same memory address as the first row's first datum. If
	// RecycleRow were a no-op, the pool would allocate fresh on the next Get.
	require.Same(t, firstBacking, &second.Row[0], "RecycleRow did not return the slice to the pool")
}

func TestAvroParserScannedPosAccumulates(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"},{"name":"s","type":"string"}]}`
	records := []map[string]any{
		{"x": int64(1), "s": "alpha"},
		{"x": int64(2), "s": "longer-string-content"},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	pos0, err := p.ScannedPos()
	require.NoError(t, err)
	require.Equal(t, int64(0), pos0)

	require.NoError(t, p.ReadRow())
	pos1, err := p.ScannedPos()
	require.NoError(t, err)
	require.Greater(t, pos1, int64(0))

	require.NoError(t, p.ReadRow())
	pos2, err := p.ScannedPos()
	require.NoError(t, err)
	require.Greater(t, pos2, pos1)
}

func TestAvroParserReadRowNullableTimestampValue(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"expires_at","type":["null",{"type":"long","logicalType":"timestamp-micros"}]}
		]
	}`
	records := []map[string]any{
		{"expires_at": map[string]any{"long.timestamp-micros": time.UnixMicro(1_700_000_000_000_000).UTC()}},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.NoError(t, p.ReadRow())
	row := p.LastRow().Row
	require.Len(t, row, 1)
	require.False(t, row[0].IsNull())
	mt := row[0].GetMysqlTime()
	require.Equal(t, "2023-11-14 22:13:20.000000", mt.String())
	require.Equal(t, mysql.TypeTimestamp, mt.Type())
	require.Equal(t, types.MaxFsp, mt.Fsp())
}

func TestAvroParserReadRowNullableBytesValue(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"opt_y","type":["null","bytes"]}
		]
	}`
	records := []map[string]any{
		{"opt_y": map[string]any{"bytes": []byte{0xDE, 0xAD, 0xBE, 0xEF}}},
		{"opt_y": nil},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.NoError(t, p.ReadRow())
	require.Equal(t, []byte{0xDE, 0xAD, 0xBE, 0xEF}, p.LastRow().Row[0].GetBytes())

	require.NoError(t, p.ReadRow())
	require.True(t, p.LastRow().Row[0].IsNull())
}

func TestAvroParserMixedCaseFieldRoundTrip(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"UserID","type":"long"},
			{"name":"DisplayName","type":"string"}
		]
	}`
	records := []map[string]any{
		{"UserID": int64(42), "DisplayName": "Alice"},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.Equal(t, []string{"userid", "displayname"}, p.Columns())
	require.NoError(t, p.ReadRow())
	row := p.LastRow().Row
	require.Equal(t, int64(42), row[0].GetInt64())
	require.Equal(t, "Alice", row[1].GetString())
}

func TestAvroParserEndToEndViaRouter(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[
		{"name":"id","type":"long"},
		{"name":"name","type":"string"}
	]}`
	records := []map[string]any{
		{"id": int64(1), "name": "alpha"},
		{"id": int64(2), "name": "beta"},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	r, err := NewDefaultFileRouter(log.L())
	require.NoError(t, err)
	res, err := r.Route(filepath.Base(path))
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, SourceTypeAvro, res.Type)
	require.Equal(t, "db", res.Schema)
	require.Equal(t, "tbl", res.Name)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	for i, want := range []int64{1, 2} {
		require.NoError(t, p.ReadRow())
		row := p.LastRow()
		require.Equal(t, want, row.Row[0].GetInt64(), "row %d", i)
	}
	require.ErrorIs(t, p.ReadRow(), io.EOF)
}
