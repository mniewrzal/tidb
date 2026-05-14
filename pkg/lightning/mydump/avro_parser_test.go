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
	"math"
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
	require.ErrorIs(t, err, ErrNonRecordRoot)
}

func TestAvroParserRejectsMultiBranchUnion(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":["null","long","string"]}
	]}`
	_, _, err := parseAvroRecordSchema(schema, nil)
	require.ErrorIs(t, err, ErrUnsupportedUnion)
}

func TestAvroParserRejectsNonNullUnion(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"x","type":["long","string"]}
	]}`
	_, _, err := parseAvroRecordSchema(schema, nil)
	require.ErrorIs(t, err, ErrUnsupportedUnion)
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

	// Pin Loc to UTC so the asserted clock components are not machine-dependent.
	// Avro timestamps are UTC instants; when the parser defaults Loc to
	// timeutil.SystemLocation(), the projected clock components shift with the
	// test runner's timezone (see TestAvroParserReadRowTimestampNonUTCLoc).
	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{Loc: time.UTC})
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

// TestAvroParserReadRowTimestampNonUTCLoc asserts that an explicit non-UTC
// Loc shifts the Datum's clock components into that location. This is the
// round-trip the TiDB row encoder relies on: encoder later re-interprets
// those clock components in its session time_zone, recovering the original
// UTC instant for storage. Regression test for an issue where Avro timestamps
// landed in TIMESTAMP columns offset by the session's UTC delta.
func TestAvroParserReadRowTimestampNonUTCLoc(t *testing.T) {
	dir := t.TempDir()
	schema := `{
		"type": "record",
		"name": "R",
		"fields": [
			{"name":"micros","type":{"type":"long","logicalType":"timestamp-micros"}},
			{"name":"millis","type":{"type":"long","logicalType":"timestamp-millis"}}
		]
	}`
	// 2023-11-14T22:13:20Z; in UTC+02:00 the clock reads 00:13:20 next day.
	records := []map[string]any{
		{
			"micros": int64(1_700_000_000_000_000),
			"millis": int64(1_700_000_000_000),
		},
	}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	loc := time.FixedZone("test+02", 2*3600)
	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{Loc: loc})
	defer cleanup()
	require.NoError(t, p.ReadRow())

	row := p.LastRow().Row
	require.Len(t, row, 2)

	mt0 := row[0].GetMysqlTime()
	require.Equal(t, "2023-11-15 00:13:20.000000", mt0.String())
	require.Equal(t, mysql.TypeTimestamp, mt0.Type())

	mt1 := row[1].GetMysqlTime()
	require.Equal(t, "2023-11-15 00:13:20.000000", mt1.String())
	require.Equal(t, mysql.TypeTimestamp, mt1.Type())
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
	require.ErrorIs(t, err, ErrUnsupportedLogicalType)
}

func TestAvroParserRowErrorUnknownPhysical(t *testing.T) {
	fd := fieldDecoder{name: "x", innerName: "weird", typeKind: avroTypeUnknown}
	var d types.Datum
	err := defaultDatumFromAvro(fd, "anything", time.UTC, &d)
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

// TestAvroParserRecycleRowReusesBuffer verifies the load-bearing invariant
// that RecycleRow does not corrupt subsequent reads. Specifically: after
// recycling a row with heap-backed values (string, bytes, nullable long set
// to a concrete int), the next ReadRow must produce correct values for that
// row — no bleed-through from the recycled prior row. A no-op RecycleRow or
// a missing zero-out in acquireRow would surface here (e.g. the nullable cell
// in row 2 retaining row 1's 999, or the bytes cell retaining row 1's bytes).
//
// Pool reuse (same backing array round-tripping) is intentionally NOT asserted
// here: sync.Pool is free to drop items at any time, so that's an
// implementation detail, not a correctness guarantee.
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

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{Loc: time.UTC})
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

// TestMakeAvroFileRegionSentinel verifies the per-file region produced for
// Avro: exactly one region with EndOffset=math.MaxInt64 (non-splittable) and
// a non-zero RowIDMax reserved for row-id allocation. The design promises
// this shape; a future refactor that accidentally enables splitting would
// produce duplicate row-ids and is the regression this test guards against.
func TestMakeAvroFileRegionSentinel(t *testing.T) {
	cfg := &DataDivideConfig{TableMeta: &MDTableMeta{DB: "db", Name: "tbl"}}
	dataFile := FileInfo{
		FileMeta: SourceFileMeta{
			Path:     "db.tbl.0001.avro",
			Type:     SourceTypeAvro,
			FileSize: 1 << 20, // 1 MiB
		},
	}

	regions, sizes, err := makeAvroFileRegion(context.Background(), cfg, dataFile)
	require.NoError(t, err)
	require.Len(t, regions, 1, "Avro files must produce exactly one region")
	require.Len(t, sizes, 1)

	r := regions[0]
	require.Equal(t, "db", r.DB)
	require.Equal(t, "tbl", r.Table)
	require.Equal(t, int64(0), r.Chunk.Offset)
	require.Equal(t, int64(math.MaxInt64), r.Chunk.EndOffset, "EndOffset sentinel must be MaxInt64")
	require.Equal(t, int64(0), r.Chunk.PrevRowIDMax)
	require.Greater(t, r.Chunk.RowIDMax, int64(0), "RowIDMax must reserve row-id space")
	require.Equal(t, float64(dataFile.FileMeta.FileSize), sizes[0])
}

// TestMakeAvroFileRegionEmpty verifies the degenerate zero-byte case still
// yields a single region with at least one row-id reserved (so chunk_process
// can allocate something even if the file turns out to be empty at read time).
func TestMakeAvroFileRegionEmpty(t *testing.T) {
	cfg := &DataDivideConfig{TableMeta: &MDTableMeta{DB: "db", Name: "tbl"}}
	dataFile := FileInfo{
		FileMeta: SourceFileMeta{Path: "empty.avro", Type: SourceTypeAvro, FileSize: 0},
	}
	regions, _, err := makeAvroFileRegion(context.Background(), cfg, dataFile)
	require.NoError(t, err)
	require.Len(t, regions, 1)
	require.GreaterOrEqual(t, regions[0].Chunk.RowIDMax, int64(1))
}

// TestAvroParserEmptyFile verifies a header-only OCF (no records) opens
// successfully and ReadRow immediately returns io.EOF.
func TestAvroParserEmptyFile(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`
	path := writeAvroFixture(t, dir, "empty.avro", schema, nil)

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	require.Equal(t, []string{"x"}, p.Columns())
	require.ErrorIs(t, p.ReadRow(), io.EOF)
}

// TestAvroParserMultiBlock writes a fixture with many rows in a single
// Append call (so the OCF writer batches them into one block) and reads them
// all back in order. Catches block-boundary bugs that per-row-block tests
// (the default Append([single]) pattern in other tests) miss.
func TestAvroParserMultiBlock(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`

	const total = 2500
	batch := make([]any, total)
	for i := 0; i < total; i++ {
		batch[i] = map[string]any{"x": int64(i)}
	}
	path := filepath.Join(dir, "multiblock.avro")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := goavro.NewOCFWriter(goavro.OCFConfig{W: f, Schema: schema})
	require.NoError(t, err)
	require.NoError(t, w.Append(batch))
	require.NoError(t, f.Close())

	p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	defer cleanup()

	for i := int64(0); i < total; i++ {
		require.NoError(t, p.ReadRow())
		require.Equal(t, i, p.LastRow().Row[0].GetInt64(), "row %d", i)
	}
	require.ErrorIs(t, p.ReadRow(), io.EOF)
}

// TestAvroParserTruncatedOCF writes a valid OCF, truncates it mid-stream,
// and verifies the parser returns an error (rather than panicking) when it
// runs out of data.
func TestAvroParserTruncatedOCF(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"},{"name":"s","type":"string"}]}`
	records := make([]map[string]any, 100)
	for i := range records {
		records[i] = map[string]any{"x": int64(i), "s": "some-string-content-to-fatten-the-block"}
	}
	full := writeAvroFixture(t, dir, "full.avro", schema, records)
	info, err := os.Stat(full)
	require.NoError(t, err)

	// Truncate to roughly half the file (past the header, into block data).
	truncated := filepath.Join(dir, "truncated.avro")
	src, err := os.ReadFile(full)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(truncated, src[:info.Size()/2], 0o644))

	// Opening may fail (corrupt schema) or succeed; ReadRow may error or hit
	// EOF early. The non-negotiable invariant is "no panic".
	require.NotPanics(t, func() {
		store, sErr := storage.NewLocalStorage(dir)
		if sErr != nil {
			return
		}
		reader, oErr := store.Open(context.Background(), filepath.Base(truncated), nil)
		if oErr != nil {
			return
		}
		defer reader.Close()
		p, nErr := NewAvroParser(context.Background(), store, reader, filepath.Base(truncated), AvroParserOptions{})
		if nErr != nil {
			return
		}
		defer p.Close()
		for {
			if err := p.ReadRow(); err != nil {
				return
			}
		}
	})
}

// TestAvroParserCloseIdempotent confirms that calling Close twice and that
// ReadRow after Close return cleanly rather than panicking.
func TestAvroParserCloseIdempotent(t *testing.T) {
	dir := t.TempDir()
	schema := `{"type":"record","name":"R","fields":[{"name":"x","type":"long"}]}`
	records := []map[string]any{{"x": int64(1)}}
	path := writeAvroFixture(t, dir, "db.tbl.0001.avro", schema, records)

	p, _ := openAvroParserForTest(t, dir, path, AvroParserOptions{})
	require.NoError(t, p.Close())
	require.NoError(t, p.Close(), "second Close must be a no-op")
	require.ErrorIs(t, p.ReadRow(), io.EOF, "ReadRow after Close must return EOF, not panic")
}

// TestAvroParserSchemaErrorUnsupportedLogicalTypes covers logical types the
// design explicitly defers (date, time-millis, time-micros, uuid). Pinning
// the rejection here keeps future contributors from accidentally adding
// half-baked handling.
func TestAvroParserSchemaErrorUnsupportedLogicalTypes(t *testing.T) {
	cases := []struct {
		name    string
		physTyp string
		logical string
	}{
		{"date", "int", "date"},
		{"time-millis", "int", "time-millis"},
		{"time-micros", "long", "time-micros"},
		{"uuid", "string", "uuid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"v","type":{"type":%q,"logicalType":%q}}
			]}`, tc.physTyp, tc.logical)
			_, _, err := parseAvroRecordSchema(schema, nil)
			require.ErrorIs(t, err, ErrUnsupportedLogicalType)
		})
	}
}

// TestAvroParserSchemaErrorUnsupportedComplexTypes covers complex Avro types
// that the parser rejects at schema-parse time (record, array, map, enum).
// Without a registered ColumnTransformer, the import must fail before any
// rows are consumed.
func TestAvroParserSchemaErrorUnsupportedComplexTypes(t *testing.T) {
	cases := []struct {
		name string
		typ  string
	}{
		{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`},
		{"array", `{"type":"array","items":"long"}`},
		{"map", `{"type":"map","values":"long"}`},
		{"nested_record", `{"type":"record","name":"Inner","fields":[{"name":"y","type":"long"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"R","fields":[{"name":"v","type":%s}]}`, tc.typ)
			_, _, err := parseAvroRecordSchema(schema, nil)
			require.ErrorIs(t, err, ErrUnsupportedAvroType, "schema with unsupported %s must be rejected", tc.name)
		})
	}
}

// TestAvroParserComplexTypeWithTransformerAccepted verifies that registering
// a ColumnTransformer suppresses the schema-level rejection: the operator
// has opted in to handling the type themselves.
func TestAvroParserComplexTypeWithTransformerAccepted(t *testing.T) {
	schema := `{"type":"record","name":"R","fields":[
		{"name":"v","type":{"type":"array","items":"long"}}
	]}`
	tx := func(any) (types.Datum, error) {
		var d types.Datum
		d.SetString("transformed", "utf8mb4_bin")
		return d, nil
	}
	_, cols, err := parseAvroRecordSchema(schema, map[string]ColumnTransformer{"v": tx})
	require.NoError(t, err, "transformer-registered field must bypass schema rejection")
	require.Equal(t, []string{"v"}, cols)
}

// TestAvroParserNullableBothBranches table-drives every nullable primitive
// type through both branches of the [null, T] union: a present value and a
// null. The earlier primitive tests only covered one branch per type, so a
// bug in the null-branch path for (say) bool or float would have escaped.
func TestAvroParserNullableBothBranches(t *testing.T) {
	cases := []struct {
		name      string
		avroType  string
		valuePair [2]any // [present, null]
		wrapKey   string
		check     func(t *testing.T, d types.Datum)
	}{
		{
			name: "boolean", avroType: "boolean", wrapKey: "boolean",
			valuePair: [2]any{true, nil},
			check: func(t *testing.T, d types.Datum) {
				require.Equal(t, int64(1), d.GetInt64())
			},
		},
		{
			name: "int", avroType: "int", wrapKey: "int",
			valuePair: [2]any{int32(42), nil},
			check: func(t *testing.T, d types.Datum) {
				require.Equal(t, int64(42), d.GetInt64())
			},
		},
		{
			name: "long", avroType: "long", wrapKey: "long",
			valuePair: [2]any{int64(123456789012), nil},
			check: func(t *testing.T, d types.Datum) {
				require.Equal(t, int64(123456789012), d.GetInt64())
			},
		},
		{
			name: "float", avroType: "float", wrapKey: "float",
			valuePair: [2]any{float32(3.14), nil},
			check: func(t *testing.T, d types.Datum) {
				require.InDelta(t, float32(3.14), d.GetFloat32(), 1e-6)
			},
		},
		{
			name: "double", avroType: "double", wrapKey: "double",
			valuePair: [2]any{float64(2.718281828), nil},
			check: func(t *testing.T, d types.Datum) {
				require.InDelta(t, float64(2.718281828), d.GetFloat64(), 1e-9)
			},
		},
		{
			name: "string", avroType: "string", wrapKey: "string",
			valuePair: [2]any{"hello", nil},
			check: func(t *testing.T, d types.Datum) {
				require.Equal(t, "hello", d.GetString())
			},
		},
		{
			name: "bytes", avroType: "bytes", wrapKey: "bytes",
			valuePair: [2]any{[]byte{0xCA, 0xFE}, nil},
			check: func(t *testing.T, d types.Datum) {
				require.Equal(t, []byte{0xCA, 0xFE}, d.GetBytes())
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			schema := fmt.Sprintf(`{"type":"record","name":"R","fields":[
				{"name":"v","type":["null",%q]}
			]}`, tc.avroType)

			present := tc.valuePair[0]
			records := []map[string]any{
				{"v": map[string]any{tc.wrapKey: present}}, // non-null branch
				{"v": nil}, // null branch
			}
			path := writeAvroFixture(t, dir, "nullable.avro", schema, records)

			p, cleanup := openAvroParserForTest(t, dir, path, AvroParserOptions{})
			defer cleanup()

			require.NoError(t, p.ReadRow())
			require.False(t, p.LastRow().Row[0].IsNull(), "non-null branch must materialize a value")
			tc.check(t, p.LastRow().Row[0])

			require.NoError(t, p.ReadRow())
			require.True(t, p.LastRow().Row[0].IsNull(), "null branch must produce IsNull datum")

			require.ErrorIs(t, p.ReadRow(), io.EOF)
		})
	}
}
