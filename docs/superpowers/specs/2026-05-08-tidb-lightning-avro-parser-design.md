# TiDB Lightning Avro Parser — Design

Status: Draft
Author: Michał Niewrzał
Date: 2026-05-08

## Goal

Add an Avro Object Container File (OCF) source format to TiDB Lightning so that
internal storj migration tooling can load Avro-exported data into TiDB through
the standard `tidb-lightning` CLI path, with a small, clean extension point for
per-column custom value conversions.

## Non-goals

- Not aimed at upstream TiDB inclusion. Internal tooling first.
- Not wired into `IMPORT INTO` (`pkg/executor/importer/import.go`). Lightning
  CLI path only.
- Not implementing full Avro spec coverage. MVP covers types actually present
  in the migration data; everything else is opt-in via transformers.
- Not implementing intra-file region splitting. One file = one region.
- Not implementing record-level pre-hooks (1-to-many or many-to-1 column
  reshaping). Per-column transformers only.

## Constraints and decisions

| Decision | Choice |
|---|---|
| Use case | Internal migration tooling |
| Integration scope | Lightning CLI only (`pkg/lightning/mydump` + `lightning/pkg/importer` dispatch) |
| Column mapping | Match Avro field name to TiDB column name, case-insensitive |
| Avro library | `github.com/linkedin/goavro/v2` (matches storj's `avrometabase`) |
| Region splitting | One file per region (MVP) |
| Union handling | Auto-unwrap `[null, T]`; reject other unions |
| Record shape | Flat — one Avro record = one row |
| Custom conversion | Per-column transformer hook, registered via package registry |

## Reference

The storj `satellite/metabase/avrometabase` package is the source of the parsing
idioms (union unwrap helpers, OCF reader loop). It is referenced here for
patterns, not imported — the Lightning parser is independent and lives entirely
in `pkg/lightning/mydump`.

## Architecture

### New file

`pkg/lightning/mydump/avro_parser.go` — implements `mydump.Parser` for OCF
files.

### Public API

```go
// ColumnTransformer converts a raw Avro value (already union-unwrapped to its
// inner type, or nil for null) into a TiDB datum. Returning an error fails the
// row.
type ColumnTransformer func(value any) (types.Datum, error)

// AvroParserOptions configures an AvroParser.
type AvroParserOptions struct {
    // Transformers maps lower-cased Avro field name -> custom converter.
    // Fields not in the map use the default Avro->Datum conversion table.
    Transformers map[string]ColumnTransformer
}

// AvroParser implements mydump.Parser for Avro OCF files.
type AvroParser struct { /* ... */ }

func NewAvroParser(
    ctx context.Context,
    store storeapi.Storage,
    reader storeapi.ReadSeekCloser,
    path string,
    opts AvroParserOptions,
) (*AvroParser, error)
```

### Internal state

- `ocfReader *goavro.OCFReader` — drives record iteration
- `fields []fieldDecoder` — per-field name (lower-cased), resolved non-null
  Avro type, registered transformer (or nil), and nullable flag, computed once
  from the OCF header
- `columnNames []string` — returned by `Columns()`
- `lastRow Row`, `rowPool *zeropool.Pool[[]types.Datum]` — same idiom as
  `ParquetParser`
- `readRows int64` — used as `Pos`

### Boundaries

- Parser produces `[]types.Datum` keyed by lower-cased Avro field name. It
  does **not** know TiDB destination column types; the existing Lightning
  encoder handles final coercion to the target column (same as Parquet/CSV).
- File routing, region splitting, and chunk dispatch remain in their existing
  files. Each touch is small and additive.
- No metabase or storj-specific code in `pkg/lightning/`.

## File routing

Edits in `pkg/lightning/mydump/router.go`:

1. Add `SourceTypeAvro` to the `SourceType` enum (after `SourceTypeParquet`).
2. Add `TypeAvro = "avro"` string constant.
3. Extend `parseSourceType` and `(SourceType).String()` switches.
4. Update the default file-route regex to accept `avro`:
   ```go
   {Pattern: `(?i)^(?:[^/]*/)*([^/.]+)\.(.*?)(?:\.([0-9]+))?\.(sql|csv|parquet|avro)(?:\.(\w+))?$`, ...}
   ```
5. Reject external compression on Avro (mirror the parquet check at the
   `parseFieldExtractor` "compression" branch). OCF carries its own internal
   codec; Lightning's gzip/zstd wrapper would corrupt OCF framing.

User-defined `[[mydumper.files]]` rules already work because they go through
`parseSourceType`.

## Region splitting

Edits in `pkg/lightning/mydump/region.go`:

Avro OCF does not store row count in the header. Rather than scan twice, use a
sentinel:

- Add a `case SourceTypeAvro` next to the `SourceTypeParquet` case in
  `MakeSourceFileRegion`. It returns one region:
  - `Offset: 0`
  - `EndOffset: math.MaxInt64`
  - `PrevRowIDMax: 0`
  - `RowIDMax: <estimated from file size / bytes-per-row default>`
- The chunk-process loop already terminates on `io.EOF` from `ReadRow`, so the
  sentinel is harmless.

Row-id estimation reuses the same logic Parquet uses for sampled-row-size
fallbacks; precision is not required because Lightning rebases row-ids globally
across all instances.

## Importer dispatch wiring

Three single-line case additions:

1. `lightning/pkg/importer/chunk_process.go` (~line 110, alongside the
   `SourceTypeParquet` case in `openParser`). The schema/table are derived
   from the surrounding context (`tblInfo.Name` for the table; database
   name comes from the engine/table-import context that calls `openParser`):
   ```go
   case mydump.SourceTypeAvro:
       parser, err = mydump.NewAvroParser(
           ctx, store, reader, chunk.FileMeta.Path,
           mydump.LookupAvroOptions(dbName, tblInfo.Name.L),
       )
   ```
   If `dbName` is not already plumbed into `openParser`, add it to the
   signature — minor change with two callers (`newChunkProcessor` and the
   `restoreEngine`/equivalent path).
2. `lightning/pkg/importer/get_pre_info.go` — same case, two occurrences
   (~lines 493 and 670). Schema/table available as
   `dbInfo.Name`/`tableInfo.Name` in those scopes.
3. The position-semantics gates at `chunk_process.go:352`, `:502`, `:719`
   currently check `Type == SourceTypeParquet`. Change to
   `Type == SourceTypeParquet || Type == SourceTypeAvro` so row-count-as-pos
   logic also applies to Avro.

## Per-column transformer registry

A package-level registry in `pkg/lightning/mydump`:

```go
// AvroTransformerRegistry holds per-table transformer maps for the Avro parser.
// External callers (e.g. internal migration tooling) populate this before
// running Lightning so that the importer dispatch wiring can look up the right
// options when constructing AvroParsers.
type avroTransformerRegistry struct {
    mu      sync.RWMutex
    entries map[avroTableKey]AvroParserOptions
}

type avroTableKey struct {
    Schema, Table string
}

// RegisterAvroTransformers registers transformers for (schema, table). The
// schema/table keys are case-insensitive.
func RegisterAvroTransformers(schema, table string, opts AvroParserOptions)

// LookupAvroOptions returns options for the given (schema, table), or the
// zero AvroParserOptions if none are registered.
func LookupAvroOptions(schema, table string) AvroParserOptions
```

Storj migration tooling registers transformers in `main()` before invoking
Lightning. The dispatch wiring calls `LookupAvroOptions(chunk.FileMeta.Schema,
chunk.FileMeta.Table)` to get the right options for each chunk.

This keeps the change to upstream Lightning code minimal and avoids plumbing a
config-shaped option through the import config.

## Default Avro → Datum conversion table

Used when no transformer is registered for a field.

| Avro type / logical | TiDB Datum |
|---|---|
| `boolean` | `SetInt64(0)` or `SetInt64(1)` |
| `int` (no logical type) | `SetInt64(int64(v))` |
| `long` (no logical type) | `SetInt64(v)` |
| `long` + `timestamp-micros` | `SetMysqlTime` with UTC location, fsp=6 |
| `long` + `timestamp-millis` | same, scaled to micros |
| `float` | `SetFloat32(v)` |
| `double` | `SetFloat64(v)` |
| `string` | `SetString(v, "utf8mb4_bin")` |
| `bytes`, `fixed` | `SetBytes(v)` |
| `null` (nullable field, value absent) | `SetNull()` |
| anything else (record, array, map, enum, non-nullable union) | error |

The error message for unsupported types names the field and logical type so a
caller knows exactly which transformer to add:

> `avro: field "decimal_col": logical type "decimal" not supported by default; register a ColumnTransformer`

Decimal, date, time-millis, time-micros, and uuid are intentionally not in the
default table — add transformers when the migration first encounters them.

## Per-row flow (`ReadRow`)

1. `ocfReader.Scan()` — false → return `io.EOF` (or wrapped scanner error).
2. `record, err := ocfReader.Read()` — type-assert to `map[string]any`.
3. Acquire `[]types.Datum` from `rowPool`, sized to `len(fields)`.
4. For each `fieldDecoder` in declared order:
   - Look up the value in the record map.
   - If absent or `nil` and the field is nullable → `SetNull()`; continue.
   - If the value is a `map[string]any` with a single key matching the
     declared inner-type's Avro name (`"long"`, `"string"`, `"bytes"`, ...),
     unwrap to the inner value.
   - If a transformer is registered: call it with the unwrapped value, store
     the returned datum. Wrap any error with `errors.Annotate`.
   - Else: apply the default conversion table.
5. `lastRow.RowID++`, `lastRow.Row = row`, `lastRow.Length = estimateRowSize(row)`.
6. `readRows++`. Return nil.

## Parser interface methods

| Method | Behavior |
|---|---|
| `Pos()` | `(readRows, lastRow.RowID)` — same convention as Parquet |
| `SetPos(pos, rowID)` | Read-and-discard `(pos - lastRow.RowID)` rows; set rowID. (Matches Parquet's TODO; only used by tests.) |
| `ScannedPos()` | Underlying `reader.Seek(0, io.SeekCurrent)` |
| `Close()` | Close underlying reader. `goavro.OCFReader` needs no separate close. |
| `Columns()` / `SetColumns` | Standard backing slice. |
| `RecycleRow(row)` | `rowPool.Put(row.Row[:0])` |
| `LastRow()` | `lastRow` |
| `SetLogger`, `SetRowID` | Standard |

## Error handling

- Errors from row decoding wrap with `errors.Annotate(err, "avro: <path>:<row_index>: <field>")`.
- Schema-level rejections (non-record root, multi-branch unions) fail in
  `NewAvroParser`, before any rows are read.
- Per-row errors propagate from `ReadRow` exactly as CSV/Parquet errors do —
  Lightning's existing `max-error` config governs tolerance.

## Testing

`pkg/lightning/mydump/avro_parser_test.go` — synthesizes OCF files in memory
with `goavro.NewOCFWriter`:

1. **Happy path**: one row covering each default type (boolean, int, long,
   float, double, string, bytes, timestamp-micros), and one row exercising
   `[null, T]` unions for the same types.
2. **Schema rejection**: non-record root → constructor errors. Three-branch
   union → constructor errors.
3. **Transformer override**: register a transformer for one field; verify it
   is called with the unwrapped value and its returned datum lands in the row.
4. **Column ordering**: `Columns()` returns lower-cased Avro field names in
   declared order.
5. **EOF + Pos**: multiple `ReadRow` calls, `Pos` advances correctly, EOF on
   exhaustion.
6. **Recycle**: `RecycleRow` returns slices to the pool (verify via pool
   length / get-then-put round-trip).
7. **Default conversion failure**: a field with logical type `decimal` and no
   transformer registered → `ReadRow` returns a clear error naming the field.

`router_test.go` — extend with avro filename patterns (`db.tbl.0001.avro`,
`db.tbl.avro`) and verify they route to `SourceTypeAvro`.

`region_test.go` — verify the sentinel region is built with
`EndOffset == math.MaxInt64` for `SourceTypeAvro`.

End-to-end test under `lightning/tests` is **not** in scope for MVP; unit
tests cover the integration touchpoints. An e2e test can be added later if
needed for CI coverage.

## Bazel

Adding a new Go file in `pkg/lightning/mydump` plus a new test file plus a new
top-level test function are each `make bazel_prepare` triggers per
`AGENTS.md`. The PR will include the regenerated `BUILD.bazel` files. A new
`go.mod` entry for `github.com/linkedin/goavro/v2` will also require
`make bazel_prepare`.

## Risks

- **Library churn**: `linkedin/goavro/v2` returns Avro values as `any` /
  `map[string]any`, which is allocation-heavy compared to `hamba/avro`. For
  one-off migrations this is acceptable; revisit if throughput becomes a
  problem.
- **Sentinel rowID estimation**: if the estimate is wildly low, Lightning may
  hit row-id range exhaustion mid-import. Conservative over-estimation is the
  safe default — match Parquet's behavior.
- **No region splitting**: import parallelism is bounded by the number of Avro
  files. Spanner/storj exports already produce many files, so this is not
  expected to bite. Adding sync-marker splitting is a follow-up.
- **Transformer registry is process-global**: parallel Lightning runs in the
  same binary would share the registry. Acceptable for the migration use case;
  document the limitation.

## Out of scope / follow-ups

- Sync-marker-based intra-file region splitting.
- Logical types decimal, date, time-millis, time-micros, uuid in the default
  table.
- Wiring into `IMPORT INTO` (`pkg/executor/importer/import.go`).
- Record-level pre-hook (1-to-many / many-to-1 column reshaping).
- Avro schema-evolution / projection support.
