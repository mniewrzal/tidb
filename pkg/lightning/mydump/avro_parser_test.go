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
	"os"
	"path/filepath"
	"testing"

	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/tidb/pkg/objstore"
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
// local storeapi.Storage rooted at dir.
func openAvroParserForTest(t *testing.T, dir, path string, opts AvroParserOptions) (*AvroParser, func()) {
	t.Helper()
	ctx := context.Background()
	store, err := objstore.NewLocalStorage(dir)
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
