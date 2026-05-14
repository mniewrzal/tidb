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
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// resetAvroTransformersForTest clears the registry. Test-only helper.
func resetAvroTransformersForTest() {
	avroTransformerMu.Lock()
	defer avroTransformerMu.Unlock()
	avroTransformers = map[avroTableKey]AvroParserOptions{}
}

func TestAvroRegistryRegisterAndLookup(t *testing.T) {
	t.Cleanup(resetAvroTransformersForTest)

	tx := func(any) (types.Datum, error) { return types.Datum{}, nil }
	RegisterAvroTransformers("MyDB", "MyTable", AvroParserOptions{
		Transformers: map[string]ColumnTransformer{"x": tx},
	})

	got := LookupAvroOptions("mydb", "mytable")
	require.NotNil(t, got.Transformers)
	require.Contains(t, got.Transformers, "x")

	got2 := LookupAvroOptions("mydb", "OtherTable")
	require.Nil(t, got2.Transformers)
}

func TestAvroRegistryEmptyOnNoMatch(t *testing.T) {
	t.Cleanup(resetAvroTransformersForTest)
	got := LookupAvroOptions("nope", "nada")
	require.Equal(t, AvroParserOptions{}, got)
}

// TestAvroRegistryReregisterOverwrites pins down the contract that the
// second registration for the same (schema, table) wins. If the semantics
// ever change to merge or error, this test fails and forces a deliberate
// update.
func TestAvroRegistryReregisterOverwrites(t *testing.T) {
	t.Cleanup(resetAvroTransformersForTest)

	first := func(any) (types.Datum, error) {
		var d types.Datum
		d.SetInt64(1)
		return d, nil
	}
	second := func(any) (types.Datum, error) {
		var d types.Datum
		d.SetInt64(2)
		return d, nil
	}

	RegisterAvroTransformers("db", "tbl", AvroParserOptions{
		Transformers: map[string]ColumnTransformer{"x": first},
	})
	RegisterAvroTransformers("db", "tbl", AvroParserOptions{
		Transformers: map[string]ColumnTransformer{"x": second},
	})

	got := LookupAvroOptions("db", "tbl")
	require.Contains(t, got.Transformers, "x")
	d, err := got.Transformers["x"](nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), d.GetInt64())
}

// TestAvroRegistryCopiesTransformerMap verifies that mutating the caller's
// map after registration does not retroactively change the stored options.
// Without this guarantee, a caller reusing a builder map would silently
// corrupt prior registrations.
func TestAvroRegistryCopiesTransformerMap(t *testing.T) {
	t.Cleanup(resetAvroTransformersForTest)

	m := map[string]ColumnTransformer{
		"x": func(any) (types.Datum, error) {
			var d types.Datum
			d.SetInt64(1)
			return d, nil
		},
	}
	RegisterAvroTransformers("db", "tbl", AvroParserOptions{Transformers: m})

	// Caller mutates the map after registration.
	delete(m, "x")
	m["y"] = func(any) (types.Datum, error) { return types.Datum{}, nil }

	got := LookupAvroOptions("db", "tbl")
	require.Contains(t, got.Transformers, "x", "stored copy must retain x")
	require.NotContains(t, got.Transformers, "y", "caller's later additions must not leak in")
}

// TestAvroRegistryConcurrentRegisterLookup exercises the RWMutex under
// contention. Race detector would catch any unprotected map access.
func TestAvroRegistryConcurrentRegisterLookup(t *testing.T) {
	t.Cleanup(resetAvroTransformersForTest)

	tx := func(any) (types.Datum, error) { return types.Datum{}, nil }

	var wg sync.WaitGroup
	const goroutines = 8
	const iterations = 200

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				schema := "db"
				table := string(rune('a' + ((seed + j) % 26)))
				RegisterAvroTransformers(schema, table, AvroParserOptions{
					Transformers: map[string]ColumnTransformer{"x": tx},
				})
			}
		}(i)
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				table := string(rune('a' + ((seed + j) % 26)))
				_ = LookupAvroOptions("db", table)
			}
		}(i)
	}
	wg.Wait()
}
