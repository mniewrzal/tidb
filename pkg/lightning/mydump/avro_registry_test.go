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
	"testing"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// ResetAvroTransformersForTest clears the registry. Test-only helper.
func ResetAvroTransformersForTest() {
	avroTransformerMu.Lock()
	defer avroTransformerMu.Unlock()
	avroTransformers = map[avroTableKey]AvroParserOptions{}
}

func TestAvroRegistryRegisterAndLookup(t *testing.T) {
	t.Cleanup(ResetAvroTransformersForTest)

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
	t.Cleanup(ResetAvroTransformersForTest)
	got := LookupAvroOptions("nope", "nada")
	require.Equal(t, AvroParserOptions{}, got)
}
