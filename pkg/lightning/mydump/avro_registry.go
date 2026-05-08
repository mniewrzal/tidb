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
	"strings"
	"sync"
)

type avroTableKey struct {
	Schema, Table string
}

var (
	avroTransformerMu sync.RWMutex
	avroTransformers  = map[avroTableKey]AvroParserOptions{}
)

// RegisterAvroTransformers stores per-table AvroParserOptions, keyed
// case-insensitively by (schema, table). External tooling calls this before
// invoking Lightning so that the importer dispatch can look them up when
// constructing AvroParsers.
func RegisterAvroTransformers(schema, table string, opts AvroParserOptions) {
	key := avroTableKey{Schema: strings.ToLower(schema), Table: strings.ToLower(table)}
	avroTransformerMu.Lock()
	defer avroTransformerMu.Unlock()
	avroTransformers[key] = opts
}

// LookupAvroOptions returns the registered options for (schema, table), or
// the zero AvroParserOptions if nothing is registered. Lookup is
// case-insensitive.
func LookupAvroOptions(schema, table string) AvroParserOptions {
	key := avroTableKey{Schema: strings.ToLower(schema), Table: strings.ToLower(table)}
	avroTransformerMu.RLock()
	defer avroTransformerMu.RUnlock()
	return avroTransformers[key]
}

// ResetAvroTransformersForTest clears the registry. Test-only.
func ResetAvroTransformersForTest() {
	avroTransformerMu.Lock()
	defer avroTransformerMu.Unlock()
	avroTransformers = map[avroTableKey]AvroParserOptions{}
}
