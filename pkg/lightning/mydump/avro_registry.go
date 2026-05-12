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

	"github.com/pingcap/tidb/pkg/lightning/log"
	"go.uber.org/zap"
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
//
// Re-registering the same (schema, table) overwrites the prior entry and
// emits a warning; this is convenient for tests but indicates a bug in
// production wiring. The Transformers map is shallow-copied at registration
// time so callers can safely mutate or reuse the map they passed in.
func RegisterAvroTransformers(schema, table string, opts AvroParserOptions) {
	key := avroTableKey{Schema: strings.ToLower(schema), Table: strings.ToLower(table)}
	stored := AvroParserOptions{}
	if len(opts.Transformers) > 0 {
		stored.Transformers = make(map[string]ColumnTransformer, len(opts.Transformers))
		for k, v := range opts.Transformers {
			stored.Transformers[k] = v
		}
	}
	avroTransformerMu.Lock()
	_, exists := avroTransformers[key]
	avroTransformers[key] = stored
	avroTransformerMu.Unlock()
	if exists {
		log.L().Warn("Avro transformer registration overwrites a prior entry",
			zap.String("schema", key.Schema),
			zap.String("table", key.Table))
	}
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
