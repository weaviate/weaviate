//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package schema_test

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/vectorindex"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/fakes"
	"github.com/weaviate/weaviate/usecases/schema"
)

// A RAFT log can hold UPDATE_CLASS entries that changed or disabled the
// quantizer of an hnsw index, or changed the centroids of pq: every version
// before these became immutable applied them. A node replays its log on each
// restart, so it has to apply them again and arrive at the schema the older
// version built. A node that refused them would diverge from its peers that
// restored the same updates from a snapshot, and would refuse every later
// update of the class as well, because each of those still carries the
// quantizer the refused one set.
//
// This is why the quantizer is checked before an update is proposed and not
// when it is applied. The real migrator validates here, as it does on a node.
func TestSchemaManager_UpdateClass_ReplaysQuantizerChangeFromOlderVersion(t *testing.T) {
	// the raw config of an hnsw index, or of the hnsw arm of a dynamic one
	indexConfig := func(indexType, quantizer string, ef int) map[string]any {
		hnswConfig := map[string]any{}
		if quantizer != "none" {
			hnswConfig[quantizer] = map[string]any{"enabled": true}
		}
		if ef != 0 {
			hnswConfig["ef"] = ef
		}
		if indexType == "dynamic" {
			return map[string]any{"hnsw": hnswConfig}
		}
		return hnswConfig
	}
	hnswConfigOf := func(t *testing.T, cfg any) hnswent.UserConfig {
		t.Helper()
		switch uc := cfg.(type) {
		case hnswent.UserConfig:
			return uc
		case dynamicent.UserConfig:
			return uc.HnswUC
		}
		require.FailNowf(t, "unexpected vector index config", "%T", cfg)
		return hnswent.UserConfig{}
	}

	// the inverted index settings every stored class carries, which the real
	// migrator validates on each update
	invertedIndex := func() *models.InvertedIndexConfig {
		return &models.InvertedIndexConfig{
			Bm25:      &models.BM25Config{K1: 1.2, B: 0.75},
			Stopwords: &models.StopwordConfig{Preset: "en"},
		}
	}
	classLevel := func(indexType string) func(map[string]any) *models.Class {
		return func(cfg map[string]any) *models.Class {
			return &models.Class{
				Class: className, Vectorizer: "none", InvertedIndexConfig: invertedIndex(),
				VectorIndexType: indexType, VectorIndexConfig: cfg,
			}
		}
	}
	named := func(indexType string) func(map[string]any) *models.Class {
		return func(cfg map[string]any) *models.Class {
			return &models.Class{
				Class: className, InvertedIndexConfig: invertedIndex(),
				VectorConfig: map[string]models.VectorConfig{"vec": {
					Vectorizer:      map[string]any{"none": map[string]any{}},
					VectorIndexType: indexType, VectorIndexConfig: cfg,
				}},
			}
		}
	}
	classLevelConfig := func(c *models.Class) any { return c.VectorIndexConfig }
	namedConfig := func(c *models.Class) any { return c.VectorConfig["vec"].VectorIndexConfig }

	shapes := []struct {
		name      string
		indexType string
		build     func(indexConfig map[string]any) *models.Class
		config    func(c *models.Class) any
	}{
		{name: "class-level hnsw", indexType: "hnsw", build: classLevel("hnsw"), config: classLevelConfig},
		{name: "class-level dynamic", indexType: "dynamic", build: classLevel("dynamic"), config: classLevelConfig},
		{name: "named hnsw", indexType: "hnsw", build: named("hnsw"), config: namedConfig},
		{name: "named dynamic", indexType: "dynamic", build: named("dynamic"), config: namedConfig},
	}

	for _, shape := range shapes {
		for _, centroids := range [][2]int{{256, 16}, {16, 256}} {
			from, to := centroids[0], centroids[1]
			t.Run(fmt.Sprintf("%s/pq centroids %d to %d", shape.name, from, to), func(t *testing.T) {
				pqConfig := func(centroids, ef int) map[string]any {
					hnswConfig := map[string]any{
						"pq": map[string]any{"enabled": true, "centroids": centroids}, "ef": ef,
					}
					if shape.indexType == "dynamic" {
						return map[string]any{"hnsw": hnswConfig}
					}
					return hnswConfig
				}
				parser := schema.NewParser(fakes.NewFakeClusterState(), vectorindex.ParseAndValidateConfig,
					&db.Migrator{}, endpointModules{}, nil, nil)
				sm := clusterSchema.NewSchemaManager("node1", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())

				require.NoError(t, sm.AddClass(
					addClassRequest(t, shape.build(pqConfig(from, 64))), "node1", true, false))
				require.NoError(t, sm.UpdateClass(
					updateClassRequest(t, shape.build(pqConfig(to, 64)), 2), "node1", true, false),
					"the entry that changed the centroids must replay")
				require.NoError(t, sm.UpdateClass(
					updateClassRequest(t, shape.build(pqConfig(to, 123)), 3), "node1", true, false),
					"a later update of the class must replay")

				uc := hnswConfigOf(t, shape.config(sm.NewSchemaReader().ReadOnlyClass(className)))
				require.Equal(t, to, uc.PQ.Centroids)
				require.Equal(t, 123, uc.EF)
			})
		}
	}

	quantizers := []string{"none", "pq", "sq", "rq", "bq"}
	for _, shape := range shapes {
		for _, from := range quantizers {
			for _, to := range quantizers {
				if from == "none" || from == to {
					continue // not a change the quantizer check refuses
				}
				t.Run(shape.name+"/"+from+" to "+to, func(t *testing.T) {
					parser := schema.NewParser(fakes.NewFakeClusterState(), vectorindex.ParseAndValidateConfig,
						&db.Migrator{}, endpointModules{}, nil, nil)
					sm := clusterSchema.NewSchemaManager("node1", nil, parser, prometheus.NewPedanticRegistry(), logrus.New())

					require.NoError(t, sm.AddClass(
						addClassRequest(t, shape.build(indexConfig(shape.indexType, from, 0))), "node1", true, false))
					require.NoError(t, sm.UpdateClass(
						updateClassRequest(t, shape.build(indexConfig(shape.indexType, to, 0)), 2), "node1", true, false),
						"the entry that changed the quantizer must replay")
					require.NoError(t, sm.UpdateClass(
						updateClassRequest(t, shape.build(indexConfig(shape.indexType, to, 123)), 3), "node1", true, false),
						"a later update of the class must replay")

					uc := hnswConfigOf(t, shape.config(sm.NewSchemaReader().ReadOnlyClass(className)))
					require.Equal(t, to, hnswent.EnabledQuantizer(uc))
					require.Equal(t, 123, uc.EF)
				})
			}
		}
	}
}
