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

package hnsw

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// persistedCompression records what a compressor writes to the commit log.
type persistedCompression struct {
	pq *compression.PQData
}

func (p *persistedCompression) AddPQCompression(data compression.PQData) error {
	p.pq = &data
	return nil
}
func (p *persistedCompression) AddSQCompression(compression.SQData) error   { return nil }
func (p *persistedCompression) AddRQCompression(compression.RQData) error   { return nil }
func (p *persistedCompression) AddBRQCompression(compression.BRQData) error { return nil }

// An index is compressed with one quantizer and its config is later switched
// to another one, or to none (class updates that older versions accepted).
// Nothing re-encodes the vectors, so on restart the commit log has to win: the
// index must load and keep serving with the quantizer it was compressed with,
// whatever the config says by then.
//
// Switching to BQ used to panic: the constructor built a BQ compressor and
// dropped the vector cache, and the restore of the logged quantizer then
// dropped it a second time. PQ additionally took its centroids and encoder
// from the config, which an update that left the pq settings out had reset to
// the defaults: an index with fewer centroids failed to load.
func TestRestart_QuantizerSwitchedInConfig(t *testing.T) {
	const (
		dimensions  = 64
		vectorsSize = 300
		queriesSize = 10
		k           = 10
		indexID     = "quantizer-switched"
	)

	pq := func(segments, centroids int, encoder string) func(*ent.UserConfig) {
		return func(uc *ent.UserConfig) {
			uc.PQ.Enabled = true
			uc.PQ.Segments = segments
			uc.PQ.Centroids = centroids
			uc.PQ.Encoder = ent.PQEncoder{Type: encoder, Distribution: ent.PQEncoderDistributionNormal}
		}
	}
	unchanged := func(built ent.UserConfig) ent.UserConfig { return built }
	// toBQ and toNone are the configs of an update that sent nothing but the
	// new quantizer: every setting of the old one is back at its default.
	toBQ := func(ent.UserConfig) ent.UserConfig {
		uc := ent.NewDefaultUserConfig()
		uc.BQ.Enabled = true
		return uc
	}
	toNone := func(ent.UserConfig) ent.UserConfig {
		return ent.NewDefaultUserConfig()
	}
	// toBQKeepingSettings is the config of an update that read the class,
	// flipped the two enabled flags and wrote it back, as the clients do.
	toBQKeepingSettings := func(built ent.UserConfig) ent.UserConfig {
		built.PQ.Enabled, built.SQ.Enabled, built.RQ.Enabled = false, false, false
		built.BQ.Enabled = true
		return built
	}

	tests := []struct {
		name string
		// built configures the quantizer the index is compressed with
		built func(*ent.UserConfig)
		// upgrade is set for the quantizers that compress on request
		upgrade bool
		// switched returns the config the index is restarted with
		switched   func(built ent.UserConfig) ent.UserConfig
		restored   string
		configured string
	}{
		{
			name:       "rq to bq",
			built:      func(uc *ent.UserConfig) { uc.RQ.Enabled, uc.RQ.Bits = true, 8 },
			switched:   toBQ,
			restored:   "rq",
			configured: "bq",
		},
		{
			name:       "sq to bq",
			built:      func(uc *ent.UserConfig) { uc.SQ.Enabled = true },
			upgrade:    true,
			switched:   toBQ,
			restored:   "sq",
			configured: "bq",
		},
		{
			name:       "pq to bq, pq settings kept",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   toBQKeepingSettings,
			restored:   "pq",
			configured: "bq",
		},
		{
			name:       "pq with fewer centroids than the default to bq",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   toBQ,
			restored:   "pq",
			configured: "bq",
		},
		{
			name:       "pq with the tile encoder, config unchanged",
			built:      pq(dimensions, 256, ent.PQEncoderTypeTile),
			upgrade:    true,
			switched:   unchanged,
			restored:   "pq",
			configured: "pq",
		},
		{
			name:       "pq with the tile encoder to bq",
			built:      pq(dimensions, 256, ent.PQEncoderTypeTile),
			upgrade:    true,
			switched:   toBQ,
			restored:   "pq",
			configured: "bq",
		},
		{
			name:       "pq with fewer centroids than the default disabled",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   toNone,
			restored:   "pq",
			configured: "none",
		},
		{
			name:       "pq with the tile encoder disabled",
			built:      pq(dimensions, 256, ent.PQEncoderTypeTile),
			upgrade:    true,
			switched:   toNone,
			restored:   "pq",
			configured: "none",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			// one vector more than the index is built with, to import after the restart
			vectors, queries := testinghelpers.RandomVecs(vectorsSize+1, queriesSize, dimensions)
			provider := distancer.NewL2SquaredProvider()
			logger, logs := test.NewNullLogger()
			tempDir := t.TempDir()
			dummyStore := testinghelpers.NewDummyStoreFromFolder(tempDir, t)

			uc := ent.NewDefaultUserConfig()
			tt.built(&uc)

			index, err := New(indexConfig(indexID, tempDir, logger, vectors, provider),
				uc, cyclemanager.NewCallbackGroupNoop(), dummyStore)
			require.NoError(t, err)
			index.PostStartup(ctx)

			require.NoError(t, compressionhelpers.ConcurrentlyWithError(logger, uint64(vectorsSize), func(id uint64) error {
				return index.Add(ctx, id, vectors[id])
			}))
			if tt.upgrade {
				var wg sync.WaitGroup
				wg.Add(1)
				require.NoError(t, index.Upgrade(wg.Done))
				wg.Wait()
			}
			require.True(t, index.Compressed())
			stats := index.CompressionStats()
			require.Equal(t, tt.restored, stats.CompressionType())
			var persisted persistedCompression
			index.compressor.PersistCompression(&persisted)

			control := make([][]uint64, queriesSize)
			for i := range queries {
				control[i], _, err = index.SearchByVector(ctx, queries[i], k, nil, nil)
				require.NoError(t, err)
			}

			require.NoError(t, index.Flush())
			require.NoError(t, index.Shutdown(ctx))
			dummyStore.FlushMemtables(ctx)

			restartConfig := indexConfig(indexID, tempDir, logger, vectors, provider)
			restartConfig.Logger = logger
			var restarted *hnsw
			require.NotPanics(t, func() {
				restarted, err = New(restartConfig, tt.switched(uc), cyclemanager.NewCallbackGroupNoop(), dummyStore)
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = restarted.Shutdown(context.Background()) })
			restarted.PostStartup(ctx)

			require.True(t, restarted.Compressed())
			require.Equal(t, stats, restarted.CompressionStats(),
				"the quantizer in the commit log must win over the one in the config")

			// an index that is reset writes its compression to the commit log
			// again, which must still describe the encoders it holds
			var persistedAfterRestart persistedCompression
			restarted.compressor.PersistCompression(&persistedAfterRestart)
			if persisted.pq != nil {
				require.NotNil(t, persistedAfterRestart.pq)
				assert.Equal(t, persisted.pq.Ks, persistedAfterRestart.pq.Ks)
				assert.Equal(t, persisted.pq.M, persistedAfterRestart.pq.M)
				assert.Equal(t, persisted.pq.EncoderType, persistedAfterRestart.pq.EncoderType)
				assert.Equal(t, persisted.pq.EncoderDistribution, persistedAfterRestart.pq.EncoderDistribution)
			}

			for i := range queries {
				results, _, err := restarted.SearchByVector(ctx, queries[i], k, nil, nil)
				require.NoError(t, err)
				assert.Equal(t, control[i], results,
					"restored index must return the same results as before the restart")
			}

			newID := uint64(vectorsSize)
			require.NoError(t, restarted.Add(ctx, newID, vectors[newID]))
			results, _, err := restarted.SearchByVector(ctx, vectors[newID], 1, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, []uint64{newID}, results, "imports must keep working after the restart")

			var warning *logrus.Entry
			for _, entry := range logs.AllEntries() {
				if entry.Level == logrus.WarnLevel && entry.Data["restored_quantizer"] != nil {
					warning = entry
				}
			}
			if tt.restored == tt.configured {
				require.Nil(t, warning, "config and commit log agree, nothing to warn about")
				return
			}
			require.NotNil(t, warning, "the config/commit log mismatch must be logged")
			assert.Equal(t, tt.restored, warning.Data["restored_quantizer"])
			assert.Equal(t, tt.configured, warning.Data["configured_quantizer"])
		})
	}
}

// The multi-vector restore takes the same path with its own compressor. PQ is
// disabled by an update that left its settings out, and the index was trained
// with fewer centroids than the default the config is back at.
func TestRestart_MultiVectorPQDisabledInConfig(t *testing.T) {
	ctx := context.Background()
	const (
		docs    = 300
		indexID = "multivector-pq-disabled"
	)
	doc := func(id uint64) [][]float32 {
		return testMultiVectors[id%uint64(len(testMultiVectors))]
	}
	logger, _ := test.NewNullLogger()
	tempDir := t.TempDir()
	dummyStore := testinghelpers.NewDummyStoreFromFolder(tempDir, t)
	config := func() Config {
		cfg := indexConfig(indexID, tempDir, logger, nil, distancer.NewDotProductProvider())
		cfg.VectorForIDThunk = func(context.Context, uint64) ([]float32, error) {
			return nil, errors.New("can not use VectorForIDThunk with multivector")
		}
		cfg.MultiVectorForIDThunk = func(_ context.Context, id uint64) ([][]float32, error) {
			return doc(id), nil
		}
		return cfg
	}

	uc := ent.NewDefaultUserConfig()
	uc.Multivector = ent.MultivectorConfig{Enabled: true}
	uc.PQ.Enabled = true
	uc.PQ.Segments = len(doc(0)[0])
	uc.PQ.Centroids = 16

	index, err := New(config(), uc, cyclemanager.NewCallbackGroupNoop(), dummyStore)
	require.NoError(t, err)
	index.PostStartup(ctx)
	for id := uint64(0); id < docs; id++ {
		require.NoError(t, index.AddMulti(ctx, id, doc(id)))
	}
	var wg sync.WaitGroup
	wg.Add(1)
	require.NoError(t, index.Upgrade(wg.Done))
	wg.Wait()
	require.True(t, index.Compressed())
	stats := index.CompressionStats()
	require.Equal(t, compressionhelpers.PQStats{Ks: 16, M: uc.PQ.Segments}, stats)

	require.NoError(t, index.Flush())
	require.NoError(t, index.Shutdown(ctx))
	dummyStore.FlushMemtables(ctx)

	disabled := ent.NewDefaultUserConfig()
	disabled.Multivector = ent.MultivectorConfig{Enabled: true}
	restarted, err := New(config(), disabled, cyclemanager.NewCallbackGroupNoop(), dummyStore)
	require.NoError(t, err)
	t.Cleanup(func() { _ = restarted.Shutdown(context.Background()) })

	require.True(t, restarted.Compressed())
	require.Equal(t, stats, restarted.CompressionStats())
}
