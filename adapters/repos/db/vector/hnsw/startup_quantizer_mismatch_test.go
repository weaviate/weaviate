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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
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

// compressionLog records the compression entries an index writes to its commit
// log.
type compressionLog struct {
	CommitLogger
	mu      sync.Mutex
	written []string
}

func (c *compressionLog) record(quantizer string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.written = append(c.written, quantizer)
}

func (c *compressionLog) entries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.written...)
}

func (c *compressionLog) AddPQCompression(data compression.PQData) error {
	c.record("pq")
	return c.CommitLogger.AddPQCompression(data)
}

func (c *compressionLog) AddSQCompression(data compression.SQData) error {
	c.record("sq")
	return c.CommitLogger.AddSQCompression(data)
}

func (c *compressionLog) AddRQCompression(data compression.RQData) error {
	c.record("rq")
	return c.CommitLogger.AddRQCompression(data)
}

func (c *compressionLog) AddBRQCompression(data compression.BRQData) error {
	c.record("brq")
	return c.CommitLogger.AddBRQCompression(data)
}

// dropRecorder counts the drops of the compressor it wraps.
type dropRecorder struct {
	compressionhelpers.VectorCompressor
	drops atomic.Int32
}

func (d *dropRecorder) Drop() error {
	d.drops.Add(1)
	return d.VectorCompressor.Drop()
}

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
//
// Switching PQ or SQ to RQ loaded, and then broke on the first import after
// the cache was prefilled: the constructor had armed the RQ compression that a
// new index starts on its first import, and it replaced the restored
// compressor with an RQ one over the vectors encoded by the old quantizer.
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
	to := func(enable func(*ent.UserConfig)) func(ent.UserConfig) ent.UserConfig {
		return func(ent.UserConfig) ent.UserConfig {
			uc := ent.NewDefaultUserConfig()
			enable(&uc)
			return uc
		}
	}
	// rq and sq rescore the candidates of a search up to a limit. The index
	// is built with one that keeps them all, as the limit is not known to
	// apply after the config was switched: see followRestoredQuantizer.
	const rescoreAll = 10_000
	rq := func(bits int16) func(*ent.UserConfig) {
		return func(uc *ent.UserConfig) {
			uc.RQ.Enabled, uc.RQ.Bits, uc.RQ.RescoreLimit = true, bits, rescoreAll
		}
	}
	centeredRQ := func(uc *ent.UserConfig) {
		uc.RQ.Enabled, uc.RQ.Bits, uc.RQ.Centering, uc.RQ.RescoreLimit = true, 4, true, rescoreAll
	}
	sq := func(uc *ent.UserConfig) { uc.SQ.Enabled, uc.SQ.RescoreLimit = true, rescoreAll }
	// switchedTo is the config of an update that sent nothing but the new
	// quantizer, with the rescore limit that is its default
	switchedTo := func(quantizer string, bits int16) func(ent.UserConfig) ent.UserConfig {
		return func(ent.UserConfig) ent.UserConfig {
			uc := ent.NewDefaultUserConfig()
			switch quantizer {
			case "sq":
				uc.SQ.Enabled = true
			case "rq":
				uc.RQ.Enabled, uc.RQ.Bits = true, bits
				if bits == 1 {
					uc.RQ.RescoreLimit = ent.DefaultBRQRescoreLimit
				}
			case "centered rq":
				uc.RQ.Enabled, uc.RQ.Bits, uc.RQ.Centering = true, 4, true
			}
			return uc
		}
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
		switched func(built ent.UserConfig) ent.UserConfig
		// rqLogged is set for an index that a version without the fix
		// restarted and imported into: that import wrote an rq compression to
		// the commit log, after the one of the quantizer the index was built
		// with
		rqLogged   bool
		restored   string
		configured string
	}{
		{
			name:       "rq to bq",
			built:      rq(8),
			switched:   toBQ,
			restored:   "rq",
			configured: "bq",
		},
		{
			name:       "rq with 1 bit to bq",
			built:      rq(1),
			switched:   toBQ,
			restored:   "rq",
			configured: "bq",
		},
		{
			// the rq settings in the config are back at the defaults of rq
			// with 8 bits, whose rescore limit of 20 is far below the 512
			// that an index with 1 bit gets
			name: "rq with 1 bit and its default rescore limit to bq",
			built: func(uc *ent.UserConfig) {
				uc.RQ.Enabled, uc.RQ.Bits, uc.RQ.RescoreLimit = true, 1, ent.DefaultBRQRescoreLimit
			},
			switched:   toBQ,
			restored:   "rq",
			configured: "bq",
		},
		{
			name:       "centered rq to bq",
			built:      centeredRQ,
			upgrade:    true,
			switched:   toBQ,
			restored:   "rq",
			configured: "bq",
		},
		{
			name:       "sq to bq",
			built:      sq,
			upgrade:    true,
			switched:   toBQ,
			restored:   "sq",
			configured: "bq",
		},
		{
			name:       "pq to rq",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   switchedTo("rq", 8),
			restored:   "pq",
			configured: "rq",
		},
		{
			name:       "pq to rq, rq written to the commit log before the fix",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   switchedTo("rq", 8),
			rqLogged:   true,
			restored:   "pq",
			configured: "rq",
		},
		{
			name:       "pq to rq with 1 bit",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   switchedTo("rq", 1),
			restored:   "pq",
			configured: "rq",
		},
		{
			name:       "pq to centered rq",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   switchedTo("centered rq", 4),
			restored:   "pq",
			configured: "rq",
		},
		{
			name:    "pq to rq without rescoring",
			built:   pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade: true,
			switched: to(func(uc *ent.UserConfig) {
				uc.RQ.Enabled, uc.RQ.Bits, uc.RQ.RescoreLimit = true, 8, 0
			}),
			restored:   "pq",
			configured: "rq",
		},
		{
			name:       "pq to sq",
			built:      pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade:    true,
			switched:   switchedTo("sq", 0),
			restored:   "pq",
			configured: "sq",
		},
		{
			name:    "pq to sq without rescoring",
			built:   pq(16, 128, ent.PQEncoderTypeKMeans),
			upgrade: true,
			switched: to(func(uc *ent.UserConfig) {
				uc.SQ.Enabled, uc.SQ.RescoreLimit = true, 0
			}),
			restored:   "pq",
			configured: "sq",
		},
		{
			name:       "sq to rq",
			built:      sq,
			upgrade:    true,
			switched:   switchedTo("rq", 8),
			restored:   "sq",
			configured: "rq",
		},
		{
			name:       "sq to rq, rq written to the commit log before the fix",
			built:      sq,
			upgrade:    true,
			switched:   switchedTo("rq", 8),
			rqLogged:   true,
			restored:   "sq",
			configured: "rq",
		},
		{
			name:       "sq to rq with 4 bits",
			built:      sq,
			upgrade:    true,
			switched:   switchedTo("rq", 4),
			restored:   "sq",
			configured: "rq",
		},
		{
			name:       "sq to pq",
			built:      sq,
			upgrade:    true,
			switched:   to(pq(16, 128, ent.PQEncoderTypeKMeans)),
			restored:   "sq",
			configured: "pq",
		},
		{
			// 7 segments do not divide the 64 dimensions, which only matters
			// to an index that is compressed with pq
			name:       "sq to pq with segments that do not fit the vectors",
			built:      sq,
			upgrade:    true,
			switched:   to(pq(7, 256, ent.PQEncoderTypeKMeans)),
			restored:   "sq",
			configured: "pq",
		},
		{
			name:       "sq disabled",
			built:      sq,
			upgrade:    true,
			switched:   toNone,
			restored:   "sq",
			configured: "none",
		},
		{
			name:       "rq to pq",
			built:      rq(8),
			switched:   to(pq(16, 128, ent.PQEncoderTypeKMeans)),
			restored:   "rq",
			configured: "pq",
		},
		{
			name:       "rq to sq",
			built:      rq(8),
			switched:   switchedTo("sq", 0),
			restored:   "rq",
			configured: "sq",
		},
		{
			name:       "rq with 1 bit to pq",
			built:      rq(1),
			switched:   to(pq(16, 128, ent.PQEncoderTypeKMeans)),
			restored:   "rq",
			configured: "pq",
		},
		{
			name:       "rq disabled",
			built:      rq(8),
			switched:   toNone,
			restored:   "rq",
			configured: "none",
		},
		{
			// reachable through pq in between, the config no longer holds
			// what the rq of the index was
			name:       "centered rq to rq without centering",
			built:      centeredRQ,
			upgrade:    true,
			switched:   switchedTo("rq", 8),
			restored:   "rq",
			configured: "rq",
		},
		{
			name:       "rq with 8 bits to rq with 1 bit",
			built:      rq(8),
			switched:   switchedTo("rq", 1),
			restored:   "rq",
			configured: "rq",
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
			// three vectors more than the index is built with, to import
			// after each restart and after a config update
			vectors, queries := testinghelpers.RandomVecs(vectorsSize+3, queriesSize, dimensions)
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
				control[i], _, err = index.SearchByVector(ctx, queries[i], k, nil)
				require.NoError(t, err)
			}

			if tt.rqLogged {
				rqCompressor, err := compressionhelpers.NewRQCompressor(
					index.distancerProvider, 1e12, index.logger, index.store, index.allocChecker,
					index.makeBucketOptions, 8, dimensions, index.getTargetVector(), index.vectorForID)
				require.NoError(t, err)
				rqCompressor.PersistCompression(index.commitLog)
			}

			require.NoError(t, index.Flush())
			require.NoError(t, index.Shutdown(ctx))
			dummyStore.FlushMemtables(ctx)

			switched := tt.switched(uc)
			var running *hnsw
			t.Cleanup(func() {
				if running != nil {
					_ = running.Shutdown(context.Background())
				}
			})
			// restart loads the index with the switched config and returns it
			// along with the compression entries it writes to its commit log
			restart := func() (*hnsw, *compressionLog) {
				cfg := indexConfig(indexID, tempDir, logger, vectors, provider)
				cfg.Logger = logger
				written := &compressionLog{}
				makeCommitLogger := cfg.MakeCommitLoggerThunk
				cfg.MakeCommitLoggerThunk = func(opts ...CommitlogOption) (CommitLogger, error) {
					commitLogger, err := makeCommitLogger(opts...)
					written.CommitLogger = commitLogger
					return written, err
				}
				var err error
				require.NotPanics(t, func() {
					running, err = New(cfg, switched, cyclemanager.NewCallbackGroupNoop(), dummyStore)
				})
				require.NoError(t, err)
				running.PostStartup(ctx)

				require.True(t, running.Compressed())
				require.Equal(t, stats, running.CompressionStats(),
					"the quantizer in the commit log must win over the one in the config")
				return running, written
			}
			// usedSettings names the quantizer whose settings the index goes
			// by, for rescoring for one
			usedSettings := func(index *hnsw) string {
				index.compressActionLock.RLock()
				defer index.compressActionLock.RUnlock()
				return ent.EnabledQuantizer(ent.UserConfig{
					PQ: index.pqConfig, SQ: index.sqConfig, RQ: index.rqConfig, BQ: index.bqConfig,
				})
			}
			shutdown := func() {
				require.NoError(t, running.Flush())
				require.NoError(t, running.Shutdown(ctx))
				running = nil
				dummyStore.FlushMemtables(ctx)
			}
			// importWorks waits for the cache prefill first: an import that
			// runs before it skips the step that compresses a new rq index
			importWorks := func(index *hnsw, written *compressionLog, id uint64) {
				require.Eventually(t, index.cachePrefilled.Load, 30*time.Second, time.Millisecond,
					"the cache prefill must complete")
				require.NoError(t, index.Add(ctx, id, vectors[id]), "imports must keep working")
				results, _, err := index.SearchByVector(ctx, vectors[id], 1, nil)
				require.NoError(t, err)
				assert.Equal(t, []uint64{id}, results, "an imported vector must be found")
				assert.Equal(t, stats, index.CompressionStats(),
					"an import must not compress the index with another quantizer")
				assert.Empty(t, written.entries(),
					"an import must not write another quantizer to the commit log")
			}

			// the settings of the restored quantizer if the config still
			// enables it, and those of no other quantizer
			wantSettings := ent.QuantizerNone
			if tt.restored == tt.configured {
				wantSettings = tt.restored
			}
			restarted, written := restart()
			assert.Equal(t, wantSettings, usedSettings(restarted))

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
				results, _, err := restarted.SearchByVector(ctx, queries[i], k, nil)
				require.NoError(t, err)
				assert.Equal(t, control[i], results,
					"restored index must return the same results as before the restart")
			}

			var warning *logrus.Entry
			for _, entry := range logs.AllEntries() {
				if entry.Level == logrus.WarnLevel && entry.Data["restored_quantizer"] != nil {
					warning = entry
				}
			}
			if tt.restored == tt.configured {
				require.Nil(t, warning, "config and commit log agree, nothing to warn about")
			} else {
				require.NotNil(t, warning, "the config/commit log mismatch must be logged")
				assert.Equal(t, tt.restored, warning.Data["restored_quantizer"])
				assert.Equal(t, tt.configured, warning.Data["configured_quantizer"])
			}

			newID := uint64(vectorsSize)
			importWorks(restarted, written, newID)

			// a later update of the class hands the switched config to the
			// running index again
			updated := switched
			updated.VectorCacheMaxObjects = 123456
			var wg sync.WaitGroup
			wg.Add(1)
			require.NoError(t, restarted.UpdateUserConfig(updated, wg.Done))
			wg.Wait()
			assert.Equal(t, wantSettings, usedSettings(restarted),
				"a config update must not put the index back on the configured quantizer")
			assert.Equal(t, int64(updated.VectorCacheMaxObjects), restarted.compressor.GetCacheMaxSize(),
				"a config update must reach the compressed index, whatever quantizer the config enables")
			importWorks(restarted, written, newID+1)

			// nothing the restarted index did may change what the next restart
			// loads
			shutdown()
			restartedAgain, writtenAgain := restart()
			assert.Equal(t, wantSettings, usedSettings(restartedAgain))
			importWorks(restartedAgain, writtenAgain, newID+2)
			for id := newID; id < newID+2; id++ {
				results, _, err := restartedAgain.SearchByVector(ctx, vectors[id], 1, nil)
				require.NoError(t, err)
				assert.Equal(t, []uint64{id}, results,
					"a vector imported before the second restart must still be found")
			}
		})
	}
}

// The constructor builds a BQ compressor for a config that enables BQ, before
// it reads the commit log. The quantizer restored from the log replaces that
// compressor, and the restore has to drop it: nothing else holds it afterwards.
func TestRestore_DropsTheCompressorBuiltFromConfig(t *testing.T) {
	logger, _ := test.NewNullLogger()
	tempDir := t.TempDir()
	dummyStore := testinghelpers.NewDummyStoreFromFolder(tempDir, t)

	uc := ent.NewDefaultUserConfig()
	uc.BQ.Enabled = true
	index, err := New(indexConfig("bq-in-config", tempDir, logger, nil, distancer.NewL2SquaredProvider()),
		uc, cyclemanager.NewCallbackGroupNoop(), dummyStore)
	require.NoError(t, err)
	t.Cleanup(func() { _ = index.Shutdown(context.Background()) })
	require.Equal(t, "bq", index.CompressionStats().CompressionType())

	builtFromConfig := &dropRecorder{VectorCompressor: index.compressor}
	index.compressor = builtFromConfig

	// the commit log of an index that was compressed with sq
	state := ent.NewDeserializationResult(0)
	state.SetCompressed(true)
	state.SetCompressionSQData(&compression.SQData{A: 1, B: 0, Dimensions: 8})
	require.NoError(t, index.applyLoadedState(state))

	assert.Equal(t, "sq", index.CompressionStats().CompressionType())
	assert.Equal(t, int32(1), builtFromConfig.drops.Load(),
		"the compressor that the restore replaced must be dropped")
}

// The multi-vector restore takes the same path with its own compressors. The
// index was trained with fewer centroids than the default, which the config is
// back at after an update that left the pq settings out.
func TestRestart_MultiVectorQuantizerSwitchedInConfig(t *testing.T) {
	const docs = 300
	doc := func(id uint64) [][]float32 {
		return testMultiVectors[id%uint64(len(testMultiVectors))]
	}

	tests := []struct {
		name string
		// switched changes the default config into the one the index is
		// restarted with
		switched func(*ent.UserConfig)
	}{
		{name: "pq disabled", switched: func(*ent.UserConfig) {}},
		{name: "pq to bq", switched: func(uc *ent.UserConfig) { uc.BQ.Enabled = true }},
		{name: "pq to rq", switched: func(uc *ent.UserConfig) { uc.RQ.Enabled, uc.RQ.Bits = true, 8 }},
		{name: "pq to rq with 1 bit", switched: func(uc *ent.UserConfig) { uc.RQ.Enabled, uc.RQ.Bits = true, 1 }},
		{name: "pq to sq", switched: func(uc *ent.UserConfig) { uc.SQ.Enabled = true }},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			indexID := fmt.Sprintf("multivector-quantizer-switched-%d", i)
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
				cfg.TempMultiVectorForIDWithViewThunk = func(_ context.Context, id uint64, _ *common.VectorSlice, _ common.BucketView) ([][]float32, error) {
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

			switched := ent.NewDefaultUserConfig()
			switched.Multivector = ent.MultivectorConfig{Enabled: true}
			tt.switched(&switched)
			restarted, err := New(config(), switched, cyclemanager.NewCallbackGroupNoop(), dummyStore)
			require.NoError(t, err)
			t.Cleanup(func() { _ = restarted.Shutdown(context.Background()) })
			restarted.PostStartup(ctx)

			require.True(t, restarted.Compressed())
			require.Equal(t, stats, restarted.CompressionStats())

			// an import before the cache prefill skips the step that
			// compresses a new rq index
			require.Eventually(t, restarted.cachePrefilled.Load, 30*time.Second, time.Millisecond,
				"the cache prefill must complete")
			require.NoError(t, restarted.AddMulti(ctx, docs, doc(docs)), "imports must keep working")
			assert.Equal(t, stats, restarted.CompressionStats(),
				"an import must not compress the index with another quantizer")
			results, _, err := restarted.SearchByMultiVector(ctx, doc(docs), 1, nil)
			require.NoError(t, err)
			require.Len(t, results, 1, "searches must keep working")
		})
	}
}
