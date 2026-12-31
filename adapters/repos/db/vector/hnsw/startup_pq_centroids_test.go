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
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// PQ is trained with one centroid count and restored with a config that names
// another one. The codes on disk index the trained centers, so the count in the
// commit log has to win. Taken from the config, a higher count failed the
// restore, and a lower one built distance tables that the codes index past.
func TestPQConfigFromCommitLog_CentroidsChangedInConfig(t *testing.T) {
	const (
		dimensions = 8
		segments   = 4
	)
	logger, _ := test.NewNullLogger()
	provider := distancer.NewL2SquaredProvider()
	vectors, queries := testinghelpers.RandomVecs(1000, 10, dimensions)
	config := func(centroids int) ent.PQConfig {
		return ent.PQConfig{
			Enabled:   true,
			Segments:  segments,
			Centroids: centroids,
			Encoder:   ent.PQEncoder{Type: ent.PQEncoderTypeKMeans, Distribution: ent.PQEncoderDistributionLogNormal},
		}
	}

	tests := []struct {
		name                string
		trained, configured int
	}{
		{name: "fewer centroids than trained", trained: 256, configured: 16},
		{name: "more centroids than trained", trained: 16, configured: 256},
		{name: "unchanged", trained: 256, configured: 256},
		{name: "more centroids than a code can address", trained: 256, configured: 512},
		{name: "no centroids", trained: 256, configured: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trained, err := compressionhelpers.NewProductQuantizer(config(tt.trained), provider, dimensions, logger)
			require.NoError(t, err)
			require.NoError(t, trained.Fit(vectors))
			var persisted persistedCompression
			trained.PersistCompression(&persisted)
			require.NotNil(t, persisted.pq)

			stale := config(tt.configured)
			cfg, err := pqConfigFromCommitLog(stale, persisted.pq)
			require.NoError(t, err)
			require.Equal(t, config(tt.configured), stale, "the config passed in must not change")
			restored, err := compressionhelpers.NewProductQuantizerWithEncoders(cfg, provider, dimensions, persisted.pq.Encoders, logger)
			require.NoError(t, err)
			require.Equal(t, compressionhelpers.PQStats{Ks: tt.trained, M: segments}, restored.Stats())

			codes := make([][]byte, len(vectors))
			highest := byte(0)
			for i, vector := range vectors {
				codes[i] = trained.Encode(vector)
				require.Equal(t, codes[i], restored.Encode(vector))
				for _, code := range codes[i] {
					highest = max(highest, code)
				}
			}
			require.Greater(t, int(highest), tt.trained/2, "the codes must use the trained range")

			for _, query := range queries {
				want, got := trained.NewDistancer(query), restored.NewDistancer(query)
				for _, code := range codes {
					wantDist, err := want.Distance(code)
					require.NoError(t, err)
					gotDist, err := got.Distance(code)
					require.NoError(t, err)
					require.Equal(t, wantDist, gotDist)
				}
				trained.ReturnDistancer(want)
				restored.ReturnDistancer(got)
			}
			for _, code := range codes {
				want, err := trained.DistanceBetweenCompressedVectors(codes[0], code)
				require.NoError(t, err)
				got, err := restored.DistanceBetweenCompressedVectors(codes[0], code)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
		})
	}
}

// A class update changes pq.centroids of an index that is already compressed,
// which older versions accepted. The running index keeps its quantizer, so
// nothing shows until the restart. Taken from the config, a higher count then
// failed the load and a lower one made every search panic. The index has to load
// with the count it was trained with, whatever the config says by then.
func TestRestart_PQCentroidsChangedInConfig(t *testing.T) {
	const (
		docs    = 300
		queries = 10
		k       = 10
		dims    = 64
	)
	ctx := context.Background()
	vectors, queryVectors := testinghelpers.RandomVecs(docs+2, queries, dims)
	multiVectors := make([][][]float32, docs+2)
	for i := range multiVectors {
		multiVectors[i], _ = testinghelpers.RandomVecs(3, 1, dims)
	}

	shapes := []struct {
		name        string
		multivector ent.MultivectorConfig
	}{
		{name: "single vector"},
		{name: "multi vector", multivector: ent.MultivectorConfig{Enabled: true}},
		{name: "muvera", multivector: ent.MultivectorConfig{Enabled: true, MuveraConfig: ent.MuveraConfig{
			// encodes a document as one vector of 2^KSim * DProjections * Repetitions = dims
			Enabled: true, KSim: 2, DProjections: 4, Repetitions: 4,
		}}},
	}
	tests := []struct {
		name             string
		encoder          string
		trained, updated int
	}{
		{name: "fewer than trained", encoder: ent.PQEncoderTypeKMeans, trained: 256, updated: 16},
		{name: "more than trained", encoder: ent.PQEncoderTypeKMeans, trained: 16, updated: 256},
		{name: "more than a code can address", encoder: ent.PQEncoderTypeKMeans, trained: 256, updated: 512},
		{name: "unchanged", encoder: ent.PQEncoderTypeKMeans, trained: 128, updated: 128},
		{name: "fewer than trained, tile encoder", encoder: ent.PQEncoderTypeTile, trained: 256, updated: 16},
		{name: "more than trained, tile encoder", encoder: ent.PQEncoderTypeTile, trained: 16, updated: 256},
	}

	for _, shape := range shapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				multi := shape.multivector.Enabled
				tempDir := t.TempDir()
				store := testinghelpers.NewDummyStoreFromFolder(tempDir, t)
				t.Cleanup(func() { require.NoError(t, store.Shutdown(ctx)) })
				config := func(logger *logrus.Logger) Config {
					cfg := indexConfig("pq-centroids", tempDir, logger, vectors, distancer.NewDotProductProvider())
					cfg.Logger = logger
					if multi {
						cfg.VectorForIDThunk = func(context.Context, uint64) ([]float32, error) {
							return nil, errors.New("can not use VectorForIDThunk with multivector")
						}
						cfg.MultiVectorForIDThunk = func(_ context.Context, id uint64) ([][]float32, error) {
							return multiVectors[id], nil
						}
						cfg.TempMultiVectorForIDWithViewThunk = func(_ context.Context, id uint64, _ *common.VectorSlice, _ common.BucketView) ([][]float32, error) {
							return multiVectors[id], nil
						}
					}
					return cfg
				}
				userConfig := func(centroids int) ent.UserConfig {
					uc := ent.NewDefaultUserConfig()
					uc.Multivector = shape.multivector
					uc.PQ.Enabled = true
					uc.PQ.Segments = 16
					if tt.encoder == ent.PQEncoderTypeTile {
						uc.PQ.Segments = dims // a tile encoder takes one dimension per segment
					}
					uc.PQ.Centroids = centroids
					uc.PQ.Encoder = ent.PQEncoder{Type: tt.encoder, Distribution: ent.PQEncoderDistributionNormal}
					return uc
				}
				add := func(t *testing.T, index *hnsw, id uint64) {
					t.Helper()
					if multi {
						require.NoError(t, index.AddMulti(ctx, id, multiVectors[id]))
						return
					}
					require.NoError(t, index.Add(ctx, id, vectors[id]))
				}
				search := func(t *testing.T, index *hnsw) [][]uint64 {
					t.Helper()
					found := make([][]uint64, queries)
					for i := range found {
						var err error
						if multi {
							found[i], _, err = index.SearchByMultiVector(ctx, multiVectors[i], k, nil)
						} else {
							found[i], _, err = index.SearchByVector(ctx, queryVectors[i], k, nil)
						}
						require.NoError(t, err)
						require.Len(t, found[i], k)
					}
					return found
				}
				update := func(t *testing.T, index *hnsw, uc ent.UserConfig) {
					t.Helper()
					var wg sync.WaitGroup
					wg.Add(1)
					require.NoError(t, index.UpdateUserConfig(uc, wg.Done))
					wg.Wait()
				}
				shutdown := func(t *testing.T, index *hnsw) {
					t.Helper()
					require.NoError(t, index.Flush())
					require.NoError(t, index.Shutdown(ctx))
					store.FlushMemtables(ctx)
				}
				// restart loads the index with uc and returns the warnings
				// about its centroids
				restart := func(t *testing.T, uc ent.UserConfig) (*hnsw, []*logrus.Entry) {
					t.Helper()
					logger, logs := test.NewNullLogger()
					index, err := New(config(logger), uc, cyclemanager.NewCallbackGroupNoop(), store)
					require.NoError(t, err)
					index.PostStartup(ctx)
					var warnings []*logrus.Entry
					for _, entry := range logs.AllEntries() {
						if _, ok := entry.Data["restored_centroids"]; ok {
							warnings = append(warnings, entry)
						}
					}
					return index, warnings
				}

				logger, _ := test.NewNullLogger()
				plain := ent.NewDefaultUserConfig()
				plain.Multivector = shape.multivector
				index, err := New(config(logger), plain, cyclemanager.NewCallbackGroupNoop(), store)
				require.NoError(t, err)
				index.PostStartup(ctx)
				for id := uint64(0); id < docs; id++ {
					add(t, index, id)
				}
				update(t, index, userConfig(tt.trained))
				require.True(t, index.Compressed())
				stats := index.CompressionStats()
				require.Equal(t, tt.trained, stats.(compressionhelpers.PQStats).Ks)

				// what applying the update does to the running index
				update(t, index, userConfig(tt.updated))
				require.Equal(t, stats, index.CompressionStats())
				before := search(t, index)
				shutdown(t, index)

				// The second restart reads what the first one left on disk, with
				// an import and another class update on top.
				for i := uint64(0); i < 2; i++ {
					restarted, warnings := restart(t, userConfig(tt.updated))
					require.True(t, restarted.Compressed())
					require.Equal(t, stats, restarted.CompressionStats(), "the trained count must win over the config")
					require.Equal(t, tt.updated, restarted.pqConfig.Centroids, "the config must be left alone")
					if tt.trained == tt.updated {
						require.Empty(t, warnings)
					} else {
						require.Len(t, warnings, 1)
						require.Equal(t, logrus.WarnLevel, warnings[0].Level)
						require.Equal(t, tt.updated, warnings[0].Data["configured_centroids"])
						require.Equal(t, tt.trained, warnings[0].Data["restored_centroids"])
					}
					found := search(t, restarted)
					if i == 0 {
						require.Equal(t, before, found, "the results must be those from before the restart")
					}

					// enough to compare codes with each other: an import does
					// to select its neighbors
					add(t, restarted, docs+i)
					uc := userConfig(tt.updated)
					uc.EF = 123
					update(t, restarted, uc)
					require.Equal(t, stats, restarted.CompressionStats())
					search(t, restarted)

					// an index that is reset writes its compression again
					var persisted persistedCompression
					restarted.compressor.PersistCompression(&persisted)
					require.Equal(t, tt.trained, int(persisted.pq.Ks))
					shutdown(t, restarted)
				}

				// setting the count back leaves nothing to warn about
				restarted, warnings := restart(t, userConfig(tt.trained))
				require.Empty(t, warnings)
				require.Equal(t, stats, restarted.CompressionStats())
				search(t, restarted)
				shutdown(t, restarted)
			})
		}
	}
}

// A config that does not enable PQ names no centroid count for the index, so
// only the quantizer is reported, not the count its pq block defaults to.
func TestRestart_PQCentroidsNotReportedWhenPQIsNotConfigured(t *testing.T) {
	for _, centroids := range []int{16, 256} {
		logger, logs := test.NewNullLogger()
		index := &hnsw{logger: logger}
		index.pqConfig = ent.NewDefaultUserConfig().PQ
		index.warnOnPQCentroidsMismatch(centroids)
		require.Empty(t, logs.AllEntries())
	}
}
