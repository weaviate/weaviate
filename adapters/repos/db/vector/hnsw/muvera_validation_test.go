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

//go:build integrationTest

package hnsw

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func newMuveraTestIndex(t *testing.T, multivector ent.MultivectorConfig) *hnsw {
	t.Helper()
	index, err := New(Config{
		RootPath:              "doesnt-matter-as-committlogger-is-mocked-out",
		ID:                    "muvera-validation",
		MakeCommitLoggerThunk: MakeNoopCommitLogger,
		DistanceProvider:      distancer.NewDotProductProvider(),
		VectorForIDThunk: func(ctx context.Context, id uint64) ([]float32, error) {
			return multiVectors[id][0], nil
		},
		MultiVectorForIDThunk: func(ctx context.Context, id uint64) ([][]float32, error) {
			return multiVectors[id], nil
		},
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		GetViewThunk:      func() common.BucketView { return &multivectorNoopBucketView{} },
		TempMultiVectorForIDWithViewThunk: func(ctx context.Context, id uint64, container *common.VectorSlice, view common.BucketView) ([][]float32, error) {
			return multiVectors[id], nil
		},
	}, ent.UserConfig{
		VectorCacheMaxObjects: 1e12,
		MaxConnections:        8,
		EFConstruction:        64,
		EF:                    64,
		Multivector:           multivector,
	}, cyclemanager.NewCallbackGroupNoop(), testinghelpers.NewDummyStore(t))
	require.NoError(t, err)
	return index
}

func validMuveraTestConfig() ent.MultivectorConfig {
	return ent.MultivectorConfig{
		Enabled:      true,
		MuveraConfig: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 3, Repetitions: 5},
	}
}

func importMuveraTestVectors(t *testing.T, index *hnsw) {
	t.Helper()
	for i, vec := range multiVectors {
		require.NoError(t, index.AddMulti(context.Background(), uint64(i), vec))
	}
}

func requireMuveraTestResults(t *testing.T, index *hnsw) {
	t.Helper()
	for i, query := range multiQueries {
		ids, _, err := index.SearchByMultiVector(context.Background(), query, 10, nil, nil)
		require.NoError(t, err)
		require.Equal(t, expectedResults[i], ids)
	}
}

// A class persisted with parameters the encoder cannot be built from must fail its writes
// with an error. It used to panic on the first insert and on every one after it.
func TestMuveraInvalidConfigFailsCleanly(t *testing.T) {
	tests := []struct {
		name         string
		config       ent.MuveraConfig
		expectErrMsg string
	}{
		{name: "negative ksim", config: ent.MuveraConfig{Enabled: true, KSim: -1, DProjections: 3, Repetitions: 5}, expectErrMsg: "ksim must be between"},
		{name: "zero dprojections", config: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 0, Repetitions: 5}, expectErrMsg: "dprojections must be between"},
		{name: "negative dprojections", config: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: -1, Repetitions: 5}, expectErrMsg: "dprojections must be between"},
		{name: "zero repetitions", config: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 3, Repetitions: 0}, expectErrMsg: "repetitions must be between"},
		{name: "negative repetitions", config: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 3, Repetitions: -1}, expectErrMsg: "repetitions must be between"},
		{name: "unbounded repetitions", config: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 3, Repetitions: 1 << 40}, expectErrMsg: "repetitions must be between"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			index := newMuveraTestIndex(t, ent.MultivectorConfig{Enabled: true, MuveraConfig: tt.config})

			// the second insert runs after the once-guarded initialization was attempted
			for i := 0; i < 2; i++ {
				err := index.AddMulti(ctx, uint64(i), multiVectors[i])
				require.ErrorContains(t, err, "invalid muvera config")
				require.ErrorContains(t, err, tt.expectErrMsg)
			}
			require.ErrorContains(t, index.AddMultiBatch(ctx, []uint64{0, 1}, multiVectors[:2]), tt.expectErrMsg)
			// the shard validates before it stores the object
			require.ErrorContains(t, index.ValidateMultiBeforeInsert(multiVectors[0]), tt.expectErrMsg)

			ids, _, err := index.SearchByMultiVector(ctx, multiQueries[0], 10, nil, nil)
			require.NoError(t, err)
			assert.Empty(t, ids)
		})
	}
}

// The first insert fixes the token dimensionality. A query against the still empty index used
// to initialize the encoder with its own, which then truncated or rejected every document.
func TestMuveraQueryDoesNotInitializeEncoder(t *testing.T) {
	tests := []struct {
		name  string
		query [][]float32
	}{
		{name: "shorter tokens than the documents", query: [][]float32{{0.1}}},
		{name: "longer tokens than the documents", query: [][]float32{{0.1, 0.2, 0.3, 0.4, 0.5}}},
		{name: "matching tokens", query: multiQueries[0]},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := newMuveraTestIndex(t, validMuveraTestConfig())

			ids, dists, err := index.SearchByMultiVector(context.Background(), tt.query, 10, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, []uint64{}, ids)
			assert.Empty(t, dists)

			importMuveraTestVectors(t, index)
			assert.Equal(t, len(multiVectors[0][0]), index.muveraEncoder.Dimensions())
			requireMuveraTestResults(t, index)
		})
	}
}

// Tokens of another length than the encoder was initialized with used to panic when shorter
// and to be silently truncated when longer.
func TestMuveraRejectsUnencodableVectors(t *testing.T) {
	ctx := context.Background()
	short := [][]float32{{0.1, 0.2}}
	long := [][]float32{{0.1, 0.2, 0.3, 0.4}}
	mixed := [][]float32{{0.1, 0.2, 0.3}, {0.1, 0.2}}

	t.Run("documents on an empty index", func(t *testing.T) {
		tests := []struct {
			name         string
			vectors      [][][]float32
			expectErr    error
			expectErrMsg string
		}{
			{name: "empty multi vector", vectors: [][][]float32{{}}, expectErrMsg: "multi vector array is empty"},
			{name: "empty token", vectors: [][][]float32{{{}}}, expectErrMsg: "multi vector array is empty"},
			{name: "second document is empty", vectors: [][][]float32{multiVectors[0], {}}, expectErrMsg: "multi vector array is empty"},
			{name: "second document is shorter", vectors: [][][]float32{multiVectors[0], short}, expectErr: common.ErrWrongDimensions},
			{name: "second document is longer", vectors: [][][]float32{multiVectors[0], long}, expectErr: common.ErrWrongDimensions},
			{name: "tokens of one document differ", vectors: [][][]float32{mixed}, expectErr: common.ErrWrongDimensions},
			// the retry below uses another length than the first token of the rejected batch
			{name: "first document is shorter", vectors: [][][]float32{short, multiVectors[0]}, expectErr: common.ErrWrongDimensions},
			{name: "first document is longer", vectors: [][][]float32{long, multiVectors[0]}, expectErr: common.ErrWrongDimensions},
			{name: "first token of one document is shorter", vectors: [][][]float32{{{0.1, 0.2}, {0.1, 0.2, 0.3}}}, expectErr: common.ErrWrongDimensions},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				index := newMuveraTestIndex(t, validMuveraTestConfig())
				docIDs := make([]uint64, len(tt.vectors))
				for i := range docIDs {
					docIDs[i] = uint64(i)
				}
				err := index.AddMultiBatch(ctx, docIDs, tt.vectors)
				if tt.expectErr != nil {
					require.ErrorIs(t, err, tt.expectErr)
				} else {
					require.ErrorContains(t, err, tt.expectErrMsg)
				}

				// the rejected batch must not leave the index unusable for valid documents
				importMuveraTestVectors(t, index)
				requireMuveraTestResults(t, index)
			})
		}
	})

	t.Run("documents and queries on a populated index", func(t *testing.T) {
		index := newMuveraTestIndex(t, validMuveraTestConfig())
		importMuveraTestVectors(t, index)

		for name, vectors := range map[string][][]float32{"shorter": short, "longer": long, "mixed": mixed} {
			t.Run(name, func(t *testing.T) {
				require.ErrorIs(t, index.AddMulti(ctx, 10, vectors), common.ErrWrongDimensions)
				_, _, err := index.SearchByMultiVector(ctx, vectors, 10, nil, nil)
				require.ErrorIs(t, err, common.ErrWrongDimensions)
			})
		}
		for name, vectors := range map[string][][]float32{"empty multi vector": {}, "empty token": {{}}} {
			t.Run(name, func(t *testing.T) {
				require.ErrorContains(t, index.AddMulti(ctx, 10, vectors), "multi vector array is empty")
				_, _, err := index.SearchByMultiVector(ctx, vectors, 10, nil, nil)
				require.ErrorContains(t, err, "multi vector array is empty")
			})
		}

		requireMuveraTestResults(t, index)
	})
}

// The muvera flag on a single-vector index used to switch the vector reads to the muvera
// bucket, which nothing writes to: every vector was lost once it left the cache.
func TestMuveraFlagOnSingleVectorIndex(t *testing.T) {
	ctx := context.Background()
	index := newMuveraTestIndex(t, ent.MultivectorConfig{
		Enabled:      false,
		MuveraConfig: ent.MuveraConfig{Enabled: true, KSim: 2, DProjections: 3, Repetitions: 5},
	})

	for i := range multiVectors {
		require.NoError(t, index.Add(ctx, uint64(i), multiVectors[i][0]))
	}
	for i := range multiVectors {
		index.cache.Delete(ctx, uint64(i))
	}

	ids, _, err := index.SearchByVector(ctx, multiVectors[0][0], 10, nil, nil)
	require.NoError(t, err)
	assert.ElementsMatch(t, []uint64{0, 1, 2}, ids)
}

// An empty multi vector used to panic the pre-insert validation of every multivector index.
func TestValidateMultiBeforeInsertEmptyMultiVector(t *testing.T) {
	tests := []struct {
		name        string
		multivector ent.MultivectorConfig
	}{
		{name: "multivector", multivector: ent.MultivectorConfig{Enabled: true}},
		{name: "muvera", multivector: validMuveraTestConfig()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := newMuveraTestIndex(t, tt.multivector)
			require.ErrorContains(t, index.ValidateMultiBeforeInsert([][]float32{}), "multi vector array is empty")
			// an empty token passed on an empty index, the object was stored and its insert then failed
			for _, vectors := range [][][]float32{{{}}, {{}, {}}, {multiVectors[0][0], {}}} {
				require.ErrorContains(t, index.ValidateMultiBeforeInsert(vectors), "multi vector array contains an empty vector")
			}
			require.NoError(t, index.ValidateMultiBeforeInsert(multiVectors[0]))

			importMuveraTestVectors(t, index)
			require.ErrorContains(t, index.ValidateMultiBeforeInsert(nil), "multi vector array is empty")
			require.ErrorContains(t, index.ValidateMultiBeforeInsert([][]float32{{}}), "multi vector array contains an empty vector")
			require.NoError(t, index.ValidateMultiBeforeInsert(multiVectors[0]))
		})
	}
}

func TestMuveraEmptyFilterUsesTokenDimensions(t *testing.T) {
	index := newMuveraTestIndex(t, validMuveraTestConfig())
	importMuveraTestVectors(t, index)

	// PQ segments divide the 60-dimensional encoding, not 3D query tokens.
	// Set the configuration directly to isolate query validation from training.
	index.compressActionLock.Lock()
	index.pqConfig.Enabled = true
	index.pqConfig.Segments = 5
	index.compressActionLock.Unlock()
	require.Equal(t, 0, int(index.dims.Load())%5)
	require.ErrorContains(t, index.ValidateMultiBeforeInsert(multiVectors[0]), "pq segments")

	allow := helpers.NewAllowList()
	defer allow.Close()
	ids, dists, err := index.SearchByMultiVector(t.Context(), multiVectors[0], 1, allow, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Empty(t, dists)

	_, _, err = index.SearchByMultiVector(t.Context(), [][]float32{{1, 2}}, 1, allow, nil)
	require.ErrorIs(t, err, common.ErrWrongDimensions)
}
