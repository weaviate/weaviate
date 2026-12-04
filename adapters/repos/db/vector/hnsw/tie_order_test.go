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
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/storobj"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

// assertTiedPrefixOrder checks that the ids returned for every limit from 1
// to len(tied) extend the ids returned for the previous limit and list the
// tied ids in ascending order. Offset pagination re-runs the search with a
// larger limit, so any other behaviour repeats one object and skips another.
func assertTiedPrefixOrder(t *testing.T, tied []uint64, search func(limit int) []uint64) {
	previous := []uint64{}
	for limit := 1; limit <= len(tied); limit++ {
		ids := search(limit)
		require.Len(t, ids, limit)
		assert.Equal(t, previous, ids[:len(previous)], "limit %d does not extend limit %d", limit, limit-1)
		assert.Equal(t, tied[:limit], ids, "tied ids are not in ascending id order at limit %d", limit)
		previous = ids
	}
}

// TestScoreCandidatesTieOrder covers the filtered brute-force fallback: the
// workers finish in any order, and the merged heap must still keep the same
// tied candidates in the same order for every limit.
func TestScoreCandidatesTieOrder(t *testing.T) {
	logger, _ := test.NewNullLogger()
	h := &hnsw{logger: logger, flatSearchConcurrency: testFlatSearchConcurrency}

	// odd candidates tie at 0.1, even ones sit farther away
	const nCandidates = 16
	candidates := candidateRange(nCandidates)
	tied := []uint64{1, 3, 5, 7, 9, 11, 13, 15}
	score := func(c uint64) (float32, bool, error) {
		if c%2 == 1 {
			return 0.1, true, nil
		}
		return 0.5 + float32(c)/100, true, nil
	}

	for run := 0; run < 20; run++ {
		assertTiedPrefixOrder(t, tied, func(limit int) []uint64 {
			results, err := h.scoreCandidates(context.Background(), candidates, limit, score)
			require.NoError(t, err)
			ids := make([]uint64, results.Len())
			for i := len(ids) - 1; i >= 0; i-- {
				ids[i] = results.Pop().ID
			}
			return ids
		})
	}
}

// TestSearchTieOrderAcrossK covers the graph search itself, uncompressed and
// with every quantizer that rescores candidates on several workers.
func TestSearchTieOrderAcrossK(t *testing.T) {
	const (
		vectorsNum = 300
		dims       = 32
		tiedNum    = 8
	)
	vectors, queries := testinghelpers.RandomVecs(vectorsNum, 1, dims)
	testinghelpers.Normalize(vectors)
	testinghelpers.Normalize(queries)
	query := queries[0]
	// ids 10, 20, ..., 80 hold the query vector itself, written out of order
	tied := make([]uint64, 0, tiedNum)
	for i := tiedNum; i >= 1; i-- {
		vectors[i*10] = query
	}
	for i := 1; i <= tiedNum; i++ {
		tied = append(tied, uint64(i*10))
	}

	cases := []struct {
		name     string
		compress func(uc *ent.UserConfig)
	}{{name: "uncompressed"}}
	for _, q := range rescoreQuantizers {
		q := q
		cases = append(cases, struct {
			name     string
			compress func(uc *ent.UserConfig)
		}{name: q.name, compress: func(uc *ent.UserConfig) { q.configure(uc, ent.RescoreLimitAuto, ent.RescoreFactorAuto) }})
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			index := newTieOrderIndex(t, vectors, c.compress)
			for run := 0; run < 5; run++ {
				assertTiedPrefixOrder(t, tied, func(limit int) []uint64 {
					ids, _, err := index.SearchByVector(context.Background(), query, limit, nil, nil)
					require.NoError(t, err)
					return ids
				})
			}
		})
	}
}

func newTieOrderIndex(t *testing.T, vectors [][]float32, compress func(uc *ent.UserConfig)) *hnsw {
	t.Helper()
	ctx := context.Background()

	uc := ent.NewDefaultUserConfig()
	uc.MaxConnections = 16
	uc.EFConstruction = 64
	uc.EF = 64
	uc.VectorCacheMaxObjects = 10e12

	index, err := New(Config{
		RootPath:              t.TempDir(),
		ID:                    "tie-order",
		MakeCommitLoggerThunk: MakeNoopCommitLogger,
		DistanceProvider:      distancer.NewCosineDistanceProvider(),
		VectorForIDThunk: func(ctx context.Context, id uint64) ([]float32, error) {
			if int(id) >= len(vectors) {
				return nil, storobj.NewErrNotFoundf(id, "out of range")
			}
			return vectors[id], nil
		},
		TempVectorForIDWithViewThunk: func(ctx context.Context, id uint64, container *common.VectorSlice, view common.BucketView) ([]float32, error) {
			copy(container.Slice, vectors[id])
			return container.Slice, nil
		},
		GetViewThunk:      func() common.BucketView { return &noopBucketView{} },
		AllocChecker:      memwatch.NewDummyMonitor(),
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	}, uc, cyclemanager.NewCallbackGroupNoop(), testinghelpers.NewDummyStore(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = index.Shutdown(context.Background()) })
	index.PostStartup(ctx)

	for id := range vectors {
		require.NoError(t, index.Add(ctx, uint64(id), vectors[id]))
	}
	if compress != nil {
		compress(&uc)
		updateConfig(t, index, uc)
		require.True(t, index.Compressed())
	}
	return index
}

// TestFlatSearchTieOrderAcrossK drives the filtered fallback through the
// public search with an allow list below the flat search cutoff.
func TestFlatSearchTieOrderAcrossK(t *testing.T) {
	const dims = 8
	tiedVec := make([]float32, dims)
	tiedVec[0] = 1
	vectors := make([][]float32, 20)
	tied := []uint64{2, 5, 8, 11, 14, 17}
	isTied := map[uint64]bool{}
	for _, id := range tied {
		isTied[id] = true
	}
	for i := range vectors {
		if isTied[uint64(i)] {
			vectors[i] = tiedVec
			continue
		}
		vectors[i] = make([]float32, dims)
		vectors[i][1+i%(dims-1)] = 1
		vectors[i][0] = float32(i) / 100
	}

	index := newTieOrderIndex(t, vectors, nil)
	index.flatSearchConcurrency = testFlatSearchConcurrency
	allowList := helpers.NewAllowList(candidateRange(len(vectors))...)
	require.Less(t, allowList.Len(), int(index.flatSearchCutoff), "allow list must route through flatSearch")

	for run := 0; run < 10; run++ {
		assertTiedPrefixOrder(t, tied, func(limit int) []uint64 {
			ids, _, err := index.SearchByVector(context.Background(), tiedVec, limit, allowList, nil)
			require.NoError(t, err)
			return ids
		})
	}
}
