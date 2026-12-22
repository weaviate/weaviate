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

package hfresh

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/storobj"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
)

func TestSearchTreatsPartiallyInitializedDimensionsAsEmptyIndex(t *testing.T) {
	tf := createHFreshIndex(t)
	vector := createTestVectors(32, 1)[0]

	atomic.StoreUint32(&tf.Index.dims, uint32(len(vector)))

	ids, dists, err := tf.Index.SearchByVector(t.Context(), vector, 10, nil, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Empty(t, dists)
}

func TestFlatSearchTreatsPartiallyInitializedIndexAsEmptyIndex(t *testing.T) {
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)

	vectors, _ := testinghelpers.RandomVecs(1, 0, 32)

	cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("", func(ctx context.Context, indexID uint64, targetVector string) ([]float32, error) {
		if indexID == 0 {
			return vectors[0], nil
		}
		return nil, fmt.Errorf("vector not found for ID %d", indexID)
	})

	index := makeHFreshWithConfig(t, store, cfg, uc)

	atomic.StoreUint32(&index.dims, uint32(len(vectors[0])))

	// a small allow list routes the search through flatSearch, which must
	// also treat the partially initialized index as empty
	allowList := helpers.NewAllowList(0)
	ids, dists, err := index.SearchByVector(t.Context(), vectors[0], 10, allowList, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Empty(t, dists)
}

func TestSearchWithEmptyIndex(t *testing.T) {
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)

	vectors, _ := testinghelpers.RandomVecs(1, 0, 32)

	cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("", func(ctx context.Context, indexID uint64, targetVector string) ([]float32, error) {
		if indexID == 0 {
			return vectors[0], nil
		}
		return nil, fmt.Errorf("vector not found for ID %d", indexID)
	})

	index := makeHFreshWithConfig(t, store, cfg, uc)

	// search on empty index returns 0 results and no error
	ids, dists, err := index.SearchByVector(t.Context(), vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Empty(t, dists)

	err = index.Add(t.Context(), 0, vectors[0])
	require.NoError(t, err)

	ids, dists, err = index.SearchByVector(t.Context(), vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.Len(t, ids, 1)
	require.Len(t, dists, 1)
	require.Equal(t, uint64(0), ids[0])

	err = index.Delete(0)
	require.NoError(t, err)

	ids, dists, err = index.SearchByVector(t.Context(), vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.Empty(t, ids)
	require.Empty(t, dists)
}

// TestSearchCosineDistanceRescore verifies that HFresh correctly computes and
// reports distances when using cosine distance. The VectorForIDThunk returns
// raw (unnormalized) vectors to simulate the real object store, where vectors
// are stored as provided by the user.
//
// The bug: HFresh normalizes the query vector internally for quantized search
// but the rescore step fetches raw vectors from vectorForID. The cosine-dot
// distance function computes 1-dot(a,b) and clamps negative values to 0.
// Since dot(normalized_query, unnormalized_stored) > 1 for vectors with
// magnitude > 1, all rescored distances get clamped to 0.
func TestSearchCosineDistanceRescore(t *testing.T) {
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)

	// Use cosine distance for both the main index and centroids,
	// matching how shard_init_vector.go configures HFresh in production.
	cfg.DistanceProvider = distancer.NewCosineDistanceProvider()
	cfg.Centroids.HNSWConfig.DistanceProvider = distancer.NewCosineDistanceProvider()

	vectorsSize := 500
	dimensions := 32
	k := 10

	vectors, _ := testinghelpers.RandomVecsFixedSeed(vectorsSize, 0, dimensions)

	// Verify that our test vectors have magnitude > 1, which is
	// required to trigger the bug.
	var norm float32
	for _, v := range vectors[0] {
		norm += v * v
	}
	norm = float32(math.Sqrt(float64(norm)))
	require.Greater(t, norm, float32(1.0),
		"test vectors should have magnitude > 1 to exercise the bug")

	// VectorForIDThunk returns RAW (unnormalized) vectors, simulating
	// the real object store. In production, the shard stores the user's
	// original vector, not the normalized version that HFresh uses internally.
	cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("", func(ctx context.Context, indexID uint64, targetVector string) ([]float32, error) {
		if int(indexID) < len(vectors) {
			return vectors[indexID], nil
		}
		return nil, fmt.Errorf("vector not found for ID %d", indexID)
	})

	index := makeHFreshWithConfig(t, store, cfg, uc)

	for i := 0; i < vectorsSize; i++ {
		err := index.Add(t.Context(), uint64(i), vectors[i])
		require.NoError(t, err)
	}

	// Wait for background tasks (splits, merges) to complete.
	for index.taskQueue.Size() > 0 {
		time.Sleep(100 * time.Millisecond)
	}

	// Search for a vector that was indexed. The self-match must be the
	// top result with distance ≈ 0, and the remaining results must have
	// non-zero distances in ascending order.
	queryID := uint64(42)
	ids, dists, err := index.SearchByVector(t.Context(), vectors[queryID], k, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, ids)

	// Self-match must be rank 1.
	assert.Equal(t, queryID, ids[0],
		"self-match should be the first result")

	// Self-match distance must be approximately 0.
	assert.InDelta(t, 0, dists[0], 0.01,
		"self-match distance should be near zero")

	// Not all distances should be zero — if they are, the rescore is broken.
	allZero := true
	for _, d := range dists {
		if d > 0 {
			allZero = false
			break
		}
	}
	assert.False(t, allZero,
		"all distances are zero: rescore is not producing correct distances")

	// Distances must be monotonically non-decreasing (correctly ordered).
	for i := 1; i < len(dists); i++ {
		assert.LessOrEqual(t, dists[i-1], dists[i],
			"distances should be non-decreasing: dists[%d]=%f > dists[%d]=%f",
			i-1, dists[i-1], i, dists[i])
	}

	// Verify returned distances match independently computed cosine distances.
	cosine := distancer.NewCosineDistanceProvider()
	for i, id := range ids {
		normalizedQuery := distancer.Normalize(vectors[queryID])
		normalizedStored := distancer.Normalize(vectors[id])
		expected, err := cosine.SingleDist(normalizedQuery, normalizedStored)
		require.NoError(t, err)
		assert.InDelta(t, expected, dists[i], 0.01,
			"result %d (id=%d): returned distance %f != expected cosine distance %f",
			i, id, dists[i], expected)
	}
}

// Regression tests: the number of returned results must be
// min(limit, matching docs). rescoreLimit (default 350) is a quality floor
// for the RQ1 candidate depth, not a cap — limits above it were silently
// truncated to rescoreLimit results.
//
// For limit == nDocs the assertion allows a small tolerance: centroid
// retrieval is approximate (HNSW) and may transiently miss a posting while
// background splits run, so the searches wait for those to settle, and demanding
// all 500 documents is a recall guarantee the index does not make. The pinned
// regression — results capped at rescoreLimit — is still caught, as it would
// return only 350.
func TestSearchLimitNotCappedByRescoreLimit(t *testing.T) {
	const (
		nDocs        = 500
		dim          = 32
		fullScanFlex = 10 // tolerated misses when limit == nDocs
	)
	limits := []int{10, 350, 400, 500}

	assertLen := func(t *testing.T, limit int, ids []uint64) {
		t.Helper()
		if limit >= nDocs {
			require.GreaterOrEqual(t, len(ids), nDocs-fullScanFlex, "limit=%d", limit)
			require.LessOrEqual(t, len(ids), nDocs, "limit=%d", limit)
			return
		}
		require.Len(t, ids, limit, "limit=%d", limit)
	}

	t.Run("single vector path", func(t *testing.T) {
		tf, probe := populateRandomSingleVectorIndex(t, nDocs, dim, 42)
		tf.Index.waitForMaintenance(t)
		for _, limit := range limits {
			ids, dists, err := tf.Index.SearchByVector(t.Context(), probe, limit, nil, nil)
			require.NoError(t, err)
			assertLen(t, limit, ids)
			require.Len(t, dists, len(ids), "limit=%d", limit)
		}
	})

	t.Run("multi vector path", func(t *testing.T) {
		tf := createMuveraHFreshIndex(t, withDistanceProvider(distancer.NewCosineDistanceProvider()))
		rng := rand.New(rand.NewSource(42))
		for i := 0; i < nDocs; i++ {
			addMultiVectorToIndex(t, &tf, uint64(i), randomMultiVector(rng, 2, dim))
		}
		tf.Index.waitForMaintenance(t)

		probe := randomMultiVector(rng, 2, dim)
		for _, limit := range limits {
			ids, dists, err := tf.Index.SearchByMultiVector(t.Context(), probe, limit, nil, nil)
			require.NoError(t, err)
			assertLen(t, limit, ids)
			require.Len(t, dists, len(ids), "limit=%d", limit)
		}
	})
}

// Regression test (single-node manifestation): a multi-vector
// search on a collection that never indexed any multi-vector data must
// return a clean error. Before the guard, EncodeQuery ran on the
// uninitialized muvera encoder (nil projection matrices) and panicked with
// "index out of range [0] with length 0".
// A multi-vector search while dims == 0 must return empty results, not an
// error, and must not panic (EncodeQuery on the uninitialized encoder
// dereferences nil projection matrices). dims == 0 covers two states that
// callers cannot distinguish: a genuinely empty collection, and — the
// regression this pins — a healthy replica whose vector index has not yet
// processed its first replicated write (async indexing queue, or a
// sub-ALL-consistency write that has not arrived). An error here fails the
// whole client query whenever the coordinator picks such a replica; empty
// results match the single-vector path's behavior in the identical state.
func TestSearchByMultiVectorOnUninitializedIndex(t *testing.T) {
	tf := createMuveraHFreshIndex(t)
	probe := [][]float32{{0.1, 0.2, 0.3, 0.4}}

	t.Run("search returns empty before first indexed write", func(t *testing.T) {
		ids, dists, err := tf.Index.SearchByMultiVector(t.Context(), probe, 3, nil, nil)
		require.NoError(t, err)
		require.Empty(t, ids)
		require.Empty(t, dists)
	})

	t.Run("distance search returns empty before first indexed write", func(t *testing.T) {
		ids, dists, err := tf.Index.SearchByMultiVectorDistance(t.Context(), probe, 0.5, 100, nil, nil)
		require.NoError(t, err)
		require.Empty(t, ids)
		require.Empty(t, dists)
	})

	t.Run("search works after first insert", func(t *testing.T) {
		addMultiVectorToIndex(t, &tf, 0, [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.5, 0.6, 0.7, 0.8}})
		ids, _, err := tf.Index.SearchByMultiVector(t.Context(), probe, 3, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []uint64{0}, ids)
	})

	t.Run("concurrent first insert and search never error", func(t *testing.T) {
		// the replica race in miniature: searches racing the very first
		// AddMulti must see either empty results or real results — never
		// an error, never a panic
		tf2 := createMuveraHFreshIndex(t)
		done := make(chan struct{})
		go func() {
			defer close(done)
			addMultiVectorToIndex(t, &tf2, 0, [][]float32{{0.1, 0.2, 0.3, 0.4}, {0.5, 0.6, 0.7, 0.8}})
		}()
		for i := 0; i < 100; i++ {
			_, _, err := tf2.Index.SearchByMultiVector(t.Context(), probe, 3, nil, nil)
			require.NoError(t, err)
		}
		<-done
		ids, _, err := tf2.Index.SearchByMultiVector(t.Context(), probe, 3, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []uint64{0}, ids)
	})
}

// Regression tests: multi-vector search with cosine distance
// must normalize tokens on both the insert and the query/rescore paths. The
// cosine-dot provider computes 1-dot, which only equals the cosine distance
// on unit vectors, and callers are not required to send normalized tokens.

func randomMultiVector(rng *rand.Rand, tokens, dim int) [][]float32 {
	mv := make([][]float32, tokens)
	for i := range mv {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()
		}
		mv[i] = v
	}
	return mv
}

// TestSearchByMultiVectorMaxSimOrderingCosine mirrors e2e TC-013[cosine]:
// with A=[e0,e0], B=[e0,e1], C=[e1,e1] and query [e0], A and B tie on exact
// MaxSim (both contain a token identical to the query token), so the
// deterministic (distance, id) tie-break must order A before B, and C, the
// only doc without an e0 token, must come last.
func TestSearchByMultiVectorMaxSimOrderingCosine(t *testing.T) {
	const dim = 32
	tf := createMuveraHFreshIndex(t, withDistanceProvider(distancer.NewCosineDistanceProvider()))

	onehot := func(idx int) []float32 {
		v := make([]float32, dim)
		v[idx] = 1.0
		return v
	}
	e0, e1 := onehot(0), onehot(1)

	addMultiVectorToIndex(t, &tf, 0, [][]float32{e0, e0}) // A
	addMultiVectorToIndex(t, &tf, 1, [][]float32{e0, e1}) // B
	addMultiVectorToIndex(t, &tf, 2, [][]float32{e1, e1}) // C

	ids, dists, err := tf.Index.SearchByMultiVector(t.Context(), [][]float32{e0}, 3, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 2}, ids, "expected order A, B, C")

	require.Len(t, dists, 3)
	assert.Equal(t, float32(0), dists[0], "A contains the query token, distance must be 0")
	assert.Equal(t, float32(0), dists[1], "B contains the query token, distance must be 0")
	assert.Equal(t, float32(1), dists[2], "C is orthogonal to the query token")
}

// TestSearchByMultiVectorSelfRecallCosine mirrors e2e TC-006: querying with a
// document's own (unnormalized) multi-vector must return that document as
// top-1. All docs fit within the default rescoreLimit, so the exact MaxSim
// rescore sees every document and self-recall@1 must be perfect.
func TestSearchByMultiVectorSelfRecallCosine(t *testing.T) {
	const (
		nDocs  = 200
		tokens = 8
		dim    = 96
	)
	tf := createMuveraHFreshIndex(t, withDistanceProvider(distancer.NewCosineDistanceProvider()))

	rng := rand.New(rand.NewSource(7))
	docs := make([][][]float32, nDocs)
	for i := 0; i < nDocs; i++ {
		docs[i] = randomMultiVector(rng, tokens, dim)
		addMultiVectorToIndex(t, &tf, uint64(i), docs[i])
	}
	tf.Index.waitForMaintenance(t)

	sampleRng := rand.New(rand.NewSource(13))
	const samples = 50
	for q := 0; q < samples; q++ {
		id := uint64(sampleRng.Intn(nDocs))
		ids, _, err := tf.Index.SearchByMultiVector(t.Context(), docs[id], 1, nil, nil)
		require.NoError(t, err)
		require.NotEmpty(t, ids)
		require.Equal(t, id, ids[0],
			"self-query for doc %d returned doc %d: exact MaxSim rescore must rank the identical multi-vector first", id, ids[0])
	}
}

// TestResultSetTieBreak pins the deterministic (distance, id) ordering of
// ResultSet: equal distances must be returned in ascending id order
// regardless of insertion order, including evictions at the capacity
// boundary.
func TestResultSetTieBreak(t *testing.T) {
	type entry struct {
		id   uint64
		dist float32
	}

	tests := []struct {
		name    string
		k       int
		inserts []entry
		want    []uint64
	}{
		{
			name:    "all tied, inserted ascending",
			k:       3,
			inserts: []entry{{1, 0.5}, {2, 0.5}, {3, 0.5}},
			want:    []uint64{1, 2, 3},
		},
		{
			name:    "all tied, inserted descending",
			k:       3,
			inserts: []entry{{3, 0.5}, {2, 0.5}, {1, 0.5}},
			want:    []uint64{1, 2, 3},
		},
		{
			name:    "tie broken within mixed distances",
			k:       4,
			inserts: []entry{{7, 0.2}, {3, 0.1}, {5, 0.2}, {1, 0.3}},
			want:    []uint64{3, 5, 7, 1},
		},
		{
			name:    "eviction at boundary keeps lowest ids among ties",
			k:       2,
			inserts: []entry{{9, 0.5}, {4, 0.5}, {6, 0.5}, {2, 0.5}},
			want:    []uint64{2, 4},
		},
		{
			name:    "tied item does not evict smaller id",
			k:       1,
			inserts: []entry{{2, 0.5}, {5, 0.5}},
			want:    []uint64{2},
		},
		{
			name:    "smaller distance still wins over smaller id",
			k:       2,
			inserts: []entry{{1, 0.9}, {2, 0.9}, {8, 0.1}},
			want:    []uint64{8, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rs := NewResultSet(tt.k)
			for _, in := range tt.inserts {
				rs.Insert(in.id, in.dist)
			}

			got := make([]uint64, 0, rs.Len())
			for id := range rs.Iter() {
				got = append(got, id)
			}
			require.Equal(t, tt.want, got)

			// distances must remain sorted ascending
			var prev float32 = -1
			for _, dist := range rs.data {
				require.GreaterOrEqual(t, dist.Distance, prev)
				prev = dist.Distance
			}
		})
	}
}

// TestConfigUpdateDoesNotRaceSearch pins the memory-safety contract of the
// tunable search budgets: UpdateUserConfig stores searchProbe and
// rescoreLimit atomically while searches are in flight, so every read on the
// search paths must be atomic too. A plain read here is a data race — this
// test fails under -race without the atomic loads in SearchByVector and
// muveraSearchBudgets.
func TestConfigUpdateDoesNotRaceSearch(t *testing.T) {
	const (
		dim    = 16
		nDocs  = 50
		rounds = 200
	)
	rng := rand.New(rand.NewSource(3))
	vectors := make([][]float32, nDocs)
	for i := range vectors {
		v := make([]float32, dim)
		for j := range v {
			v[j] = rng.Float32()
		}
		vectors[i] = v
	}
	tf := createHFreshIndexWithVectorStore(t, vectors)
	for i, v := range vectors {
		addVectorToIndex(t, &tf, uint64(i), v)
	}

	probe := vectors[0]
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < rounds; i++ {
			uc := ent.NewDefaultUserConfig()
			uc.SearchProbe = uint32(8 + i%64)
			uc.RQ.RescoreLimit = 100 + i%300
			require.NoError(t, tf.Index.UpdateUserConfig(uc, func() {}))
		}
	}()
	for i := 0; i < rounds; i++ {
		_, _, err := tf.Index.SearchByVector(t.Context(), probe, 10, nil, nil)
		require.NoError(t, err)
		_, _ = tf.Index.muveraSearchBudgets(10, nil)
	}
	<-done
}

// searchMarker tags contexts issued by the tests below so the instrumented
// VectorForIDThunk only counts fetches belonging to our search calls, not
// fetches from background split/reassign workers.
type searchMarker struct{}

// createObjectsBucket creates an (empty) objects bucket in the test store so
// that objectsBucketView can hand out views and searches take the pooled read
// path, like in production. The fake with-view thunks never read from it.
func createObjectsBucket(t *testing.T, store *lsmkv.Store) {
	t.Helper()
	require.NoError(t, store.CreateOrLoadBucket(t.Context(), helpers.ObjectsBucketLSM,
		lsmkv.WithStrategy(lsmkv.StrategyReplace)))
}

// newSearchTestIndex builds an HFresh index serving the given vectors through
// both the plain and the pooled (with-view) read paths, so searches exercise
// the same code shape as production. A non-nil intercept runs first on every
// fetch; a non-nil error from it fails that fetch.
func newSearchTestIndex(t *testing.T, vectors [][]float32, intercept func(ctx context.Context, id uint64) error) *HFresh {
	t.Helper()
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)

	serve := func(ctx context.Context, id uint64) ([]float32, error) {
		if intercept != nil {
			if err := intercept(ctx, id); err != nil {
				return nil, err
			}
		}
		if int(id) >= len(vectors) {
			return nil, storobj.NewErrNotFoundf(id, "out of range")
		}
		return vectors[id], nil
	}

	cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("",
		func(ctx context.Context, id uint64, targetVector string) ([]float32, error) {
			return serve(ctx, id)
		})
	cfg.TempVectorForIDWithViewThunk = func(ctx context.Context, id uint64, container *common.VectorSlice, view common.BucketView) ([]float32, error) {
		vec, err := serve(ctx, id)
		if err != nil {
			return nil, err
		}
		// copy into the pooled buffer like the production thunk does: the
		// caller may normalize the returned slice in place, and the shared
		// fixture vectors must never be mutated
		if cap(container.Slice) < len(vec) {
			container.Slice = make([]float32, len(vec))
		}
		container.Slice = container.Slice[:len(vec)]
		copy(container.Slice, vec)
		return container.Slice, nil
	}

	index := makeHFreshWithConfig(t, store, cfg, uc)
	for i, vec := range vectors {
		require.NoError(t, index.Add(t.Context(), uint64(i), vec))
	}
	return index
}

// TestConfigRequiresTempVectorThunk pins that the pooled read thunk is
// mandatory: a silent fallback to per-vector reads would massively degrade
// search throughput, so a missing thunk must fail at construction.
func TestConfigRequiresTempVectorThunk(t *testing.T) {
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)
	cfg.TempVectorForIDWithViewThunk = nil

	_, err := New(cfg, uc, store)
	require.ErrorContains(t, err, "tempVectorForIDWithViewThunk")
}

func TestRescoreConcurrencyRespectsBudget(t *testing.T) {
	vectors, queries := testinghelpers.RandomVecs(300, 1, 32)

	var cur, maxSeen atomic.Int64
	index := newSearchTestIndex(t, vectors, func(ctx context.Context, id uint64) error {
		if ctx.Value(searchMarker{}) == nil {
			return nil
		}
		c := cur.Add(1)
		for {
			m := maxSeen.Load()
			if c <= m || maxSeen.CompareAndSwap(m, c) {
				break
			}
		}
		time.Sleep(500 * time.Microsecond) // force worker overlap
		cur.Add(-1)
		return nil
	})

	searchCtx := context.WithValue(t.Context(), searchMarker{}, true)
	query := queries[0]

	// no budget in ctx: fan-out up to 2*GOMAXPROCS allowed
	cur.Store(0)
	maxSeen.Store(0)
	idsFree, distsFree, err := index.SearchByVector(searchCtx, query, 10, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, idsFree)
	t.Logf("no budget: max concurrent rescore fetches = %d", maxSeen.Load())
	require.Greater(t, maxSeen.Load(), int64(1),
		"rescore fetches must overlap when no budget caps them")

	// budget = 1: rescore must be serial
	cur.Store(0)
	maxSeen.Store(0)
	budgetCtx := concurrency.CtxWithBudget(searchCtx, 1)
	idsBudget, distsBudget, err := index.SearchByVector(budgetCtx, query, 10, nil, nil)
	require.NoError(t, err)
	t.Logf("budget=1: max concurrent rescore fetches = %d", maxSeen.Load())
	require.Equal(t, int64(1), maxSeen.Load(),
		"a budget of 1 must serialize the rescore")

	// identical inputs must produce identical results either way
	require.Equal(t, idsFree, idsBudget)
	require.Equal(t, distsFree, distsBudget)
}

func TestRescoreSkipsCandidatesDeletedMidQuery(t *testing.T) {
	vectors, _ := testinghelpers.RandomVecs(100, 1, 32)
	const deletedID = uint64(5)

	// simulate a deletion the index has not processed yet: the full vector
	// is gone from the object store, but only for our search (background
	// workers still see it, keeping the index intact)
	index := newSearchTestIndex(t, vectors, func(ctx context.Context, id uint64) error {
		if id == deletedID && ctx.Value(searchMarker{}) != nil {
			return storobj.NewErrNotFoundf(id, "deleted mid-query")
		}
		return nil
	})

	// querying with the deleted vector itself guarantees it is a rescore
	// candidate; the search must skip it without failing
	searchCtx := context.WithValue(t.Context(), searchMarker{}, true)
	ids, _, err := index.SearchByVector(searchCtx, vectors[deletedID], 10, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, ids)
	require.NotContains(t, ids, deletedID,
		"a candidate whose vector vanished mid-query must be dropped, not returned")
}

func TestRescoreTieBreakingIsDeterministic(t *testing.T) {
	// 30 exact duplicates of the query vector (ids 0-29) followed by 70
	// distinct vectors: the top-k boundary falls inside a 30-way distance
	// tie, so which ids are returned depends entirely on tie handling.
	const dupes = 30
	vectors, _ := testinghelpers.RandomVecs(100, 1, 32)
	for i := 1; i < dupes; i++ {
		vectors[i] = vectors[0]
	}

	index := newSearchTestIndex(t, vectors, nil)

	// tie handling must not depend on worker scheduling or the budget:
	// every run over the same index must return the same ids
	ctx := t.Context()
	first, _, err := index.SearchByVector(ctx, vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, first)

	for range 5 {
		again, _, err := index.SearchByVector(ctx, vectors[0], 10, nil, nil)
		require.NoError(t, err)
		require.Equal(t, first, again, "rescore tie-breaking drifted between runs")
	}

	serial, _, err := index.SearchByVector(concurrency.CtxWithBudget(ctx, 1), vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.Equal(t, first, serial, "budget must not change tie handling")
}

// TestSearchUsesPooledReadsWhenConfigured pins path selection: with an
// objects bucket present and the with-view thunk configured, rescore reads
// must go through the pooled thunk, not the per-call fallback.
func TestSearchUsesPooledReadsWhenConfigured(t *testing.T) {
	vectors, queries := testinghelpers.RandomVecs(100, 1, 32)
	store := testinghelpers.NewDummyStore(t)
	cfg, uc := makeHFreshConfig(t)

	var pooledCalls atomic.Int64
	cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("",
		func(ctx context.Context, id uint64, targetVector string) ([]float32, error) {
			if int(id) >= len(vectors) {
				return nil, storobj.NewErrNotFoundf(id, "out of range")
			}
			return vectors[id], nil
		})
	cfg.TempVectorForIDWithViewThunk = func(ctx context.Context, id uint64, container *common.VectorSlice, view common.BucketView) ([]float32, error) {
		pooledCalls.Add(1)
		if int(id) >= len(vectors) {
			return nil, storobj.NewErrNotFoundf(id, "out of range")
		}
		vec := vectors[id]
		if cap(container.Slice) < len(vec) {
			container.Slice = make([]float32, len(vec))
		}
		container.Slice = container.Slice[:len(vec)]
		copy(container.Slice, vec)
		return container.Slice, nil
	}

	index := makeHFreshWithConfig(t, store, cfg, uc)
	for i, vec := range vectors {
		require.NoError(t, index.Add(t.Context(), uint64(i), vec))
	}

	ids, _, err := index.SearchByVector(t.Context(), queries[0], 10, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, ids)
	require.Greater(t, pooledCalls.Load(), int64(0),
		"rescore must read through the pooled with-view thunk when available")
}

// More than the first page of 100 matches makes SearchByVectorDistance page:
// every page must run a new search, also past rescoreLimit.
func TestSearchByVectorDistancePages(t *testing.T) {
	const dims, matching, nonMatching = 32, 1500, 500

	query := make([]float32, dims)
	query[0] = 1
	far := make([]float32, dims)
	far[1] = 1
	vectors := make([][]float32, matching+nonMatching)
	for i := range vectors {
		vectors[i] = query
		if i >= matching {
			vectors[i] = far
		}
	}
	index := newSearchTestIndex(t, vectors, nil)
	require.Less(t, int(index.rescoreLimit), matching)

	for _, tc := range []struct {
		maxLimit int64
		want     int
	}{
		{maxLimit: -1, want: matching},
		{maxLimit: 10_000, want: matching},
		{maxLimit: 1000, want: 1000},
		{maxLimit: 50, want: 50},
		{maxLimit: 0, want: 0},
	} {
		t.Run(fmt.Sprintf("maxLimit=%d", tc.maxLimit), func(t *testing.T) {
			ids, _, err := index.SearchByVectorDistance(t.Context(), query, 0.5, tc.maxLimit, nil, nil)
			require.NoError(t, err)
			require.Len(t, ids, tc.want)
			seen := make(map[uint64]struct{}, len(ids))
			for _, id := range ids {
				require.Less(t, id, uint64(matching))
				require.NotContains(t, seen, id, "duplicate id")
				seen[id] = struct{}{}
			}
		})
	}

	t.Run("canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err := index.SearchByVectorDistance(ctx, query, 0.5, -1, nil, nil)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// The multi-vector counterpart of TestSearchByVectorDistancePages.
func TestSearchByMultiVectorDistancePages(t *testing.T) {
	const matching, nonMatching = 250, 50

	query := [][]float32{{1, 0, 0, 0}, {0, 1, 0, 0}}
	far := [][]float32{{0, 0, 1, 0}, {0, 0, 0, 1}}
	tf := createMuveraHFreshIndex(t, withDistanceProvider(distancer.NewCosineDistanceProvider()))
	for i := range matching + nonMatching {
		doc := query
		if i >= matching {
			doc = far
		}
		addMultiVectorToIndex(t, &tf, uint64(i), doc)
	}

	for _, tc := range []struct {
		maxLimit int64
		want     int
	}{
		{maxLimit: -1, want: matching},
		{maxLimit: 10_000, want: matching},
		{maxLimit: 150, want: 150},
		{maxLimit: 50, want: 50},
		{maxLimit: 0, want: 0},
	} {
		t.Run(fmt.Sprintf("maxLimit=%d", tc.maxLimit), func(t *testing.T) {
			ids, dists, err := tf.Index.SearchByMultiVectorDistance(t.Context(), query, 0.5, tc.maxLimit, nil, nil)
			require.NoError(t, err)
			require.Len(t, ids, tc.want)
			require.Len(t, dists, tc.want)
			seen := make(map[uint64]struct{}, len(ids))
			for _, id := range ids {
				require.Less(t, id, uint64(matching))
				require.NotContains(t, seen, id, "duplicate id")
				seen[id] = struct{}{}
			}
		})
	}
}
