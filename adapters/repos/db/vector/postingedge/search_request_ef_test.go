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

package postingedge

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/searchparams"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// searchWork is what a search did, by the counters of the index: the times
// are left out, they are never the same twice.
type searchWork struct {
	Rounds, PostingsLoaded, VectorsScanned, FarScored int
	EdgesFollowed, EndpointsScored, Rescored, Members int
	DiskPostings, VectorReads                         int64
}

func workOf(s *SearchStats) searchWork {
	return searchWork{
		Rounds: s.Rounds, PostingsLoaded: s.PostingsLoaded, VectorsScanned: s.VectorsScanned,
		FarScored: s.FarScored, EdgesFollowed: s.EdgesFollowed, EndpointsScored: s.EndpointsScored,
		Rescored: s.Rescored,
	}
}

func (w *searchWork) add(o searchWork) {
	w.Rounds += o.Rounds
	w.PostingsLoaded += o.PostingsLoaded
	w.VectorsScanned += o.VectorsScanned
	w.FarScored += o.FarScored
	w.EdgesFollowed += o.EdgesFollowed
	w.EndpointsScored += o.EndpointsScored
	w.Rescored += o.Rescored
	w.Members += o.Members
	w.DiskPostings += o.DiskPostings
	w.VectorReads += o.VectorReads
}

// requestAnswers is what the queries of a test got and the work they took
// altogether.
type requestAnswers struct {
	ids   [][]uint64
	dists [][]float32
	work  searchWork
}

// requestEFCases are the request parameters of the tests of the request's
// ef, with the ef an index would have to be configured with to search the
// same: as HNSW resolves them (hnsw.searchTimeEF), a request ef is set when
// it is positive, and never below k. What validates the request is the API,
// which caps it at HNSW_MAX_SEARCH_EF: the index takes any value.
func requestEFCases(baseEF, k, larger, smaller, huge int) []struct {
	name         string
	params       *searchparams.VectorIndexParams
	configuredEF int
} {
	return []struct {
		name         string
		params       *searchparams.VectorIndexParams
		configuredEF int
	}{
		{name: "no parameters", params: nil, configuredEF: baseEF},
		{name: "ef unset", params: &searchparams.VectorIndexParams{}, configuredEF: baseEF},
		{name: "ef unset, other parameters set", params: &searchparams.VectorIndexParams{
			SearchProbe: 64, FilterStrategy: searchparams.FilterStrategyAcorn,
		}, configuredEF: baseEF},
		{name: "a negative ef is unset, as in HNSW", params: &searchparams.VectorIndexParams{EF: -5}, configuredEF: baseEF},
		{name: "a larger ef", params: &searchparams.VectorIndexParams{EF: larger}, configuredEF: larger},
		{name: "a smaller ef", params: &searchparams.VectorIndexParams{EF: smaller}, configuredEF: smaller},
		{name: "an ef below k is raised to k", params: &searchparams.VectorIndexParams{EF: 3}, configuredEF: k},
		{name: "an ef past the whole index", params: &searchparams.VectorIndexParams{EF: huge}, configuredEF: huge},
	}
}

// requireWorkFollows checks that the cases that change the ef change the
// work at all, in the direction the ef goes: without it the equality with a
// configured index would say nothing.
func requireWorkFollows(t *testing.T, got, base searchWork, configuredEF, baseEF int) {
	t.Helper()
	switch {
	case configuredEF > baseEF:
		require.Greater(t, got.PostingsLoaded, base.PostingsLoaded, "a larger ef loads more")
	case configuredEF < baseEF:
		require.Less(t, got.PostingsLoaded, base.PostingsLoaded, "a smaller ef loads less")
	default:
		require.Equal(t, base, got, "an unset ef does the work of the index's")
	}
}

// requestEFIndex is the in-memory index of the tests of the request's ef:
// postings of ten vectors, so that the ef decides how many a search loads,
// and eight queries: every case searches them several times, with the stats
// of every search, and with the race detector and the coverage of the CI
// twenty of them took the tests a minute each. 1 200 vectors, some 120
// postings, more than the largest ef but the one past the whole index loads:
// 2 000 took twice as long to build.
func requestEFIndex(t *testing.T, ef int) (*Index, UserConfig, [][]float32) {
	t.Helper()
	const n = 1200
	all := normalizedCopy(manifoldVectors(n+8, 64, 8, 0.1, 5))
	uc := NewDefaultUserConfig()
	uc.TargetPostingSize = 10
	uc.BuildProbe = 32
	uc.EF = ef
	return buildTestIndex(t, all[:n], distancer.NewCosineDistanceProvider(), uc), uc, all[n:]
}

// configureEF sets the ef of the index's config, and sets it back to the
// one of uc when the test ends.
func configureEF(t *testing.T, index *Index, uc UserConfig, ef int) {
	t.Helper()
	changed := uc
	changed.EF = ef
	require.NoError(t, index.UpdateUserConfig(changed, func() {}))
	t.Cleanup(func() {
		require.NoError(t, index.UpdateUserConfig(uc, func() {}))
	})
}

// requestEFBase is the ef the index of the tests of the request's ef is
// configured with, unless a case configures another.
const requestEFBase = 20

// The ef of a request in the in-memory index: its search, the limit of its
// loads and its rescore, each in what follows. The three search one index,
// built once: with the race detector and the coverage of the CI the build was
// most of what each took when each built its own.
func TestSearchRequestEF(t *testing.T) {
	t.Parallel()
	index, uc, queries := requestEFIndex(t, requestEFBase)
	t.Run("the search", func(t *testing.T) { searchRequestEF(t, index, uc, queries) })
	t.Run("the limit of loads", func(t *testing.T) { searchLoadLimitFollowsRequestEF(t, index, uc, queries) })
	t.Run("the rescore", func(t *testing.T) {
		// An index of the default ef, as the one this was written for.
		own := uc
		own.EF = DefaultEF
		require.NoError(t, index.UpdateUserConfig(own, func() {}))
		t.Cleanup(func() { require.NoError(t, index.UpdateUserConfig(uc, func() {})) })
		searchRescoreFollowsRequestEF(t, index, own, queries)
	})
}

// A request's ef is the ef of its search: a request without one searches as
// the index is configured, bit for bit and with the same work, and one with
// an ef searches, and works, exactly as the index would configured with it.
func searchRequestEF(t *testing.T, index *Index, uc UserConfig, queries [][]float32) {
	const k, baseEF = 10, requestEFBase
	ctx := context.Background()

	run := func(t *testing.T, params *searchparams.VectorIndexParams) requestAnswers {
		t.Helper()
		var out requestAnswers
		for _, query := range queries {
			var stats SearchStats
			ids, dists, err := index.searchParams(ctx, query, k, nil, params, &stats)
			require.NoError(t, err)
			out.ids, out.dists = append(out.ids, ids), append(out.dists, dists)
			out.work.add(workOf(&stats))
		}
		return out
	}
	configured := func(t *testing.T, ef int) requestAnswers {
		t.Helper()
		var out requestAnswers
		t.Run("configured", func(t *testing.T) {
			configureEF(t, index, uc, ef)
			out = run(t, nil)
		})
		return out
	}
	base := configured(t, baseEF)

	for _, tt := range requestEFCases(baseEF, k, 160, 12, 5000) {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, tt.params)
			want := configured(t, tt.configuredEF)
			require.Equal(t, want.ids, got.ids)
			require.Equal(t, want.dists, got.dists)
			require.Equal(t, want.work, got.work)
			requireWorkFollows(t, got.work, base.work, tt.configuredEF, baseEF)

			// Through the entry point of the shard too.
			for i, query := range queries {
				ids, dists, err := index.SearchByVector(ctx, query, k, nil, tt.params)
				require.NoError(t, err)
				require.Equal(t, want.ids[i], ids)
				require.Equal(t, want.dists[i], dists)
			}
		})
	}
}

// loadLimitProbe is a limit of loads that binds, a quarter of the ef past the
// entry postings, and that writes down every ef it is asked for.
type loadLimitProbe struct {
	mu    sync.Mutex
	asked []int
}

func (p *loadLimitProbe) limit(ef int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.asked = append(p.asked, ef)
	return ef / 4
}

func (p *loadLimitProbe) take() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.asked
	p.asked = nil
	return out
}

// The limit of loads of a search is the one of the request's ef: it is asked
// for that ef, and a search under a limit that binds loads what one of an
// index configured with the ef loads.
func searchLoadLimitFollowsRequestEF(t *testing.T, index *Index, uc UserConfig, queries [][]float32) {
	const k, baseEF = 10, requestEFBase
	ctx := context.Background()
	probe := &loadLimitProbe{}
	index.setSearchLoadLimit(probe.limit)
	t.Cleanup(func() { index.setSearchLoadLimit(nil) })
	batch := int(index.loadBatch.Load())
	entries := int(index.entryPostings.Load())

	loads := func(t *testing.T, params *searchparams.VectorIndexParams) []int {
		t.Helper()
		var out []int
		for _, query := range queries {
			var stats SearchStats
			_, _, err := index.searchParams(ctx, query, k, nil, params, &stats)
			require.NoError(t, err)
			out = append(out, stats.PostingsLoaded)
		}
		return out
	}

	for _, tt := range requestEFCases(baseEF, k, 160, 12, 5000) {
		t.Run(tt.name, func(t *testing.T) {
			got := loads(t, tt.params)
			for _, ef := range probe.take() {
				require.Equal(t, tt.configuredEF, ef, "the limit is asked for the ef of the search")
			}
			limit := tt.configuredEF / 4
			for _, loaded := range got {
				require.LessOrEqual(t, loaded, entries+limit+batch-1, "the limit of the ef binds")
			}
			var want []int
			t.Run("configured", func(t *testing.T) {
				configureEF(t, index, uc, tt.configuredEF)
				want = loads(t, nil)
				probe.take()
			})
			require.Equal(t, want, got)
		})
	}
}

// The rescore of a request with an ef draws from the pool the index
// configured with that ef draws from, gathered by the same search, also in
// an index whose own ef is as large as the pool, where the pool doubles as the
// stop heap of its searches and must not for a request with another ef.
func searchRescoreFollowsRequestEF(t *testing.T, index *Index, uc UserConfig, queries [][]float32) {
	const k = 10
	pool := max(index.rescoreLimitFor(k), k)
	ctx := context.Background()

	run := func(t *testing.T, params *searchparams.VectorIndexParams) requestAnswers {
		t.Helper()
		var out requestAnswers
		for _, query := range queries {
			var stats SearchStats
			ids, dists, err := index.searchParams(ctx, query, k, nil, params, &stats)
			require.NoError(t, err)
			out.ids, out.dists = append(out.ids, ids), append(out.dists, dists)
			out.work.add(workOf(&stats))
		}
		return out
	}

	for _, configEF := range []int{DefaultEF, pool} {
		for _, requestEF := range []int{12, pool, 200} {
			if requestEF == configEF {
				continue
			}
			t.Run(fmt.Sprintf("an index with ef %d, a request with ef %d", configEF, requestEF), func(t *testing.T) {
				configureEF(t, index, uc, configEF)
				own := run(t, nil)
				got := run(t, &searchparams.VectorIndexParams{EF: requestEF})
				var want requestAnswers
				t.Run("configured", func(t *testing.T) {
					configureEF(t, index, uc, requestEF)
					want = run(t, nil)
				})
				require.Equal(t, want.work, got.work)
				require.Equal(t, want.ids, got.ids)
				require.Equal(t, want.dists, got.dists)
				require.NotEqual(t, own.work.PostingsLoaded, got.work.PostingsLoaded,
					"the request's ef changes what the search gathers for the rescore")
			})
		}
	}
}

// requestEFQueries is how many of the queries of the fixture the tests of the
// request's ef on the index a shard runs search. Every case searches them
// several times, with the stats of every search, and the automatic rescore
// reads up to 1 200 exact vectors for each: with the twenty of the fixture
// and an index of 3 000 vectors, three of these tests took five to seven
// minutes each with the race detector and the coverage of the CI, and the
// package did not fit in the ten minutes of its job.
const requestEFQueries = 6

// requestEFVectors is the size of that index: past the 1 200 of the automatic
// rescore limit at these dimensions and 100 more, which the last case of
// TestPersistentAutoRescoreFollowsRequestEF asks for as its ef.
const requestEFVectors = 1500

// requestEFPersistent is the index a shard runs, built in one base of n
// vectors with the automatic rescore limit, the default of a class.
func requestEFPersistent(t *testing.T, n int) *persistentFixture {
	t.Helper()
	f := newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) { cfg.BaseSize = n })
	f.add(t, 0, n)
	auto := f.uc
	auto.RQ.RescoreLimit = ent.RescoreLimitAuto
	require.NoError(t, f.index.UpdateUserConfig(auto, func() {}))
	f.uc = auto
	f.queries = f.queries[:requestEFQueries]
	return f
}

// configurePersistentEF is configureEF for the index a shard runs.
func configurePersistentEF(t *testing.T, f *persistentFixture, ef int) {
	t.Helper()
	changed := f.uc
	changed.EF = ef
	require.NoError(t, f.index.UpdateUserConfig(changed, func() {}))
	t.Cleanup(func() {
		require.NoError(t, f.index.UpdateUserConfig(f.uc, func() {}))
	})
}

// persistentRun searches the queries of the fixture with the given request
// parameters, with the counters of the search and the exact vectors the
// index read.
func persistentRun(t *testing.T, f *persistentFixture, k int, params *searchparams.VectorIndexParams) requestAnswers {
	t.Helper()
	ctx := persistentCtx()
	var out requestAnswers
	for _, query := range f.queries {
		stats := diskSearchStats{Work: &SearchStats{}}
		reads := f.index.g.vectorReads.Load()
		ids, dists, err := f.index.search(ctx, query, k, nil, params, &stats)
		require.NoError(t, err)
		out.ids, out.dists = append(out.ids, ids), append(out.dists, dists)
		work := workOf(stats.Work)
		work.Members = stats.Members
		work.DiskPostings = int64(stats.Postings)
		work.VectorReads = f.index.g.vectorReads.Load() - reads
		out.work.add(work)
	}
	return out
}

// The ef of a request in the index a shard runs: its search, the limit of its
// loads and its automatic rescore, over one index built once, as the tests
// of the in-memory one, and its searches with a filter, through the index and
// flat (persistent_filter_request_ef_test.go), over the same index: each of
// them built one of its own of 1 500 vectors before. The search and the limit of loads run with the
// rescore limit of the fixture, 20, in place of the automatic one: what they
// pin is the ef the search is given, and the automatic rescore reads up to
// 1 200 exact vectors a query, with the race detector and the coverage of
// the CI most of the two minutes they took with it. The automatic rescore
// has its own part, with the automatic limit.
func TestPersistentSearchRequestEF(t *testing.T) {
	t.Parallel()
	f := requestEFPersistent(t, requestEFVectors)
	t.Run("the search", func(t *testing.T) {
		withFixedRescore(t, f)
		persistentSearchRequestEF(t, f)
	})
	t.Run("the limit of loads", func(t *testing.T) {
		withFixedRescore(t, f)
		persistentSearchLoadLimitFollowsRequestEF(t, f)
	})
	t.Run("the automatic rescore", func(t *testing.T) { persistentAutoRescoreFollowsRequestEF(t, f) })
	t.Run("the search with a filter", func(t *testing.T) { persistentFilteredSearchRequestEF(t, f) })
	t.Run("the flat search with a filter", func(t *testing.T) { persistentFlatSearchRescoresByRequestEF(t, f) })
}

// withFixedRescore has the index of f rescore the 20 candidates of the
// fixture until the test ends, and then the automatic limit again.
func withFixedRescore(t *testing.T, f *persistentFixture) {
	t.Helper()
	auto := f.uc
	fixed := auto
	fixed.RQ.RescoreLimit = 20
	require.NoError(t, f.index.UpdateUserConfig(fixed, func() {}))
	f.uc = fixed
	t.Cleanup(func() {
		f.uc = auto
		require.NoError(t, f.index.UpdateUserConfig(auto, func() {}))
	})
}

// The index a shard runs: what TestSearchRequestEF asks of the in-memory one.
func persistentSearchRequestEF(t *testing.T, f *persistentFixture) {
	const k = 10
	baseEF := f.uc.EF
	ctx := persistentCtx()

	configured := func(t *testing.T, ef int) requestAnswers {
		t.Helper()
		var out requestAnswers
		t.Run("configured", func(t *testing.T) {
			configurePersistentEF(t, f, ef)
			out = persistentRun(t, f, k, nil)
		})
		return out
	}
	base := configured(t, baseEF)

	for _, tt := range requestEFCases(baseEF, k, 200, 12, requestEFVectors+500) {
		t.Run(tt.name, func(t *testing.T) {
			got := persistentRun(t, f, k, tt.params)
			want := configured(t, tt.configuredEF)
			require.Equal(t, want.ids, got.ids)
			require.Equal(t, want.dists, got.dists)
			require.Equal(t, want.work, got.work)
			requireWorkFollows(t, got.work, base.work, tt.configuredEF, baseEF)

			for i, query := range f.queries {
				ids, dists, err := f.index.SearchByVector(ctx, query, k, nil, tt.params)
				require.NoError(t, err)
				require.Equal(t, want.ids[i], ids)
				require.Equal(t, want.dists[i], dists)
			}
		})
	}
}

// The limit of loads of the index a shard runs follows the request's ef as
// the in-memory one's does (TestSearchLoadLimitFollowsRequestEF).
func persistentSearchLoadLimitFollowsRequestEF(t *testing.T, f *persistentFixture) {
	const k = 10
	baseEF := f.uc.EF
	probe := &loadLimitProbe{}
	f.index.g.ix.setSearchLoadLimit(probe.limit)
	t.Cleanup(func() { f.index.g.ix.setSearchLoadLimit(nil) })

	for _, tt := range requestEFCases(baseEF, k, 200, 12, requestEFVectors+500) {
		t.Run(tt.name, func(t *testing.T) {
			got := persistentRun(t, f, k, tt.params)
			for _, ef := range probe.take() {
				require.Equal(t, tt.configuredEF, ef, "the limit is asked for the ef of the search")
			}
			var want requestAnswers
			t.Run("configured", func(t *testing.T) {
				configurePersistentEF(t, f, tt.configuredEF)
				want = persistentRun(t, f, k, nil)
				probe.take()
			})
			require.Equal(t, want.work.DiskPostings, got.work.DiskPostings)
			require.Equal(t, want, got)
		})
	}
}

// The automatic rescore of a request with an ef rescores what the one of an
// index configured with that ef rescores: the same candidates, as many exact
// vectors read. The automatic limit itself has no ef in it (searchConfig):
// what the ef decides is the candidates the search gathers for it, and
// whether the stop threshold is the ef-th candidate of a heap of its own or
// the last of the pool the rescore draws from, which is one and the same
// heap when the ef is as large as the pool. The last two rows have the index
// configured with an ef as large as the pool, which a request leaves.
//
// It searches three of the queries of the others: the automatic rescore reads
// up to 1 200 exact vectors for each, and with six it was most of what the
// test cost with the race detector and the coverage of the CI.
func persistentAutoRescoreFollowsRequestEF(t *testing.T, f *persistentFixture) {
	const k = 10
	queries := f.queries
	f.queries = queries[:3]
	t.Cleanup(func() { f.queries = queries })
	ix := f.index.g.ix
	pool := max(ix.rescoreLimitFor(k), k)
	require.Equal(t, autoRescoreLimit(scanBitsOf(&f.index.g.meta)), int(ix.rescoreLimit.Load()))
	require.Equal(t, autoRescorePerK, int(ix.rescorePerK.Load()))

	tests := []struct {
		name                string
		configEF, requestEF int
		wantFewer, wantMore bool
	}{
		{name: "a smaller ef", configEF: f.uc.EF, requestEF: 12, wantFewer: true},
		{name: "a larger ef", configEF: f.uc.EF, requestEF: 200, wantMore: true},
		{name: "an index whose ef is the pool, a smaller ef", configEF: pool, requestEF: 12, wantFewer: true},
		{name: "an index whose ef is the pool, a larger ef", configEF: pool, requestEF: pool + 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			configurePersistentEF(t, f, tt.configEF)
			own := persistentRun(t, f, k, nil)
			got := persistentRun(t, f, k, &searchparams.VectorIndexParams{EF: tt.requestEF})
			var want requestAnswers
			t.Run("configured", func(t *testing.T) {
				configurePersistentEF(t, f, tt.requestEF)
				want = persistentRun(t, f, k, nil)
			})
			require.Equal(t, want.work.Rescored, got.work.Rescored, "candidates rescored")
			require.Equal(t, want.work.VectorReads, got.work.VectorReads, "exact vectors read")
			require.Equal(t, want.ids, got.ids)
			require.Equal(t, want.dists, got.dists)
			if tt.wantFewer {
				require.Less(t, got.work.Rescored, own.work.Rescored, "the pool is not full at the smaller ef")
			}
			if tt.wantMore {
				require.Greater(t, got.work.Rescored, own.work.Rescored, "the pool fills more at the larger ef")
			}
		})
	}
}
