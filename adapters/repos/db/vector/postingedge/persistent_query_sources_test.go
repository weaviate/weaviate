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
	"testing"

	"github.com/stretchr/testify/require"
)

// querySearches is what the searches of the queries of a fixture returned
// and counted: the answers with their distances, the counters of each search
// with its clocks and its hooks left out, and the most members of one loaded
// posting within its source cut, whose edges the search followed.
type querySearches struct {
	ids        [][]uint64
	dists      [][]float32
	work       []SearchStats
	mostInOne  int
	sources    int
	loads      int
	limitOfRun int32
}

// searchQueries runs every query of the fixture through the search of its
// index, as a query of a shard reaches it, with its counters.
func (f *persistentFixture) searchQueries(t *testing.T, k int) querySearches {
	t.Helper()
	ctx := persistentCtx()
	p := f.index
	var got querySearches
	p.mu.RLock()
	defer p.mu.RUnlock()
	got.limitOfRun = p.g.ix.sourceLimit.Load()
	for qi := range f.queries {
		var work SearchStats
		work.loadHook = func(sc *searchScratch, post *posting, cut float32) {
			within := 0
			for i := range post.docIDs {
				if sc.memberDist[i] <= cut {
					within++
				}
			}
			got.mostInOne = max(got.mostInOne, within)
		}
		ids, dists, err := p.g.searcher().run(ctx, f.queries[qi], k, nil, &diskSearchStats{Work: &work})
		require.NoError(t, err)
		got.ids, got.dists = append(got.ids, ids), append(got.dists, dists)
		got.sources += work.VectorsScanned - work.SourcesCut
		got.loads += work.PostingsLoaded
		work.loadHook, work.trace = nil, nil
		work.CentroidTime, work.ScanTime, work.ExpandTime, work.SelectTime = 0, 0, 0, 0
		work.RescoreTime, work.SpreadTime = 0, 0
		got.work = append(got.work, work)
	}
	require.Positive(t, got.loads, "the queries loaded postings")
	return got
}

// The limit of sources of the queries a node sets (QuerySources, from
// POSTINGEDGE_QUERY_SOURCES) over copies of one index in memory laid out by
// posting, the node's default. Unset, or 0, a search is the one of before:
// the same answers, the same distances and the same counters as with a limit
// no posting reaches. With a small limit the searches follow the edges of
// fewer members, and of no more than the limit in any posting they load. The
// limit stays through a switch to rows and a restart, and the index says it
// in its line when it opens. A negative limit is refused.
func TestPersistentQuerySourcesFromTheNode(t *testing.T) {
	t.Parallel()
	const k = 10
	const total = persistentBase + 150
	const limit = 4
	f := memFixture(t, total, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())

	unset := f.copiedWith(t, func(cfg *PersistentConfig) {})
	want := unset.searchQueries(t, k)
	require.Zero(t, want.limitOfRun, "no limit by default")
	require.Greater(t, want.mostInOne, 2*limit, "the postings have more sources a query than the limit of the test")

	t.Run("unset, zero, or one no posting reaches, the search is the one of before", func(t *testing.T) {
		for _, tt := range []struct {
			name    string
			sources int
			limit   int32
		}{
			{name: "zero", sources: 0, limit: 0},
			{name: "one no posting reaches", sources: 1 << 20, limit: 1 << 20},
		} {
			c := f.copiedWith(t, func(cfg *PersistentConfig) { cfg.QuerySources = tt.sources })
			got := c.searchQueries(t, k)
			require.Equal(t, tt.limit, got.limitOfRun, tt.name)
			require.Equal(t, want.ids, got.ids, tt.name)
			require.Equal(t, want.dists, got.dists, tt.name)
			require.Equal(t, want.work, got.work, tt.name)
		}
	})

	t.Run("a small limit", func(t *testing.T) {
		watched, hook := watchedBy(t, "QuerySourcesSmall")
		c := f.copiedWith(t, func(cfg *PersistentConfig) {
			watched(cfg)
			cfg.QuerySources = limit
		})
		check := func(at string) {
			t.Helper()
			got := c.searchQueries(t, k)
			require.Equal(t, int32(limit), got.limitOfRun, at)
			require.LessOrEqual(t, got.mostInOne, limit, "%s: no posting has more sources than the limit", at)
			require.Less(t, got.sources*want.loads, want.sources*got.loads,
				"%s: the queries follow the edges of fewer members a posting", at)
			require.Len(t, got.ids, len(f.queries), at)
		}
		check("opened")
		on := healLines(hook, "postingedge_mode")
		require.NotEmpty(t, on)
		require.Equal(t, limit, on[len(on)-1].Data["query_sources"])

		c.switched(t)
		check("switched to rows")
		c.restart(t)
		check("opened again in rows")
		on = healLines(hook, "postingedge_mode")
		require.Equal(t, modeRowsSwitched, on[len(on)-1].Data["mode"])
		require.Equal(t, limit, on[len(on)-1].Data["query_sources"])
	})

	t.Run("a negative limit is refused", func(t *testing.T) {
		c := f.copiedWith(t, func(cfg *PersistentConfig) {})
		c.close(t)
		err := c.openAgain(t, func(cfg *PersistentConfig) { cfg.QuerySources = -1 })
		require.ErrorContains(t, err, "querySources must not be negative")
	})
}
