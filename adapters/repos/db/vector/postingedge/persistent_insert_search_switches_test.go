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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// What changed in the search of an insert (bench-report.md of
// feat/posting-edge-index, point 4 of the order of 5 December and the order
// of 6 December) leaves the index as it was where it changes nothing of what
// a search finds. With one caller and the same order, copies of one index
// grow into the same index, to the last list of edges and its distances, and
// answer the same with the same distances, also once opened again:
//   - with the rescore of the search of an insert keeping no copy of the
//     vectors it reads, and the plan reading those of the neighbors it chose,
//     as an index opens, against the copies it kept before (rescoreCopies):
//     where the vectors the writes use come from changes, and none of them;
//   - with a limit of sources no posting reaches (insertSources), which leaves
//     every member within the margin a source.
func TestPersistentInsertSearchSwitchesGrowTheSameIndex(t *testing.T) {
	t.Parallel()
	const k = 10
	// More vectors than two postings hold without one of them splitting.
	const total = persistentBase + 240
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		// Nothing runs by itself, so that the copies are given the same writes
		// and no others, and the centroids are in float32, as the digest of an
		// index reads them.
		cfg.noMaintenance, cfg.float32Centroids = true, true
	})
	f.add(t, 0, persistentBase)
	require.NoError(t, f.index.Flush())

	// grow opens a copy of the base with its config changed, has it take the
	// rest of the vectors from one caller, and returns it with its digest and
	// its answers.
	grow := func(t *testing.T, change func(cfg *PersistentConfig)) (*persistentFixture, string, [][]uint64, [][]float32) {
		t.Helper()
		c := f.copiedWith(t, change)
		c.add(t, persistentBase, total)
		require.NoError(t, c.index.Flush())
		c.covered(t, "grown")
		c.vectorsIntact(t, "grown")
		ids, dists := c.answersWithDists(t, k)
		return c, c.digest(t), ids, dists
	}
	// The control is the index of before: a copy of every vector the rescore
	// read, and every member within the margin a source.
	control, wantDigest, wantIDs, wantDists := grow(t, func(cfg *PersistentConfig) {
		cfg.rescoreCopies, cfg.insertSources = true, -1
	})
	control.index.mu.RLock()
	splits := control.index.g.meta.Splits
	control.index.mu.RUnlock()
	require.Positive(t, splits, "postings split under the inserts")

	tests := []struct {
		name   string
		change func(cfg *PersistentConfig)
	}{
		{
			name:   "the plan reads the vectors of the neighbors it chose",
			change: func(cfg *PersistentConfig) { cfg.insertSources = -1 },
		},
		{
			name:   "a limit of sources no posting reaches",
			change: func(cfg *PersistentConfig) { cfg.rescoreCopies, cfg.insertSources = true, 1<<20 },
		},
		{
			name:   "both",
			change: func(cfg *PersistentConfig) { cfg.insertSources = 1 << 20 },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, digest, ids, dists := grow(t, tt.change)
			assert.Equal(t, wantDigest, digest, "the index the control grows into")
			require.Equal(t, wantIDs, ids, "the same answers")
			require.Equal(t, wantDists, dists, "with the same distances")
			c.restart(t)
			c.covered(t, "opened again")
			ids, dists = c.answersWithDists(t, k)
			assert.Equal(t, wantIDs, ids, "the same answers, opened again")
			assert.Equal(t, wantDists, dists, "with the same distances, opened again")
		})
	}
}

// What the plan of an insert keeps of the exact vectors: those of the
// neighbors the search chose and no other, each the vector the index holds,
// and with rescoreCopies a copy of every vector the rescore of its search
// read, as before. Either way the writes of the insert find the vectors of
// its neighbors in the plan, and the index they leave passes its checks.
func TestPersistentPlanKeepsTheVectorsOfItsNeighbors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// copies opens the index with rescoreCopies.
		copies bool
	}{
		{name: "by default, those of the neighbors it chose"},
		{name: "with the copies of before, every vector its rescore read", copies: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const inserts = 40
			f := newPersistentFixtureWith(t, persistentBase+inserts, func(cfg *PersistentConfig) {
				cfg.noMaintenance, cfg.rescoreCopies = true, tt.copies
			})
			f.add(t, 0, persistentBase)
			f.index.mu.RLock()
			chosen := f.index.g.captureChosen
			f.index.mu.RUnlock()
			require.Equal(t, !tt.copies, chosen, "what the plan keeps, as the index opened")

			more := false
			for _, e := range f.planned(t, persistentBase, persistentBase+8) {
				plan := e.plan
				require.NotEmpty(t, plan.neighbors, "doc %d: its neighbors", e.id)
				require.Positive(t, plan.vectorReads, "doc %d: the vectors its rescore read", e.id)
				for _, u := range plan.neighbors {
					vector, kept := plan.captured[u]
					require.True(t, kept, "doc %d: the vector of its neighbor %d", e.id, u)
					require.Equal(t, f.normalized[u], vector, "doc %d: the vector of its neighbor %d", e.id, u)
				}
				if tt.copies {
					require.Len(t, plan.captured, plan.vectorReads, "doc %d: every vector its rescore read", e.id)
				} else {
					require.Len(t, plan.captured, len(plan.neighbors), "doc %d: the vectors of its neighbors and no other", e.id)
				}
				more = more || plan.vectorReads > len(plan.neighbors)
			}
			require.True(t, more, "the rescore of a search reads more vectors than the neighbors it leaves")

			f.add(t, persistentBase, persistentBase+inserts)
			require.NoError(t, f.index.Flush())
			f.covered(t, "grown")
			f.vectorsIntact(t, "grown")
			f.restart(t)
			f.index.mu.RLock()
			chosen = f.index.g.captureChosen
			f.index.mu.RUnlock()
			require.Equal(t, !tt.copies, chosen, "what the plan keeps, opened again")
			f.covered(t, "opened again")
		})
	}
}

// The search of an insert and the searches of the queries have each their
// limit of sources a loaded posting: DefaultInsertSources and none unless the
// config says otherwise. Over copies of one base, the search of an insert
// follows the edges of fewer members only where its limit says so, and that
// of a query only where the limit of the queries does: neither takes the
// limit of the other. The limits are what the index was opened with once it
// is opened again, and with them the index still grows into one that passes
// its checks and finds its vectors.
func TestPersistentInsertsAndQueriesHaveTheirOwnLimitOfSources(t *testing.T) {
	t.Parallel()
	const k = 10
	const planned = 8
	const total = persistentBase + 120
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
	f.add(t, 0, persistentBase)
	require.NoError(t, f.index.Flush())

	// sources is how many members were sources in the searches of the first
	// inserts after the base, none of them applied, and in the searches of
	// the queries, with the postings those searches loaded.
	type sources struct{ inserts, insertLoads, queries, queryLoads int }
	count := func(t *testing.T, c *persistentFixture) sources {
		t.Helper()
		ctx := persistentCtx()
		p := c.index
		var got sources
		var err error
		p.mu.RLock()
		for i := 0; i < planned && err == nil; i++ {
			var work SearchStats
			plan := newGrowPlan()
			plan.work = &work
			// The doc id of a plan that is never applied: one the index does
			// not hold.
			err = p.g.plan(ctx, plan, uint64(persistentBase+i), distancer.Normalize(c.vectors[persistentBase+i]))
			got.inserts += work.VectorsScanned - work.SourcesCut
			got.insertLoads += work.PostingsLoaded
		}
		for qi := 0; qi < len(c.queries) && err == nil; qi++ {
			var work SearchStats
			_, _, err = p.g.searcher().run(ctx, c.queries[qi], k, nil, &diskSearchStats{Work: &work})
			got.queries += work.VectorsScanned - work.SourcesCut
			got.queryLoads += work.PostingsLoaded
		}
		p.mu.RUnlock()
		require.NoError(t, err)
		require.Positive(t, got.insertLoads, "the searches of the inserts loaded postings")
		require.Positive(t, got.queryLoads, "the searches of the queries loaded postings")
		return got
	}
	limits := func(c *persistentFixture) (insert int, query int32) {
		c.index.mu.RLock()
		defer c.index.mu.RUnlock()
		return c.index.g.insertSources, c.index.g.ix.sourceLimit.Load()
	}

	// With no limit in either, what every other copy is compared with.
	none := f.copiedWith(t, func(cfg *PersistentConfig) { cfg.insertSources = -1 })
	want := count(t, none)
	const limit = 4
	require.Greater(t, want.inserts, 2*limit*want.insertLoads,
		"the postings of the base have more sources a search of an insert than the limit of the test")
	require.Greater(t, want.queries, 2*limit*want.queryLoads,
		"the postings of the base have more sources a query than the limit of the test")

	tests := []struct {
		name          string
		insert, query int
		// wantInsert and wantQuery are the limits the index opens with, and
		// insertsCut and queriesCut tell whose searches follow fewer members.
		wantInsert             int
		wantQuery              int32
		insertsCut, queriesCut bool
	}{
		{name: "by default: the inserts their own, the queries none", wantInsert: DefaultInsertSources},
		{name: "no limit in either", insert: -1, wantInsert: -1},
		{name: "a limit in the inserts alone", insert: limit, wantInsert: limit, insertsCut: true},
		{
			name: "a limit in the queries alone", insert: -1, query: limit, wantInsert: -1, wantQuery: limit,
			queriesCut: true,
		},
		{
			name: "a limit in each", insert: limit, query: 4 * limit, wantInsert: limit, wantQuery: 4 * limit,
			insertsCut: true, queriesCut: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := f.copiedWith(t, func(cfg *PersistentConfig) { cfg.insertSources, cfg.querySources = tt.insert, tt.query })
			check := func(at string) {
				t.Helper()
				insert, query := limits(c)
				require.Equal(t, tt.wantInsert, insert, "%s: the limit of the search of an insert", at)
				require.Equal(t, tt.wantQuery, query, "%s: the limit of the queries", at)
			}
			check("opened")
			got := count(t, c)
			switch {
			case tt.insertsCut:
				require.Less(t, got.inserts*want.insertLoads, want.inserts*got.insertLoads,
					"the searches of the inserts follow the edges of fewer members a posting")
			case tt.insert < 0:
				require.Equal(t, want.inserts, got.inserts, "the searches of the inserts are those with no limit")
				require.Equal(t, want.insertLoads, got.insertLoads)
			default:
				require.LessOrEqual(t, got.inserts*want.insertLoads, want.inserts*got.insertLoads,
					"the default limit of the inserts adds no source")
			}
			if tt.queriesCut {
				require.Less(t, got.queries*want.queryLoads, want.queries*got.queryLoads,
					"the searches of the queries follow the edges of fewer members a posting")
			} else {
				require.Equal(t, want.queries, got.queries, "the searches of the queries are those with no limit")
				require.Equal(t, want.queryLoads, got.queryLoads)
			}

			c.add(t, persistentBase, total)
			require.NoError(t, c.index.Flush())
			c.covered(t, "grown")
			c.vectorsIntact(t, "grown")
			assert.Greater(t, c.recall(t, total, k, nil), 0.9, "grown")
			c.restart(t)
			check("opened again")
			c.covered(t, "opened again")
			c.vectorsIntact(t, "opened again")
			assert.Greater(t, c.recall(t, total, k, nil), 0.9, "opened again")
		})
	}
}
