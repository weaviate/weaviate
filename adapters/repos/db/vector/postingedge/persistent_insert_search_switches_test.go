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
)

// The two switches of the experiments on the search of an insert
// (bench-report.md of feat/posting-edge-index, point 4 of the order of 5
// December) leave the index as it is where they change nothing of what a
// search finds. With one caller and the same order, copies of one
// index grow into the same index, to the last list of edges and its
// distances, and answer the same with the same distances, also once opened
// again:
//   - with the rescore of the search of an insert keeping no copy of the
//     vectors it reads, and the plan reading those of the neighbors it chose
//     (captureChosen), which changes where the vectors the writes use come
//     from and none of them;
//   - with a limit of sources no posting reaches (sourceLimit), which leaves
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
	control, wantDigest, wantIDs, wantDists := grow(t, func(*PersistentConfig) {})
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
			change: func(cfg *PersistentConfig) { cfg.captureChosen = true },
		},
		{
			name:   "a limit of sources no posting reaches",
			change: func(cfg *PersistentConfig) { cfg.sourceLimit = 1 << 20 },
		},
		{
			name:   "both",
			change: func(cfg *PersistentConfig) { cfg.captureChosen, cfg.sourceLimit = true, 1<<20 },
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

// What the plan of an insert keeps of the exact vectors: by default a copy of
// every vector the rescore of its search read, and with captureChosen those
// of the neighbors the search chose and no other, each the vector the index
// holds. Either way the writes of the insert find the vectors of its
// neighbors in the plan, and the index they leave passes its checks.
func TestPersistentPlanKeepsTheVectorsOfItsNeighbors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// chosen opens the index with captureChosen.
		chosen bool
	}{
		{name: "by default, every vector its rescore read"},
		{name: "with the switch, those of the neighbors it chose", chosen: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const inserts = 40
			f := newPersistentFixtureWith(t, persistentBase+inserts, func(cfg *PersistentConfig) {
				cfg.noMaintenance, cfg.captureChosen = true, tt.chosen
			})
			f.add(t, 0, persistentBase)
			f.index.mu.RLock()
			chosen := f.index.g.captureChosen
			f.index.mu.RUnlock()
			require.Equal(t, tt.chosen, chosen, "the switch, as the index opened with it")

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
				if tt.chosen {
					require.Len(t, plan.captured, len(plan.neighbors), "doc %d: the vectors of its neighbors and no other", e.id)
				} else {
					require.Len(t, plan.captured, plan.vectorReads, "doc %d: every vector its rescore read", e.id)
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
			require.Equal(t, tt.chosen, chosen, "the switch, opened again")
			f.covered(t, "opened again")
		})
	}
}

// The limit of sources is of the searches of the index it was opened with,
// of its inserts and of its queries, and is what it was opened with once it
// is opened again; with a limit the index still grows into one that passes
// its checks and finds its vectors.
func TestPersistentOpensWithItsLimitOfSources(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		limit int
	}{
		{name: "by default, none"},
		{name: "a limit of four", limit: 4},
		{name: "a limit of sixty-four", limit: 64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const k = 10
			const total = persistentBase + 120
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.noMaintenance, cfg.sourceLimit = true, tt.limit
			})
			f.add(t, 0, total)
			require.NoError(t, f.index.Flush())
			check := func(at string) {
				t.Helper()
				f.index.mu.RLock()
				limit := f.index.g.ix.sourceLimit.Load()
				f.index.mu.RUnlock()
				require.Equal(t, int32(tt.limit), limit, "%s: the limit of sources", at)
				f.covered(t, at)
				f.vectorsIntact(t, at)
				assert.Greater(t, f.recall(t, total, k, nil), 0.9, at)
			}
			check("grown")
			f.restart(t)
			check("opened again")
		})
	}
}
