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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// The graph over the centroids is an HNSW graph with a cleanup of its own,
// next to the searches: it can return a posting the index retired and told it
// to delete (bench-report.md, "Corrida a) de 10M sin volcado de fondo: falla
// a los 4.18M": an insert of a 10M run failed with «the centroid graph
// returned posting 22937, which is not live»). What the graph returns is not
// the index's to trust: a retired posting is left out, by an insert and by a
// query, and the graph asked for more if that leaves too few. No insert
// fails for it, the vector goes to a live posting, the index stays whole, and
// it is counted.
func TestPersistentCentroidGraphReturnsARetiredPosting(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		mem  bool
		// stale is what the graph returns, given a retired posting and what
		// it would have returned.
		stale func(retired uint64, ids []uint64) []uint64
		// same tells that a query gives the answers it gave without it: the
		// live postings the graph returned are those it would have.
		same bool
	}{
		{
			name: "before the live ones, in rows",
			stale: func(retired uint64, ids []uint64) []uint64 {
				return append([]uint64{retired}, ids...)
			},
			same: true,
		},
		{
			name: "before the live ones, in memory", mem: true,
			stale: func(retired uint64, ids []uint64) []uint64 {
				return append([]uint64{retired}, ids...)
			},
			same: true,
		},
		{
			name: "in place of the nearest, in rows",
			stale: func(retired uint64, ids []uint64) []uint64 {
				return append([]uint64{retired}, ids[min(1, len(ids)):]...)
			},
		},
		{
			name: "in place of the nearest, in memory", mem: true,
			stale: func(retired uint64, ids []uint64) []uint64 {
				return append([]uint64{retired}, ids[min(1, len(ids)):]...)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 520
			fixture := newPersistentFixtureWith
			if tt.mem {
				fixture = memFixture
			}
			f := fixture(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
			f.add(t, 0, persistentBase+260)
			answers := f.answers(t, 10)

			// A posting a split retired, back in what the graph returns.
			f.index.mu.Lock()
			g := f.index.g
			at := slices.Index(g.retired, true)
			require.GreaterOrEqual(t, at, 0, "a posting was retired by a split")
			retired := uint64(at)
			g.st.centroids.returned = func(ids []uint64) []uint64 { return tt.stale(retired, slices.Clone(ids)) }
			f.index.mu.Unlock()

			got := f.answers(t, 10)
			if tt.same {
				require.Equal(t, answers, got, "the answers, with a retired posting among those the graph returned")
			}
			// Inserts, with their splits: none fails, and none goes to the
			// retired posting.
			f.add(t, persistentBase+260, total-60)
			f.covered(t, "grown over a graph that returns a retired posting")
			f.index.mu.RLock()
			counted := g.stats.RetiredEntries
			for docID, p := range g.st.side.postingOf {
				if p != unplaced {
					require.False(t, g.retired[p], "doc %d is in posting %d, which is retired", docID, p)
				}
			}
			f.index.mu.RUnlock()
			require.Positive(t, counted, "the retired postings the graph returned are counted")

			// And without it, the index goes on and opens again as it is.
			f.index.mu.Lock()
			g.st.centroids.returned = nil
			f.index.mu.Unlock()
			f.add(t, total-60, total)
			f.covered(t, "grown")
			f.restart(t)
			f.covered(t, "opened again")
		})
	}
}
