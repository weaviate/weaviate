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
	"os"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The kinds of the blocks of the form that worked a crash is taken in.
const (
	// crashDeposits is a block that settles nothing: what it offered recent
	// vectors waits in their deposits, half full, and what it wrote is the
	// empty lists of the first crossings and the old lists that took an
	// entry.
	crashDeposits = "a block that leaves deposits half full"
	// crashSettles is a block that settles its seed: the deposits of its
	// recent vectors read exactly into their lists, their bytes, and a
	// completion queued in memory.
	crashSettles = "a block that settles its seed"
	// crashCompletion is the block of a completion in flight.
	crashCompletion = "a completion"
)

// A process that dies in the middle of the apply of a block of the form that
// worked leaves an index, at every point of the apply: before the record of
// the block is in the journal, where the block never happened; after it, with
// nothing handed to the store, half of its writes handed, and all of them.
// And so for a block that leaves deposits half full, for one that settles its
// seed, and for a completion in flight. Each opens as an index that holds
// every vector, with the lists and the bytes of before the block or of after
// it, whole; what was only in memory is gone, deposits, kept estimators,
// completions queued or in flight; the recent vectors are recent, with what
// is on disk of them; and it heals to the end from there.
func TestPersistentHealVotesOpensWhatACrashLeft(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 120
	const total = base + arrivals
	// Blocks of 2 and two postings a seed: a seed leaves deposits half full by
	// its first block and settles by its second, before it crossed with every
	// other posting, and the vectors of some are completed.
	f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, maxPairs: 2})
	f.add(t, 0, total)
	require.NoError(t, f.index.Flush())

	type crash struct {
		root, point, kind string
		before, after     healView
		deposits          int
	}
	var (
		crashes []crash
		taken   []crash
	)
	done := map[string]bool{}
	f.index.mu.Lock()
	f.index.g.journal.crash = func(point string, written int) {
		entries := len(f.index.g.journal.entries)
		switch point {
		case "before its record", "after its record":
		case "after a write":
			if written != (entries+1)/2 && written != entries {
				return
			}
			if written == entries {
				point = "after every write"
			}
		default:
			return
		}
		root := t.TempDir()
		require.NoError(t, os.CopyFS(root, os.DirFS(f.root)))
		taken = append(taken, crash{root: root, point: point})
	}
	f.index.mu.Unlock()
	for step := 0; len(done) < 3; step++ {
		require.Less(t, step, 400, "blocks of every kind: %v", done)
		before := f.healView(t)
		was, _ := f.index.healStats()
		taken = taken[:0]
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err)
		require.True(t, worked, "step %d: the arrivals are not healed yet, %v", step, done)
		is, _ := f.index.healStats()
		kind := ""
		switch {
		case is.Completions > was.Completions:
			kind = crashCompletion
		case is.Settled > was.Settled:
			kind = crashSettles
		case is.Blocks > was.Blocks && is.Deposits > 0:
			kind = crashDeposits
		}
		if kind == "" || done[kind] || len(taken) < 4 {
			for _, c := range taken {
				require.NoError(t, os.RemoveAll(c.root))
			}
			continue
		}
		done[kind] = true
		after := f.healView(t)
		require.False(t, reflect.DeepEqual(before.edges, after.edges) && reflect.DeepEqual(before.state, after.state),
			"%s changed lists, or bytes", kind)
		for _, c := range taken {
			c.kind, c.before, c.after, c.deposits = kind, before, after, is.Deposits
			crashes = append(crashes, c)
		}
	}
	f.index.mu.Lock()
	f.index.g.journal.crash = nil
	f.index.mu.Unlock()
	require.Len(t, crashes, 12, "the four points of the apply of a block of each kind")

	for _, cr := range crashes {
		t.Run(cr.kind+", "+cr.point, func(t *testing.T) {
			t.Parallel()
			c := f.openedAt(t, cr.root)
			defer func() {
				c.close(t)
				require.NoError(t, os.RemoveAll(cr.root))
			}()
			at := cr.kind + ", " + cr.point
			c.covered(t, at)
			c.vectorsIntact(t, at)
			c.healChecked(t, at)
			for id := range uint64(total) {
				require.True(t, c.index.ContainsDoc(id), "doc %d", id)
			}
			want := cr.after
			if cr.point == "before its record" {
				want = cr.before
			}
			view := c.healView(t)
			require.Equal(t, want.edges, view.edges, "the lists of edges")
			require.Equal(t, want.dists, view.dists, "the distances of the edges")
			require.Equal(t, want.state, view.state, "who is recent")
			require.Equal(t, want.posting, view.posting)
			opened, on := c.index.healStats()
			require.True(t, on)
			require.Equal(t, len(want.state), opened.RecentVectors)
			assert.Zero(t, opened.Deposits, "deposits are only in memory")
			assert.Zero(t, opened.KeptEstimators)
			assert.Zero(t, opened.CompletionsWaiting, "completions are only in memory")
			if cr.kind == crashDeposits {
				assert.Positive(t, cr.deposits, "the deposits were half full when it died")
			}
			for q, query := range f.queries[:6] {
				ids, _, err := c.index.SearchByVector(ctx, query, 10, nil, nil)
				require.NoError(t, err, "query %d", q)
				require.Len(t, ids, 10, "query %d", q)
			}
			c.healed(t, at+", healed")
			c.exactLists(t, at+", healed", c.healView(t), base)
		})
	}
}
