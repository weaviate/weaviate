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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// compactedCopy compacts the store and returns a copy of the index as it is
// then, or "" if there was nothing to compact.
func compactedCopy(t *testing.T, f *growFixture) string {
	t.Helper()
	rounds, err := f.g.compactAll()
	require.NoError(t, err)
	if rounds == 0 {
		return ""
	}
	return f.copyNow(t)
}

// crashedRetiring runs write and returns a copy of the index as a process
// would leave it that died before the record of a step of write that retired
// a posting, with the store flushed and compacted in between, as the store
// of a shard may be at any time: empty if no such step had a compaction to
// run.
func crashedRetiring(t *testing.T, f *growFixture, write func() error) (dir string) {
	t.Helper()
	g := f.g
	retired := func() (n int) {
		g.retiredMu.RLock()
		defer g.retiredMu.RUnlock()
		for _, gone := range g.retired {
			if gone {
				n++
			}
		}
		return n
	}
	before := retired()
	g.journal.crash = func(at string, _ int) {
		if at != "before its record" {
			return
		}
		was := before
		before = retired()
		if dir != "" || before == was {
			return
		}
		dir = compactedCopy(t, f)
	}
	err := write()
	g.journal.crash = nil
	require.NoError(t, err)
	return dir
}

// A step retires a posting in memory while it still runs. The store must
// keep the rows of that posting until the record of the step is appended: a
// process that dies before it opens an index in which the posting was never
// retired.
func TestGrowCrashBeforeTheRecordOfARetiredPostingKeepsItsRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const dims, threshold = 32, 24
	retirers := []struct {
		name string
		// crashed returns the copy of an index a crash left while a posting
		// was being retired, and the fixture that opens it.
		crashed func(t *testing.T, format growConfig) (*growFixture, string)
	}{
		{name: "a split", crashed: func(t *testing.T, format growConfig) (*growFixture, string) {
			const total, base = 170, 150
			f := newGrowFixtureFormat(t, total, base, dims, false, 64, threshold, format)
			f.rescoring(fewRescored)
			dir := ""
			for dir == "" && f.inserted < total {
				// Only the store holds what the index was before this insert,
				// in more than one segment: a compaction has rows to drop.
				require.NoError(t, f.g.sync())
				require.NoError(t, f.g.flushAll())
				dir = crashedRetiring(t, f, func() error {
					_, err := f.insert(ctx)
					return err
				})
			}
			return f, dir
		}},
		{name: "a merge", crashed: func(t *testing.T, format growConfig) (*growFixture, string) {
			const base = 60
			f := newCleanFixtureFormat(t, base+60, base, dims, false, threshold, format)
			f.rescoring(fewRescored)
			f.insertSome(t, 30)
			f.markShare(t, 0.40, 5)
			require.NoError(t, f.g.sync())
			require.NoError(t, f.g.flushAll())
			return f.growFixture, crashedRetiring(t, f.growFixture, func() error {
				return f.g.clean(ctx, mergeUnder(threshold), threshold)
			})
		}},
	}
	for _, retirer := range retirers {
		for _, rowVersions := range []bool{true, false} {
			name := retirer.name + ", rows of edges without versions"
			if rowVersions {
				name = retirer.name + ", rows of edges with versions"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				format := shardFormat(8)
				format.rowVersions = rowVersions
				f, dir := retirer.crashed(t, format)
				require.NotEmpty(t, dir, "no step retired a posting with a compaction to run")
				f.openedCopy(t, dir, "a crash before the record of "+retirer.name+", after a compaction")

				// The step was handed: what the live store holds under what it
				// retired goes at the next compaction.
				_, err := f.g.compactAll()
				require.NoError(t, err)
				retired := 0
				for p, gone := range f.g.retired {
					if gone {
						retired++
						require.Empty(t, growRowValues(t, f.g, uint32(p), diskBlockMembers), "members of retired posting %d", p)
					}
				}
				require.Positive(t, retired)
			})
		}
	}
}

// A step that retired a posting and did not reach the journal leaves the
// rows of that posting to the store: the step after it does not make them
// droppable.
func TestGrowFailedAppendDoesNotMakeARetiredPostingDroppable(t *testing.T) {
	t.Parallel()
	f := newSmallGrowFixture(t, 100, 80, 32, false, 64, 24, shardFormat(8))
	g := f.g
	const lost, kept = 1, 2
	require.False(t, g.retired[lost])

	require.NoError(t, g.journal.file.Close())
	err := g.step(func() error {
		g.retire(lost)
		g.meta.Splits++
		return nil
	})
	require.Error(t, err)

	reopened, err := os.OpenFile(filepath.Join(g.dir, growJournalFile), os.O_RDWR, 0o644)
	require.NoError(t, err)
	g.journal.file = reopened
	require.NoError(t, g.step(func() error {
		g.retire(kept)
		g.meta.Splits++
		return nil
	}))

	for _, tc := range []struct {
		name      string
		p         uint32
		droppable bool
	}{
		{name: "the posting of the step that failed", p: lost, droppable: false},
		{name: "the posting of the step that ended", p: kept, droppable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			skip, err := g.skipKey(diskKey(tc.p, diskBlockMembers), context.Background())
			require.NoError(t, err)
			require.Equal(t, tc.droppable, skip)
			require.Equal(t, tc.droppable, int(tc.p) < len(g.droppable) && g.droppable[tc.p])
		})
	}
}
