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
	"testing"

	"github.com/stretchr/testify/require"
)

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
		rounds, err := g.compactAll()
		require.NoError(t, err)
		if rounds > 0 {
			dir = f.copyNow(t)
		}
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
			})
		}
	}
}
