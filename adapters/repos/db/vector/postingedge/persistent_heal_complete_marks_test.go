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

// With markCompletions the completion marks the vectors it found badly
// covered and those it completed, and nothing else changes: the index heals
// to the same postings, lists, distances and bytes, with the same counts, as
// without the marks. Every vector completed was found badly covered first,
// each is an arrival (the base is never recent, so never completed), and
// there are no more of them than the counts say. Off, the default, nothing is
// marked and the index says so.
func TestPersistentHealMarksTheCompletions(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	type healed struct {
		view           healView
		stats          growHealStats
		bad, completed []uint32
		on             bool
	}
	heal := func(marks bool) healed {
		// A cap of one posting a seed settles postings before they crossed
		// with every other: their vectors are then completed
		// (TestPersistentHealsByVotes).
		f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, maxPairs: 1, markCompletions: marks})
		f.add(t, 0, total)
		var out healed
		out.stats = f.healed(t, "healed")
		out.view = f.healView(t)
		out.bad, out.completed, out.on = f.index.healCompletionMarks()
		return out
	}
	off, on := heal(false), heal(true)

	require.False(t, off.on, "off by default")
	require.Nil(t, off.bad)
	require.Nil(t, off.completed)

	require.True(t, on.on)
	require.Equal(t, off.view, on.view, "the marks change nothing of the index")
	for name, pair := range map[string][2]int64{
		"badly covered": {off.stats.CompleteBad, on.stats.CompleteBad},
		"completions":   {off.stats.Completions, on.stats.Completions},
		"ranked":        {off.stats.CompleteRanked, on.stats.CompleteRanked},
		"entered":       {off.stats.CompleteEntered, on.stats.CompleteEntered},
		"blocks":        {off.stats.Blocks, on.stats.Blocks},
	} {
		require.Equal(t, pair[0], pair[1], name)
	}

	require.Positive(t, on.stats.CompleteBad, "the fixture has badly covered vectors")
	require.Positive(t, on.stats.Completions, "and completes them")
	require.NotEmpty(t, on.bad)
	require.NotEmpty(t, on.completed)
	require.True(t, slices.IsSorted(on.bad))
	require.True(t, slices.IsSorted(on.completed))
	require.LessOrEqual(t, int64(len(on.bad)), on.stats.CompleteBad, "a vector is found badly covered once at least")
	require.LessOrEqual(t, int64(len(on.completed)), on.stats.CompleteRanked, "a vector completed ranked in a completion")
	for _, docID := range on.bad {
		require.GreaterOrEqual(t, docID, uint32(base), "doc %d of the base found badly covered", docID)
		require.Less(t, docID, uint32(total))
	}
	for _, docID := range on.completed {
		_, found := slices.BinarySearch(on.bad, docID)
		require.True(t, found, "doc %d completed and never found badly covered", docID)
	}
	t.Logf("%d checked, %d found badly covered (%d vectors), %d completions, %d ranked (%d vectors completed)",
		on.stats.CompleteChecked, on.stats.CompleteBad, len(on.bad), on.stats.Completions, on.stats.CompleteRanked,
		len(on.completed))
}
