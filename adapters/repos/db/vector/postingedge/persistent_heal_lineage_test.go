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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// splitNow splits posting q of the index in a step of its own, as an arrival
// that fills it would, and returns the first of its halves. The caller writes
// alone.
func splitNow(t *testing.T, f *persistentFixture, q uint32) uint32 {
	t.Helper()
	g := f.index.g
	first := uint32(len(g.retired))
	require.NoError(t, g.step(func() error { return g.split(persistentCtx(), q) }))
	require.True(t, g.retired[q], "posting %d was split", q)
	f.index.dirty = true
	return first
}

// B1 of the code check of the diagnosis, through the index. The completion of
// a posting that settled is in flight when the posting it crossed with is
// split, and then another of the postings of its block, with no posting open
// and no other completion: its block is stale, dropped at its apply, and the
// completion is found again from the start. Its second detection sees the
// halves of the posting it crossed with as crossed, as its first saw that
// posting: neither is missing for its vector, while the halves of the other
// are. The index is whole after it, and heals to the end.
func TestPersistentHealCompletionKeepsTheLineageOfWhatItCrossed(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 60
	const total = base + arrivals
	f := newVotesFixture(t, total, base, healConfig{})
	f.add(t, 0, total)
	f.healed(t, "healed")
	p, g := f.index, f.index.g
	h := g.heal

	// The vector to complete, the posting it settled in, the posting nearest
	// to it besides that one, which it crossed with, and the next, which it
	// did not.
	const docID = 0
	settled := g.st.side.postingOf[docID]
	_, vector, err := g.exact(docID, nil, nil)
	require.NoError(t, err)
	nearestOf := func() []uint64 {
		nearest, err := g.st.centroids.nearest(ctx, vector, h.cfg.completeNearest)
		require.NoError(t, err)
		return nearest
	}
	var others []uint32
	for _, q := range nearestOf() {
		if uint32(q) != settled {
			others = append(others, uint32(q))
		}
	}
	require.GreaterOrEqual(t, len(others), 2, "postings near the vector besides its own")
	crossedWith, other := others[0], others[1]
	func() {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		h.settledForCompletion(settled, []uint32{crossedWith}, []uint32{docID}, [][]float32{nil}, []codeEstimator{nil})
	}()
	h.pickMu.Lock()
	require.Len(t, h.completions, 1)
	c := h.completions[0]
	h.pickMu.Unlock()

	// The first detection, its block, and the splits right before its apply.
	var halvesOf, halvesOfOther uint32
	write := func(do func() error) error {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		require.Empty(t, h.postings, "no posting is open")
		require.Contains(t, c.posts, other, "the block of the completion holds the other posting")
		halvesOf = splitNow(t, f, crossedWith)
		halvesOfOther = splitNow(t, f, other)
		return do()
	}
	was, _ := p.healStats()
	worked, err := h.run(ctx, healDirect, write)
	require.NoError(t, err)
	require.True(t, worked)
	stats, _ := p.healStats()
	require.EqualValues(t, 1, stats.AbortedCompletions-was.AbortedCompletions, "the block of the completion was dropped")
	require.Equal(t, was.Completions, stats.Completions)
	h.pickMu.Lock()
	require.Equal(t, []*healCompletion{c}, h.completions, "the completion waits again")
	require.False(t, c.detected, "to be found again from the start")
	h.pickMu.Unlock()

	// The second detection.
	worked, err = p.healStep(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.True(t, c.detected)
	require.Len(t, c.bad, 1, "the vector is badly covered: the halves of the other posting are missing")
	missing := c.missing[0]
	nearest := nearestOf()
	for _, half := range []uint32{halvesOf, halvesOf + 1} {
		require.Contains(t, nearest, uint64(half), "posting %d, a half of the posting crossed with, is near the vector", half)
		assert.NotContains(t, missing, half, "posting %d, a half of posting %d the completion crossed with, is taken for "+
			"missing", half, crossedWith)
	}
	seen := 0
	for _, half := range []uint32{halvesOfOther, halvesOfOther + 1} {
		if slices.Contains(nearest, uint64(half)) {
			seen++
			assert.Contains(t, missing, half, "posting %d, a half of the posting not crossed with, is missing", half)
		}
	}
	require.Positive(t, seen, "a half of the posting not crossed with is near the vector")

	f.healChecked(t, "after the completion")
	f.healed(t, "healed after the completion")
}
