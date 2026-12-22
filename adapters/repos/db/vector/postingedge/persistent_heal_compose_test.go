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

// compose asks the centroid graph, and decodes the centroids that order the
// votes, with pickMu released, and makes the block again with the answers: an
// index heals to the same lists, with the same blocks and the same questions
// to the graph, as when it asked them with pickMu held. Nothing runs next to
// the healing here, so no answer goes stale between two tries.
func TestPersistentHealComposeAsksTheGraphWithPickMuReleased(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	type healed struct {
		view  healView
		stats growHealStats
	}
	heal := func(held bool) healed {
		f := newVotesFixture(t, total, base, healConfig{blockPostings: 2, maxPairs: 4, askNearHeld: held})
		f.add(t, 0, total)
		var out healed
		out.stats = f.healed(t, "healed")
		out.view = f.healView(t)
		return out
	}
	held, released := heal(true), heal(false)
	require.Equal(t, held.view, released.view, "the same lists")
	for name, pair := range map[string][2]int64{
		"blocks":                  {held.stats.Blocks, released.stats.Blocks},
		"graph queries":           {held.stats.GraphQueries, released.stats.GraphQueries},
		"vote centroid distances": {held.stats.VoteCentroidDistances, released.stats.VoteCentroidDistances},
		"vote recounts":           {held.stats.VoteRecounts, released.stats.VoteRecounts},
		"code distances":          {held.stats.CodeDistances, released.stats.CodeDistances},
	} {
		require.Equal(t, pair[0], pair[1], name)
	}
	require.Positive(t, released.stats.GraphQueries, "the fixture asks the graph")
	require.Positive(t, released.stats.VoteCentroidDistances, "and orders votes by their centroids")
}

// An answer of the centroid graph asked with pickMu released is kept only if
// the posting's nearest were not set since it was asked: a newer one stays.
func TestHealAskNearKeepsANewerNear(t *testing.T) {
	t.Parallel()
	f := newVotesFixture(t, 400, 400, healConfig{})
	f.add(t, 0, 400)
	ctx := context.Background()
	p := f.index
	p.mu.RLock()
	defer p.mu.RUnlock()
	h := p.g.heal
	var live uint32
	for q := range p.g.retired {
		if !p.g.retired[q] {
			live = uint32(q)
			break
		}
	}
	h.pickMu.Lock()
	hp := &healPosting{}
	h.postings[live] = hp
	h.pickMu.Unlock()
	defer func() {
		h.pickMu.Lock()
		delete(h.postings, live)
		h.pickMu.Unlock()
	}()

	// Asked, then set by somebody else before the answer comes.
	stale := healNearQuery{p: live, hp: hp, limit: 4, nearSeq: hp.nearSeq}
	h.pickMu.Lock()
	hp.setNear([]uint64{uint64(live)}, 1)
	h.pickMu.Unlock()
	var stats growHealStats
	require.NoError(t, h.askNear(ctx, stale, &stats))
	require.Equal(t, []uint32{live}, hp.near, "the newer nearest stay")
	require.Equal(t, 1, hp.asked)

	// Asked and answered with nothing set in between.
	fresh := healNearQuery{p: live, hp: hp, limit: 4, nearSeq: hp.nearSeq}
	require.NoError(t, h.askNear(ctx, fresh, &stats))
	require.Equal(t, 4, hp.asked, "the answer is kept")
	require.NotEmpty(t, hp.near)
	require.LessOrEqual(t, len(hp.near), 4)
	require.Equal(t, live, hp.near[0], "a posting is the nearest of its own centroid")
	require.EqualValues(t, 2, stats.GraphQueries)
}

// centroidOf decodes a centroid once and keeps it, and dropPosting forgets
// that of a posting that is retired.
func TestHealCentroidOfForgetsARetiredPosting(t *testing.T) {
	t.Parallel()
	f := newVotesFixture(t, 400, 400, healConfig{})
	f.add(t, 0, 400)
	p := f.index
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.g.heal
	var live uint32
	for q := range p.g.retired {
		if !p.g.retired[q] {
			live = uint32(q)
			break
		}
	}
	want, err := p.g.st.centroids.vector(live)
	require.NoError(t, err)
	got, err := h.centroidOf(live)
	require.NoError(t, err)
	require.Equal(t, want, got)
	again, err := h.centroidOf(live)
	require.NoError(t, err)
	require.Same(t, &got[0], &again[0], "decoded once, kept")

	h.dropPosting(live)
	require.Nil(t, h.centroidVecs[live], "forgotten with its posting")
}
