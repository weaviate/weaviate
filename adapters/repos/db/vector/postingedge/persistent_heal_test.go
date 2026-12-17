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
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// newHealFixture opens an empty index that heals by blocks, with nothing
// running in the background: the tests cross its blocks themselves, one at a
// time, and look at the index between two.
func newHealFixture(t *testing.T, n int, heal healConfig, change func(cfg *PersistentConfig)) *persistentFixture {
	t.Helper()
	// Every member the blocks take from memory is checked against its row
	// (grow_heal_kept.go), and every distance against its bucket
	// (grow_heal_dists.go).
	heal.verifyKept = !heal.noFastPath
	heal.verifyDists = !heal.noFastPath
	return newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) {
		cfg.noBackground = true
		cfg.blockHeal = &heal
		if change != nil {
			change(cfg)
		}
	})
}

// healChecked checks what the index keeps of its healing (checkHeal), with
// nothing running next to the check. A worker lets go of the postings of its
// block (growHeal.done) with pickMu held and not the index, so the check
// holds pickMu, and waits for the blocks in flight with the index let go:
// one between two holds needs it to end.
func (f *persistentFixture) healChecked(t *testing.T, at string) {
	t.Helper()
	check := func(wait bool) (inFlight bool) {
		f.index.lockWrites()
		defer f.index.unlockWrites()
		f.index.mu.Lock()
		defer f.index.mu.Unlock()
		g := f.index.g
		require.NotNil(t, g, at)
		if h := g.heal; h != nil {
			h.pickMu.Lock()
			defer h.pickMu.Unlock()
			if wait && len(h.busy) != 0 {
				return true
			}
		}
		require.NoError(t, g.checkHeal(), at)
		return false
	}
	for until := time.Now().Add(healCheckWait); check(time.Now().Before(until)); {
		time.Sleep(time.Millisecond)
	}
}

// healCheckWait is how long healChecked waits for the blocks in flight.
const healCheckWait = 10 * time.Second

// healView is what the healing changes of an index, by doc id: the posting
// of every vector it holds, its list of edges with their distances, and its
// byte.
type healView struct {
	posting map[uint64]uint32
	edges   map[uint64][]uint32
	dists   map[uint64][]float32
	state   map[uint64]uint8
}

// healView reads what the index holds of every vector, with nothing running
// next to it.
func (f *persistentFixture) healView(t *testing.T) healView {
	t.Helper()
	f.index.lockWrites()
	defer f.index.unlockWrites()
	f.index.mu.Lock()
	defer f.index.mu.Unlock()
	g := f.index.g
	require.NotNil(t, g)
	view := healView{
		posting: map[uint64]uint32{}, edges: map[uint64][]uint32{}, dists: map[uint64][]float32{}, state: map[uint64]uint8{},
	}
	for p := range uint32(g.meta.Postings) {
		if g.retired[p] {
			continue
		}
		_, ids, lists, err := g.readEdges(p)
		require.NoError(t, err, "posting %d", p)
		for i, docID := range ids {
			dists, _, err := g.distsOf(p, docID)
			require.NoError(t, err, "doc %d", docID)
			// Copies that are never nil: two views of the same lists are equal.
			view.posting[docID] = p
			view.edges[docID], view.dists[docID] = append([]uint32{}, lists[i]...), append([]float32{}, dists...)
			if g.heal != nil && g.heal.state[docID] != 0 {
				view.state[docID] = g.heal.state[docID]
			}
		}
	}
	return view
}

// healed crosses blocks until none is left, and checks that nothing is left
// to heal: no recent vector, no open posting, no notice.
func (f *persistentFixture) healed(t *testing.T, at string) growHealStats {
	t.Helper()
	_, err := f.index.healAll(persistentCtx())
	require.NoError(t, err, at)
	stats, on := f.index.healStats()
	require.True(t, on, at)
	require.Zero(t, stats.RecentVectors, "%s: recent vectors left", at)
	require.Zero(t, stats.OpenPostings, "%s: open postings left", at)
	require.Zero(t, stats.NoticesHeld, "%s: notices left", at)
	require.Zero(t, stats.CandidateLists, "%s: nearest of recent vectors left in memory", at)
	f.covered(t, at)
	f.healChecked(t, at)
	return stats
}

// near returns n vectors near the given one, which the fixture did not have.
func near(vector []float32, n int, seed uint64) [][]float32 {
	rng := rand.New(rand.NewPCG(seed, 77))
	out := make([][]float32, n)
	for i := range out {
		out[i] = make([]float32, len(vector))
		for d, x := range vector {
			out[i][d] = x * (1 + 0.02*float32(rng.NormFloat64()))
		}
	}
	return out
}

// With the mode off, which is how every index opens unless it is told
// otherwise, the index is the one it was: it searches for the edges of every
// insert and enters the lists of its neighbors, keeps nothing of a healing,
// in memory or on disk, and has no block to cross. And an index that healed
// opens with the mode off as the index it is, and with it on again.
func TestPersistentHealIsOffByDefault(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 120
	tests := []struct {
		name string
		heal *healConfig
	}{
		{name: "off"},
		{name: "on", heal: &healConfig{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				cfg.noBackground = true
				cfg.blockHeal = test.heal
			})
			f.add(t, 0, total)
			require.NoError(t, f.index.Delete(3, 5, uint64(persistentBase+7)))
			f.covered(t, "grown")
			on := test.heal != nil
			g := f.index.g
			require.Equal(t, on, g.heal != nil)
			_, err := os.Stat(filepath.Join(g.dir, growHealFile))
			require.Equal(t, on, err == nil, "the file of the healing: %v", err)
			_, healing := f.index.healStats()
			require.Equal(t, on, healing)
			require.Equal(t, on, f.index.healOn())
			if on {
				assert.Zero(t, g.stats.SearchLoads, "an arrival loads no posting to search")
				assert.Zero(t, g.stats.InverseEdges, "an arrival enters no list")
				f.healed(t, "healed")
			} else {
				assert.Positive(t, g.stats.SearchLoads, "an insert searches for its edges")
				assert.Positive(t, g.stats.InverseEdges, "an insert enters the edges of its neighbors")
				worked, err := f.index.healStep(ctx)
				require.NoError(t, err)
				require.False(t, worked, "no block to cross")
			}
			assert.Greater(t, f.recall(t, total, 10, func(id uint64) bool { return f.index.ContainsDoc(id) }), 0.85)

			// Opened the other way, it is the index it was, and takes more.
			f.close(t)
			if on {
				f.cfg.blockHeal = nil
			} else {
				f.cfg.blockHeal = &healConfig{}
			}
			f.open(t)
			f.covered(t, "opened the other way")
			require.Equal(t, !on, f.index.g.heal != nil)
			more := near(f.vectors[1], 12, 5)
			require.NoError(t, f.index.AddBatch(ctx, sequentialIDs(len(more), total), more))
			f.covered(t, "with more, the other way")
			if !on {
				f.healChecked(t, "healing, over an index that did not")
				f.healed(t, "healed, over an index that did not")
			}
			// And back.
			f.close(t)
			f.cfg.blockHeal = test.heal
			f.open(t)
			f.covered(t, "opened as it was first")
			if on {
				f.healChecked(t, "healing again")
				f.healed(t, "healed again")
			}
		})
	}
}

// What the mode refuses, it refuses when the index opens.
func TestPersistentHealRefuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(f *persistentFixture)
	}{
		{name: "no codes in memory", change: func(f *persistentFixture) { f.uc.RQ.CacheMode = ent.CacheModeNone }},
		{name: "a value per list of edges", change: func(f *persistentFixture) { f.cfg.listEdges = true }},
		{name: "the refresh of the edges", change: func(f *persistentFixture) { f.cfg.refreshEdges = true }},
		{name: "a block of one posting", change: func(f *persistentFixture) { f.cfg.blockHeal = &healConfig{blockPostings: 1} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, 10, healConfig{}, nil)
			f.close(t)
			test.change(f)
			noop := cyclemanager.NewCallbackGroupNoop()
			store, err := lsmkv.New(filepath.Join(f.root, "lsm"), f.root, testLogger(), nil, nil, noop, noop, noop)
			require.NoError(t, err)
			defer func() { require.NoError(t, store.Shutdown(persistentCtx())) }()
			_, err = Open(f.cfg, f.uc, store)
			require.Error(t, err)
		})
	}
}

// A vector arrives without a search: it is in its posting with a provisional
// list of edges read from that posting alone, of vectors the index holds
// outside it, and each of those holds a notice of it. No list of another
// vector is written. It is findable at once, and a search that loads the
// posting of a noticed vector follows the notice as one more of its edges.
func TestPersistentArrivesWithoutASearch(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const arrivals = 120
	const total = persistentBase + arrivals
	f := newHealFixture(t, total, healConfig{brakeEvery: -1}, nil)
	f.add(t, 0, persistentBase)
	base := f.healView(t)
	f.add(t, persistentBase, total)
	f.covered(t, "with the arrivals")
	f.healChecked(t, "with the arrivals")
	view := f.healView(t)

	g, h := f.index.g, f.index.g.heal
	assert.Zero(t, g.stats.SearchLoads, "an arrival loads no posting to search")
	assert.Zero(t, g.stats.InverseChecks+g.stats.InverseEdges, "an arrival looks at no list of a neighbor")
	stats, on := f.index.healStats()
	require.True(t, on)
	assert.EqualValues(t, arrivals, stats.Arrivals)
	assert.Equal(t, arrivals, stats.RecentVectors)
	assert.Positive(t, stats.OpenPostings)
	assert.Zero(t, stats.Blocks, "nobody crossed a block")
	assert.EqualValues(t, stats.ProvisionalEdges, stats.NoticesHeld, "a notice an edge of a provisional list")
	assert.Positive(t, stats.ProvisionalEdges)
	t.Logf("%d arrivals: %d companions and %d endpoints scored, %d provisional edges, %d splits", arrivals,
		stats.Companions, stats.Endpoints, stats.ProvisionalEdges, g.meta.Splits)

	// The lists of the vectors of the base are those the base gave them.
	for docID := range uint64(persistentBase) {
		require.Equal(t, base.edges[docID], view.edges[docID], "the edges of doc %d, of the base", docID)
		require.Zero(t, view.state[docID], "doc %d, of the base, is old", docID)
	}
	withEdges := 0
	for docID := uint64(persistentBase); docID < total; docID++ {
		require.EqualValues(t, healRecentBit, view.state[docID], "doc %d is recent", docID)
		edges := view.edges[docID]
		require.LessOrEqual(t, len(edges), g.meta.Neighbors, "doc %d", docID)
		require.Len(t, view.dists[docID], len(edges), "doc %d: a distance an edge", docID)
		require.True(t, slices.IsSorted(view.dists[docID]), "doc %d: nearest first by its estimates, %v", docID, view.dists[docID])
		for _, u := range edges {
			require.True(t, f.index.ContainsDoc(uint64(u)), "doc %d has a provisional edge to doc %d, which is not held", docID, u)
			require.NotEqual(t, view.posting[docID], view.posting[uint64(u)], "doc %d has a provisional edge to doc %d, of its own posting", docID, u)
			require.Contains(t, h.notices[u], uint32(docID), "doc %d holds a notice of doc %d", u, docID)
		}
		if len(edges) > 0 {
			withEdges++
		}
	}
	assert.Greater(t, withEdges, arrivals/2, "the arrivals with a provisional edge")

	// A search that loads the posting of a noticed vector is given the
	// notices of every member after its own edges.
	followed := 0
	for p, noticed := range h.noticedIn {
		round := &diskRound{inFlight: 1}
		require.NoError(t, g.fetch(round, []scored{{id: uint64(p)}}))
		dp := &round.postings[0]
		count := 0
		for i, docID := range dp.docIDs {
			want := append(slices.Clone(dp.edgesOfMember(i)), h.notices[uint32(docID)]...)
			require.True(t, slices.Equal(want, dp.post.edgesOf(i)), "the edges a search follows of doc %d, in posting %d", docID, p)
			count += len(h.notices[uint32(docID)])
		}
		require.Equal(t, noticed, count, "the notices of posting %d", p)
		followed += count
	}
	assert.EqualValues(t, stats.NoticesHeld, followed)

	// Findable at once: its own vector finds it.
	found := 0
	for docID := uint64(persistentBase); docID < total; docID++ {
		ids, _, err := f.index.SearchByVector(ctx, f.vectors[docID], 1, nil, nil)
		require.NoError(t, err, "doc %d", docID)
		if len(ids) == 1 && ids[0] == docID {
			found++
		}
	}
	assert.GreaterOrEqual(t, found, arrivals*98/100, "the arrivals their own vector finds, of %d", arrivals)
	stats, _ = f.index.healStats()
	assert.Positive(t, stats.NoticedLoads, "the searches loaded postings with notices")
	assert.Positive(t, stats.NoticeEdges)

	// And it comes back as it was: the recent vectors with their lists and
	// their notices, which are built again from those lists.
	f.restart(t)
	f.covered(t, "restarted")
	f.healChecked(t, "restarted")
	again := f.healView(t)
	require.Equal(t, view.edges, again.edges)
	require.Equal(t, view.state, again.state)
	stats, _ = f.index.healStats()
	assert.Equal(t, arrivals, stats.RecentVectors)
	assert.EqualValues(t, followed, stats.NoticesHeld)
	f.healed(t, "healed after the restart")
}

// The plans of a batch are made before any of it is applied, each with its
// provisional list read from the posting it chose. One whose posting an
// insert of its batch split goes to one of the halves, and takes its list
// again from that half, with the index held: its edges lead out of the
// posting it is in, and the index is whole.
func TestPersistentArrivalsOfABatchThatSplitsTheirPosting(t *testing.T) {
	t.Parallel()
	// Enough for the two postings of the base to pass their size.
	const total = persistentBase + 260
	f := newHealFixture(t, total, healConfig{}, nil)
	f.add(t, 0, persistentBase)
	splits := f.index.g.meta.Splits
	f.applyPlanned(t, persistentBase, total)
	require.Greater(t, f.index.g.meta.Splits, splits, "a posting split under the batch")
	stats, _ := f.index.healStats()
	require.EqualValues(t, total-persistentBase, stats.Arrivals)
	require.Positive(t, stats.ArrivalsReplanned, "arrivals whose posting was split under their plan")
	f.covered(t, "with the batch")
	f.healChecked(t, "with the batch")
	view := f.healView(t)
	for docID := uint64(persistentBase); docID < total; docID++ {
		for _, u := range view.edges[docID] {
			require.NotEqual(t, view.posting[docID], view.posting[uint64(u)], "doc %d has a provisional edge to doc %d, of its own posting",
				docID, u)
		}
	}
	t.Logf("%d arrivals in one batch, %d splits, %d lists taken again", stats.Arrivals, f.index.g.meta.Splits-splits,
		stats.ArrivalsReplanned)
	f.healed(t, "healed")
}
