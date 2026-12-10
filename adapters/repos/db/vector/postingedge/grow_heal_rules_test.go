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
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The stop by entries changed is taken by pair, so that a threshold means
// the same at every block size: quoted for a block of 7 neighbors, a seed
// with n recent vectors that crossed p pairs is settled under threshold / 7
// entries a recent vector and pair.
func TestHealSettled(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                   string
		entered, recent, pairs int
		threshold              float64
		settled                bool
	}{
		{name: "a block of 8, under half an entry a recent vector", entered: 4, recent: 10, pairs: 7, threshold: 0.5, settled: true},
		{name: "a block of 8, half an entry a recent vector", entered: 5, recent: 10, pairs: 7, threshold: 0.5},
		{name: "a block of 16 needs as much by pair: under", entered: 10, recent: 10, pairs: 15, threshold: 0.5, settled: true},
		{name: "a block of 16 needs as much by pair: over", entered: 11, recent: 10, pairs: 15, threshold: 0.5},
		{name: "a block of 2, one pair: under", entered: 0, recent: 10, pairs: 1, threshold: 0.5, settled: true},
		{name: "a block of 2, one pair: over", entered: 1, recent: 10, pairs: 1, threshold: 0.5},
		{name: "a higher threshold settles sooner", entered: 9, recent: 10, pairs: 7, threshold: 1.0, settled: true},
		{name: "a lower one later", entered: 3, recent: 10, pairs: 7, threshold: 0.25},
		{name: "no pair crossed: nobody is left to cross with", entered: 100, recent: 10, pairs: 0, threshold: 0.5, settled: true},
		{name: "no recent vector", entered: 0, recent: 0, pairs: 7, threshold: 0.5, settled: true},
		{name: "a negative threshold never settles by entries", entered: 0, recent: 10, pairs: 7, threshold: -1},
		{name: "and still settles with nobody left", entered: 0, recent: 10, pairs: 0, threshold: -1, settled: true},
		// The threshold 0 of the form that worked (simHeal.settles): only a
		// block whose pairs of the seed put no entry at all settles it.
		{name: "0: no entry at all", entered: 0, recent: 10, pairs: 15, threshold: 0, settled: true},
		{name: "0: one entry, of sixteen pairs and ten recent vectors", entered: 1, recent: 10, pairs: 15, threshold: 0},
		{name: "0: no entry, one pair", entered: 0, recent: 1, pairs: 1, threshold: 0, settled: true},
		{name: "0: no pair of the seed, the seed with itself alone", entered: 0, recent: 10, pairs: 0, threshold: 0},
		{name: "0: no recent vector left, and an entry", entered: 3, recent: 0, pairs: 15, threshold: 0},
		{name: "0: no recent vector left, no entry", entered: 0, recent: 0, pairs: 15, threshold: 0, settled: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.settled, healSettled(test.entered, test.recent, test.pairs, test.threshold))
		})
	}
}

// A recent vector keeps the nearest of everything offered to it, nearest
// first, each once.
func TestHealListOffer(t *testing.T) {
	t.Parallel()
	type offer struct {
		id   uint32
		dist float32
		in   bool
	}
	nan := float32(math.NaN())
	tests := []struct {
		name   string
		limit  int
		offers []offer
		ids    []uint32
		dists  []float32
	}{
		{
			name: "fills in the order of the distances", limit: 4,
			offers: []offer{{7, 0.3, true}, {5, 0.1, true}, {9, 0.2, true}},
			ids:    []uint32{5, 9, 7}, dists: []float32{0.1, 0.2, 0.3},
		},
		{
			name: "full, a nearer one takes the place of the worst", limit: 3,
			offers: []offer{{1, 0.5, true}, {2, 0.4, true}, {3, 0.3, true}, {4, 0.35, true}},
			ids:    []uint32{3, 4, 2}, dists: []float32{0.3, 0.35, 0.4},
		},
		{
			name: "full, one no nearer than the worst stays out", limit: 2,
			offers: []offer{{1, 0.5, true}, {2, 0.4, true}, {3, 0.5, false}, {4, 0.6, false}},
			ids:    []uint32{2, 1}, dists: []float32{0.4, 0.5},
		},
		{
			name: "the same vector is offered twice", limit: 3,
			offers: []offer{{1, 0.5, true}, {1, 0.5, false}, {1, 0.1, false}},
			ids:    []uint32{1}, dists: []float32{0.5},
		},
		{
			name: "a distance that is not a number", limit: 3,
			offers: []offer{{1, nan, false}, {2, 0.2, true}},
			ids:    []uint32{2}, dists: []float32{0.2},
		},
		{
			name: "no room at all", limit: 0,
			offers: []offer{{1, 0.1, false}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var list healList
			for i, o := range test.offers {
				assert.Equal(t, o.in, list.offer(o.id, o.dist, test.limit), "offer %d, of doc %d", i, o.id)
			}
			assert.True(t, slices.Equal(test.ids, list.ids), "kept %v, expected %v", list.ids, test.ids)
			assert.True(t, slices.Equal(test.dists, list.dists), "at %v, expected %v", list.dists, test.dists)
			copied := list.clone(test.limit)
			assert.True(t, slices.Equal(list.ids, copied.ids) && slices.Equal(list.dists, copied.dists), "its copy")
			if len(list.ids) > 0 {
				copied.ids[0]++
				assert.NotEqual(t, copied.ids[0], list.ids[0], "a copy shares nothing with the list")
			}
		})
	}
}

// An old vector takes an offer as an inverse edge: in if it beats its worst
// edge, which goes; a list with holes takes it anyway, and has one hole less;
// an empty list without holes takes nobody.
func TestHealOldOffer(t *testing.T) {
	t.Parallel()
	type offer struct {
		id   uint32
		dist float32
		in   bool
	}
	tests := []struct {
		name          string
		list          []uint32
		dists         []float32
		holes, limit  int
		offers        []offer
		after         []uint32
		afterDists    []float32
		holesLeft     int
		filled        int
		changed       bool
		leavesNothing bool
	}{
		{
			name: "beats the worst, which goes", list: []uint32{1, 2, 3}, dists: []float32{0.1, 0.2, 0.3}, limit: 16,
			offers: []offer{{9, 0.15, true}},
			after:  []uint32{1, 9, 2}, afterDists: []float32{0.1, 0.15, 0.2}, changed: true,
		},
		{
			name: "no nearer than the worst", list: []uint32{1, 2, 3}, dists: []float32{0.1, 0.2, 0.3}, limit: 16,
			offers: []offer{{9, 0.3, false}, {8, 0.9, false}},
			after:  []uint32{1, 2, 3}, afterDists: []float32{0.1, 0.2, 0.3},
		},
		{
			name: "already an edge", list: []uint32{1, 2, 3}, dists: []float32{0.1, 0.2, 0.3}, limit: 16,
			offers: []offer{{2, 0.01, false}},
			after:  []uint32{1, 2, 3}, afterDists: []float32{0.1, 0.2, 0.3},
		},
		{
			name: "an empty list takes nobody", limit: 16,
			offers: []offer{{9, 0.1, false}}, leavesNothing: true,
		},
		{
			name: "a hole takes a worse one, at its place", list: []uint32{1, 2}, dists: []float32{0.1, 0.2}, holes: 2, limit: 16,
			offers: []offer{{9, 0.9, true}, {8, 0.15, true}, {7, 0.95, false}, {6, 0.5, true}},
			after:  []uint32{1, 8, 2, 6}, afterDists: []float32{0.1, 0.15, 0.2, 0.5}, filled: 2, changed: true,
		},
		{
			name: "an empty list with holes is filled", holes: 1, limit: 16,
			offers: []offer{{9, 0.4, true}, {8, 0.5, false}, {7, 0.3, true}},
			after:  []uint32{7}, afterDists: []float32{0.3}, filled: 1, changed: true,
		},
		{
			name: "a hole does not take a list past what it holds", list: []uint32{1, 2}, dists: []float32{0.1, 0.2}, holes: 3, limit: 2,
			offers: []offer{{9, 0.9, false}, {8, 0.15, true}},
			after:  []uint32{1, 8}, afterDists: []float32{0.1, 0.15}, holesLeft: 3, changed: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			old := healOld{list: slices.Clone(test.list), dists: slices.Clone(test.dists), holes: test.holes}
			for i, o := range test.offers {
				assert.Equal(t, o.in, old.offer(o.id, o.dist, test.limit), "offer %d, of doc %d", i, o.id)
			}
			if test.leavesNothing {
				assert.Empty(t, old.list)
				assert.False(t, old.changed)
				return
			}
			assert.True(t, slices.Equal(test.after, old.list), "the list is %v, expected %v", old.list, test.after)
			assert.True(t, slices.Equal(test.afterDists, old.dists), "at %v, expected %v", old.dists, test.afterDists)
			assert.Equal(t, test.holesLeft, old.holes, "holes left")
			assert.Equal(t, test.filled, old.filled, "holes filled")
			assert.Equal(t, test.changed, old.changed)
		})
	}
}

// The deposit of a recent vector keeps the nearest by code of what is offered
// to it, as many as it keeps, each once, never itself (simHeal.poolOffer).
func TestHealDepositOffer(t *testing.T) {
	t.Parallel()
	nan := float32(math.NaN())
	type offer struct {
		id   uint32
		dist float32
		in   bool
	}
	tests := []struct {
		name   string
		limit  int
		offers []offer
		ids    []uint32
		dists  []float32
	}{
		{
			// TestSimHealPool's: the deposit of 0 keeps 3.
			name: "the three nearest of six, in the places they took", limit: 3,
			offers: []offer{
				{1, 0.5, true},
				{2, 0.3, true},
				{2, 0.1, false},
				{0, 0, false},
				{3, nan, false},
				{3, 0.4, true},
				{4, 0.6, false},
				{5, 0.2, true},
			},
			// 5 took the place of the farthest, 1, where 1 was.
			ids: []uint32{5, 2, 3}, dists: []float32{0.2, 0.3, 0.4},
		},
		{
			name: "no nearer than the farthest of a full deposit stays out", limit: 2,
			offers: []offer{{1, 0.5, true}, {2, 0.4, true}, {3, 0.5, false}},
			ids:    []uint32{1, 2}, dists: []float32{0.5, 0.4},
		},
		{name: "no room", limit: 0, offers: []offer{{1, 0.1, false}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var dep healDeposit
			for i, o := range test.offers {
				assert.Equal(t, o.in, dep.offer(0, o.id, o.dist, test.limit), "offer %d, of doc %d", i, o.id)
			}
			assert.Equal(t, test.ids, dep.ids)
			assert.Equal(t, test.dists, dep.dists)
			copied := dep.clone(test.limit)
			assert.True(t, slices.Equal(dep.ids, copied.ids), "its copy")
			if len(dep.ids) > 0 {
				copied.ids[0]++
				assert.NotEqual(t, copied.ids[0], dep.ids[0], "a copy shares nothing with the deposit")
				assert.True(t, dep.drop(dep.ids[0]))
				assert.Len(t, dep.ids, len(test.ids)-1)
				assert.Len(t, dep.dists, len(test.ids)-1)
				assert.False(t, dep.drop(1000), "a vector that is not in it")
			}
		})
	}
}

// An old list takes an offer of the crossing by code by its distance by code
// against the exact distances of its list, and keeps it at its exact
// distance, at the place that one gives it (simHeal.offerAt, simHeal.accepts,
// and TestSimHealPool's list of 6). An offer that would take the place of the
// worst goes in only if its exact distance beats the worst too: the list
// never trades an edge for a farther one (B2 of the code check of the
// diagnosis; the simulation, frozen, keeps the rule it was measured with). A
// hole takes it whatever its distances. Whether the exact vector is worth
// reading is still told by the distance by code (accepts).
func TestHealOldOfferAt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		list          []uint32
		dists         []float32
		holes         int
		id            uint32
		decide, store float32
		accepts, in   bool
		after         []uint32
		afterDists    []float32
		holesLeft     int
	}{
		{
			name: "by code under the worst, farther than the worst exactly: the worst stays", list: []uint32{1, 2},
			dists: []float32{0.5, 0.7}, id: 3, decide: 0.6, store: 0.9, accepts: true,
			after: []uint32{1, 2}, afterDists: []float32{0.5, 0.7},
		},
		{
			name: "a full list whose worst is at 0.30, offered at 0.29 by code and 0.33 exactly", list: []uint32{1, 2},
			dists: []float32{0.1, 0.30}, id: 3, decide: 0.29, store: 0.33, accepts: true,
			after: []uint32{1, 2}, afterDists: []float32{0.1, 0.30},
		},
		{
			name: "by code under the worst, exactly at the worst: the worst stays", list: []uint32{1, 2},
			dists: []float32{0.1, 0.30}, id: 3, decide: 0.29, store: 0.30, accepts: true,
			after: []uint32{1, 2}, afterDists: []float32{0.1, 0.30},
		},
		{
			name: "by code under the worst, nearer than the worst exactly, kept at its exact distance in order",
			list: []uint32{1, 2}, dists: []float32{0.5, 0.7}, id: 3, decide: 0.6, store: 0.65, accepts: true, in: true,
			after: []uint32{1, 3}, afterDists: []float32{0.5, 0.65},
		},
		{
			name: "by code under the worst, nearer exactly than the best", list: []uint32{1, 2}, dists: []float32{0.5, 0.7},
			id: 3, decide: 0.6, store: 0.1, accepts: true, in: true,
			after: []uint32{3, 1}, afterDists: []float32{0.1, 0.5},
		},
		{
			name: "a hole takes it farther exactly than the worst", list: []uint32{1}, dists: []float32{0.5}, holes: 1,
			id: 3, decide: 0.1, store: 0.9, accepts: true, in: true,
			after: []uint32{1, 3}, afterDists: []float32{0.5, 0.9},
		},
		{
			name: "by code no nearer than the worst, however near exactly", list: []uint32{1, 2}, dists: []float32{0.5, 0.7},
			id: 3, decide: 0.7, store: 0.1,
			after: []uint32{1, 2}, afterDists: []float32{0.5, 0.7},
		},
		{
			name: "already in the list", list: []uint32{1, 2}, dists: []float32{0.5, 0.7},
			id: 2, decide: 0.1, store: 0.1,
			after: []uint32{1, 2}, afterDists: []float32{0.5, 0.7},
		},
		{
			name: "a hole takes it whatever its distance by code", list: []uint32{1}, dists: []float32{0.5}, holes: 1,
			id: 3, decide: 0.95, store: 0.6, accepts: true, in: true,
			after: []uint32{1, 3}, afterDists: []float32{0.5, 0.6},
		},
		{name: "an empty list without holes takes nobody", id: 3, decide: 0.1, store: 0.1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			old := healOld{list: slices.Clone(test.list), dists: slices.Clone(test.dists), holes: test.holes}
			assert.Equal(t, test.accepts, old.accepts(test.id, test.decide, 16))
			assert.Equal(t, test.in, old.offerAt(test.id, test.decide, test.store, 16))
			assert.Equal(t, test.in, old.changed)
			if len(test.after) > 0 {
				assert.Equal(t, test.after, old.list)
				assert.Equal(t, test.afterDists, old.dists)
			} else {
				assert.Empty(t, old.list)
			}
			assert.Equal(t, test.holesLeft, old.holes)
		})
	}
}

// Offers by code one after another to one old list: one refused for its
// exact distance leaves the worst where it was, so the next offer is decided
// against that worst, not against the farther one it would have left (the
// list does not get easier to enter). Every list ends with edges no farther
// than those it started with, nearest first.
func TestHealOldOffersByCodeNeverWorsenTheList(t *testing.T) {
	t.Parallel()
	type offer struct {
		id            uint32
		decide, store float32
		in            bool
	}
	tests := []struct {
		name       string
		dists      []float32
		holes      int
		offers     []offer
		after      []uint32
		afterDists []float32
	}{
		{
			name: "refused, then decided against the worst it kept", dists: []float32{0.1, 0.30},
			offers: []offer{{id: 3, decide: 0.29, store: 0.33}, {id: 4, decide: 0.31, store: 0.2}},
			after:  []uint32{1, 2}, afterDists: []float32{0.1, 0.30},
		},
		{
			name: "refused, then one nearer both ways", dists: []float32{0.1, 0.30},
			offers: []offer{{id: 3, decide: 0.29, store: 0.33}, {id: 4, decide: 0.2, store: 0.25, in: true}},
			after:  []uint32{1, 4}, afterDists: []float32{0.1, 0.25},
		},
		{
			name: "a hole first, whatever its distance, then the worst by both", dists: []float32{0.1, 0.30}, holes: 1,
			offers: []offer{
				{id: 3, decide: 0.2, store: 0.5, in: true},
				{id: 4, decide: 0.4, store: 0.6},
				{id: 5, decide: 0.4, store: 0.45, in: true},
			},
			after: []uint32{1, 2, 5}, afterDists: []float32{0.1, 0.30, 0.45},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			old := healOld{list: []uint32{1, 2}, dists: slices.Clone(test.dists), holes: test.holes}
			start := slices.Clone(old.dists)
			for i, o := range test.offers {
				assert.Equal(t, o.in, old.offerAt(o.id, o.decide, o.store, 3), "offer %d, of doc %d", i, o.id)
			}
			assert.Equal(t, test.after, old.list)
			assert.Equal(t, test.afterDists, old.dists)
			require.True(t, slices.IsSorted(old.dists), "nearest first: %v", old.dists)
			for i := range min(len(start), len(old.dists)) {
				assert.LessOrEqual(t, old.dists[i], start[i], "the edge at place %d is no farther than it was", i)
			}
		})
	}
}

// The same through a block that crosses by code (healBlock.offerByCode): a
// recent vector of the seed ranks an old vector of another posting, whose
// full list's worst edge is at 0.30, at 0.29 by code. The exact distance is
// read, and only an entry nearer than the worst exactly takes its place; one
// that is not is no entry, for the counts and for the stop rule (entered), and
// the deposit of the recent vector takes the old one either way.
func TestHealBlockOfferByCodeKeepsTheNearerEdge(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		exact float32 // the coordinate whose square is the exact distance
		in    bool
		list  []uint32
		dists []float32
	}{
		{name: "farther exactly than the worst", exact: 0.6, list: []uint32{300, 301}, dists: []float32{0.1, 0.30}},
		{name: "nearer exactly than the worst", exact: 0.5, in: true, list: []uint32{300, 100}, dists: []float32{0.1, 0.25}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			work := &healOld{list: []uint32{300, 301}, dists: []float32{0.1, 0.30}}
			b := &healBlock{
				h:        &growHeal{cfg: healConfig{deposit: DefaultHealDeposit}},
				provider: distancer.NewL2SquaredProvider(),
				dims:     2, limit: 2,
				posts: []uint32{7, 9},
				// Place 0, doc 100, is a recent vector of the seed that ranks;
				// place 1, doc 200, an old vector of the other posting.
				doc: []uint32{100, 200}, post: []uint16{0, 1},
				flag:      []uint8{healIsRecent | healRanks, 0},
				dep:       []*healDeposit{{}, nil},
				depOwn:    make([]bool, 2),
				work:      []*healOld{nil, work},
				took:      make([]uint16, 2),
				entered:   make([]int32, 4),
				vecAt:     []int32{0, 2},
				vectors:   []float32{0, 0, test.exact, 0},
				rankers:   []int32{0},
				kept:      []int32{1},
				keptStart: []int32{0, 1},
				keptDist:  []float32{0.29},
			}
			require.NoError(t, b.offerByCode())
			require.EqualValues(t, 1, b.stats.OfferExact, "the exact distance was read")
			assert.Equal(t, []uint32{200}, b.dep[0].ids, "the deposit of the recent vector took the old one")
			assert.Equal(t, test.list, work.list)
			assert.InDeltaSlice(t, test.dists, work.dists, 1e-6)
			assert.Equal(t, test.in, work.changed)
			entered := 0
			if test.in {
				entered = 1
			}
			assert.EqualValues(t, entered, b.stats.EnteredOld, "entries into the old list")
			assert.EqualValues(t, entered, b.took[1])
			assert.EqualValues(t, entered, b.entered[1*2+0], "entries of the seed into the other posting, for the stop rule")
			assert.EqualValues(t, 1, b.entered[0*2+1], "the entry into the deposit")
		})
	}
}

// The byte of a doc: who waits to be healed by what a search loads, and who
// is badly connected.
func TestHealByte(t *testing.T) {
	t.Parallel()
	holes := func(n int) uint8 { return uint8(n) << healHolesShift }
	waits := []struct {
		name  string
		b     uint8
		waits bool
		holes int
	}{
		{name: "nothing kept"},
		{name: "a recent vector", b: healRecentBit},
		{name: "an old list with holes", b: holes(3), waits: true, holes: 3},
		{name: "one a crossing tried in vain", b: holes(3) | healTriedBit, holes: 3},
		{name: "tried, without holes", b: healTriedBit},
		{name: "the most holes a byte tells", b: holes(healMaxHoles), waits: true, holes: healMaxHoles},
	}
	for _, test := range waits {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.waits, healWaits(test.b))
			assert.Equal(t, test.holes, healHoles(test.b))
		})
	}
	badly := []struct {
		name         string
		edges, holes int
		badly        bool
	}{
		{name: "no edge", badly: true},
		{name: "no edge, with holes", holes: 4, badly: true},
		{name: "a full list", edges: 16},
		{name: "under a quarter of its capacity", edges: 13, holes: 3},
		{name: "a quarter of its capacity", edges: 12, holes: 4, badly: true},
		{name: "most of it", edges: 2, holes: 9, badly: true},
	}
	for _, test := range badly {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.badly, healBadly(test.edges, test.holes))
		})
	}
}

// The config of the healing: the zero value is the form that worked with its
// defaults, the first form is one field away with its own, and the size of a
// block has its bounds.
func TestHealConfig(t *testing.T) {
	t.Parallel()
	var defaults healConfig
	require.NoError(t, defaults.validate())
	assert.Equal(t, healFormVotes, defaults.form)
	assert.True(t, defaults.votes(), "the postings of a block by votes")
	assert.Equal(t, DefaultHealVotesBlock, defaults.blockPostings, "the default of the class")
	assert.Equal(t, 12, defaults.blockPostings)
	assert.Zero(t, defaults.threshold, "the threshold 0")
	assert.Equal(t, 16, defaults.completeNearest, "complete=16/1")
	assert.Equal(t, 1, defaults.completeMissing)
	assert.Equal(t, 16, defaults.deposit, "deposits of 16")
	assert.True(t, defaults.byCode() && defaults.completes() && defaults.keeps(), "by code, completing, the estimator kept")
	assert.Equal(t, 32, defaults.brakeEvery, "the brake at 1/32")
	assert.Equal(t, 8, defaults.workers)
	assert.Equal(t, DefaultHealCompanions, defaults.companions)
	assert.Equal(t, 32, defaults.keep, "the estimator keeps 32")
	assert.Equal(t, DefaultHealMaxPairs, defaults.maxPairs)
	assert.Equal(t, DefaultHealDemandKeep, defaults.demandKeep)
	assert.Equal(t, DefaultHealDemandHealed, defaults.demandHealed)
	assert.Equal(t, DefaultHealRecords, defaults.records)
	assert.Equal(t, "estimator", defaults.kernel.name())
	assert.Equal(t, healSeedMostRecent{}.name(), defaults.seed.name())
	assert.False(t, defaults.demandQueries || defaults.demandSearches || defaults.noCentroidBlocks || defaults.loose,
		"the variant by demand is off unless it is asked for")

	first := healConfig{form: healFormCentroids}
	require.NoError(t, first.validate())
	assert.False(t, first.votes())
	assert.Equal(t, DefaultHealBlock, first.blockPostings)
	assert.InDelta(t, DefaultHealThreshold, first.threshold, 0)
	assert.False(t, first.byCode() || first.completes() || first.keeps(), "exact, no completion, no estimator kept")
	assert.Negative(t, first.brakeEvery, "no brake")
	assert.Equal(t, 1, first.workers)

	prefilter := healConfig{kernel: healPrefilter{}}
	require.NoError(t, prefilter.validate())
	assert.Equal(t, 64, prefilter.keep, "the prefilter keeps 64")

	// The completion is today's unless the batch form is asked for, which
	// finds the badly covered as today's does.
	assert.Equal(t, healCompleteMissing, defaults.completeForm, "the completion of today, 16/1")
	assert.Zero(t, defaults.completeReach)
	assert.Zero(t, defaults.completeKeep)
	assert.False(t, defaults.completesByBatch())
	byBatch := healConfig{completeForm: healCompleteBatch}
	require.NoError(t, byBatch.validate())
	assert.True(t, byBatch.completesByBatch())
	assert.Equal(t, 256, byBatch.completeReach, "the rule of the batch at 1M: 256 postings")
	assert.Equal(t, 64, byBatch.completeKeep, "and 64 by code")
	assert.Equal(t, 16, byBatch.completeNearest, "the badly covered found as today")
	assert.Equal(t, 1, byBatch.completeMissing)
	assert.Equal(t, 32, byBatch.keep, "the blocks of the seeds keep what the kernel keeps")

	// With the blocks of the seeds off and no search of the worker's own,
	// nothing heals by itself: no brake by default, and one asked for is
	// refused.
	demand := healConfig{noCentroidBlocks: true, demandQueries: true, deposit: -1, completeNearest: -1}
	require.NoError(t, demand.validate())
	assert.Negative(t, demand.brakeEvery)

	tests := []struct {
		name string
		cfg  healConfig
		ok   bool
	}{
		{name: "the smallest block", cfg: healConfig{blockPostings: minHealBlock}, ok: true},
		{name: "the largest block", cfg: healConfig{blockPostings: maxHealBlock}, ok: true},
		{name: "a block of one posting", cfg: healConfig{blockPostings: 1}},
		{name: "a block past the largest", cfg: healConfig{blockPostings: maxHealBlock + 1}},
		{name: "no candidate kept", cfg: healConfig{keep: -1}},
		{name: "no worker", cfg: healConfig{workers: -1}},
		{name: "a negative threshold", cfg: healConfig{threshold: -1}, ok: true},
		{name: "a form there is not", cfg: healConfig{form: healFormCentroids + 1}},
		{name: "a deposit past the largest", cfg: healConfig{deposit: maxHealDeposit + 1}},
		{name: "more postings missing than looked at", cfg: healConfig{completeNearest: 4, completeMissing: 5}},
		{name: "the completion without deposits", cfg: healConfig{deposit: -1}},
		{name: "exact, with no completion", cfg: healConfig{deposit: -1, completeNearest: -1}, ok: true},
		{name: "the demand with deposits", cfg: healConfig{demandSearches: true}},
		{name: "the demand, exact", cfg: healConfig{demandSearches: true, deposit: -1, completeNearest: -1}, ok: true},
		{
			name: "a brake with nothing that heals by itself",
			cfg:  healConfig{noCentroidBlocks: true, demandQueries: true, deposit: -1, completeNearest: -1, brakeEvery: 32},
		},
		{name: "the first form with the brake", cfg: healConfig{form: healFormCentroids, brakeEvery: 32}, ok: true},
		{name: "the batch form", cfg: healConfig{completeForm: healCompleteBatch}, ok: true},
		{
			name: "the batch form, at its smallest", cfg: healConfig{completeForm: healCompleteBatch, completeReach: 1, completeKeep: 1},
			ok: true,
		},
		{
			name: "the batch form, at its largest",
			cfg:  healConfig{completeForm: healCompleteBatch, completeReach: maxHealCompleteReach, completeKeep: maxHealCompleteKeep},
			ok:   true,
		},
		{name: "a reach past the largest", cfg: healConfig{completeForm: healCompleteBatch, completeReach: maxHealCompleteReach + 1}},
		{name: "kept past the largest", cfg: healConfig{completeForm: healCompleteBatch, completeKeep: maxHealCompleteKeep + 1}},
		{name: "a negative reach", cfg: healConfig{completeForm: healCompleteBatch, completeReach: -1}},
		{name: "none kept", cfg: healConfig{completeForm: healCompleteBatch, completeKeep: -1}},
		{name: "a reach in today's form", cfg: healConfig{completeReach: 256}},
		{name: "kept in today's form", cfg: healConfig{completeKeep: 64}},
		{name: "the batch form, the completion off", cfg: healConfig{completeForm: healCompleteBatch, completeNearest: -1}},
		{name: "the batch form in the first form", cfg: healConfig{form: healFormCentroids, completeForm: healCompleteBatch}},
		{name: "a form of the completion there is not", cfg: healConfig{completeForm: healCompleteBatch + 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.cfg.validate()
			if test.ok {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}
}

// The forms of the completion by their names, as the harness of the
// experiments asks for them (PE_HEAL_COMPLETE): each with its defaults, and a
// name there is not refused with the config as it was.
func TestHealCompleteForms(t *testing.T) {
	t.Parallel()
	var batch healConfig
	require.NoError(t, batch.setCompleteForm("batch256"))
	require.NoError(t, batch.validate())
	assert.True(t, batch.completesByBatch())
	assert.Equal(t, DefaultHealCompleteReach, batch.completeReach)
	assert.Equal(t, DefaultHealCompleteKeep, batch.completeKeep)

	today := healConfig{completeForm: healCompleteBatch, completeReach: 8, completeKeep: 4}
	require.NoError(t, today.setCompleteForm("16/1"))
	require.NoError(t, today.validate())
	assert.False(t, today.completesByBatch())
	assert.Zero(t, today.completeReach)
	assert.Zero(t, today.completeKeep)

	unknown := healConfig{completeForm: healCompleteBatch, completeReach: 8}
	require.Error(t, unknown.setCompleteForm("batch16"))
	assert.Equal(t, healConfig{completeForm: healCompleteBatch, completeReach: 8}, unknown, "left as it was")
}

// The two policies of which open posting is the seed of a block first.
func TestHealSeedPolicies(t *testing.T) {
	t.Parallel()
	few := &healPosting{recent: 2, oldest: 10}
	many := &healPosting{recent: 9, oldest: 50}
	tests := []struct {
		name   string
		policy healSeedPolicy
		p, q   uint32
		a, b   *healPosting
		before bool
	}{
		{name: "the most recent vectors first", policy: healSeedMostRecent{}, p: 7, a: many, q: 3, b: few, before: true},
		{name: "the fewest after", policy: healSeedMostRecent{}, p: 3, a: few, q: 7, b: many},
		{name: "among equals, the lowest number", policy: healSeedMostRecent{}, p: 3, a: few, q: 7, b: few, before: true},
		{name: "the oldest recent vector first", policy: healSeedOldest{}, p: 7, a: few, q: 3, b: many, before: true},
		{name: "the newest after", policy: healSeedOldest{}, p: 3, a: many, q: 7, b: few},
		{name: "among equals of age, the lowest number", policy: healSeedOldest{}, p: 3, a: many, q: 7, b: many, before: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.before, test.policy.before(test.p, test.a, test.q, test.b))
		})
	}
}

// The prefilter ranks by the bits that differ between two codes, the header
// word of a code aside.
func TestHealPrefilter(t *testing.T) {
	t.Parallel()
	mine := []uint64{0xdead, 0b1111, 0}
	ranker := healPrefilter{}.ranker(nil, nil, mine)
	tests := []struct {
		name string
		code []uint64
		bits float32
	}{
		{name: "the same bits, another header", code: []uint64{0xbeef, 0b1111, 0}},
		{name: "one bit", code: []uint64{0xdead, 0b0111, 0}, bits: 1},
		{name: "bits of both words", code: []uint64{0xdead, 0b0101, 0b11}, bits: 4},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dist, err := ranker.Distance(test.code)
			require.NoError(t, err)
			assert.InDelta(t, test.bits, dist, 0)
		})
	}
	_, err := ranker.Distance([]uint64{1, 2})
	require.Error(t, err, "a code of another width")
}
