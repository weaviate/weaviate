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

// The config of the healing: the zero value is the mechanism with its
// defaults, and the size of a block has its bounds.
func TestHealConfig(t *testing.T) {
	t.Parallel()
	var defaults healConfig
	require.NoError(t, defaults.validate())
	assert.Equal(t, DefaultHealBlock, defaults.blockPostings)
	assert.Equal(t, DefaultHealCompanions, defaults.companions)
	assert.Equal(t, 32, defaults.keep, "the estimator keeps 32")
	assert.InDelta(t, DefaultHealThreshold, defaults.threshold, 0)
	assert.Equal(t, DefaultHealMaxPairs, defaults.maxPairs)
	assert.Equal(t, DefaultHealDemandKeep, defaults.demandKeep)
	assert.Equal(t, DefaultHealDemandHealed, defaults.demandHealed)
	assert.Equal(t, DefaultHealRecords, defaults.records)
	assert.Equal(t, 1, defaults.workers)
	assert.Equal(t, "estimator", defaults.kernel.name())
	assert.Equal(t, healSeedMostRecent{}.name(), defaults.seed.name())
	assert.False(t, defaults.demandQueries || defaults.demandSearches || defaults.noCentroidBlocks || defaults.loose,
		"the variant by demand is off unless it is asked for")

	prefilter := healConfig{kernel: healPrefilter{}}
	require.NoError(t, prefilter.validate())
	assert.Equal(t, 64, prefilter.keep, "the prefilter keeps 64")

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
