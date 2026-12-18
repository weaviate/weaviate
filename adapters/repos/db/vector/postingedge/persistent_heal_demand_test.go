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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The blocks a search chooses. A query hands over the postings it loaded when
// its search ends, and waits for nothing: a worker crosses them later, with
// the recent vectors of those postings ranking all their members. A recent
// vector is healed, and old, once a crossing puts fewer than two entries in
// its list. The worker searches from the recent vectors that wait, too, where
// that is on. Each trigger heals every arrival by itself, with the blocks of
// the centroids off; with both, what one query left recent is healed by the
// searches of the worker; and the three together do.
func TestPersistentHealsByDemand(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const arrivals = 80
	const total = persistentBase + arrivals
	tests := []struct {
		name string
		heal healConfig
	}{
		{name: "the queries", heal: healConfig{form: healFormCentroids, noCentroidBlocks: true, demandQueries: true}},
		{name: "the searches of the worker", heal: healConfig{form: healFormCentroids, noCentroidBlocks: true, demandSearches: true}},
		{name: "the queries, and the searches of the worker for the rest", heal: healConfig{
			form: healFormCentroids, noCentroidBlocks: true, demandQueries: true, demandSearches: true,
		}},
		{name: "both, with the blocks of the centroids", heal: healConfig{form: healFormCentroids, demandQueries: true, demandSearches: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			f := newHealFixture(t, total, test.heal, nil)
			f.add(t, 0, total)
			h := f.index.g.heal
			stats, _ := f.index.healStats()
			require.Equal(t, arrivals, stats.RecentVectors)
			// query searches from every vector that is still recent, as a
			// caller of the index would, and tells how many there were.
			query := func() int {
				recent := 0
				for docID := uint64(persistentBase); docID < total; docID++ {
					if h.state[docID]&healRecentBit == 0 {
						continue
					}
					recent++
					ids, _, err := f.index.SearchByVector(ctx, f.vectors[docID], 10, nil, nil)
					require.NoError(t, err)
					require.Len(t, ids, 10)
				}
				return recent
			}
			both := test.heal.demandQueries && test.heal.demandSearches
			if test.heal.demandQueries {
				asked := 1
				if both {
					// One query: its crossing is the first of every vector of
					// what it loaded, and leaves them recent for the worker.
					_, _, err := f.index.SearchByVector(ctx, f.vectors[persistentBase], 10, nil, nil)
					require.NoError(t, err)
				} else {
					asked = query()
				}
				stats, _ = f.index.healStats()
				require.EqualValues(t, asked, stats.RecordsQueued, "every query handed over what it loaded")
				require.Equal(t, asked, stats.RecordsWaiting)
				require.Zero(t, stats.Blocks, "and crossed nothing itself")
				require.Equal(t, arrivals, stats.RecentVectors)
			}
			for round := 0; ; round++ {
				require.Less(t, round, 30, "the arrivals are not healed")
				_, err := f.index.healAll(ctx)
				require.NoError(t, err)
				if !test.heal.demandQueries || test.heal.demandSearches || query() == 0 {
					break
				}
			}
			stats = f.healed(t, "healed")
			onlyDemand := test.heal.noCentroidBlocks
			if onlyDemand {
				assert.Zero(t, stats.CentroidBlocks)
				assert.Zero(t, stats.Settled)
				assert.EqualValues(t, arrivals, stats.DemandHealed, "every arrival was healed by a crossing a search chose")
			} else {
				assert.EqualValues(t, arrivals, stats.DemandHealed+stats.SettledVectors, "healed by whichever came first")
			}
			assert.Positive(t, stats.DemandRecent)
			assert.Positive(t, stats.DemandEntered)
			assert.Equal(t, test.heal.demandQueries, stats.QueryBlocks > 0, "blocks of queries: %d", stats.QueryBlocks)
			assert.Equal(t, test.heal.demandQueries, stats.QueriesCrossed > 0, "queries crossed: %d", stats.QueriesCrossed)
			if both {
				assert.EqualValues(t, 1, stats.QueryBlocks, "the block of the one query")
			}
			assert.EqualValues(t, stats.RecordsQueued, stats.RecordsTaken, "every record was taken")
			assert.Zero(t, stats.RecordsDropped)
			if test.heal.demandSearches {
				assert.Positive(t, stats.OwnSearches)
				assert.Positive(t, stats.OwnSearchLoads)
			} else {
				assert.Zero(t, stats.OwnSearches)
				assert.Zero(t, stats.OwnBlocks)
			}
			// With nobody left to heal a query hands nothing over.
			queued := stats.RecordsQueued
			_, _, err := f.index.SearchByVector(ctx, f.queries[0], 10, nil, nil)
			require.NoError(t, err)
			stats, _ = f.index.healStats()
			assert.Equal(t, queued, stats.RecordsQueued)
			assert.Greater(t, f.recall(t, total, 10, nil), 0.8)
			t.Logf("%d blocks of queries, %d of searches of the worker, %d of the centroids; %d records, %d with nobody to heal; "+
				"%d recent vectors ranked, %d entries, %d healed by demand, %d settled", stats.QueryBlocks, stats.OwnBlocks,
				stats.CentroidBlocks, stats.RecordsTaken, stats.RecordsEmpty, stats.DemandRecent, stats.DemandEntered,
				stats.DemandHealed, stats.SettledVectors)
		})
	}
}

// A query never waits for the healing: with the line of records full, what
// it loaded is dropped, and counted.
func TestPersistentHealDropsTheRecordsItHasNoRoomFor(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 20
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, noCentroidBlocks: true, demandQueries: true, records: 2}, nil)
	f.add(t, 0, total)
	for q := range 5 {
		ids, _, err := f.index.SearchByVector(ctx, f.queries[q], 10, nil, nil)
		require.NoError(t, err)
		require.Len(t, ids, 10)
	}
	stats, _ := f.index.healStats()
	assert.EqualValues(t, 2, stats.RecordsQueued)
	assert.EqualValues(t, 3, stats.RecordsDropped)
	assert.Equal(t, 2, stats.RecordsWaiting)
	_, err := f.index.healAll(ctx)
	require.NoError(t, err)
	stats, _ = f.index.healStats()
	assert.EqualValues(t, 2, stats.RecordsTaken)
	assert.Zero(t, stats.RecordsWaiting)
	f.covered(t, "with two records crossed")
	f.healChecked(t, "with two records crossed")
}

// An old vector whose list lost a quarter of its capacity is badly connected:
// when a query loads its posting it ranks the members of what the query
// loaded, as a recent vector does, and its list takes what it is offered
// while it has holes, which no block of the centroids would give it by
// itself.
func TestPersistentHealsTheBadlyConnected(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const holes = 6
	f := newHealFixture(t, persistentBase, healConfig{form: healFormCentroids, demandQueries: true}, nil)
	f.add(t, 0, persistentBase)
	g, h := f.index.g, f.index.g.heal
	before := f.healView(t)
	victim, found := uint64(0), false
	for docID := range uint64(persistentBase) {
		if n := len(before.edges[docID]); n >= 1 && n <= g.meta.Neighbors-holes {
			victim, found = docID, true
			break
		}
	}
	require.True(t, found, "a vector with room in its list")
	was := before.edges[victim]

	// The cleanup of the deleted vectors leaves a hole where it takes an edge
	// out and finds no substitute for it.
	holed := func(n int) {
		f.index.lockWrites()
		defer f.index.unlockWrites()
		f.index.mu.Lock()
		defer f.index.mu.Unlock()
		require.NoError(t, g.step(func() error { return h.holed(uint32(victim), n) }))
	}
	holed(holes)
	f.healChecked(t, "with holes")
	stats, _ := f.index.healStats()
	require.Equal(t, 1, stats.HoledLists)
	require.Zero(t, stats.RecentVectors)
	require.False(t, f.index.g.heal.due(), "no block of the centroids for an old vector")

	_, _, err := f.index.SearchByVector(ctx, f.vectors[victim], 10, nil, nil)
	require.NoError(t, err)
	stats, _ = f.index.healStats()
	require.EqualValues(t, 1, stats.RecordsQueued, "the query handed over what it loaded")
	_, err = f.index.healAll(ctx)
	require.NoError(t, err)
	stats, _ = f.index.healStats()
	require.EqualValues(t, 1, stats.QueryBlocks)
	require.EqualValues(t, 1, stats.QueriesCrossed)
	// It ranked, and with it whoever of what the query loaded has no edge at
	// all: those take nothing, having neither an edge to beat nor a hole, and
	// are not tried again.
	edgeless := 0
	for docID := range uint64(persistentBase) {
		if len(before.edges[docID]) == 0 {
			edgeless++
		}
	}
	require.GreaterOrEqual(t, stats.DemandBad, int64(1), "the vector ranked")
	require.LessOrEqual(t, stats.DemandBad, int64(1+edgeless))
	require.EqualValues(t, stats.DemandBad-1, stats.DemandTried, "the vectors with no edge were tried in vain")
	require.Zero(t, stats.DemandRecent)
	require.Positive(t, stats.HolesFilled)
	require.LessOrEqual(t, stats.HolesFilled, int64(holes))

	after := f.healView(t)
	is := after.edges[victim]
	require.Len(t, is, len(was)+int(stats.HolesFilled), "an entry for every hole filled")
	require.Len(t, after.dists[victim], len(is))
	require.LessOrEqual(t, len(is), g.meta.Neighbors)
	for _, u := range is {
		require.True(t, f.index.ContainsDoc(uint64(u)))
		require.NotEqual(t, after.posting[victim], after.posting[uint64(u)], "an edge into its own posting")
	}
	require.Equal(t, holes-int(stats.HolesFilled), healHoles(h.state[victim]), "the holes it has left")
	f.covered(t, "with its holes filled")
	f.healChecked(t, "with its holes filled")
	t.Logf("doc %d: %d edges and %d holes, %d filled, %d entries in all", victim, len(was), holes, stats.HolesFilled,
		stats.DemandEntered)

	// A new hole, and it waits again.
	if healHoles(h.state[victim]) == 0 {
		holed(1)
		stats, _ = f.index.healStats()
		require.Equal(t, 1, stats.HoledLists)
		f.healChecked(t, "with a new hole")
	}
}

// The holes of a list are those the cleanup of the deleted vectors leaves:
// an edge it takes out without finding a substitute for it. So with a third
// of the index deleted and taken out, every old vector has as many holes as
// edges it lost for good, but for those a merge of the cleanup moved, which
// are recent again and fill their lists by their crossings, as any recent
// vector: their holes are counted apart (RequeuedHoles). Once those settled,
// the queries that follow hand over what they load, and the lists that lost
// a quarter fill their holes from it.
func TestPersistentHealFillsTheHolesTheCleanupLeaves(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = 2 * persistentBase
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, demandQueries: true}, nil)
	f.add(t, 0, total)
	f.healed(t, "healed")
	var gone []uint64
	for docID := uint64(0); docID < total; docID += 3 {
		gone = append(gone, docID)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	require.Zero(t, f.marked())
	f.covered(t, "cleaned")
	f.healChecked(t, "cleaned")

	g, h := f.index.g, f.index.g.heal
	holes := func() (lists, total int) {
		for docID, b := range h.state {
			if n := healHoles(b); n > 0 {
				require.True(t, g.live[docID], "doc %d has holes, and is not held", docID)
				lists, total = lists+1, total+n
			}
		}
		return lists, total
	}
	_, left := holes()
	stats, _ := f.index.healStats()
	require.Equal(t, g.cleaned.Without, left+int(stats.RequeuedHoles), "a hole for every edge the cleanup took out "+
		"without a substitute: of the old lists, and of those made recent again by a merge")
	require.Positive(t, left, "edges the cleanup found no substitute for")
	// Those made recent again settle, with no query: their posting crosses as
	// any open one. What is left is holes of old lists.
	f.healed(t, "the merged members settled")
	holed, left := holes()
	require.Positive(t, left)
	stats, _ = f.index.healStats()
	require.Equal(t, holed, stats.HoledLists)
	filledBefore := stats.HolesFilled
	before := f.healView(t)

	for docID := uint64(1); docID < total; docID += 3 {
		_, _, err := f.index.SearchByVector(ctx, f.vectors[docID], 10, nil, nil)
		require.NoError(t, err)
	}
	_, err := f.index.healAll(ctx)
	require.NoError(t, err)
	stats, _ = f.index.healStats()
	_, after := holes()
	filled := stats.HolesFilled - filledBefore
	require.Positive(t, stats.DemandBad, "badly connected vectors that ranked")
	require.Positive(t, filled)
	require.EqualValues(t, left-after, filled, "a hole less for every one filled")
	view := f.healView(t)
	grown := 0
	for docID, edges := range view.edges {
		require.LessOrEqual(t, len(edges), g.meta.Neighbors, "doc %d", docID)
		grown += len(edges) - len(before.edges[docID])
	}
	require.EqualValues(t, filled, grown, "an edge more for every hole filled")
	f.covered(t, "with holes filled")
	f.healChecked(t, "with holes filled")
	t.Logf("%d vectors taken out: %d edges without a substitute in %d lists; %d badly connected vectors ranked, %d holes filled, "+
		"%d tried in vain, %d holes left", len(gone), left, holed, stats.DemandBad, filled, stats.DemandTried, after)
}
