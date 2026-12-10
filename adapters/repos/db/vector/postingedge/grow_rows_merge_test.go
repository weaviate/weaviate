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

// The doc ids of the members of the posting of these tests start far from
// zero, as those of a grown index do.
const mergeRowBase = 1_000_000

func mergeRowDocs(from, to int) []uint64 {
	docs := make([]uint64, 0, to-from)
	for d := from; d < to; d++ {
		docs = append(docs, uint64(mergeRowBase+d))
	}
	return docs
}

func mergeRowWithout(docs []uint64, out ...int) []uint64 {
	return slices.DeleteFunc(slices.Clone(docs), func(d uint64) bool {
		return slices.Contains(out, int(d-mergeRowBase))
	})
}

// mergeRowList is the list of doc in its row, and mergeRowWaiting the one
// that waits in memory over it: lists of 0 to 6 edges, so that a member
// may have none.
func mergeRowList(doc uint64) []uint32 {
	list := make([]uint32, 0, 6)
	for i := range int(doc % 7) {
		list = append(list, uint32(doc*7)+uint32(i))
	}
	return list
}

func mergeRowWaiting(doc uint64) []uint32 {
	list := make([]uint32, 0, 6)
	for i := range int((doc + 3) % 7) {
		list = append(list, uint32(9_000_000+doc*7)+uint32(i))
	}
	return list
}

// newMergeRow is an index with posting p, whose members are members, whose
// row of edges has the lists of row in that order, and whose members
// waiting have the lists of mergeRowWaiting in memory, in the order of
// their change.
func newMergeRow(t *testing.T, p uint32, members, row, waiting []uint64) (*growIndex, *diskPosting) {
	t.Helper()
	g := &growIndex{pending: make(map[uint32]*growPending)}
	for _, doc := range waiting {
		list := mergeRowWaiting(doc)
		dists := make([]float32, len(list))
		g.keepPending(p, doc, list, dists)
	}
	lists := make([][]uint32, len(row))
	for i, doc := range row {
		lists[i] = mergeRowList(doc)
	}
	block, err := growEdgesBlock(row, lists)
	require.NoError(t, err)
	dp := &diskPosting{docIDs: members}
	require.NoError(t, dp.row.decode(block))
	return g, dp
}

func TestGrowMergeRowLaysOutTheEdges(t *testing.T) {
	everyOther := func(docs []uint64) []uint64 {
		var out []uint64
		for i, d := range docs {
			if i%2 == 1 {
				out = append(out, d)
			}
		}
		return out
	}
	reversed := func(docs []uint64) []uint64 {
		docs = slices.Clone(docs)
		slices.Reverse(docs)
		return docs
	}
	tests := []struct {
		name    string
		members []uint64
		row     []uint64
		waiting []uint64
		wantErr bool
	}{
		{name: "the row alone, in the order of the members", members: mergeRowDocs(0, 40), row: mergeRowDocs(0, 40)},
		{
			name: "lists that wait over the row", members: mergeRowDocs(0, 40), row: mergeRowDocs(0, 40),
			waiting: []uint64{mergeRowBase + 3, mergeRowBase + 17, mergeRowBase + 39, mergeRowBase},
		},
		{
			name: "members that came since the row was written", members: mergeRowDocs(0, 50), row: mergeRowDocs(0, 40),
			waiting: mergeRowDocs(40, 50),
		},
		{
			name: "members taken out since the row was written", members: mergeRowWithout(mergeRowDocs(0, 40), 0, 5, 6, 20, 39),
			row: mergeRowDocs(0, 40), waiting: []uint64{mergeRowBase + 7},
		},
		{
			name: "members taken out and others come", members: append(mergeRowWithout(mergeRowDocs(0, 40), 1, 2, 30), mergeRowDocs(40, 45)...),
			row: mergeRowDocs(0, 40), waiting: append(mergeRowDocs(40, 45), mergeRowBase+3, mergeRowBase+31),
		},
		{name: "a row in another order than the members", members: mergeRowDocs(0, 40), row: reversed(mergeRowDocs(0, 40))},
		{
			name: "a row in another order, members taken out, lists waiting", members: mergeRowWithout(mergeRowDocs(0, 60), 4, 44),
			row: reversed(mergeRowDocs(0, 60)), waiting: everyOther(mergeRowDocs(0, 60)),
		},
		{
			name: "many lists waiting", members: mergeRowDocs(0, 300), row: mergeRowDocs(0, 300),
			waiting: everyOther(mergeRowDocs(0, 300)),
		},
		{name: "a member with no list", members: mergeRowDocs(0, 10), row: mergeRowWithout(mergeRowDocs(0, 10), 4), wantErr: true},
		{name: "a member of an empty row with no list", members: mergeRowDocs(0, 3), row: nil, waiting: mergeRowDocs(0, 2), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const p = 7
			g, dp := newMergeRow(t, p, tt.members, tt.row, tt.waiting)
			// Twice: a posting read again into the same place.
			for range 2 {
				err := g.mergeRow(p, dp)
				if tt.wantErr {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Len(t, dp.edgeStart, len(tt.members)+1)
				for i, doc := range tt.members {
					want := mergeRowList(doc)
					if slices.Contains(tt.waiting, doc) {
						want = mergeRowWaiting(doc)
					}
					assert.Equal(t, want, slices.Clone(dp.edgesOfMember(i)), "doc %d, member %d", doc, i)
				}
			}
		})
	}
}

// TestGrowMergeRowAllocatesNothingOnceWarm: the healing lays out the edges
// of every posting of a block into a place it keeps (healBlock.dp, the
// prefetched ones): once that place has grown, doing it again takes nothing
// of the heap, whether members were taken out since the row was written
// (which moves every later one from its place in the row) or lists wait.
func TestGrowMergeRowAllocatesNothingOnceWarm(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("the race detector allocates on its own")
	}
	tests := []struct {
		name    string
		members []uint64
		waiting []uint64
	}{
		{name: "in the order of the row", members: mergeRowDocs(0, 120)},
		{name: "lists waiting", members: mergeRowDocs(0, 120), waiting: mergeRowDocs(30, 70)},
		{name: "members taken out", members: mergeRowWithout(mergeRowDocs(0, 120), 2, 50, 51)},
		{
			name:    "members taken out, others come, lists waiting",
			members: append(mergeRowWithout(mergeRowDocs(0, 120), 2, 50, 51), mergeRowDocs(120, 130)...),
			waiting: append(mergeRowDocs(120, 130), mergeRowDocs(60, 64)...),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const p = 3
			g, dp := newMergeRow(t, p, tt.members, mergeRowDocs(0, 120), tt.waiting)
			require.NoError(t, g.mergeRow(p, dp))
			allocs := testing.AllocsPerRun(100, func() {
				if err := g.mergeRow(p, dp); err != nil {
					t.Fatal(err)
				}
			})
			assert.Zero(t, allocs, "allocations a merge of a row of %d members", len(tt.members))
		})
	}
}

// TestGrowPendingKeepsTheLastChange: a member that changes again waits with
// its last list and distances, in the place of its first change, and what
// waits counts it once, with the bytes of the last.
func TestGrowPendingKeepsTheLastChange(t *testing.T) {
	const p = 5
	g := &growIndex{pending: make(map[uint32]*growPending)}
	docs := mergeRowDocs(0, 40)
	for _, doc := range docs {
		g.keepPending(p, doc, mergeRowList(doc), make([]float32, len(mergeRowList(doc))))
	}
	for _, doc := range docs[10:20] {
		list := mergeRowWaiting(doc)
		dists := make([]float32, len(list))
		for i := range dists {
			dists[i] = float32(doc) + float32(i)
		}
		g.keepPending(p, doc, list, dists)
	}
	pend := g.pending[p]
	require.Equal(t, docs, pend.order, "in the order of the first change")
	require.EqualValues(t, len(docs), g.pendingMembers)
	bytes := int64(0)
	for i, doc := range docs {
		want := mergeRowList(doc)
		changed := i >= 10 && i < 20
		if changed {
			want = mergeRowWaiting(doc)
		}
		bytes += int64(8 * len(want))
		list, waiting := g.pendingOf(p).listOf(doc)
		require.True(t, waiting, "doc %d", doc)
		assert.Equal(t, want, list, "doc %d", doc)
		dists, waiting := g.pendingOf(p).distsOf(doc)
		require.True(t, waiting, "doc %d", doc)
		require.Len(t, dists, len(want), "doc %d", doc)
		if changed && len(dists) > 0 {
			assert.Equal(t, float32(doc), dists[0], "doc %d", doc)
		}
	}
	assert.Equal(t, bytes, pend.bytes)
	assert.Equal(t, bytes, g.pendingBytes)
	_, waiting := pend.listOf(mergeRowBase + 40)
	assert.False(t, waiting, "a doc that never changed")
	require.NoError(t, g.dropPending(p, false))
	assert.Zero(t, g.pendingBytes)
	assert.Zero(t, g.pendingMembers)
	assert.Nil(t, g.pendingOf(p))
}

// byDoc returns what waits of a posting by doc id, its lists and their
// distances: for the tests that compare what waits of an index with what
// waits of the same index opened again, which keeps the changes in the order
// of their keys, not of their first change.
func (pend *growPending) byDoc() (map[uint64][]uint32, map[uint64][]float32) {
	lists := make(map[uint64][]uint32, len(pend.order))
	dists := make(map[uint64][]float32, len(pend.order))
	for at, docID := range pend.order {
		lists[docID], dists[docID] = pend.listAt[at], pend.distsAt[at]
	}
	return lists, dists
}
