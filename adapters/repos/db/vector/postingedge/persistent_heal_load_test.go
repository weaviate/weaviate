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
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// healLoadedMember is what a block holds of a member once loaded, with no
// pointer of the block's own: what its lists and its deposit hold, not
// where.
type healLoadedMember struct {
	Doc         uint32
	Place       int32
	Post        uint16
	Flag, State uint8
	Edges       []uint32
	Took        uint16
	VecAt       int32
	Vector      []float32
	Work        bool
	Flushed     bool
	EstVec      bool
	Est         bool
	DepOwn      bool
	CandIDs     []uint32
	CandDists   []float32
	DepIDs      []uint32
	DepDists    []float32
}

func (b *healBlock) loadedMembers(t *testing.T) []healLoadedMember {
	t.Helper()
	n := len(b.doc)
	for name, l := range map[string]int{
		"post": len(b.post), "flag": len(b.flag), "state": len(b.state), "cand": len(b.cand), "work": len(b.work),
		"took": len(b.took), "vecAt": len(b.vecAt), "dep": len(b.dep), "est": len(b.est), "flushed": len(b.flushed),
		"estVec": len(b.estVec), "depOwn": len(b.depOwn), "edgeStart": len(b.edgeStart) - 1,
	} {
		require.Equal(t, n, l, "the members in %s", name)
	}
	out := make([]healLoadedMember, n)
	for place := range n {
		m := &out[place]
		m.Doc, m.Post, m.Flag, m.State = b.doc[place], b.post[place], b.flag[place], b.state[place]
		at, member := b.memberPlace(m.Doc)
		require.True(t, member, "doc %d", m.Doc)
		m.Place = at
		m.Edges = slices.Clone(b.edges[b.edgeStart[place]:b.edgeStart[place+1]])
		m.Took, m.VecAt = b.took[place], b.vecAt[place]
		if at := b.vecAt[place]; at >= 0 && int(at)+b.dims <= len(b.vectors) {
			m.Vector = slices.Clone(b.vectors[at : int(at)+b.dims])
		}
		m.Work, m.Flushed, m.EstVec = b.work[place] != nil, b.flushed[place] != nil, b.estVec[place] != nil
		m.Est, m.DepOwn = b.est[place] != nil, b.depOwn[place]
		if c := b.cand[place]; c != nil {
			m.CandIDs, m.CandDists = slices.Clone(c.ids), slices.Clone(c.dists)
		}
		if d := b.dep[place]; d != nil {
			m.DepIDs, m.DepDists = slices.Clone(d.ids), slices.Clone(d.dists)
		}
	}
	return out
}

// poisonArray fills the array of s, past its length too, with v.
func poisonArray[T any](s []T, v T) {
	full := s[:cap(s)]
	for i := range full {
		full[i] = v
	}
}

// poison fills the arrays of the slices of the members of a block, whole,
// with what no load sets: what a block reused finds there. The lengths stay:
// the reset of the next block clears the pointers up to them, as it does
// after a crossing.
func (b *healBlock) poison() {
	poisonArray(b.doc, 1<<31)
	poisonArray(b.post, 999)
	poisonArray(b.flag, 0xff)
	poisonArray(b.state, 0xff)
	poisonArray(b.took, 7)
	poisonArray(b.vecAt, 12345)
	poisonArray(b.depOwn, true)
	poisonArray(b.work, &healOld{})
	poisonArray(b.flushed, &healList{ids: []uint32{1}})
	poisonArray(b.estVec, []float32{1})
	poisonArray(b.cand, &healList{ids: []uint32{2}, dists: []float32{2}})
	poisonArray(b.dep, &healDeposit{ids: []uint32{3}, dists: []float32{3}})
	poisonArray(b.edges, 1<<30)
	poisonArray(b.edgeStart, 1<<30)
}

// TestPersistentHealLoadGivesEveryMemberItsPlace: the members of the
// postings a block loads have their place in every slice of the members,
// with the edges the index holds of them and nothing of a crossing yet,
// whether the block is new or kept from one that held more members, whose
// arrays hold what those left (the healing keeps its blocks, putBlock).
func TestPersistentHealLoadGivesEveryMemberItsPlace(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(fmt.Sprintf("noFastPath %v", slow), func(t *testing.T) {
			const base, total = 600, 1000
			// Recent vectors wait: the members of the postings have lists to
			// rank, deposits and vectors kept.
			f := newVotesFixture(t, total, base, healConfig{noFastPath: slow})
			f.add(t, 0, total)
			// A few blocks: some recent vectors have crossed, and keep
			// their vectors and deposits until they settle.
			for range 4 {
				_, err := f.index.healStep(persistentCtx())
				require.NoError(t, err)
			}
			p := f.index
			g := p.g
			h := g.heal
			var posts []uint32
			for q := range g.retired {
				if !g.retired[q] {
					posts = append(posts, uint32(q))
				}
			}
			require.GreaterOrEqual(t, len(posts), 6)
			few := posts[len(posts)/2:]
			h.blockMu.Lock()
			h.blockFree = nil
			h.blockMu.Unlock()
			load := func(postings []uint32) []healLoadedMember {
				p.mu.RLock()
				defer p.mu.RUnlock()
				b := h.newBlock(healByCentroid)
				defer h.putBlock(b)
				b.posts = append(b.posts, postings...)
				done, err := b.loadSome(len(postings))
				require.NoError(t, err)
				require.True(t, done)
				require.Equal(t, len(postings)+1, len(b.start))
				return b.loadedMembers(t)
			}
			fresh := load(few)
			all := load(posts)
			require.Greater(t, len(all), len(fresh))
			// What a crossing leaves in the arrays of the kept block, past
			// what the next load takes of them.
			h.blockMu.Lock()
			require.Len(t, h.blockFree, 1)
			h.blockFree[0].poison()
			h.blockMu.Unlock()
			again := load(few)
			require.Equal(t, fresh, again, "a kept block loads what a new one does")

			recent, kept := 0, 0
			p.mu.RLock()
			defer p.mu.RUnlock()
			for _, m := range again {
				posting := few[m.Post]
				_, ids, lists, err := g.readEdges(posting)
				require.NoError(t, err)
				at := slices.Index(ids, uint64(m.Doc))
				require.GreaterOrEqual(t, at, 0, "doc %d of posting %d has a list", m.Doc, posting)
				want := lists[at]
				if len(want) == 0 {
					want = nil
				}
				got := m.Edges
				if len(got) == 0 {
					got = nil
				}
				require.Equal(t, want, got, "the edges of doc %d of posting %d", m.Doc, posting)
				require.Zero(t, m.Took, "doc %d", m.Doc)
				require.False(t, m.Work || m.Flushed || m.EstVec, "doc %d starts with nothing of a crossing", m.Doc)
				if m.Vector == nil {
					require.Equal(t, int32(-1), m.VecAt, "doc %d has no vector read", m.Doc)
				}
				if m.Flag&healIsRecent != 0 {
					recent++
				}
				if m.Vector != nil {
					kept++
				}
			}
			require.Positive(t, recent, "recent members")
			require.Positive(t, kept, "members with their vectors kept")
		})
	}
}
