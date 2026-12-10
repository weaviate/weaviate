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
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healWork is what a healing did that the fast path must not change
// (grow_heal_kept.go): the blocks, what they loaded, ranked, compared,
// offered, wrote and settled, and what they read besides the rows of
// members, which the fast path takes from memory.
func healWork(s growHealStats) map[string]int64 {
	return map[string]int64{
		"blocks":                  s.Blocks,
		"blocks dropped":          s.BlocksAborted,
		"blocks of seeds":         s.CentroidBlocks,
		"completions":             s.Completions,
		"seeds picked":            s.SeedPicks,
		"vote waits":              s.VoteWaits,
		"vote recounts":           s.VoteRecounts,
		"vote entries, first":     s.VoteFirstHop,
		"vote entries, second":    s.VoteSecondHop,
		"rows of votes":           s.VoteRows.N,
		"bytes of votes":          s.VoteRows.Bytes,
		"graph queries":           s.GraphQueries,
		"vote centroid distances": s.VoteCentroidDistances,
		"postings loaded":         s.PostingsLoaded,
		"members loaded":          s.SeedMembersLoaded + s.CompleteMembersLoaded,
		"edge rows":               s.EdgeRowReads.N,
		"bytes of edge rows":      s.EdgeRowReads.Bytes,
		"pairs":                   s.Pairs,
		"ranked":                  s.SeedRanked + s.CompleteRanked,
		"kept":                    s.Kept,
		"code distances":          s.CodeDistances,
		"exact distances":         s.ExactDistances,
		"offer exact":             s.OfferExact,
		"flush exact":             s.FlushExact,
		"inverse reads":           s.InverseReads,
		"entries":                 s.Entered,
		"entries of recent":       s.EnteredRecent,
		"entries of old":          s.EnteredOld,
		"entries of the same":     s.EnteredSelf,
		"holes filled":            s.HolesFilled,
		"settled":                 s.SettledVectors,
		"settle reads":            s.SettleReads,
		"demand healed":           s.DemandHealed,
		"lists taken":             s.ListsTaken,
		"lists written":           s.ListsWritten.N,
		"bytes of lists":          s.ListsWritten.Bytes,
		"edges written":           s.EdgesWritten,
		"vectors read":            s.VectorsRead.N,
		// From the bucket, or from memory with the fast path
		// (grow_heal_dists.go).
		"distances listed":   s.DistsRead.N + s.DistsKept.N,
		"bytes of distances": s.DistsRead.Bytes + s.DistsKept.Bytes,
		"estimators made":    s.EstimatorsMade,
		"estimators reused":  s.EstimatorsReused,
	}
}

// The index heals to the same lists, with the same work, with the fast path
// of the CPU of the healing and without it (healConfig.noFastPath): the
// members kept in memory, the buffers of the blocks and their tables. In
// every form, with the reads with no lock held on and off, next to the
// deletes and the cleanup, and with every member taken from memory checked
// against its row (verifyKept). The rows of members the fast path did not
// read are those it took from memory.
func TestPersistentHealFastPathHealsTheSame(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	tests := []struct {
		name string
		heal healConfig
		// deletes marks deleted every so many vectors after a few blocks,
		// cleans them out, and has more vectors arrive.
		deletes int
	}{
		{name: "the votes, the defaults"},
		{name: "the votes, blocks of 2, one posting a seed at most", heal: healConfig{blockPostings: 2, maxPairs: 1}},
		{name: "the votes, blocks of 2, four postings a seed", heal: healConfig{blockPostings: 2, maxPairs: 4}},
		{name: "the votes, read under the lock", heal: healConfig{noPrefetch: true}},
		{name: "the votes, next to deletes and the cleanup", deletes: 9},
		{name: "the centroids", heal: healConfig{form: healFormCentroids}},
		{name: "the searches of the worker", heal: healConfig{form: healFormCentroids, noCentroidBlocks: true, demandSearches: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var (
				before, after [2]healView
				stats         [2]growHealStats
				members       int
				fixtures      [2]*persistentFixture
			)
			for i, slow := range []bool{false, true} {
				heal := test.heal
				heal.noFastPath, heal.verifyKept = slow, !slow
				extra := 0
				if test.deletes > 0 {
					extra = arrivals
				}
				f := newVotesFixture(t, total+extra, base, heal)
				f.add(t, 0, total)
				before[i] = f.healView(t)
				if test.deletes > 0 {
					ctx := persistentCtx()
					for range 20 {
						worked, err := f.index.healStep(ctx)
						require.NoError(t, err)
						if !worked {
							break
						}
					}
					var victims []uint64
					for docID := uint64(0); docID < total; docID += uint64(test.deletes) {
						victims = append(victims, docID)
					}
					require.NoError(t, f.index.Delete(victims...))
					require.NoError(t, f.index.clean(ctx))
					f.add(t, total, total+extra)
				}
				stats[i] = f.healed(t, "healed")
				if !slow {
					members = keptMembers(f.index.g.heal)
					keptConsistent(t, f)
				}
				after[i] = f.healView(t)
				fixtures[i] = f
			}
			require.Equal(t, before[0], before[1], "the two indexes are the same before they heal")
			require.Equal(t, after[0], after[1], "and heal to the same lists")
			if test.deletes == 0 {
				for i, f := range fixtures {
					f.exactLists(t, "healed", after[i], base)
				}
			} else {
				// Next to the cleanup the lists are not all nearest first, with
				// the fast path or without it (the views are the same).
				unsorted := 0
				for docID, dists := range after[1].dists {
					if docID >= base && !slices.IsSorted(dists) {
						unsorted++
					}
				}
				t.Logf("lists of arrivals not nearest first after the cleanup, without the fast path: %d", unsorted)
			}
			fast, slow := stats[0], stats[1]
			workFast, workSlow := healWork(fast), healWork(slow)
			for name, n := range workSlow {
				assert.Equal(t, n, workFast[name], name)
			}
			assert.Positive(t, fast.KeptHits, "members taken from memory")
			assert.Positive(t, fast.KeptMisses, "members read and kept")
			assert.Equal(t, fast.KeptHits, fast.KeptVerified, "every member taken from memory checked against its row")
			assert.Equal(t, slow.MemberRowReads.N, fast.MemberRowReads.N+fast.KeptHits,
				"every row of members read without the fast path is read or taken from memory with it")
			assert.Equal(t, fast.KeptMisses, fast.MemberRowReads.N, "every row of members read is kept")
			assert.Zero(t, slow.KeptHits+slow.KeptMisses+slow.KeptVerified, "nothing kept without the fast path")
			assert.Zero(t, slow.KeptBytes+slow.KeptPeakBytes)
			assert.Positive(t, fast.KeptPeakBytes, "the heap of the members kept, at most")
			assert.Zero(t, fast.KeptBytes, "the members kept are let go once healed")
			t.Logf("%d blocks, %d postings loaded; members taken from memory %d (seeds %d), read and kept %d; "+
				"%d postings kept, %d B now, %d B at most, %.0f B a member", fast.Blocks, fast.PostingsLoaded, fast.KeptHits,
				fast.KeptSeedHits, fast.KeptMisses, fast.KeptPostings, fast.KeptBytes, fast.KeptPeakBytes,
				float64(fast.KeptBytes)/float64(max(1, members)))
		})
	}
}

// keptMembers counts the members a healing keeps in memory.
func keptMembers(h *growHeal) int {
	h.keptMu.RLock()
	defer h.keptMu.RUnlock()
	n := 0
	for _, k := range h.kept {
		if k != nil {
			n += len(k.docIDs)
		}
	}
	return n
}

// rewriteMember rewrites, as a write of the index, the first member of the
// row of members of posting p with its code changed in its first word, or
// back: the posting has as many members, and the row is not what it was.
// The caller holds nothing.
func rewriteMember(t *testing.T, f *persistentFixture, p uint32, docID uint64, from, to []uint64) {
	t.Helper()
	ix := f.index
	g := ix.g
	ix.lockWrites()
	defer ix.unlockWrites()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	size := g.size[p]
	err := g.step(func() error {
		g.membersWritten(p)
		if err := g.postings.SetDeleteSingle(diskKey(p, diskBlockMembers), growMemberValue(docID, from)); err != nil {
			return err
		}
		return g.postings.SetAdd(diskKey(p, diskBlockMembers), [][]byte{growMemberValue(docID, to)})
	})
	ix.dirty = true
	require.NoError(t, err)
	require.Equal(t, size, g.size[p], "as many members")
	var dp diskPosting
	require.NoError(t, g.fetchMembers(p, &dp))
	at := slices.Index(dp.docIDs, docID)
	require.GreaterOrEqual(t, at, 0)
	require.Equal(t, to, dp.codes[at*g.meta.ScanCodeWords:(at+1)*g.meta.ScanCodeWords], "the row holds the code written")
}

// A write to the row of members of a posting the healing keeps the members
// of, between the read of the rows of a block with no lock held and their
// use, while the block has only its row of edges planned: the members kept are
// forgotten, and the block reads the row again, which every hold checks
// (prefetchCheck). The write keeps the count of members, so that only the
// count of the writes to the row tells it (healKept.seq). Then the members
// kept are forgotten when the posting is retired, and a count of writes that
// moved on leaves the members kept unused even if they were not forgotten.
func TestPersistentHealKeptForgetsAWrittenRow(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	var (
		f      *persistentFixture
		last   *healBlock
		acted  bool
		target uint32
		docID  uint64
		code   []uint64
	)
	heal := healConfig{afterPrefetch: func(_ context.Context, b *healBlock) {
		last = b
		if acted || f == nil || b.voting {
			return
		}
		g := f.index.g
		for i := range b.preN {
			pre := &b.pre[i]
			if pre.what != healPreRow || !pre.read {
				continue
			}
			// A posting the block loads whose members were kept when it was
			// planned.
			f.index.mu.RLock()
			k := g.heal.keptOf(pre.p)
			f.index.mu.RUnlock()
			if k == nil {
				continue
			}
			target, docID = pre.p, k.docIDs[0]
			code = slices.Clone(k.codes[:g.meta.ScanCodeWords])
			changed := slices.Clone(code)
			changed[0] ^= 1
			rewriteMember(t, f, target, docID, code, changed)
			f.index.mu.RLock()
			assert.Nil(t, g.heal.keptOf(target), "the members kept of a row written are not used")
			g.heal.keptMu.RLock()
			assert.Nil(t, g.heal.kept[target], "they are forgotten")
			g.heal.keptMu.RUnlock()
			f.index.mu.RUnlock()
			acted = true
			return
		}
	}}
	created := newVotesFixture(t, total, base, heal)
	created.add(t, 0, total)
	f = created
	var was, now growHealStats
	for block := 0; !acted; block++ {
		require.Less(t, block, 400, "no block loaded a posting whose members were kept")
		was, _ = f.index.healStats()
		require.True(t, prefetchRun(t, f, &last), "a block")
		now, _ = f.index.healStats()
	}
	assert.Positive(t, now.PrefetchMisses-was.PrefetchMisses, "the row of edges planned was written")
	assert.Positive(t, now.KeptMisses-was.KeptMisses, "the members of the row written are read again")
	f.index.mu.RLock()
	k := f.index.g.heal.keptOf(target)
	f.index.mu.RUnlock()
	if k != nil {
		at := slices.Index(k.docIDs, docID)
		require.GreaterOrEqual(t, at, 0)
		w := f.index.g.meta.ScanCodeWords
		assert.NotEqual(t, code, k.codes[at*w:(at+1)*w], "the members kept again are those of the row written")
	}

	// The code back, as it was: the vector is its own again.
	changed := slices.Clone(code)
	changed[0] ^= 1
	rewriteMember(t, f, target, docID, changed, code)

	// A count of writes that moved on is enough, even with the members not
	// forgotten.
	p := f.index
	g := p.g
	p.mu.RLock()
	var dp diskPosting
	require.NoError(t, g.fetchMembers(target, &dp))
	g.heal.keepMembers(target, dp.docIDs, dp.codes)
	require.NotNil(t, g.heal.keptOf(target), "kept")
	p.mu.RUnlock()
	p.mu.Lock()
	g.memberSeq[target]++
	p.mu.Unlock()
	p.mu.RLock()
	assert.Nil(t, g.heal.keptOf(target), "a row written since is not taken from memory")
	p.mu.RUnlock()

	// And forgotten, with their heap given back.
	p.mu.Lock()
	g.memberSeq[target]--
	g.heal.keepMembers(target, dp.docIDs, dp.codes)
	heapBefore, _, postingsBefore := g.heal.keptHeap()
	g.heal.forgetMembers(target)
	heapAfter, _, postingsAfter := g.heal.keptHeap()
	p.mu.Unlock()
	assert.Less(t, heapAfter, heapBefore, "the heap of the members forgotten is given back")
	assert.Equal(t, postingsBefore-1, postingsAfter)

	// What the block left is an index, and it heals to the end, with every
	// hold checked.
	f.covered(t, "after the block")
	f.healChecked(t, "after the block")
	for block := 0; prefetchRun(t, f, &last); block++ {
		require.Less(t, block, 2000, "the index does not heal")
	}
	stats := f.healed(t, "healed")
	assert.Positive(t, stats.KeptHits)
	keptConsistent(t, f)
	f.exactLists(t, "healed", f.healView(t), base)

	// A posting whose members are kept is split: they are forgotten with it.
	// The healing let go of those it kept once healed (letGoOfBlocks), so
	// they are kept here, as a block keeps them.
	_, _, kept := g.heal.keptHeap()
	require.Zero(t, kept, "postings kept once healed")
	p.mu.RLock()
	var (
		split   uint32
		members []uint64
	)
	for q := range g.size {
		if g.retired[q] || g.size[q] == 0 {
			continue
		}
		var dp diskPosting
		require.NoError(t, g.fetchMembers(uint32(q), &dp))
		for _, docID := range dp.docIDs {
			if docID < uint64(len(f.vectors)) {
				members = append(members, docID)
			}
		}
		if len(members) > 0 {
			split = uint32(q)
			g.heal.keepMembers(split, dp.docIDs, dp.codes)
			break
		}
	}
	require.NotNil(t, g.heal.keptOf(split), "posting %d kept", split)
	p.mu.RUnlock()
	require.NotEmpty(t, members, "a posting whose members are kept")
	next := uint64(total)
	for round := 0; ; round++ {
		p.mu.RLock()
		retired := g.retired[split]
		p.mu.RUnlock()
		if retired {
			break
		}
		require.Less(t, round, 60, "posting %d does not split", split)
		more := make([][]float32, 10)
		for i := range more {
			more[i] = near(f.vectors[members[(10*round+i)%len(members)]], 1, next+uint64(i))[0]
		}
		require.NoError(t, p.AddBatch(persistentCtx(), sequentialIDs(len(more), next), more))
		next += uint64(len(more))
	}
	g.heal.keptMu.RLock()
	assert.Nil(t, g.heal.kept[split], "the members of posting %d, split, are forgotten", split)
	g.heal.keptMu.RUnlock()
	keptConsistent(t, f)
	for block := 0; prefetchRun(t, f, &last); block++ {
		require.Less(t, block, 2000, "the index does not heal")
	}
	f.healed(t, "healed after the split")
	keptConsistent(t, f)
}

// keptConsistent checks the members the healing keeps in memory, with
// nothing running next to it: none of a posting retired, those that are
// taken from memory are those of the row, and their heap is the one counted.
func keptConsistent(t *testing.T, f *persistentFixture) {
	t.Helper()
	p := f.index
	p.mu.RLock()
	defer p.mu.RUnlock()
	g := p.g
	h := g.heal
	h.keptMu.RLock()
	kept := slices.Clone(h.kept)
	h.keptMu.RUnlock()
	var heap int64
	postings := 0
	for q, k := range kept {
		if k == nil {
			continue
		}
		heap += k.heap()
		postings++
		require.False(t, g.retired[q], "the members of posting %d, retired, are kept", q)
		if h.keptOf(uint32(q)) == nil {
			continue
		}
		var dp diskPosting
		require.NoError(t, g.fetchMembers(uint32(q), &dp))
		require.Equal(t, dp.docIDs, k.docIDs, "posting %d", q)
		require.Equal(t, dp.codes, k.codes, "posting %d", q)
	}
	now, _, counted := h.keptHeap()
	require.Equal(t, heap, now, "the heap counted")
	require.Equal(t, postings, counted)
}

// The table by open addressing of the blocks gives what a map gives, through
// growth, overwrites and resets.
func TestHealIDTableIsAMap(t *testing.T) {
	t.Parallel()
	var table healIDTable
	want := map[uint32]int32{}
	for round := range 4 {
		table.reset()
		clear(want)
		for i := range 5000 * (round + 1) {
			k := uint32(i*7919+round) % 20011
			table.put(k, int32(i))
			want[k] = int32(i)
		}
		for k := range uint32(20011) {
			v, found := table.get(k)
			w, wanted := want[k]
			require.Equal(t, wanted, found, "key %d", k)
			require.Equal(t, w, v, "key %d", k)
		}
	}
	table.reset()
	_, found := table.get(0)
	require.False(t, found, "empty after a reset")
}

// The cost of one block's load, with the fast path and without it: a block
// of eight postings of a healed index loads them all, again and again, with
// the index held as a search holds it, nothing next to it. With the fast path
// the members come from memory after the first load. Off unless
// PE_HEAL_LOAD_COST is set: it measures, and checks nothing.
func TestHealBlockLoadCost(t *testing.T) {
	if os.Getenv("PE_HEAL_LOAD_COST") == "" {
		t.Skip("PE_HEAL_LOAD_COST not set")
	}
	const base, arrivals = 900, 150
	const total = base + arrivals
	for _, slow := range []bool{false, true} {
		f := newVotesFixture(t, total, base, healConfig{noFastPath: slow})
		f.add(t, 0, total)
		f.healed(t, "healed")
		p := f.index
		g := p.g
		h := g.heal
		h.cfg.verifyKept = false
		var posts []uint32
		for q := range g.retired {
			if !g.retired[q] && len(posts) < 8 {
				posts = append(posts, uint32(q))
			}
		}
		members := 0
		load := func() {
			p.mu.RLock()
			defer p.mu.RUnlock()
			b := h.newBlock(healByCentroid)
			b.posts = append(b.posts, posts...)
			_, err := b.loadSome(len(posts))
			require.NoError(t, err)
			members = len(b.doc)
			h.putBlock(b)
		}
		load()
		allocs := testing.AllocsPerRun(200, load)
		const runs = 2000
		start := time.Now()
		for range runs {
			load()
		}
		took := time.Since(start) / runs
		t.Logf("noFastPath %v: a load of %d postings, %d members: %s, %.0f allocations", slow, len(posts), members, took,
			allocs)
	}
}
