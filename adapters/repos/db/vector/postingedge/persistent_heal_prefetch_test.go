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
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// healPrefetchCounted checks the counts of the rows the blocks read with no
// lock held (grow_heal_prefetch.go). With those reads on, the blocks used
// some, every read either went or was used, planned or not: a posting loaded,
// a seed whose votes started, a row of the votes; none of them was read
// under the lock for want of a plan, and none failed with nothing written in
// between. A posting loaded whose members the healing kept in memory looks
// for its row of edges alone, and a seed whose members it kept looks for
// nothing (grow_heal_kept.go). With them off there are none.
func healPrefetchCounted(t *testing.T, s growHealStats, on bool) {
	t.Helper()
	looked := s.PrefetchHits + s.PrefetchMisses + s.PrefetchUnread + s.PrefetchUnplanned
	if !on {
		assert.Zero(t, looked+s.PrefetchUnused, "rows read with no lock held, with those reads off")
		assert.Zero(t, s.PrefetchWasted.N)
		assert.Zero(t, s.PrefetchTime)
		return
	}
	assert.Positive(t, s.PrefetchHits, "rows read with no lock held and used")
	assert.Positive(t, s.PrefetchTime)
	assert.Zero(t, s.PrefetchUnplanned, "rows read under the lock with nothing planned")
	assert.Zero(t, s.PrefetchUnread, "reads with no lock held that failed with nothing written")
	assert.Equal(t, s.MemberRowReads.N+s.VoteRows.N+s.KeptHits-s.KeptSeedHits, looked,
		"every posting loaded, every seed whose votes started and every row of the votes looked for its read")
	assert.LessOrEqual(t, s.PrefetchWasted.N, s.PrefetchMisses+s.PrefetchUnused)
}

// prefetchCheck checks, at the end of a hold of a block, under that hold,
// what the hold took of the rows of the index against what the index holds
// now: the members, their codes and their edges of the postings it loaded,
// the voters of its seed, and the lists its votes took. loaded, voteRead and
// started are what the block had loaded, of the rows of its votes, and
// whether its votes had started, before the hold.
func prefetchCheck(g *growIndex, b *healBlock, loaded, voteRead int, started bool) error {
	for j := loaded; j < b.loaded; j++ {
		p := b.posts[j]
		var dp diskPosting
		if err := g.fetchMembers(p, &dp); err != nil {
			return err
		}
		if err := g.fetchLists(p, &dp); err != nil {
			return err
		}
		if err := g.joinLists(p, &dp); err != nil {
			return err
		}
		from, to := b.start[j], b.start[j+1]
		if int(to-from) != len(dp.docIDs) {
			return errors.Errorf("posting %d: the block loaded %d members, the index holds %d", p, to-from, len(dp.docIDs))
		}
		for i, docID := range dp.docIDs {
			place := from + int32(i)
			switch {
			case uint64(b.doc[place]) != docID:
				return errors.Errorf("posting %d: member %d is doc %d in the block, doc %d in the index", p, i, b.doc[place], docID)
			case !slices.Equal(b.code(place), dp.codes[i*b.words:(i+1)*b.words]):
				return errors.Errorf("posting %d: the code of doc %d", p, docID)
			case !slices.Equal(b.list(place), dp.edgesOfMember(i)):
				return errors.Errorf("posting %d: doc %d has edges %v in the block, %v in the index", p, docID, b.list(place),
					dp.edgesOfMember(i))
			}
		}
	}
	if !b.voteStarted {
		return nil
	}
	h := g.heal
	seed := b.posts[0]
	if !started {
		var dp diskPosting
		if err := g.fetchMembers(seed, &dp); err != nil {
			return err
		}
		var voters []uint32
		for _, docID := range dp.docIDs {
			if g.holds(docID) && h.state[docID]&healRecentBit != 0 {
				voters = append(voters, uint32(docID))
			}
		}
		if !slices.Equal(voters, b.voters) {
			return errors.Errorf("the seed %d has voters %v in the block, %v in the index", seed, b.voters, voters)
		}
	}
	for _, q := range b.voteRows[voteRead:b.voteRead] {
		if int(q) >= len(g.retired) || g.retired[q] {
			continue
		}
		_, ids, lists, err := g.readEdges(q)
		if err != nil {
			return err
		}
		for i, docID := range ids {
			if !b.voteIsWanted(uint32(docID)) {
				continue
			}
			if list := b.voteListOf(uint32(docID)); !slices.Equal(list, lists[i]) {
				return errors.Errorf("the votes took %v for doc %d of posting %d, the index holds %v", list, docID, q, lists[i])
			}
		}
	}
	return nil
}

// prefetchRun crosses one block with the index held as the workers hold it,
// checking every hold that reads (prefetchCheck): the block of the last read
// with no lock held is the one that runs. It tells whether there was a block.
func prefetchRun(t *testing.T, f *persistentFixture, last **healBlock) bool {
	t.Helper()
	p := f.index
	g := p.g
	*last = nil
	read := func(do func() error) error {
		p.mu.RLock()
		defer p.mu.RUnlock()
		b := *last
		var (
			loaded, voteRead int
			started          bool
		)
		if b != nil {
			loaded, voteRead, started = b.loaded, b.voteRead, b.voteStarted
		}
		if err := do(); err != nil {
			return err
		}
		if b != nil {
			return prefetchCheck(g, b, loaded, voteRead, started)
		}
		return nil
	}
	write := func(do func() error) error {
		p.lockWrites()
		defer p.unlockWrites()
		p.mu.Lock()
		defer p.mu.Unlock()
		p.dirty = true
		return do()
	}
	worked, err := g.heal.run(persistentCtx(), read, write)
	require.NoError(t, err)
	return worked
}

// What a block planned to read with no lock held, by kind: the rows of the
// postings it loads, the row of members of its seed, or the rows of edges of
// its votes. The caller holds nothing.
const (
	plannedLoads = iota
	plannedSeed
	plannedVotes
)

// planned returns the postings of the given kind the block read with no lock
// held, nil if what it read is of another kind. A posting it loads whose
// members the healing keeps has its row of edges alone read, as a row of the
// votes: the block is not voting then.
func planned(b *healBlock, kind int) []*healPre {
	var out []*healPre
	for i := range b.preN {
		pre := &b.pre[i]
		var of int
		switch {
		case pre.what == healPreMembers|healPreRow:
			of = plannedLoads
		case pre.what == healPreMembers:
			of = plannedSeed
		case b.voting:
			of = plannedVotes
		default:
			of = plannedLoads
		}
		if of == kind && pre.read {
			out = append(out, pre)
		}
	}
	return out
}

// plannedMembers returns the members of a posting the block planned to read:
// those it read with no lock held, or, of a posting it loads whose members the
// healing keeps, those of its row; none for a row of the votes. The caller
// holds what a search holds.
func plannedMembers(t *testing.T, g *growIndex, b *healBlock, pre *healPre) []uint64 {
	t.Helper()
	switch {
	case pre.what&healPreMembers != 0:
		return pre.dp.docIDs
	case b.voting:
		return nil
	}
	var dp diskPosting
	require.NoError(t, g.fetchMembers(pre.p, &dp))
	return dp.docIDs
}

// writeWaitingRow writes, as a write of the index would, the row of edges of
// a posting the block read of the given kind that has a member the block
// takes the list of (every member of a posting it loads, the old vectors its
// votes want of a row of the votes) whose list waits in memory and is not
// the one in the row read: the row written has it, and what waited goes. It
// checks that the row read is then not what the store holds, and that
// nothing waits over it: the block would take the list of the row read for
// that member if it took the row. It tells whether there was such a posting.
func writeWaitingRow(t *testing.T, f *persistentFixture, b *healBlock, kind int) bool {
	t.Helper()
	p := f.index
	g := p.g
	var (
		q    uint32
		read []byte
	)
	// differs tells whether the list of the member waits, and is not that of
	// the row read.
	differs := func(pre *healPre, pend *growPending, docID uint64) bool {
		if kind == plannedVotes {
			if !b.voteIsWanted(uint32(docID)) {
				return false
			}
		}
		row := &pre.dp.row
		at := slices.Index(row.ids, uint32(docID))
		list, _ := pend.listOf(docID)
		return at < 0 || !slices.Equal(list, row.edges[row.start[at]:row.start[at+1]])
	}
	// Released by a defer: a failure in the look would otherwise leave the
	// index held, and the close of the fixture would wait for it for ever.
	found := func() bool {
		p.mu.RLock()
		defer p.mu.RUnlock()
		for _, pre := range planned(b, kind) {
			pend := g.pending[pre.p]
			if pend == nil {
				continue
			}
			for _, docID := range pend.order {
				if differs(pre, pend, docID) {
					q, read = pre.p, slices.Clone(pre.dp.block)
					return true
				}
			}
		}
		return false
	}()
	if !found {
		return false
	}
	p.lockWrites()
	p.mu.Lock()
	err := g.step(func() error { return g.writeRow(q, &g.stats.RowWritesFull) })
	p.dirty = true
	now, getErr := g.getRow(q)
	pend := g.pending[q]
	p.mu.Unlock()
	p.unlockWrites()
	require.NoError(t, err)
	require.NoError(t, getErr)
	require.NotEqual(t, read, now, "the row of posting %d is written again", q)
	require.Nil(t, pend, "and nothing of posting %d waits over it", q)
	return true
}

// arriveIn adds vectors near the members of a posting the block read of the
// given kind, one at a time, until one arrives in it: its row of members is
// written, and it has one member more. It passes over a posting with no room
// for one more without a split, and tells whether there was one with room.
func arriveIn(t *testing.T, f *persistentFixture, b *healBlock, kind int, next *uint64) bool {
	t.Helper()
	p := f.index
	g := p.g
	var (
		q       uint32
		members []uint64
	)
	p.mu.RLock()
	for _, pre := range planned(b, kind) {
		if int(g.size[pre.p])+2 >= g.meta.Threshold {
			continue
		}
		for _, docID := range plannedMembers(t, g, b, pre) {
			if docID < uint64(len(f.vectors)) {
				members = append(members, docID)
			}
		}
		if len(members) > 0 {
			q = pre.p
			break
		}
	}
	p.mu.RUnlock()
	if len(members) == 0 {
		return false
	}
	for try := range 16 {
		docID := *next
		*next++
		more := near(f.vectors[members[try%len(members)]], 1, docID)
		require.NoError(t, p.AddBatch(persistentCtx(), []uint64{docID}, more))
		p.mu.RLock()
		in := g.st.side.postingOf[docID] == q
		p.mu.RUnlock()
		if in {
			return true
		}
	}
	require.Failf(t, "no arrival", "no vector next to a member of posting %d went to it", q)
	return false
}

// splitOne adds vectors near the members of a posting the block read of the
// given kind, ten at a time, until it is split. It passes over the seed of
// the votes, and tells whether there was a posting to split.
func splitOne(t *testing.T, f *persistentFixture, b *healBlock, kind int, next *uint64) bool {
	t.Helper()
	p := f.index
	g := p.g
	var (
		q       uint32
		members []uint64
	)
	p.mu.RLock()
	for _, pre := range planned(b, kind) {
		if kind == plannedVotes && pre.p == b.posts[0] {
			continue
		}
		for _, docID := range plannedMembers(t, g, b, pre) {
			if docID < uint64(len(f.vectors)) {
				members = append(members, docID)
			}
		}
		if kind == plannedVotes {
			// A row of edges alone: its members are those of the row.
			for _, id := range pre.dp.row.ids {
				if uint64(id) < uint64(len(f.vectors)) {
					members = append(members, uint64(id))
				}
			}
		}
		if len(members) > 0 {
			q = pre.p
			break
		}
	}
	p.mu.RUnlock()
	if len(members) == 0 {
		return false
	}
	for round := 0; ; round++ {
		p.mu.RLock()
		retired := g.retired[q]
		p.mu.RUnlock()
		if retired {
			return true
		}
		require.Less(t, round, 60, "posting %d does not split", q)
		more := make([][]float32, 10)
		for i := range more {
			more[i] = near(f.vectors[members[(10*round+i)%len(members)]], 1, *next+uint64(i))[0]
		}
		require.NoError(t, p.AddBatch(persistentCtx(), sequentialIDs(len(more), *next), more))
		*next += uint64(len(more))
	}
}

// cleanOne marks deleted every member of a posting the block loads, the seed
// last, and has the cleanup take them out: the posting is retired.
func cleanOne(t *testing.T, f *persistentFixture, b *healBlock) bool {
	t.Helper()
	p := f.index
	pres := planned(b, plannedLoads)
	if len(pres) == 0 {
		return false
	}
	pre := pres[len(pres)-1]
	q := pre.p
	p.mu.RLock()
	var victims []uint64
	for _, docID := range plannedMembers(t, p.g, b, pre) {
		if p.g.holds(docID) {
			victims = append(victims, docID)
		}
	}
	p.mu.RUnlock()
	require.NotEmpty(t, victims)
	require.NoError(t, p.Delete(victims...))
	require.NoError(t, p.clean(persistentCtx()))
	p.mu.RLock()
	retired := p.g.retired[q]
	p.mu.RUnlock()
	require.True(t, retired, "posting %d, with no member left, is retired", q)
	return true
}

// A block reads the rows of the postings it loads, and of its votes, with no
// lock held between two holds, and uses them in the next hold if they were
// not written in between. Whatever is written in between, every hold took of
// the rows exactly what the index holds then, under that same hold: the rows
// read, if nothing was written, with what waits over them; the rows read
// again otherwise. Written in between: a row of edges, written whole with what
// waited over it (the rows read, with what waits after the write, would have
// lost those lists); a vector that arrives, which writes the row of members.
// A posting the block loads that is split, or retired by the cleanup, drops
// the block, as it did; one of its votes that is split is passed over, and
// its row is not used.
func TestPersistentHealPrefetchUsesOnlyWhatWasNotWritten(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	tests := []struct {
		name string
		// act writes between a read with no lock held and its use, and tells
		// whether it did: the block may have read nothing it acts on.
		act func(t *testing.T, f *persistentFixture, b *healBlock, next *uint64) bool
		// miss tells that the use finds the rows written, dropped that the
		// block is dropped, and unused that a row read is not used.
		miss, dropped, unused bool
	}{
		{
			name: "nothing",
			act:  func(*testing.T, *persistentFixture, *healBlock, *uint64) bool { return true },
		},
		{
			name: "the row of edges of a posting it loads", miss: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, _ *uint64) bool {
				return writeWaitingRow(t, f, b, plannedLoads)
			},
		},
		{
			name: "the row of edges of a posting of its votes", miss: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, _ *uint64) bool {
				return writeWaitingRow(t, f, b, plannedVotes)
			},
		},
		{
			name: "a vector arrives in a posting it loads", miss: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, next *uint64) bool {
				return arriveIn(t, f, b, plannedLoads, next)
			},
		},
		{
			name: "a vector arrives in the seed of its votes", miss: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, next *uint64) bool {
				return arriveIn(t, f, b, plannedSeed, next)
			},
		},
		{
			name: "a posting it loads is split", dropped: true, unused: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, next *uint64) bool {
				return splitOne(t, f, b, plannedLoads, next)
			},
		},
		{
			name: "a posting it loads is retired by the cleanup", dropped: true, unused: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, _ *uint64) bool {
				return cleanOne(t, f, b)
			},
		},
		{
			name: "a posting of its votes is split", unused: true,
			act: func(t *testing.T, f *persistentFixture, b *healBlock, next *uint64) bool {
				return splitOne(t, f, b, plannedVotes, next)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var (
				f     *persistentFixture
				last  *healBlock
				acted bool
				next  = uint64(total)
			)
			heal := healConfig{afterPrefetch: func(_ context.Context, b *healBlock) {
				last = b
				if !acted && f != nil {
					acted = test.act(t, f, b, &next)
				}
			}}
			created := newVotesFixture(t, total, base, heal)
			created.add(t, 0, total)
			f = created
			var was, now growHealStats
			for block := 0; !acted; block++ {
				require.Less(t, block, 200, "no block read what the test writes in between")
				was, _ = f.index.healStats()
				require.True(t, prefetchRun(t, f, &last), "a block")
				now, _ = f.index.healStats()
			}
			misses, hits := now.PrefetchMisses-was.PrefetchMisses, now.PrefetchHits-was.PrefetchHits
			unused := now.PrefetchUnused - was.PrefetchUnused
			assert.Zero(t, now.PrefetchUnplanned, "rows read under the lock with nothing planned")
			assert.Zero(t, now.PrefetchUnread, "reads with no lock held that failed with nothing written")
			if test.miss {
				assert.Positive(t, misses, "the rows written in between are read again")
			} else if !test.dropped {
				assert.Zero(t, misses)
			}
			if test.unused {
				assert.Positive(t, unused, "a row read and not used")
			}
			if test.dropped {
				assert.EqualValues(t, 1, now.BlocksAborted-was.BlocksAborted, "the block was dropped")
				assert.Equal(t, was.Blocks, now.Blocks)
			} else {
				assert.Equal(t, was.BlocksAborted, now.BlocksAborted, "no block was dropped")
				assert.Positive(t, hits, "rows read with no lock held and used")
			}
			t.Logf("the block that met it: %d hits, %d misses, %d read and not used; %d blocks before it", hits, misses,
				unused, now.Blocks)

			// What the block left is an index, and it heals to the end, with
			// every block checked.
			f.covered(t, "after the block")
			f.healChecked(t, "after the block")
			for block := 0; prefetchRun(t, f, &last); block++ {
				require.Less(t, block, 2000, "the index does not heal")
			}
			stats := f.healed(t, "healed")
			healPrefetchCounted(t, stats, true)
			f.exactLists(t, "healed", f.healView(t), base)
		})
	}
}

// The index closes next to a block that reads with no lock held, as one a
// caller crosses while it waits for the brake may: the close holds every
// lock of the index, and not the one of those reads. It waits for a read in
// flight before it closes the buckets the read reads, which the store would
// otherwise unmap under it; and a block that reads after it reads nothing,
// and is stopped by its next hold.
func TestPersistentHealPrefetchNextToTheClose(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 60
	f := newVotesFixture(t, base+arrivals, base, healConfig{})
	f.add(t, 0, base+arrivals)
	p := f.index
	g := p.g
	ctx := persistentCtx()
	p.mu.RLock()
	b, err := g.heal.pickAny(ctx, nil)
	if err == nil && b != nil {
		b.planNext()
	}
	p.mu.RUnlock()
	require.NoError(t, err)
	require.NotNil(t, b, "a block")
	require.Positive(t, b.preN, "it plans a read")

	// A read in flight, as prefetch holds it.
	g.freeMu.RLock()
	var closed atomic.Bool
	done := make(chan error, 1)
	enterrors.GoWrapper(func() {
		err := p.Shutdown(context.Background())
		closed.Store(true)
		done <- err
	}, testLogger())
	time.Sleep(300 * time.Millisecond)
	assert.False(t, closed.Load(), "the index closed under a read in flight")
	g.freeMu.RUnlock()
	require.NoError(t, <-done)
	require.True(t, g.freeGone)

	b.prefetch(ctx)
	for _, pre := range b.pre[:b.preN] {
		assert.False(t, pre.read, "posting %d read from a closed index", pre.p)
	}
}

// The index heals to the same lists, with the same work, whether its blocks
// read their rows with no lock held or under it: in every form, the blocks of
// the votes, of the centroids, and those of the searches of the worker.
func TestPersistentHealPrefetchHealsTheSame(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 150
	const total = base + arrivals
	tests := []struct {
		name string
		heal healConfig
	}{
		{name: "the votes, the defaults"},
		{name: "the votes, blocks of 2, one posting a seed at most", heal: healConfig{blockPostings: 2, maxPairs: 1}},
		{name: "the centroids", heal: healConfig{form: healFormCentroids}},
		{name: "the searches of the worker", heal: healConfig{form: healFormCentroids, noCentroidBlocks: true, demandSearches: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var (
				before, after [2]healView
				stats         [2]growHealStats
			)
			for i, noPrefetch := range []bool{false, true} {
				heal := test.heal
				heal.noPrefetch = noPrefetch
				f := newVotesFixture(t, total, base, heal)
				f.add(t, 0, total)
				before[i] = f.healView(t)
				stats[i] = f.healed(t, "healed")
				after[i] = f.healView(t)
				f.exactLists(t, "healed", after[i], base)
			}
			require.Equal(t, before[0], before[1], "the two indexes are the same before they heal")
			require.Equal(t, after[0], after[1], "and heal to the same lists")
			healPrefetchCounted(t, stats[0], true)
			healPrefetchCounted(t, stats[1], false)
			on, off := stats[0], stats[1]
			assert.Zero(t, on.PrefetchMisses, "nothing is written between a read and its use")
			assert.Zero(t, on.PrefetchUnused)
			for name, counts := range map[string][2]int64{
				"blocks":           {on.Blocks, off.Blocks},
				"blocks dropped":   {on.BlocksAborted, off.BlocksAborted},
				"postings loaded":  {on.PostingsLoaded, off.PostingsLoaded},
				"rows read":        {on.RowsRead.N, off.RowsRead.N},
				"bytes of rows":    {on.RowsRead.Bytes, off.RowsRead.Bytes},
				"rows of votes":    {on.VoteRows.N, off.VoteRows.N},
				"bytes of votes":   {on.VoteRows.Bytes, off.VoteRows.Bytes},
				"vote entries":     {on.VoteFirstHop + on.VoteSecondHop, off.VoteFirstHop + off.VoteSecondHop},
				"exact distances":  {on.ExactDistances, off.ExactDistances},
				"entries":          {on.Entered, off.Entered},
				"settled":          {on.SettledVectors, off.SettledVectors},
				"demand healed":    {on.DemandHealed, off.DemandHealed},
				"lists written":    {on.ListsWritten.N, off.ListsWritten.N},
				"completions":      {on.Completions, off.Completions},
				"vectors read":     {on.VectorsRead.N, off.VectorsRead.N},
				"distances listed": {on.DistsRead.N, off.DistsRead.N},
			} {
				assert.Equal(t, counts[1], counts[0], name)
			}
			t.Logf("%d blocks, %d postings loaded, %d rows of votes; %d rows read with no lock held and used, in %s",
				on.Blocks, on.PostingsLoaded, on.VoteRows.N, on.PrefetchHits, on.PrefetchTime)
		})
	}
}

// A read with no lock held that asks for a version of a row the store has
// dropped fails, and the failure stays in prefetch: the posting is "not
// read", and the block reads it under the lock.
func TestPersistentHealPrefetchOfADroppedRowVersionIsNotRead(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 60
	f := newVotesFixture(t, base+arrivals, base, healConfig{})
	f.add(t, 0, base+arrivals)
	p := f.index
	g := p.g
	ctx := persistentCtx()
	p.mu.RLock()
	b, err := g.heal.pickAny(ctx, nil)
	p.mu.RUnlock()
	require.NoError(t, err)
	require.NotNil(t, b, "a block")

	p.mu.RLock()
	b.dropPlan()
	for q := range uint32(len(g.retired)) {
		if !g.retired[q] && g.rowVerOf(q) > 0 {
			b.plan(q, healPreRow)
			break
		}
	}
	p.mu.RUnlock()
	require.Equal(t, 1, b.preN, "a posting whose row was rewritten")
	dropped := &b.pre[0]

	// The version it asks for is one the store does not hold: the store
	// drops the versions before the one the index keeps, and the read was
	// planned before the index moved on.
	dropped.ver += 1000
	_, err = g.getRowFree(dropped.p, true, dropped.ver)
	require.ErrorContains(t, err, "holds no row of edges")

	b.prefetch(ctx)
	assert.False(t, dropped.read, "the row of a dropped version is not read")
	p.mu.RLock()
	defer p.mu.RUnlock()
	require.Nil(t, b.prefetched(dropped.p, healPreRow))
	assert.EqualValues(t, 1, b.stats.PrefetchUnread)
}

// A block of the healing that uses a row of edges it read with no lock held
// checks it, at the first use of the posting, as a read under the lock does.
func TestPersistentHealPrefetchChecksTheRowVersion(t *testing.T) {
	t.Parallel()
	const base, arrivals = 900, 60
	f := newVotesFixture(t, base+arrivals, base, healConfig{})
	f.add(t, 0, base+arrivals)
	p := f.index
	g := p.g
	ctx := persistentCtx()
	p.mu.RLock()
	b, err := g.heal.pickAny(ctx, nil)
	p.mu.RUnlock()
	require.NoError(t, err)
	require.NotNil(t, b, "a block")

	p.mu.Lock()
	q, ver := uint32(0), uint32(0)
	for q = range uint32(len(g.retired)) {
		if ver = g.rowVerOf(q); !g.retired[q] && ver > 0 {
			break
		}
	}
	require.Positive(t, ver, "a posting with a row")
	row, err := g.getRow(q)
	require.NoError(t, err)
	// The file behind the store: the store holds the version after the one
	// the index names, and the posting is not checked yet.
	require.NoError(t, g.postings.Bucket.SetAdd(rowKey(q, ver+1), [][]byte{rewritten(row, 1)}))
	g.rowChecked[q] = 0
	b.dropPlan()
	b.plan(q, healPreRow)
	p.mu.Unlock()

	b.prefetch(ctx)
	require.True(t, b.pre[0].read, "the row of the version the index names is read")
	p.mu.RLock()
	defer p.mu.RUnlock()
	g.heal.stripes.rlockPosting(q)
	defer g.heal.stripes.runlockPosting(q)
	err = b.voteRow(q)
	require.ErrorContains(t, err, fmt.Sprintf("STOP: rowver.u32 names version %d of the row of edges of posting %d, the store holds version %d",
		ver, q, ver+1))
	require.EqualValues(t, 0, b.stats.PrefetchHits)
}
