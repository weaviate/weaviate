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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// formedBlocks keeps, of every block of the centroids or of the votes a
// healing forms (healConfig.formed), its seed, the size it was picked with
// and how many postings it has.
type formedBlocks struct {
	mu     sync.Mutex
	seeds  []uint32
	sizes  []int
	counts []int
}

func (f *formedBlocks) hook(size int, posts []uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seeds = append(f.seeds, posts[0])
	f.sizes = append(f.sizes, size)
	f.counts = append(f.counts, len(posts))
}

// since returns, of the blocks formed from the i-th on, how many were picked
// with each size and the most postings one has, and how many blocks were
// formed in all.
func (f *formedBlocks) since(i int) (sizes map[int]int, most, formed int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sizes = map[int]int{}
	for j := i; j < len(f.sizes); j++ {
		sizes[f.sizes[j]]++
		most = max(most, f.counts[j])
	}
	return sizes, most, len(f.sizes)
}

// over returns the blocks with more postings than they were picked with, as
// "size/count".
func (f *formedBlocks) over() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for j := range f.sizes {
		if f.counts[j] > f.sizes[j] {
			out = append(out, fmt.Sprintf("%d/%d", f.sizes[j], f.counts[j]))
		}
	}
	return out
}

// constructionTotal is the vectors of the tests of the size of the blocks:
// enough postings for a block of the default size to fill.
const constructionTotal = brakeBase + 1600

// newConstructionFixture is a fixture that heals by blocks of the votes with
// the size left to the class, opened with the given constructionPostings, as
// a shard opens the index of a class that says it.
func newConstructionFixture(t *testing.T, postings int, heal healConfig) *persistentFixture {
	t.Helper()
	f := newHealFixture(t, constructionTotal, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	if postings != f.uc.ConstructionPostings {
		f.close(t)
		f.uc.ConstructionPostings = postings
		f.open(t)
	}
	return f
}

// withPostings is the class of the fixture with the given constructionPostings.
func withPostings(f *persistentFixture, postings int) ent.UserConfig {
	uc := f.uc
	uc.ConstructionPostings = postings
	return uc
}

// healSize is the size of the blocks the healing of the index picks now, -1
// with no index grown yet.
func healSize(f *persistentFixture) int {
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	if f.index.g == nil {
		return -1
	}
	return f.index.g.heal.blockSize()
}

// changePostings changes constructionPostings of the class, as the schema
// does, and keeps it in the fixture: the class a shard opens the index with.
func changePostings(t *testing.T, f *persistentFixture, postings int) {
	t.Helper()
	uc := withPostings(f, postings)
	require.NoError(t, f.index.UpdateUserConfig(uc, func() {}))
	f.uc = uc
}

// The blocks of the healing have the postings the class says
// (constructionPostings): every block is picked with that size, none has more
// postings, and the largest have that many. A class of 8 heals by blocks of 8
// postings, where the default forms blocks of 12.
func TestPersistentConstructionPostingsSizeTheBlocks(t *testing.T) {
	t.Parallel()
	for _, postings := range []int{ent.DefaultConstructionPostings, 8, 4, ent.MinimumConstructionPostings} {
		t.Run(fmt.Sprintf("%d postings", postings), func(t *testing.T) {
			t.Parallel()
			var formed formedBlocks
			f := newConstructionFixture(t, postings, healConfig{formed: formed.hook})
			assert.Equal(t, postings, f.index.cfg.blockHeal.blockPostings,
				"the size the index says it heals with (logHealOn)")
			f.add(t, 0, constructionTotal)
			f.healed(t, "healed")
			sizes, most, _ := formed.since(0)
			require.Equal(t, []int{postings}, slices.Sorted(maps.Keys(sizes)),
				"every block picked with the size of the class")
			assert.Equal(t, postings, most, "the largest blocks have the postings of the class")
			assert.Empty(t, formed.over(), "blocks with more postings than they were picked with")
		})
	}
}

// A class that does not say constructionPostings heals by blocks of 12
// postings: the default of the class, as the schema gives it to the index,
// and what the healing opens with.
func TestPersistentConstructionPostingsDefault(t *testing.T) {
	t.Parallel()
	var formed formedBlocks
	f := newHealFixture(t, constructionTotal, healConfig{formed: formed.hook},
		func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	require.Equal(t, 12, f.uc.ConstructionPostings, "the default of the class")
	assert.Equal(t, 12, f.index.cfg.blockHeal.blockPostings, "the size the index says it heals with (logHealOn)")
	f.add(t, 0, constructionTotal)
	f.healed(t, "healed")
	assert.Equal(t, 12, healSize(f), "the size the healing picks with")
	sizes, most, _ := formed.since(0)
	require.Equal(t, []int{12}, slices.Sorted(maps.Keys(sizes)), "every block picked with the default")
	assert.Equal(t, 12, most, "the largest blocks have the postings of the default")
	assert.Empty(t, formed.over(), "blocks with more postings than they were picked with")
}

// A change of constructionPostings applies to the blocks the healing forms
// from then on, without opening the index again: to the healing open, to the
// one an index not grown yet opens with, and to the one it opens with after a
// restart, as the class says it. A size the healing cannot form is refused,
// and leaves the size as it was. A config that sizes its blocks itself keeps
// them.
func TestPersistentConstructionPostingsChange(t *testing.T) {
	t.Parallel()
	const half = brakeBase + (constructionTotal-brakeBase)/2

	t.Run("while it heals", func(t *testing.T) {
		t.Parallel()
		var formed formedBlocks
		f := newConstructionFixture(t, ent.DefaultConstructionPostings, healConfig{formed: formed.hook})
		f.add(t, 0, half)
		f.healed(t, "healed with the default")
		sizes, most, mark := formed.since(0)
		require.Equal(t, []int{ent.DefaultConstructionPostings}, slices.Sorted(maps.Keys(sizes)))
		require.Greater(t, most, 8, "blocks larger than those the class changes to")

		changePostings(t, f, 8)
		assert.Equal(t, 8, healSize(f))
		f.add(t, half, constructionTotal)
		f.healed(t, "healed after the change")
		sizes, most, mark = formed.since(mark)
		require.Equal(t, []int{8}, slices.Sorted(maps.Keys(sizes)), "every block picked after the change")
		assert.Equal(t, 8, most)

		err := f.index.UpdateUserConfig(withPostings(f, 33), func() {})
		require.ErrorContains(t, err, "constructionPostings is 33 but must be between 2 and 32")
		assert.Equal(t, 8, healSize(f), "a size refused changes nothing")
		f.index.mu.RLock()
		assert.Equal(t, 8, f.index.uc.ConstructionPostings)
		f.index.mu.RUnlock()

		f.close(t)
		f.open(t)
		assert.Equal(t, 8, healSize(f), "the size of the class, after a restart")
		changePostings(t, f, 4)
		assert.Equal(t, 4, healSize(f))
		_, _, after := formed.since(mark)
		assert.Equal(t, mark, after, "nothing formed meanwhile")
		assert.Empty(t, formed.over())
	})

	t.Run("before the index is grown", func(t *testing.T) {
		t.Parallel()
		var formed formedBlocks
		f := newConstructionFixture(t, ent.DefaultConstructionPostings, healConfig{formed: formed.hook})
		require.Equal(t, -1, healSize(f), "nothing added yet")
		changePostings(t, f, 8)
		f.add(t, 0, constructionTotal)
		f.healed(t, "healed")
		sizes, most, _ := formed.since(0)
		require.Equal(t, []int{8}, slices.Sorted(maps.Keys(sizes)))
		assert.Equal(t, 8, most)
		assert.Empty(t, formed.over())
	})

	t.Run("a config that sizes its blocks itself", func(t *testing.T) {
		t.Parallel()
		var formed formedBlocks
		f := newConstructionFixture(t, ent.DefaultConstructionPostings,
			healConfig{blockPostings: 4, formed: formed.hook})
		f.add(t, 0, half)
		changePostings(t, f, 8)
		f.add(t, half, constructionTotal)
		f.healed(t, "healed")
		sizes, _, _ := formed.since(0)
		require.Equal(t, []int{4}, slices.Sorted(maps.Keys(sizes)))
		assert.Empty(t, formed.over())
	})
}

// A block reads the size once, when it is picked: a change between the pick
// of a block of the votes and its composition leaves that block whole at the
// size it was picked with, and the blocks picked after it at the new size.
func TestPersistentConstructionPostingsChangeInABlock(t *testing.T) {
	t.Parallel()
	var formed formedBlocks
	var changed atomic.Bool
	var seed atomic.Uint32
	heal := healConfig{formed: formed.hook}
	heal.afterPrefetch = func(_ context.Context, b *healBlock) {
		// A block of the votes that is still counting them: picked, and not
		// composed yet.
		if b.voting && changed.CompareAndSwap(false, true) {
			seed.Store(b.posts[0])
			assert.Equal(t, 8, b.size)
			assert.NoError(t, b.h.setBlockPostings(4))
		}
	}
	f := newConstructionFixture(t, 8, heal)
	f.add(t, 0, constructionTotal)
	f.healed(t, "healed")
	require.True(t, changed.Load(), "a block of the votes counted them")

	formed.mu.Lock()
	defer formed.mu.Unlock()
	at := slices.Index(formed.seeds, seed.Load())
	for at >= 0 && formed.sizes[at] != 8 {
		// The same seed in a block picked before.
		next := slices.Index(formed.seeds[at+1:], seed.Load())
		if next < 0 {
			at = -1
			break
		}
		at += 1 + next
	}
	require.GreaterOrEqual(t, at, 0, "the block changed in was formed")
	assert.Greater(t, formed.counts[at], 4, "the block changed in has the postings of its pick")
	assert.LessOrEqual(t, formed.counts[at], 8)
	for j := at + 1; j < len(formed.sizes); j++ {
		assert.Equal(t, 4, formed.sizes[j], "block %d, after the change", j)
		assert.LessOrEqual(t, formed.counts[j], 4, "block %d, after the change", j)
	}
}

// Changes of the class from another goroutine while the healing runs: every
// block is picked with a size the class had, and has at most the postings it
// was picked with. With the race detector, the healing reads the size the
// change writes without a race.
func TestPersistentConstructionPostingsChangeConcurrently(t *testing.T) {
	t.Parallel()
	var formed formedBlocks
	f := newConstructionFixture(t, 8, healConfig{formed: formed.hook})
	f.add(t, 0, constructionTotal)

	stop := make(chan struct{})
	changes := make(chan error, 1)
	class := f.uc
	enterrors.GoWrapper(func() {
		var err error
		for i := 0; err == nil; i++ {
			select {
			case <-stop:
				changes <- nil
				return
			default:
			}
			uc := class
			uc.ConstructionPostings = []int{16, 8}[i%2]
			err = f.index.UpdateUserConfig(uc, func() {})
			time.Sleep(200 * time.Microsecond)
		}
		changes <- err
	}, testLogger())
	_, err := f.index.healAll(persistentCtx())
	close(stop)
	require.NoError(t, err)
	require.NoError(t, <-changes)

	sizes, _, formedAll := formed.since(0)
	require.Positive(t, formedAll)
	for size := range sizes {
		assert.Contains(t, []int{8, 16}, size, "a block picked with a size the class never had")
	}
	assert.Empty(t, formed.over(), "blocks with more postings than they were picked with")
	changePostings(t, f, 8)
	f.healed(t, "healed")
}
