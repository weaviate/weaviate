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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// healBytesAndRowVersions reads the byte of the healing of every doc id and
// the version of the row of edges of every posting, with nobody writing.
func healBytesAndRowVersions(f *persistentFixture) (state []uint8, versions []uint32) {
	f.index.lockWrites()
	defer f.index.unlockWrites()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	if g.heal != nil {
		g.heal.mu.RLock()
		state = slices.Clone(g.heal.state)
		g.heal.mu.RUnlock()
	}
	return state, slices.Clone(g.rowVer)
}

// An index that heals by blocks changes two more of its files in place,
// through the journal: the byte of the healing of every doc id (heal.u8),
// whether its vector is recent and the holes of its list, and the version
// of the row of edges of every posting (rowver.u32), which a read of a row
// checks against the store. A backup copies both with the rest of what
// changes in place: the index it restores reads its rows, answers as the one
// the backup was taken of, and has the same vectors to heal. Without them
// the restored index stopped at the first row written again since the base
// ("rowver.u32 names version 0 of the row of edges of posting p, the store
// holds version 1"), and took every recent vector for healed: their lists
// stayed the provisional ones.
//
// The blocks the healing applies while the backup holds the index are in
// the journal it copies, which the restored index replays: applied before
// the flush of the buckets or after it, the restored index is the one of the
// copy.
//
// An index with no codes in memory does not heal by blocks: the test is of
// one with its routing codes in memory.
func TestPersistentBackupOfAnIndexThatHeals(t *testing.T) {
	t.Parallel()
	const (
		total = brakeBase + 400
		k     = 10
		steps = 3
	)
	tests := []struct {
		name string
		// healsAt is where blocks are applied while the backup holds the
		// index: "" for nowhere, "prepared" before the flush of the buckets,
		// "flushed" after it.
		healsAt string
	}{
		{name: "nothing applied while it is held"},
		{name: "blocks applied before the flush", healsAt: "prepared"},
		{name: "blocks applied after the flush", healsAt: "flushed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Nothing heals but what the inserts cross in line and the steps
			// of the test: vectors are left to heal when the backup is taken.
			f := newHealFixture(t, total, healConfig{brakeEvery: 2}, func(cfg *PersistentConfig) {
				cfg.BaseSize = brakeBase
			})
			f.add(t, 0, total)
			require.NoError(t, f.index.Flush())

			heal := func() {
				before, _ := healBytesAndRowVersions(f)
				for range steps {
					_, err := f.index.healStep(persistentCtx())
					require.NoError(t, err)
				}
				after, _ := healBytesAndRowVersions(f)
				require.NotEqual(t, before, after, "the steps healed vectors")
			}
			var prepared, flushed func()
			switch tt.healsAt {
			case "prepared":
				prepared = heal
			case "flushed":
				flushed = heal
			}
			cut := f.backup(t, k, prepared, flushed)
			state, versions := healBytesAndRowVersions(f)
			require.NotEmpty(t, state, "the index heals by blocks")
			require.True(t, slices.ContainsFunc(state, func(b uint8) bool { return b != 0 }),
				"vectors left to heal when the backup is taken")
			require.True(t, slices.ContainsFunc(versions, func(v uint32) bool { return v > 0 }),
				"rows of edges written again since the base")

			c := f.restored(t, cut)
			gotState, gotVersions := healBytesAndRowVersions(c)
			assert.Equal(t, state, gotState, "the bytes of the healing of the restored index")
			assert.Equal(t, versions, gotVersions, "the versions of the rows of the restored index")
			assert.Equal(t, cut.answers, c.searched(t, k), "the restored index answers as the one of the backup")
		})
	}
}

// What changes in place is copied at one point between two writes of the
// index (SnapshotMutableFiles). The applies of the healing write next to the
// searches and to whoever holds writeMu: with healWrites held for reading
// (grow_heal_locks.go). The copy takes healWrites too (lockWrites), so it
// waits for the apply of a block in flight, and no apply starts until it is
// done. Holding writeMu alone, it synced the journal and the meta, and copied
// them, while a worker wrote them: a copy could hold half an apply, and the
// race detector met the two.
func TestPersistentBackupWaitsForTheApplyOfABlock(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = brakeBase + 160
	var armed atomic.Bool
	held := make(chan struct{})
	release := make(chan struct{})
	heal := healConfig{form: healFormCentroids, blockPostings: 2, loose: true}
	heal.holdingPostings = func([]uint32) {
		if armed.CompareAndSwap(true, false) {
			close(held)
			<-release
		}
	}
	f := newHealFixture(t, total, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	f.add(t, 0, total)
	stats, on := f.index.healStats()
	require.True(t, on)
	require.Positive(t, stats.OpenPostings, "postings left to heal")
	var once sync.Once
	let := func() { once.Do(func() { close(release) }) }
	defer let()

	require.NoError(t, f.index.PrepareForBackup(ctx))
	armed.Store(true)
	stepped := make(chan error, 1)
	enterrors.GoWrapper(func() {
		_, err := f.index.healStep(ctx)
		stepped <- err
	}, testLogger())
	select {
	case <-held:
	case <-time.After(panicWait):
		t.Fatal("no block came to be applied")
	}

	staging := t.TempDir()
	copied := make(chan error, 1)
	enterrors.GoWrapper(func() {
		_, err := f.index.SnapshotMutableFiles(context.Background(), f.root, stagedUnder(staging))
		copied <- err
	}, testLogger())
	select {
	case err := <-copied:
		let()
		require.NoError(t, <-stepped)
		t.Fatalf("the files were copied while a block was being applied (error: %v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	let()
	require.NoError(t, <-stepped, "the apply of the block")
	require.NoError(t, <-copied, "the copy, once the apply is done")
	require.NoError(t, f.index.ResumeAfterBackup(ctx))
}
