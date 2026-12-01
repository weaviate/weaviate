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

package hnsw

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw/packedconn"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

// AcornFilterRatio is the server default, so an allow list well under 40% of
// the seeded vectors keeps these searches on the ACORN path.
func newSeededIndex(t *testing.T, id string, vectors [][]float32, seed int, filterStrategy string) *hnsw {
	t.Helper()

	ctx := context.Background()
	store := testinghelpers.NewDummyStore(t)
	t.Cleanup(func() { store.Shutdown(ctx) })

	index, err := New(Config{
		RootPath:              t.TempDir(),
		ID:                    id,
		MakeCommitLoggerThunk: MakeNoopCommitLogger,
		DistanceProvider:      distancer.NewCosineDistanceProvider(),
		AllocChecker:          memwatch.NewDummyMonitor(),
		VectorForIDThunk: func(ctx context.Context, id uint64) ([]float32, error) {
			return vectors[int(id)], nil
		},
		GetViewThunk:                 func() common.BucketView { return &noopBucketView{} },
		TempVectorForIDWithViewThunk: TempVectorForIDWithViewThunk(vectors),
		AcornFilterRatio:             0.4,
	}, ent.UserConfig{
		MaxConnections:        16,
		EFConstruction:        32,
		EF:                    32,
		VectorCacheMaxObjects: 100000,
		FilterStrategy:        filterStrategy,
	}, cyclemanager.NewCallbackGroupNoop(), store)
	require.Nil(t, err)
	t.Cleanup(func() { index.Shutdown(ctx) })

	for id := uint64(0); id < uint64(seed); id++ {
		require.Nil(t, index.Add(ctx, id, vectors[id]))
	}

	return index
}

// Pins the unsynchronized neighbor read of
// https://github.com/weaviate/weaviate/issues/12935. Needs -race: a torn read
// only sometimes panics on its own.
func TestSearchConcurrentWithConnectionUpdates(t *testing.T) {
	tests := []struct {
		name           string
		filterStrategy string
	}{
		{name: "acorn", filterStrategy: ent.FilterStrategyAcorn},
		{name: "sweeping", filterStrategy: ent.FilterStrategySweeping},
	}

	const (
		seeded  = 400
		inserts = 400
		readers = 4
		writers = 4
		deletes = 40
	)

	ctx := context.Background()
	vectors, queries := testinghelpers.RandomVecs(seeded+inserts, 1, 8)

	// every tenth id, keeping the allow list under AcornFilterRatio so the
	// search picks ACORN over RRE
	allowed := make([]uint64, 0, seeded/10)
	for id := uint64(0); id < seeded; id += 10 {
		allowed = append(allowed, id)
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			index := newSeededIndex(t, "acorn-neighbor-locking", vectors, seeded, test.filterStrategy)

			errs := make(chan error, readers+writers+1)
			stopReaders := make(chan struct{})

			var writersWg sync.WaitGroup
			for w := 0; w < writers; w++ {
				writersWg.Add(1)
				go func(w int) {
					defer writersWg.Done()
					for id := uint64(seeded + w); id < seeded+inserts; id += writers {
						if err := index.Add(ctx, id, vectors[id]); err != nil {
							errs <- err
							return
						}
					}
				}(w)
			}

			// Inserts alone only exercise InsertAtLayer. Tombstone cleanup
			// reassigns through ReplaceLayer, the writer that empties a layer
			// and produced the reported panic. Deleted ids stay outside the
			// allow list so the searches keep returning results.
			writersWg.Add(1)
			go func() {
				defer writersWg.Done()
				for i := 0; i < deletes; i++ {
					id := uint64(i*10 + 1)
					if err := index.Delete(id); err != nil {
						errs <- err
						return
					}
					if err := index.CleanUpTombstonedNodes(neverStop); err != nil {
						errs <- err
						return
					}
				}
			}()

			var readersWg sync.WaitGroup
			for r := 0; r < readers; r++ {
				readersWg.Add(1)
				go func() {
					defer readersWg.Done()
					for {
						select {
						case <-stopReaders:
							return
						default:
						}
						_, _, err := index.SearchByVector(ctx, queries[0], 10,
							helpers.NewAllowList(allowed...), nil)
						if err != nil {
							errs <- err
							return
						}
					}
				}()
			}

			writersWg.Wait()
			close(stopReaders)
			readersWg.Wait()
			close(errs)

			for err := range errs {
				require.NoError(t, err)
			}
		})
	}
}

// A search decodes connections while holding a vertex: the entrypoint, and each
// second-hop neighbor the ACORN expansion copies. That decode panics on a layer
// whose header claims more entries than its bytes hold — NewWithData accepts one,
// since it only checks that a layer's declared length fits inside the blob. The
// mutex has to survive the panic, or the vertex is locked for good.
func TestSearchUnlocksVertexWhenConnectionDecodePanics(t *testing.T) {
	const size = 200

	tests := []struct {
		name    string
		corrupt func(index *hnsw) (lockedVertex uint64)
	}{
		{
			name: "second-hop neighbor",
			corrupt: func(index *hnsw) uint64 {
				// a vertex on the allow list is taken without decoding, so the
				// corrupt one is kept off it and reached through the entrypoint
				neighbor := uint64(0)
				if index.entryPointID == neighbor {
					neighbor = 1
				}
				index.nodes[index.entryPointID].connections.ReplaceLayer(0, []uint64{neighbor})
				index.nodes[neighbor].connections.TakeFrom(packedconn.NewWithData(layerClaimingMoreEntriesThanItStores()))
				return neighbor
			},
		},
		{
			name: "entrypoint",
			corrupt: func(index *hnsw) uint64 {
				index.nodes[index.entryPointID].connections.TakeFrom(packedconn.NewWithData(layerClaimingMoreEntriesThanItStores()))
				return index.entryPointID
			},
		},
	}

	ctx := context.Background()
	vectors, queries := testinghelpers.RandomVecs(size, 1, 8)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			index := newSeededIndex(t, "acorn-decode-panic", vectors, size, ent.FilterStrategyAcorn)

			// stay on layer 0, so the ACORN-vs-RRE count is the first decode
			// of the entrypoint's connections
			index.currentMaximumLayer = 0
			locked := test.corrupt(index)

			require.Panics(t, func() {
				index.SearchByVector(ctx, queries[0], 10,
					helpers.NewAllowList(index.entryPointID), nil)
			})

			require.True(t, index.nodes[locked].TryLock(),
				"the panic left the vertex locked")
			index.nodes[locked].Unlock()
		})
	}
}

// The blob layout NewWithData parses: a layer count, then per layer a packed
// scheme+count, a data length, and the data.
func layerClaimingMoreEntriesThanItStores() []byte {
	const (
		scheme = 1  // SCHEME_3BYTE
		count  = 10 // ten entries, three bytes each
	)
	packed := uint16(scheme) | uint16(count)<<4

	blob := []byte{1} // layer count
	blob = append(blob, byte(packed), byte(packed>>8))
	blob = append(blob, 3, 0, 0, 0) // data length: 3 bytes where the count claims 30
	blob = append(blob, 0xFF, 0xFF, 0xFF)
	return blob
}

// Pins the entrypoint mutex leak of
// https://github.com/weaviate/weaviate/issues/12935. A commit log holding no
// connections restores a vertex with zero layers, which NewWithData(nil)
// reproduces; the search then blocks on it as soon as it becomes a candidate.
func TestSearchReleasesEntrypointLockWhenEntrypointHasNoLayers(t *testing.T) {
	const size = 200

	ctx := context.Background()
	vectors, queries := testinghelpers.RandomVecs(size, 1, 8)

	index := newSeededIndex(t, "acorn-entrypoint-without-layers", vectors, size, ent.FilterStrategyAcorn)

	index.currentMaximumLayer = 0
	index.nodes[index.entryPointID].connections.TakeFrom(packedconn.NewWithData(nil))

	// small enough against the filled vector cache that acorn stays enabled
	allowed := make([]uint64, 0, 10)
	for id := uint64(0); id < 10; id++ {
		allowed = append(allowed, id)
	}

	type searchResult struct {
		ids []uint64
		err error
	}
	done := make(chan searchResult, 1)
	go func() {
		ids, _, err := index.SearchByVector(ctx, queries[0], 10, helpers.NewAllowList(allowed...), nil)
		done <- searchResult{ids: ids, err: err}
	}()

	select {
	case res := <-done:
		require.NoError(t, res.err)
		// with no entrypoint connections, hits can only be the allow list
		// members ACORN seeds the search with
		require.NotEmpty(t, res.ids)
		for _, id := range res.ids {
			require.Contains(t, allowed, id)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("search did not return: the entrypoint vertex mutex was never unlocked")
	}
}

// gatedAllowList parks the ACORN seed loop mid-iteration. The seed loop is the
// only caller of allowList.Iterator(): its first Next() runs before the loop
// acquires the node-shard locks, and its second Next() runs at the tail of the
// first iteration, which in the buggy code is inside shardedNodeLocks.RLockAll().
// Gating the second Next() therefore parks the search holding exactly the locks
// the seed loop holds while iterating — all node-shard read locks in the buggy
// version, none in the fixed one. (The ACORN-vs-RRE decision loop earlier in
// knnSearchByVector calls allowList.Contains, not Iterator(), so it can't trip
// this gate.)
type gatedAllowList struct {
	helpers.AllowList
	reached chan struct{}
	proceed chan struct{}
}

func (g *gatedAllowList) Iterator() helpers.AllowListIterator {
	return &gatedIterator{
		AllowListIterator: g.AllowList.Iterator(),
		reached:           g.reached,
		proceed:           g.proceed,
	}
}

type gatedIterator struct {
	helpers.AllowListIterator
	calls   int
	reached chan struct{}
	proceed chan struct{}
}

func (g *gatedIterator) Next() (uint64, bool) {
	g.calls++
	if g.calls == 2 {
		close(g.reached)
		<-g.proceed
	}
	return g.AllowListIterator.Next()
}

// Pins the ACORN filtered-search + delete deadlock (bug #663). The seed loop in
// knnSearchByVector used to hold shardedNodeLocks.RLockAll() across hasTombstone
// / distToNode, which take tombstoneLock. That inverts the delete/reset order
// (resetIfEmpty / resetIfOnlyNode take tombstoneLock.Lock() and then
// shardedNodeLocks.RLockAll()/LockAll()), so a concurrent delete deadlocks with
// a concurrent filtered search — a queued insert's grow (LockAll) is what turns
// the RW read locks into a hard block via writer priority.
//
// The test drives the real search into the seed loop, then models the delete
// half of the cycle: hold tombstoneLock and demand every node-shard lock via
// LockAll (exactly resetIfOnlyNode's acquisition). Without the fix the seed loop
// still holds RLockAll while parked, and the search then blocks on tombstoneLock
// for its next seed while holding those read locks — LockAll can never be
// granted and the select times out. With the fix the seed loop releases each
// node-shard lock before touching tombstoneLock, so LockAll is granted at once.
func TestSearchSeedLoopDoesNotHoldNodeLocksAcrossTombstoneLock(t *testing.T) {
	const size = 400

	ctx := context.Background()
	vectors, queries := testinghelpers.RandomVecs(size, 1, 8)
	index := newSeededIndex(t, "acorn-tombstone-deadlock", vectors, size, ent.FilterStrategyAcorn)

	// every tenth id keeps the allow list under AcornFilterRatio so the search
	// stays on the ACORN seed path, and gives many seeds so the search reaches a
	// second hasTombstone after the barrier is released.
	allowed := make([]uint64, 0, size/10)
	for id := uint64(0); id < size; id += 10 {
		allowed = append(allowed, id)
	}

	gate := &gatedAllowList{
		AllowList: helpers.NewAllowList(allowed...),
		reached:   make(chan struct{}),
		proceed:   make(chan struct{}),
	}

	searchDone := make(chan error, 1)
	go func() {
		_, _, err := index.SearchByVector(ctx, queries[0], 10, gate, nil)
		searchDone <- err
	}()

	// wait until the search is parked inside the seed loop
	select {
	case <-gate.reached:
	case <-time.After(15 * time.Second):
		t.Fatal("search never reached the ACORN seed loop")
	}

	// delete/reset half of the cycle: hold tombstoneLock, then demand all
	// node-shard locks. Whether this can be granted is the whole test.
	index.tombstoneLock.Lock()
	lockAllAcquired := make(chan struct{})
	go func() {
		index.shardedNodeLocks.LockAll()
		index.shardedNodeLocks.UnlockAll()
		close(lockAllAcquired)
	}()

	// release the search so it advances into the tombstone check for its next
	// seed, closing the circular wait if it still holds the node-shard locks
	close(gate.proceed)

	select {
	case <-lockAllAcquired:
		// fixed: the seed loop held no node-shard lock across the tombstone
		// check, so the reset-style LockAll proceeds even under tombstoneLock
	case <-time.After(5 * time.Second):
		index.tombstoneLock.Unlock()
		t.Fatal("deadlock: ACORN seed loop held node-shard locks across the tombstone lock (bug #663)")
	}
	index.tombstoneLock.Unlock()

	require.NoError(t, <-searchDone)
}

// Pins the latent panic the deadlock fix also closed: the seed loop reads
// h.nodes[idx] for every allow-list id, and the pre-fix code indexed the slice
// directly, so an allow-list id >= len(h.nodes) was an out-of-range panic. The
// nodeAbsent helper bounds-checks before the index. An allow list can outrun
// the node slice whenever it is built from ids the store knows but the index
// has not grown to yet (e.g. crash recovery with the object store ahead of
// hnsw, the same skew nodeByID guards against for #1838).
func TestSearchSeedLoopSkipsOutOfRangeAllowListID(t *testing.T) {
	const size = 400

	ctx := context.Background()
	vectors, queries := testinghelpers.RandomVecs(size, 1, 8)
	index := newSeededIndex(t, "acorn-out-of-range-seed", vectors, size, ent.FilterStrategyAcorn)

	// an id past the end of the node slice, reached by the seed loop after a
	// valid seed so the loop indexes h.nodes[outOfRange] on its next pass
	outOfRange := uint64(len(index.nodes)) + 5
	allowed := helpers.NewAllowList(0, outOfRange)

	var (
		ids []uint64
		err error
	)
	require.NotPanics(t, func() {
		ids, _, err = index.SearchByVector(ctx, queries[0], 10, allowed, nil)
	}, "seed loop panicked on an allow-list id past the end of the node slice")
	require.NoError(t, err)
	// the out-of-range id has no vector, so only the valid seed can come back
	for _, id := range ids {
		require.Less(t, id, uint64(len(index.nodes)))
	}
}

func TestDumpUnlocksVertexWhenConnectionDecodePanics(t *testing.T) {
	for _, tt := range []struct {
		name string
		dump func(h *hnsw)
	}{
		{name: "Dump", dump: func(h *hnsw) { h.Dump() }},
		{name: "DumpJSON", dump: func(h *hnsw) { h.DumpJSON() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			node := newVertex(0)
			node.connections.TakeFrom(packedconn.NewWithData(layerClaimingMoreEntriesThanItStores()))
			var h hnsw
			h.nodes = []*vertex{node}

			require.Panics(t, func() { tt.dump(&h) })
			require.True(t, node.TryLock(), "the dump must release the vertex lock when it panics")
			node.Unlock()
		})
	}
}
