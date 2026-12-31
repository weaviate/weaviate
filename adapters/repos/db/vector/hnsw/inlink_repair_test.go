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
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// requireLiveInLink checks a live node other than id links to id at layer 0
func requireLiveInLink(t *testing.T, index *hnsw, id uint64) {
	t.Helper()
	index.RLock()
	n := len(index.nodes)
	index.RUnlock()
	for from := uint64(0); from < uint64(n); from++ {
		if from == id || index.hasTombstone(from) {
			continue
		}
		if linksToAtLayerZero(index, from, id) {
			return
		}
	}
	require.Failf(t, "no in-link", "no live node links to %d at layer 0", id)
}

func requireFound(t *testing.T, index *hnsw, vector []float32, id uint64, k int) {
	t.Helper()
	found, _, err := index.SearchByVector(context.Background(), vector, k, nil, nil)
	require.NoError(t, err)
	require.Contains(t, found, id, "a search for the vector of %d must return it", id)
}

// An outlier whose only neighbor is a hub with a full list of closer, mutually
// distant nodes is pruned from the hub's list as it connects, so before the
// repair no node linked to it (weaviate/weaviate#14418).
func TestInLinkRepair_InsertPrunedFromFullHub(t *testing.T) {
	const maxConnections = 8
	units := 2 * maxConnections // fills the hub's layer 0
	dims := units + 1
	for _, compressed := range []bool{false, true} {
		t.Run(fmt.Sprintf("compressed=%v", compressed), func(t *testing.T) {
			f := newBootstrapFixtureWith(t, compressed, maxConnections, 0)
			// 0 is the hub at the origin, 1..units are unit vectors on their own
			// axes, the outlier sits on the last axis, nearer the hub than any
			// unit vector
			outlier := uint64(units + 1)
			for i := uint64(0); i <= outlier; i++ {
				v := make([]float32, dims)
				switch {
				case i == outlier:
					v[dims-1] = 3
				case i > 0:
					v[i-1] = 1
				}
				f.vectors[i] = v
			}
			for i := uint64(0); i <= outlier; i++ {
				require.NoError(t, f.index.Add(f.ctx, i, f.vectors[i]))
			}

			for _, restart := range []bool{false, true} {
				if restart {
					f.restart(t)
				}
				requireLiveInLink(t, f.index, outlier)
				for i := uint64(0); i <= outlier; i++ {
					requireFound(t, f.index, f.vectors[i], i, int(outlier)+1)
				}
				f.requireLayersWellFormed(t)
			}
		})
	}
}

// Cleanup rewires the nodes that link to a deleted node, but it adds no link
// back to them. A node whose only in-link came from the deleted node lost it
// for good when the deleted node was removed (weaviate/weaviate#14418).
func TestInLinkRepair_CleanupRemovesLastInLink(t *testing.T) {
	const (
		a, b, c, d, e, deleted, outlier = 0, 1, 2, 3, 4, 5, 6
		maxConnections                  = 2 // layer 0 holds 4 links
	)
	f := newBootstrapFixtureWith(t, false, maxConnections, 0)
	at := func(x, y float32) []float32 {
		v := make([]float32, 16)
		v[0], v[1] = x, y
		return v
	}
	// a cluster around a, a node on the way to the outlier, and the outlier
	// itself. Rewiring a fills the slot of the deleted node with e, which is
	// closer to a than the outlier, and adds no link back to the outlier.
	f.vectors[a] = at(0, 0)
	f.vectors[b] = at(1, 0)
	f.vectors[c] = at(0, 2)
	f.vectors[d] = at(-1, 0)
	f.vectors[e] = at(0, -1)
	f.vectors[deleted] = at(9, 0)
	f.vectors[outlier] = at(10, 0)

	links := map[uint64][]uint64{
		a:       {b, c, d, deleted},
		b:       {a, c},
		c:       {a, b},
		d:       {a, e},
		e:       {a},
		deleted: {a, e, outlier},
		outlier: {deleted},
	}
	for id := uint64(a); id <= outlier; id++ {
		f.leaveGhost(t, id)
	}
	for id, l := range links {
		f.index.nodeByID(id).setConnectionsAtLevel(0, l)
		require.NoError(t, f.index.commitLog.ReplaceLinksAtLevel(id, 0, l))
	}
	f.index.Lock()
	f.index.entryPointID = a
	f.index.currentMaximumLayer = 0
	f.index.Unlock()
	require.NoError(t, f.index.commitLog.SetEntryPointWithMaxLayer(a, 0))
	requireFound(t, f.index, f.vectors[outlier], outlier, 7)

	f.deleteFromObjectStore(deleted)
	require.NoError(t, f.index.Delete(deleted))
	require.NoError(t, f.index.CleanUpTombstonedNodes(neverStop))
	require.Nil(t, f.index.nodeByID(deleted))

	for _, restart := range []bool{false, true} {
		if restart {
			f.restart(t)
		}
		requireLiveInLink(t, f.index, outlier)
		for _, id := range []uint64{a, b, c, d, e, outlier} {
			requireFound(t, f.index, f.vectors[id], id, 6)
		}
		f.requireLayersWellFormed(t)
	}
}

// Updates and deletes of the same objects across tombstone cleanup cycles,
// the workload of weaviate/weaviate#14418 run sequentially: some updates move
// a vector far out, and every live node must stay reachable after each cycle.
func TestInLinkRepair_UpdatesAcrossCleanupCycles(t *testing.T) {
	const (
		dims    = 64
		base    = 140
		hot     = 16
		rounds  = 3
		seeds   = 10
		maxDocs = 2000
	)
	unit := func(r *rand.Rand, scale float64) []float32 {
		v := make([]float32, dims)
		var norm float64
		for i := range v {
			x := r.NormFloat64()
			v[i] = float32(x)
			norm += x * x
		}
		norm = math.Sqrt(norm)
		for i := range v {
			v[i] = float32(float64(v[i]) / norm * scale)
		}
		return v
	}
	for _, compressed := range []bool{false, true} {
		for seed := int64(0); seed < seeds; seed++ {
			t.Run(fmt.Sprintf("compressed=%v/seed=%d", compressed, seed), func(t *testing.T) {
				ctx := context.Background()
				r := rand.New(rand.NewSource(seed))
				vectors := make([][]float32, maxDocs)
				gone := &sync.Map{}
				index := newStressIndex(t, compressed, vectors, gone, 32)
				index.efConstruction = 128
				index.randFunc = rand.New(rand.NewSource(seed)).Float64

				var next uint64
				live := map[int]uint64{}
				put := func(key int, v []float32) {
					if old, ok := live[key]; ok {
						gone.Store(old, struct{}{})
						require.NoError(t, index.Delete(old))
					}
					id := next
					next++
					vectors[id] = v
					require.NoError(t, index.Add(ctx, id, v))
					live[key] = id
				}
				remove := func(key int) {
					if old, ok := live[key]; ok {
						gone.Store(old, struct{}{})
						require.NoError(t, index.Delete(old))
						delete(live, key)
					}
				}
				radius := func() float64 { return []float64{0.38, 1.45, 3.7}[r.Intn(3)] }

				for key := 0; key < base; key++ {
					put(key, unit(r, 0.8+0.5*r.Float64()))
				}
				for key := base; key < base+hot; key++ {
					put(key, unit(r, radius()))
				}
				for round := 0; round < rounds; round++ {
					// the writers of the issue, interleaved one step at a time
					for step := 0; step < 8; step++ {
						for w := 1; w <= 3; w++ {
							put(base+(w*2+step)%hot, unit(r, radius()))
						}
						put(base+step%8, unit(r, radius()))
						remove(base + step%8)
						put(base+step%8, unit(r, radius()))
					}
					require.NoError(t, index.CleanUpTombstonedNodes(neverStop))

					atomic.StoreInt64(&index.ef, 500)
					keys := make([]int, 0, len(live))
					for key := range live {
						keys = append(keys, key)
					}
					sort.Ints(keys)
					for _, key := range keys {
						requireFound(t, index, vectors[live[key]], live[key], 50)
					}
				}
			})
		}
	}
}

// The entrypoint needs a layer 0 in-link too, as a search starts layer 0 from
// the node it found on layer 1. An entrypoint whose only neighbor is
// tombstoned looked like the single node of a graph, and lost its last
// in-link to a prune without a repair (seed 11 of the test on
// weaviate/weaviate#13698).
func TestInLinkRepair_EntrypointWithTombstonedNeighbor(t *testing.T) {
	const (
		entrypoint, tombstoned, a, b, c = 0, 1, 2, 3, 4
		maxConnections                  = 2 // layer 0 holds 4 links
	)
	f := newBootstrapFixtureWith(t, false, maxConnections, 0)
	at := func(x, y float32) []float32 {
		v := make([]float32, 16)
		v[0], v[1] = x, y
		return v
	}
	f.vectors[entrypoint] = at(0, 0)
	f.vectors[tombstoned] = at(1, 0)
	f.vectors[a] = at(2, 0)
	f.vectors[b] = at(2, 1)
	f.vectors[c] = at(3, 0)

	links := map[uint64][]uint64{
		entrypoint: {tombstoned},
		tombstoned: {entrypoint, a},
		a:          {b, c},
		b:          {a, c},
		c:          {a, b},
	}
	for id := uint64(entrypoint); id <= c; id++ {
		f.leaveGhost(t, id)
	}
	for id, l := range links {
		f.index.nodeByID(id).setConnectionsAtLevel(0, l)
		require.NoError(t, f.index.commitLog.ReplaceLinksAtLevel(id, 0, l))
	}
	f.index.Lock()
	f.index.entryPointID = entrypoint
	f.index.currentMaximumLayer = 0
	f.index.Unlock()
	require.NoError(t, f.index.commitLog.SetEntryPointWithMaxLayer(entrypoint, 0))
	require.NoError(t, f.index.Delete(tombstoned))

	ok, err := f.index.ensureInLinks([]uint64{entrypoint}, nil, nil)
	require.NoError(t, err)
	require.True(t, ok)
	requireLiveInLink(t, f.index, entrypoint)

	f.restart(t)
	requireLiveInLink(t, f.index, entrypoint)
}
