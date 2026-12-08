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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// A far vector that a filter leaves out is never returned, though every
// search scores the list of far vectors whatever it loads (scoreFar), and
// one the filter allows is found: searched with its own vector, it is the
// nearest there is. So in an index built in batch, and in an index on disk,
// searched through the index and flat: in the unit tests with the routing
// codes in memory (farUnitModes), in both ways of keeping its codes under the
// slow tag (TestFarVectorsOutOfAFilterInEveryCell, cells_slow_test.go).
func TestFarVectorsOutOfAFilter(t *testing.T) {
	t.Parallel()
	// A budget of one worker: a search rescores in the goroutine of the test,
	// as those of the persistent fixture do (persistentCtx). The default
	// starts a goroutine for every vector it rescores, which with the race
	// detector and atomic coverage costs more than the read it waits for.
	ctx := persistentCtx()
	const k = 10

	t.Run("built in batch", func(t *testing.T) {
		t.Parallel()
		// 1 500 vectors, past the 1 000 a list of far vectors needs
		// (farMinCount), and a build probe of 32 in place of 256: the list
		// follows from the posting each vector is assigned to, not from the
		// probe of the edges (TestFarListOfABatch). With 3 000 and the
		// default probe the build took most of 265 s of CPU with the race
		// detector and atomic coverage.
		const n, count = 1500, 5
		uc := NewDefaultUserConfig()
		uc.TargetPostingSize = 10
		uc.BuildProbe = 32
		vectors := normalizedCopy(append(manifoldVectors(n, 64, 8, 0.1, 3), farVectors(count, 64, 5)...))
		index := buildTestIndex(t, vectors, distancer.NewCosineDistanceProvider(), uc)
		var farIDs []uint64
		for id := uint64(n); id < n+count; id++ {
			farIDs = append(farIDs, id)
		}
		require.Subset(t, index.state.Load().far.docIDs, farIDs)
		checkFarFiltered(t, "built in batch", len(vectors), farIDs, func(id uint64, allow helpers.AllowList) []uint64 {
			ids, _, err := index.SearchByVector(ctx, vectors[id], k, allow, nil)
			require.NoError(t, err)
			return ids
		})
	})

	runModes(t, farUnitModes, farVectorsOutOfAFilterOnDisk)
}

// farVectorsOutOfAFilterOnDisk is TestFarVectorsOutOfAFilter in an index on
// disk with the given rq.cacheMode.
func farVectorsOutOfAFilterOnDisk(t *testing.T, mode string) {
	ctx := persistentCtx()
	const k = 10
	// Just past the 1 000 vectors a list needs (farMinCount).
	const n = 1100
	f := newPersistentFixtureMode(t, n, mode, farBuiltBase)
	farIDs := plantFar(f, persistentDims, 47, 4, 1050)
	f.add(t, 0, n)
	listed := make([]bool, len(farIDs))
	f.index.mu.RLock()
	for i, id := range farIDs {
		listed[i] = f.index.g.st.far.holds(uint32(id))
	}
	f.index.mu.RUnlock()
	for i, id := range farIDs {
		require.True(t, listed[i], "doc %d listed", id)
	}
	for _, path := range []struct {
		name   string
		cutoff int
	}{
		{name: "through the index", cutoff: -1},
		{name: "flat", cutoff: math.MaxInt},
	} {
		f.index.cfg.flatCutoff = path.cutoff
		checkFarFiltered(t, mode+", "+path.name, n, farIDs, func(id uint64, allow helpers.AllowList) []uint64 {
			ids, _, err := f.index.SearchByVector(ctx, f.vectors[id], k, allow, nil)
			require.NoError(t, err)
			return ids
		})
	}
}

// checkFarFiltered searches every far vector with its own vector: with a
// filter that leaves it out, and one that leaves every far vector out, it is
// not returned; with one that allows every vector, it is the first.
func checkFarFiltered(t *testing.T, at string, n int, farIDs []uint64, search func(id uint64, allow helpers.AllowList) []uint64) {
	t.Helper()
	far := map[uint64]bool{}
	for _, id := range farIDs {
		far[id] = true
	}
	allBut := func(out func(id uint64) bool) helpers.AllowList {
		var ids []uint64
		for id := range uint64(n) {
			if !out(id) {
				ids = append(ids, id)
			}
		}
		return helpers.NewAllowList(ids...)
	}
	everyFarOut := allBut(func(id uint64) bool { return far[id] })
	all := allBut(func(uint64) bool { return false })
	for _, id := range farIDs {
		found := search(id, allBut(func(other uint64) bool { return other == id }))
		require.NotContains(t, found, id, "%s: doc %d, which the filter leaves out", at, id)
		require.NotEmpty(t, found, "%s: doc %d left out, the others are found", at, id)

		found = search(id, everyFarOut)
		for _, other := range farIDs {
			require.NotContains(t, found, other, "%s: doc %d searched, doc %d left out", at, id, other)
		}

		found = search(id, all)
		require.NotEmpty(t, found, "%s: doc %d allowed", at, id)
		require.Equal(t, id, found[0], "%s: doc %d allowed, found first", at, id)
	}
}
