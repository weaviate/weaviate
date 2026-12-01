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
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

func TestFarHist(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dists   []float32
		known   bool
		low, up float32 // the threshold, within a bin
	}{
		{name: "too few to tell", dists: repeatDist(0.1, farMinCount-1)},
		{name: "every vector at 0.1", dists: repeatDist(0.1, farMinCount), known: true, low: 0.29, up: 0.31},
		{
			name: "the median, not the mean", known: true, low: 0.29, up: 0.31,
			dists: append(repeatDist(0.1, farMinCount), repeatDist(50, farMinCount/2)...),
		},
		{name: "a distance that is not positive counts", dists: repeatDist(0, farMinCount), known: true, low: 0, up: 1e-9},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newFarHist()
			for _, d := range tt.dists {
				h.add(d)
			}
			threshold, known := h.threshold()
			require.Equal(t, tt.known, known)
			if known {
				require.GreaterOrEqual(t, threshold, tt.low)
				require.LessOrEqual(t, threshold, tt.up)
			}
		})
	}
	require.Equal(t, 0, farBin(float32(math.NaN())))
	require.Equal(t, 0, farBin(-1))
	require.Equal(t, farBinsPerOctave*farOctaves-1, farBin(float32(math.Inf(1))))
}

func repeatDist(d float32, n int) []float32 {
	out := make([]float32, n)
	for i := range out {
		out[i] = d
	}
	return out
}

// The gather keeps the farthest farMaxList vectors with their codes, and of
// them gives those at the threshold or past it.
func TestFarGather(t *testing.T) {
	t.Parallel()
	g := newFarGather()
	code := []uint64{7}
	for i := range 5000 {
		dist := float32(0.1)
		if i%100 == 0 {
			dist = 0.9 + float32(i)/1e5
		}
		g.add(dist, farEntry{key: uint32(i), docID: uint64(i), posting: uint32(i % 7), code: code})
	}
	code[0] = 8 // a code is copied when it is kept
	far := g.far()
	require.Len(t, far, 50)
	for _, e := range far {
		require.Zero(t, e.docID%100)
		require.Equal(t, []uint64{7}, e.code)
	}
	l := newFarList(far, 1)
	require.Equal(t, 50, l.len())
	require.True(t, slices.IsSorted(l.docIDs))
	require.True(t, l.inPosting(0))
	require.True(t, l.holds(100))
	require.False(t, l.holds(101))
	var none *farList
	require.False(t, none.inPosting(0))
	require.Zero(t, none.len())
}

// farVectors draws vectors nearly orthogonal to every vector manifoldVectors
// draws with the same dims: gaussian, in the whole space.
func farVectors(n, dims int, seed uint64) [][]float32 {
	rng := rand.New(rand.NewPCG(seed, 41))
	out := make([][]float32, n)
	for i := range out {
		out[i] = make([]float32, dims)
		for j := range out[i] {
			out[i][j] = float32(rng.NormFloat64())
		}
	}
	return out
}

// The index on disk keeps its list of far vectors (far.go, grow_far.go) in
// both ways of keeping its codes: a far vector is found from a posting that
// does not hold it with no round past the entry postings, which it would not
// be without the list; the list is in its file across a restart, and made
// again by a pass over the postings without it; a far vector that came
// before the index had enough vectors to judge is judged when it has; a
// deleted far vector is not returned, and leaves the list when the pass over
// the deleted vectors takes it out of the index.
//
// Not parallel: it lifts the limit of loads to have the searches load their
// entry postings and nothing more.
func TestPersistentFarVectorsFindThemselves(t *testing.T) {
	for _, mode := range cacheModes {
		t.Run(mode, func(t *testing.T) {
			const (
				n     = 1300
				early = 60 // before the histogram tells
				late  = 1200
				count = 4
			)
			f := newPersistentFixtureMode(t, n, mode, nil)
			farIDs := plantFar(f, persistentDims, 37, count, early, late)
			f.add(t, 0, n)

			deleted := map[uint64]bool{}
			checkFar(t, f, farIDs, deleted, "after the inserts", farFromFile)

			f.restart(t)
			checkFar(t, f, farIDs, deleted, "after a restart", farFromFile)

			require.NoError(t, os.Remove(filepath.Join(f.index.dir, farFileName)))
			f.restart(t)
			checkFar(t, f, farIDs, deleted, "after a restart without its file", farFromPass)

			require.NoError(t, f.index.Delete(farIDs[0], farIDs[count]))
			deleted[farIDs[0]], deleted[farIDs[count]] = true, true
			checkFar(t, f, farIDs, deleted, "with two deleted", farFromPass)
			require.NoError(t, f.index.cleanPasses(context.Background(), true))
			f.index.mu.RLock()
			for _, id := range []uint64{farIDs[0], farIDs[count]} {
				require.False(t, f.index.g.live[id], "doc %d taken out", id)
				require.False(t, f.index.g.st.far.holds(uint32(id)), "doc %d out of the list", id)
			}
			f.index.mu.RUnlock()
			checkFar(t, f, farIDs, deleted, "with two taken out", farFromPass)
			f.restart(t)
			checkFar(t, f, farIDs, deleted, "with two taken out, after a restart", farFromFile)
		})
	}
}

// An index that a crash leaves with steps in its journal, those of far
// vectors among them, does not trust the file of its list, written at the
// last flush: it makes the list again with a pass, and every far vector,
// those of the steps the journal gives back too, finds itself.
//
// Not parallel: it lifts the limit of loads (checkFar).
func TestPersistentFarVectorsAfterACrash(t *testing.T) {
	for _, mode := range cacheModes {
		t.Run(mode, func(t *testing.T) {
			const (
				n       = 1300
				flushed = 1250
				count   = 4
			)
			f := newPersistentFixtureMode(t, n, mode, nil)
			farIDs := plantFar(f, persistentDims, 43, count, 1200, 1270)
			f.add(t, 0, flushed)
			require.NoError(t, f.index.Flush())
			f.add(t, flushed, n)
			journaled, err := readGrowJournal(filepath.Join(f.index.dir, growJournalFile))
			require.NoError(t, err)
			require.NotEmpty(t, journaled, "the steps since the flush are in the journal")

			c := f.crashed(t)
			checkFar(t, c, farIDs, map[uint64]bool{}, "after a crash", farFromPass)
			c.restart(t)
			checkFar(t, c, farIDs, map[uint64]bool{}, "after a crash and a restart", farFromFile)
		})
	}
}

// plantFar puts far vectors (farVectors) in place of those of the fixture at
// count doc ids from every one of at, over vectors of a manifold, and gives
// their doc ids.
func plantFar(f *persistentFixture, dims int, seed uint64, count int, at ...int) []uint64 {
	vectors := manifoldVectors(len(f.vectors), dims, 16, 0.1, 31)
	far := farVectors(len(at)*count, dims, seed)
	var farIDs []uint64
	for i, first := range at {
		for j := range count {
			vectors[first+j] = far[i*count+j]
			farIDs = append(farIDs, uint64(first+j))
		}
	}
	f.vectors, f.normalized = vectors, normalizedCopy(vectors)
	return farIDs
}

// checkFar checks the list of the index of f: had the way from says, every
// vector of it in its posting, with the code its posting holds and far from
// its centroid, every far vector that is not deleted in it, and every far
// vector found by a search of it from a posting that does not hold it, with
// no load past its entry posting; a deleted one is not found.
func checkFar(t *testing.T, f *persistentFixture, farIDs []uint64, deleted map[uint64]bool, at, from string) {
	t.Helper()
	ctx := persistentCtx()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	require.NotNil(t, g.far, at)
	require.Equal(t, from, g.far.from, "%s: how the list was had", at)
	threshold, known := g.far.hist.threshold()
	require.True(t, known, at)
	require.NotNil(t, g.st.far, "%s: no list", at)
	listed := map[uint64]bool{}
	for i, docID := range g.st.far.docIDs {
		listed[docID] = true
		p := g.st.side.postingOf[docID]
		require.Equal(t, p, g.far.members[docID].posting, "%s: doc %d", at, docID)
		require.True(t, g.st.far.inPosting(p), "%s: doc %d", at, docID)
		// What the list scores is the code its posting holds.
		var dp diskPosting
		require.NoError(t, g.fetchMembers(p, &dp))
		m := slices.Index(dp.docIDs, docID)
		require.GreaterOrEqual(t, m, 0, "%s: doc %d", at, docID)
		words := g.meta.ScanCodeWords
		require.Equal(t, dp.codes[m*words:(m+1)*words], g.st.far.code(i), "%s: doc %d", at, docID)
		// And it is far: its exact distance to the centroid of its posting
		// is past the threshold, give or take an estimate.
		centroid, err := g.centroidOf(p)
		require.NoError(t, err)
		dist, err := f.provider.SingleDist(f.normalized[docID], centroid)
		require.NoError(t, err)
		require.Greater(t, dist, 0.8*threshold, "%s: doc %d", at, docID)
	}
	for _, id := range farIDs {
		if !deleted[id] {
			require.True(t, listed[id], "%s: doc %d listed", at, id)
		}
	}

	limit := searchLoadLimit
	searchLoadLimit = func(int) int { return 0 }
	defer func() { searchLoadLimit = limit }()
	for _, id := range farIDs {
		own := g.st.side.postingOf[id]
		if deleted[id] && own == unplaced {
			continue
		}
		entry := uint32(0)
		for g.retired[entry] || entry == own {
			entry++
		}
		found, _, err := g.searcher().run(ctx, f.vectors[id], 1, []uint64{uint64(entry)}, nil)
		require.NoError(t, err)
		if deleted[id] {
			require.NotContains(t, found, id, "%s: a deleted far vector", at)
			continue
		}
		require.Equal(t, []uint64{id}, found, "%s: doc %d searched from posting %d, its own %d", at, id, entry, own)
	}
}

// A far list built in batch holds the vectors far from everything, and every
// vector it holds is at the threshold or past it by its exact distance to
// the centroid of its posting; with too few vectors to tell there is no list.
// Some vectors of the manifold are past the threshold too, in postings of 10.
func TestFarListOfABatch(t *testing.T) {
	t.Parallel()
	provider := distancer.NewCosineDistanceProvider()
	uc := NewDefaultUserConfig()
	uc.TargetPostingSize = 10

	vectors := manifoldVectors(farMinCount-1, 64, 8, 0.1, 3)
	index := buildTestIndex(t, normalizedCopy(vectors), provider, uc)
	st := index.state.Load()
	require.Nil(t, st.far, "too few vectors to tell")
	require.NotNil(t, st.farHist)

	vectors = normalizedCopy(append(manifoldVectors(3000, 64, 8, 0.1, 3), farVectors(5, 64, 5)...))
	index = buildTestIndex(t, vectors, provider, uc)
	st = index.state.Load()
	require.NotNil(t, st.far)
	require.Subset(t, st.far.docIDs, []uint64{3000, 3001, 3002, 3003, 3004})
	threshold, known := st.farHist.threshold()
	require.True(t, known)
	start := st.postings.start
	for i, slot := range st.far.keys {
		p := sort.Search(len(start)-1, func(p int) bool { return start[p+1] > slot })
		centroid, err := st.centroids.vector(uint32(p))
		require.NoError(t, err)
		dist, err := provider.SingleDist(vectors[st.far.docIDs[i]], distancer.Normalize(slices.Clone(centroid)))
		require.NoError(t, err)
		require.GreaterOrEqual(t, dist, threshold, "doc %d in posting %d", st.far.docIDs[i], p)
	}
}
