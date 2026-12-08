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
	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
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

// The index on disk keeps its list of far vectors (far.go, grow_far.go), in
// the unit tests with its routing codes in memory (farUnitModes): a far
// vector is found from a posting that does not hold it with no round past
// the entry postings, which it would not be without the list; the list is in
// its file across a restart, and made again by a pass over the postings
// without it; a far vector of a base built in one go is in the list of the
// base; a deleted far vector is not returned, and leaves the list when the
// pass over the deleted vectors takes it out of the index. The searches load
// their entry postings and nothing more: the limit of loads of their index is
// 0 (checkFar).
func TestPersistentFarVectorsFindThemselves(t *testing.T) {
	t.Parallel()
	runModes(t, farUnitModes, persistentFarVectorsFindThemselves)
}

func persistentFarVectorsFindThemselves(t *testing.T, mode string) {
	// Just past the 1 000 vectors a list needs (farMinCount), the first
	// 1 000 a base built in one go (farBuiltBase): the far vectors that come
	// before the histogram tells, inserted, and the pass that judges them
	// when it does, are TestPersistentFarVectorsOfBeforeTheHistogramTells.
	const (
		n     = 1100
		early = 60 // in the base
		late  = 1050
		count = 4
		// room is how many vectors there are past those n to fill a posting
		// with until it splits (farFollowsItsSplit).
		room = 250
	)
	f := newPersistentFixtureMode(t, n+room, mode, farBuiltBase)
	farIDs := plantFar(f, persistentDims, 37, count, early, late)
	f.add(t, 0, n)

	deleted := map[uint64]bool{}
	checkFar(t, f, farIDs, deleted, "after the inserts", farFromFile)

	// The posting of a far vector of the base splits, and the list has the
	// vector in the half it went to: here, in its file after the restart,
	// and made again by the pass.
	farFollowsItsSplit(t, f, farIDs[1], n, n+room)
	checkFar(t, f, farIDs, deleted, "after the posting of a far vector split", farFromFile)

	f.restart(t)
	checkFar(t, f, farIDs, deleted, "after a restart", farFromFile)

	require.NoError(t, os.Remove(filepath.Join(f.index.dir, farFileName)))
	f.restart(t)
	require.NoError(t, f.index.rebuildFar(persistentCtx()))
	checkFar(t, f, farIDs, deleted, "after a restart without its file", farFromPass)

	require.NoError(t, f.index.Delete(farIDs[0], farIDs[count]))
	deleted[farIDs[0]], deleted[farIDs[count]] = true, true
	checkFar(t, f, farIDs, deleted, "with two deleted", farFromPass)
	require.NoError(t, f.index.cleanPasses(context.Background(), true))
	for _, id := range []uint64{farIDs[0], farIDs[count]} {
		f.index.mu.RLock()
		live, listed := f.index.g.live[id], f.index.g.st.far.holds(uint32(id))
		f.index.mu.RUnlock()
		require.False(t, live, "doc %d taken out", id)
		require.False(t, listed, "doc %d out of the list", id)
	}
	checkFar(t, f, farIDs, deleted, "with two taken out", farFromPass)
	f.restart(t)
	checkFar(t, f, farIDs, deleted, "with two taken out, after a restart", farFromFile)
}

// farFollowsItsSplit has the posting that holds the far vector docID split,
// and checks that the list follows the vector to the half it went to: the
// vector stays in the list, in the posting it is in now. The vectors of the
// doc ids [from, to), which the index does not hold yet, become vectors next
// to a member of that posting that is not in the list, and are added one at a
// time until the posting splits. A base built in one go (farBuiltBase) leaves
// every posting far under its threshold, and the other inserts of the tests
// of the list split none that holds a vector of it: without this, no unit
// test has a split change the list (farSplit).
func farFollowsItsSplit(t *testing.T, f *persistentFixture, docID uint64, from, to int) {
	t.Helper()
	look := func() (posting, listed uint32, in bool) {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		g := f.index.g
		held, in := g.far.members[docID]
		return g.st.side.postingOf[docID], held.posting, in
	}
	before, listed, in := look()
	require.True(t, in, "doc %d is in the list before its posting splits", docID)
	require.Equal(t, before, listed, "the list has doc %d in its posting", docID)

	f.index.mu.RLock()
	g := f.index.g
	var dp diskPosting
	err := g.fetchMembers(before, &dp)
	near := -1
	for _, id := range dp.docIDs {
		if _, far := g.far.members[id]; !far && near < 0 {
			near = int(id)
		}
	}
	f.index.mu.RUnlock()
	require.NoError(t, err)
	require.GreaterOrEqual(t, near, 0, "posting %d holds a vector that is not in the list", before)

	rng := rand.New(rand.NewPCG(docID, 43))
	for i := from; i < to; i++ {
		vector := slices.Clone(f.vectors[near])
		for j := range vector {
			vector[j] += 0.05 * float32(rng.NormFloat64())
		}
		f.vectors[i], f.normalized[i] = vector, distancer.Normalize(vector)
	}
	at := from
	for posting, _, _ := look(); posting == before; posting, _, _ = look() {
		require.Less(t, at, to, "posting %d did not split with %d vectors next to one of its members", before, to-from)
		f.add(t, at, at+1)
		at++
	}
	f.index.mu.RLock()
	retired := f.index.g.retired[before]
	f.index.mu.RUnlock()
	require.True(t, retired, "posting %d was split", before)
	after, listed, in := look()
	require.True(t, in, "doc %d is still in the list after its posting split", docID)
	require.Equal(t, after, listed, "the list has doc %d in the half it went to", docID)
	t.Logf("posting %d split with %d vectors more next to doc %d, and doc %d of the list went to posting %d",
		before, at-from, near, docID, after)
}

// A far vector that came before the index had enough vectors to judge it
// (farMinCount) is judged when it has, by a pass over every posting, and not
// only when its posting splits: the insert with which the histogram first
// tells splits no posting here, and after it the far vectors of before, those
// of the base and those inserted since, are all in the list, of which there
// was none. So in both ways of keeping the codes, the one with none in
// memory under the slow tag (farUnitModes).
func TestPersistentFarVectorsOfBeforeTheHistogramTells(t *testing.T) {
	t.Parallel()
	runModes(t, farUnitModes, persistentFarVectorsOfBeforeTheHistogramTells)
}

func persistentFarVectorsOfBeforeTheHistogramTells(t *testing.T, mode string) {
	const (
		n       = farMinCount + 100
		inBase  = 60
		arrived = 500
		count   = 4
	)
	// A base of 400 built in one go, with the far vectors of inBase, and the
	// rest inserted: the inserts up to the 900 vectors past which the test
	// inserts one at a time were most of what it cost.
	f := newPersistentFixtureMode(t, n, mode, func(cfg *PersistentConfig) { cfg.BaseSize = 400 })
	farIDs := plantFar(f, persistentDims, 67, count, inBase, arrived)
	look := func() (known bool, postings, listed int) {
		f.index.mu.RLock()
		defer f.index.mu.RUnlock()
		g := f.index.g
		_, known = g.far.hist.threshold()
		for _, id := range farIDs {
			if g.st.far != nil && g.st.far.holds(uint32(id)) {
				listed++
			}
		}
		return known, g.meta.Postings, listed
	}

	at := farMinCount - 100
	f.add(t, 0, at)
	known, postings, listed := look()
	require.False(t, known, "the histogram tells with %d vectors", at)
	require.Zero(t, listed, "far vectors listed before the histogram tells")
	for !known {
		require.Less(t, at, n, "the histogram never told")
		before := postings
		f.add(t, at, at+1)
		at++
		known, postings, listed = look()
		if !known {
			require.Zero(t, listed, "far vectors listed before the histogram tells, at %d", at)
			continue
		}
		require.Equal(t, before, postings, "the insert with which the histogram tells split a posting: "+
			"the test needs one that does not, to tell the pass from the split")
	}
	require.Equal(t, len(farIDs), listed, "the far vectors of before, listed when the histogram tells, at %d", at)
	checkFar(t, f, farIDs, map[uint64]bool{}, "when the histogram tells", farFromFile)
}

// An index that a crash leaves with steps in its journal, those of far
// vectors among them, does not trust the file of its list, written at the
// last flush: it makes the list again with a pass, and every far vector,
// those of the steps the journal gives back too, finds itself.
func TestPersistentFarVectorsAfterACrash(t *testing.T) {
	t.Parallel()
	runModes(t, farUnitModes, persistentFarVectorsAfterACrash)
}

func persistentFarVectorsAfterACrash(t *testing.T, mode string) {
	// Just past the 1 000 vectors a list needs (farMinCount), with
	// far vectors before the flush and after it.
	const (
		n       = 1100
		flushed = 1060
		count   = 4
	)
	f := newPersistentFixtureMode(t, n, mode, farBuiltBase)
	farIDs := plantFar(f, persistentDims, 43, count, 1030, 1070)
	f.add(t, 0, flushed)
	require.NoError(t, f.index.Flush())
	f.add(t, flushed, n)
	journaled, err := readGrowJournal(filepath.Join(f.index.dir, growJournalFile))
	require.NoError(t, err)
	require.NotEmpty(t, journaled, "the steps since the flush are in the journal")

	c := f.crashed(t)
	require.NoError(t, c.index.rebuildFar(persistentCtx()))
	checkFar(t, c, farIDs, map[uint64]bool{}, "after a crash", farFromPass)
	c.restart(t)
	checkFar(t, c, farIDs, map[uint64]bool{}, "after a crash and a restart", farFromFile)
}

// An index with no file of its list of far vectors opens without making the
// list: until the pass that makes it again ends, in the background, its
// searches have no list, and a far vector may not be found, nothing else.
// What the writes do meanwhile, between the steps of the pass, is in the list
// when it ends: far vectors that arrive, postings that split, a far vector
// taken out. A sync in the middle of the pass writes no file of the list, and
// a crash in the middle leaves an index that makes the list again.
func TestPersistentFarListMadeAgainInTheBackground(t *testing.T) {
	t.Parallel()
	runModes(t, farUnitModes, persistentFarListMadeAgainInTheBackground)
}

func persistentFarListMadeAgainInTheBackground(t *testing.T, mode string) {
	// Opened just past the 1 000 vectors a list needs (farMinCount),
	// and grown by enough for postings to split while the list is
	// made again.
	const (
		n      = 1400
		opened = 1050
		count  = 4
	)
	ctx := persistentCtx()
	f := newPersistentFixtureMode(t, n, mode, func(cfg *PersistentConfig) { farBuiltBase(cfg); cfg.noMaintenance = true })
	farIDs := plantFar(f, persistentDims, 59, count, 1020, 1150, 1300)
	f.add(t, 0, opened)
	// Flushed first, the index that closes writes no list again.
	require.NoError(t, f.index.Flush())
	file := filepath.Join(f.index.dir, farFileName)
	require.NoError(t, os.Remove(file))
	f.restart(t)

	f.index.mu.RLock()
	rebuilding, list, splits := f.index.g.far.rebuild != nil, f.index.g.st.far, f.index.g.meta.Splits
	f.index.mu.RUnlock()
	require.True(t, rebuilding, "the list is made again")
	require.Nil(t, list, "and the searches have none meanwhile")
	found, _, err := f.index.SearchByVector(ctx, f.vectors[0], 10, nil, nil)
	require.NoError(t, err)
	require.NotEmpty(t, found, "a search without the list")

	// The pass reads every posting but the last, and then a far
	// vector is taken out and vectors arrive, far ones among them:
	// what the writes do to the postings the pass has read is theirs
	// to tell.
	for {
		f.index.mu.RLock()
		left := len(f.index.g.retired) - int(f.index.g.far.rebuild.next)
		f.index.mu.RUnlock()
		if left <= 1 {
			break
		}
		_, err := f.index.rebuildFarSteps(ctx, 1, 1)
		require.NoError(t, err)
	}
	// The posting of the first far vector loses all its other
	// members, and the cleanup merges what is left of it into
	// another: the far vector moves.
	f.index.mu.RLock()
	merged := f.index.g.st.side.postingOf[farIDs[0]]
	var dp diskPosting
	require.NoError(t, f.index.g.fetchMembers(merged, &dp))
	f.index.mu.RUnlock()
	far := map[uint64]bool{}
	for _, id := range farIDs {
		far[id] = true
	}
	gone := []uint64{farIDs[1]}
	for _, id := range dp.docIDs {
		if !far[id] {
			gone = append(gone, id)
		}
	}
	deleted := map[uint64]bool{farIDs[1]: true}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.cleanPasses(ctx, true))
	f.index.mu.RLock()
	retired, moved := f.index.g.retired[merged], f.index.g.st.side.postingOf[farIDs[0]]
	f.index.mu.RUnlock()
	require.True(t, retired, "posting %d merged into another", merged)
	require.NotEqual(t, merged, moved, "the far vector moved")
	f.add(t, opened, n)
	f.index.mu.RLock()
	rebuilding, splitsNow := f.index.g.far.rebuild != nil, f.index.g.meta.Splits
	f.index.mu.RUnlock()
	require.True(t, rebuilding, "the pass is still on")
	require.Greater(t, splitsNow, splits, "postings split while the list was made again")

	require.NoError(t, f.index.Flush())
	_, err = os.Stat(file)
	require.True(t, os.IsNotExist(err), "no file of the list while it is made again")
	c := f.crashed(t)
	require.NoError(t, c.index.rebuildFar(ctx))
	checkFar(t, c, farIDs, deleted, "a crash in the middle of the pass", farFromPass)

	done, err := f.index.rebuildFarSteps(ctx, -1, 1)
	require.NoError(t, err)
	require.True(t, done)
	checkFar(t, f, farIDs, deleted, "made again in the background", farFromPass)
	f.restart(t)
	checkFar(t, f, farIDs, deleted, "made again, after a restart", farFromFile)
}

// The end of the pass that makes the list of far vectors again marks the
// index for the next flush, as every write does, and under the lock the
// flush takes: a flush next to the pass is no data race (with -race), and the
// first flush after it writes the file of the list.
func TestPersistentFarListMadeAgainNextToFlushes(t *testing.T) {
	t.Parallel()
	runModes(t, farUnitModes, persistentFarListMadeAgainNextToFlushes)
}

func persistentFarListMadeAgainNextToFlushes(t *testing.T, mode string) {
	// Just past the 1 000 vectors a list needs (farMinCount).
	const n = 1100
	ctx := persistentCtx()
	f := newPersistentFixtureMode(t, n, mode, func(cfg *PersistentConfig) { farBuiltBase(cfg); cfg.noMaintenance = true })
	plantFar(f, persistentDims, 61, 4, 1050)
	f.add(t, 0, n)
	require.NoError(t, f.index.Flush())
	file := filepath.Join(f.index.dir, farFileName)
	require.NoError(t, os.Remove(file))
	f.restart(t)

	done := make(chan error, 1)
	enterrors.GoWrapper(func() {
		_, err := f.index.rebuildFarSteps(ctx, -1, 1)
		done <- err
	}, testLogger())
	for over := false; !over; {
		select {
		case err := <-done:
			require.NoError(t, err)
			over = true
		default:
		}
		require.NoError(t, f.index.Flush())
	}
	_, err := os.Stat(file)
	require.NoError(t, err, "the file of the list, written by the flush after the pass")
}

// farUnitModes are the ways of keeping the codes the unit tests of the list
// of far vectors on disk run with, but for TestPersistentFarVectorsOfABackup,
// which runs with both: every one of them grows an index past the 1 000
// vectors a list needs, and with no codes in memory the inserts read the
// codes of the postings from the store; with the race detector and the
// coverage of the CI the far vectors of an index with no codes in memory took
// a tenth of the CPU of the package, and the package did not fit in its ten
// minutes. What the list does with no codes in memory, its inserts, the
// backup that leaves its file out and the pass that makes it again, its file
// across a restart, is in that one; every test with both, the deletes with
// no codes in memory of TestPersistentFarVectorsFindThemselves among them, is
// under the slow tag (cells_slow_test.go).
var farUnitModes = []string{ent.CacheModeRouting}

// farBuiltBase has the index of a test of the list of far vectors build its
// base of the first farMinCount vectors, in one go, in place of the
// persistentBase of the fixture and inserts after it: the list of the base
// built in batch (farOfBatch) is where the inserts past those 1 000 start
// from, and the inserts of the 800 vectors between were most of what these
// tests cost with the race detector and the coverage of the CI.
// The far vectors that come before the histogram tells, inserted, are in
// TestPersistentFarVectorsOfBeforeTheHistogramTells.
func farBuiltBase(cfg *PersistentConfig) {
	cfg.BaseSize = farMinCount
}

// runModes runs test in a parallel subtest for every one of modes, named
// after it.
func runModes(t *testing.T, modes []string, test func(t *testing.T, mode string)) {
	t.Helper()
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			test(t, mode)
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

	g.ix.setSearchLoadLimit(func(int) int { return 0 })
	defer g.ix.setSearchLoadLimit(nil)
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
	// The list follows from the posting each vector is assigned to, not
	// from the probe of the edges. A probe of 32 in place of 256 takes the
	// test from 30 s to 8 s with the race detector and atomic coverage,
	// where an index of 300 postings is probed almost whole.
	uc.BuildProbe = 32

	vectors := manifoldVectors(farMinCount-1, 64, 8, 0.1, 3)
	index := buildTestIndex(t, normalizedCopy(vectors), provider, uc)
	st := index.state.Load()
	require.Nil(t, st.far, "too few vectors to tell")
	require.NotNil(t, st.farHist)

	// 1 100 vectors, past farMinCount: the two builds are the whole cost of
	// the test, and with 3 000 the second took most of its 64 s of CPU.
	vectors = normalizedCopy(append(manifoldVectors(1100, 64, 8, 0.1, 3), farVectors(5, 64, 5)...))
	index = buildTestIndex(t, vectors, provider, uc)
	st = index.state.Load()
	require.NotNil(t, st.far)
	require.Subset(t, st.far.docIDs, []uint64{1100, 1101, 1102, 1103, 1104})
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
