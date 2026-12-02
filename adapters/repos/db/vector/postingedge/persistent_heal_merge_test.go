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
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// mergeScene is a merge, through the index, of posting p into posting into,
// the one whose centroid is nearest to p's, of which member m stays when the
// others are deleted; next to it, posting x, whose centroid is the nearest to
// m but for those two, takes a vector r that arrives between m and that
// centroid, whose nearest vector outside x is m.
type mergeScene struct {
	p, into, x uint32
	m          uint64
	vector     []float32
}

// findMergeScene looks for a mergeScene in an index at rest, of the vectors
// of the fixture, every posting it names large enough to stay what it is
// through the cleanup, and with room for what comes. The caller holds
// nothing.
func findMergeScene(t *testing.T, f *persistentFixture) (mergeScene, bool) {
	t.Helper()
	ctx := persistentCtx()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	postingOf := g.st.side.postingOf
	under, threshold := mergeUnder(g.meta.Threshold), g.meta.Threshold
	members := map[uint32][]uint64{}
	var postings []uint32
	for docID := range uint64(len(f.normalized)) {
		if !g.holds(docID) {
			continue
		}
		p := postingOf[docID]
		if members[p] == nil {
			postings = append(postings, p)
		}
		members[p] = append(members[p], docID)
	}
	slices.Sort(postings)
	// The postings the cleanup merges anyway, small as they are, go into
	// their nearest: x must receive none of them.
	receives := map[uint32]bool{}
	for _, q := range postings {
		if int(g.size[q]) < under {
			into, err := g.nearestPosting(ctx, q)
			require.NoError(t, err)
			receives[into] = true
		}
	}
	stays := func(q uint32) bool { return int(g.size[q]) >= under && int(g.size[q])+2 < threshold }
	for _, p := range postings {
		if len(members[p]) < 2 || receives[p] {
			continue
		}
		into, err := g.nearestPosting(ctx, p)
		require.NoError(t, err)
		if !stays(into) || receives[into] {
			continue
		}
		for _, m := range members[p] {
			nearest, err := g.st.centroids.nearest(ctx, f.normalized[m], 4)
			require.NoError(t, err)
			x := uint32(math.MaxUint32)
			for _, q := range nearest {
				if uint32(q) != p && uint32(q) != into {
					x = uint32(q)
					break
				}
			}
			if x == math.MaxUint32 || !stays(x) || receives[x] {
				continue
			}
			// The mean of its members, in the space of the vectors: the
			// centroid the graph holds may be decoded from a code, in another.
			centroid := make([]float32, len(f.normalized[m]))
			for _, u := range members[x] {
				for d, v := range f.normalized[u] {
					centroid[d] += v
				}
			}
			centroid = distancer.Normalize(centroid)
			for step := 1; step <= 12; step++ {
				a := float32(step) / 20
				r := make([]float32, len(centroid))
				for d := range r {
					r[d] = (1-a)*f.normalized[m][d] + a*centroid[d]
				}
				r = distancer.Normalize(r)
				top, err := g.st.centroids.nearest(ctx, r, 1)
				require.NoError(t, err)
				if len(top) == 0 || uint32(top[0]) != x {
					continue
				}
				// Its nearest vector outside x, by brute force.
				best, bestDist := uint64(0), float32(math.MaxFloat32)
				for docID := range uint64(len(f.normalized)) {
					if !g.holds(docID) || postingOf[docID] == x {
						continue
					}
					dist, err := f.provider.SingleDist(r, f.normalized[docID])
					require.NoError(t, err)
					if dist < bestDist {
						best, bestDist = docID, dist
					}
				}
				if best != m {
					break
				}
				return mergeScene{p: p, into: into, x: x, m: m, vector: r}, true
			}
		}
	}
	return mergeScene{}, false
}

// What the merges cost the healing: an index at rest, every vector old,
// loses a share of its vectors, and its cleanup merges the postings left
// small. Every member that moved, old and held, is made recent again, and
// every block after the cleanup is one the merges brought, each of a seed
// that holds only such vectors; they all become old again, and the index is
// whole and heals to the end. The counts go to the log: the merges, the
// vectors made recent again, the blocks and what they read and computed.
func TestPersistentHealMergesCost(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, n = 900, 1200
	f := newVotesFixture(t, n, base, healConfig{})
	f.add(t, 0, n)
	f.healed(t, "the vectors of the fixture healed")
	g := f.index.g
	var gone []uint64
	for docID := uint64(0); docID < n; docID += 5 {
		gone = append(gone, docID, docID+1)
	}
	// A delete runs the cleanup that is due in line: the counts are taken
	// before them.
	was, _ := f.index.healStats()
	cleaned := g.cleaned
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	merges, moved := g.cleaned.Merges-cleaned.Merges, g.cleaned.Moved-cleaned.Moved
	require.Positive(t, merges, "postings merged")
	stats, _ := f.index.healStats()
	assert.EqualValues(t, merges, stats.Merges-was.Merges, "the merges the healing was told of")
	assert.EqualValues(t, moved, stats.Requeued-was.Requeued, "every member that moved was old and held: all made "+
		"recent again")
	assert.EqualValues(t, moved, stats.RecentVectors)
	f.healChecked(t, "merged")

	stats = f.healed(t, "healed")
	assert.Equal(t, stats.Requeued, stats.RequeuedHealed, "every vector made recent again became old")
	blocks := stats.Blocks - was.Blocks
	seedBlocks := stats.CentroidBlocks - was.CentroidBlocks
	assert.Equal(t, seedBlocks, stats.RequeuedOnlyBlocks-was.RequeuedOnlyBlocks, "every block of a seed is one only "+
		"the merges brought")
	assert.Positive(t, stats.RequeuedBlocks-was.RequeuedBlocks)
	t.Logf("%d postings live; %d merges moved %d members, all made recent again; then %d blocks (%d of a seed, "+
		"%.1f a merge, %d completions), %d rankings of them, %v in the blocks of a seed; %d exact and %d code "+
		"distances, %d postings loaded, %d vectors read",
		g.heal.live, merges, moved, blocks, seedBlocks, float64(seedBlocks)/float64(merges),
		stats.Completions-was.Completions, stats.RequeuedRanked-was.RequeuedRanked,
		stats.RequeuedOnlyTime-was.RequeuedOnlyTime, stats.ExactDistances-was.ExactDistances,
		stats.CodeDistances-was.CodeDistances, stats.PostingsLoaded-was.PostingsLoaded,
		stats.VectorsRead.N-was.VectorsRead.N)
}

// The merge of a posting into one that another had crossed with, through the
// index, journey by journey, by what had crossed with the receiving posting:
// an open posting, directly or by the lineage of the splits; a posting that
// settled, whose completion waits having crossed with it, or with nothing
// waiting; and the first journey with a restart between the merge and its
// healing. The member that came, m, is the nearest vector to r, a vector of
// the posting that had crossed, outside r's posting; they never met before
// the merge. Without the fix (2707a45d3e pinned it red in memory) nobody
// crosses the two postings again: the receiving posting has no recent vector
// and is not open, and the other still counts it as crossed, so r never ranks
// m nor gets it as an inverse edge, and its list ends without its nearest.
// With m made recent again, the receiving posting crosses from its own side,
// and r and m meet: r ends with m among its edges, and m with r, keeping of
// the list it had every edge that no nearer one took the place of.
func TestPersistentHealMergeMeetsWhoCrossedTheReceivingPosting(t *testing.T) {
	t.Parallel()
	const base, n = 900, 1200
	tests := []struct {
		name string
		// lineage has the posting cross with a posting the receiving one is
		// taken to be split from; settled has it settle, and waiting leaves
		// the completion of r waiting; restart restarts the index between the
		// merge and its healing.
		lineage, settled, waiting, restart bool
		heal                               healConfig
	}{
		{name: "an open posting crossed with it"},
		{name: "an open posting crossed with the posting it is a half of", lineage: true},
		{name: "a posting that settled crossed with it, its completion waits", settled: true, waiting: true},
		{name: "a posting that settled crossed with it, nothing waits", settled: true},
		{name: "an open posting crossed with it, restarted before the healing", restart: true},
		{name: "an open posting crossed with it, blocks of 2", heal: healConfig{blockPostings: 2}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			f := newVotesFixture(t, n, base, test.heal)
			f.add(t, 0, n)
			f.healed(t, "the vectors of the fixture healed")
			scene, found := findMergeScene(t, f)
			require.True(t, found, "a merge next to a posting that crosses with the one that receives")
			g, h := f.index.g, f.index.g.heal
			t.Logf("posting %d merges into %d; doc %d stays, next to posting %d; %d postings live, threshold %d",
				scene.p, scene.into, scene.m, scene.x, h.live, g.meta.Threshold)

			// r arrives in x, recent, and x has crossed with the receiving
			// posting, by its lineage or directly, and not with p.
			r := uint64(n)
			require.NoError(t, f.index.AddBatch(ctx, []uint64{r}, [][]float32{scene.vector}))
			require.Equal(t, scene.x, g.st.side.postingOf[r], "the vector that arrived next to doc %d", scene.m)
			require.EqualValues(t, healRecentBit, h.state[r])
			var c *healCompletion
			func() {
				f.index.writeMu.Lock()
				defer f.index.writeMu.Unlock()
				f.index.mu.Lock()
				defer f.index.mu.Unlock()
				hp := h.postings[scene.x]
				require.NotNil(t, hp)
				crossed := scene.into
				if test.lineage {
					crossed = uint32(len(g.retired)) + 1000
					h.parent[scene.into] = crossed
				}
				hp.cross(crossed)
				require.True(t, h.crossedWith(hp, scene.into))
				if test.settled {
					require.NoError(t, g.step(func() error { return h.heal(uint32(r), 0) }))
					f.index.dirty = true
					require.Nil(t, h.postings[scene.x], "posting %d settled", scene.x)
					if test.waiting {
						h.settledForCompletion(scene.x, []uint32{crossed}, []uint32{uint32(r)}, [][]float32{nil},
							[]codeEstimator{nil})
						c = h.completions[0]
					}
				}
			}()
			before := f.healView(t)
			kept, keptDists := before.edges[scene.m], before.dists[scene.m]
			require.NotEmpty(t, kept, "doc %d has edges", scene.m)
			require.NotContains(t, kept, uint32(r))

			// The cleanup takes the other members of p out, and merges p.
			var others []uint64
			for docID, q := range before.posting {
				if q == scene.p && docID != scene.m {
					others = append(others, docID)
				}
			}
			// A delete runs the cleanup that is due in line: the counts are
			// taken before them.
			was, _ := f.index.healStats()
			require.NoError(t, f.index.Delete(others...))
			require.NoError(t, f.index.clean(ctx))
			require.Zero(t, f.marked())
			require.True(t, g.retired[scene.p], "posting %d was merged", scene.p)
			require.Equal(t, scene.into, g.st.side.postingOf[scene.m], "doc %d is in the posting p merged into", scene.m)
			require.False(t, g.retired[scene.x])
			require.Equal(t, scene.x, g.st.side.postingOf[r])
			// What had crossed with it still counts it as crossed: the scene is
			// what the merge left it.
			switch {
			case !test.settled:
				hp := h.postings[scene.x]
				require.NotNil(t, hp)
				require.True(t, h.crossedWith(hp, scene.into), "posting %d still counts posting %d as crossed", scene.x,
					scene.into)
			case test.waiting:
				require.True(t, h.crossedIn(c.crossed, scene.into))
			}
			// m is recent again, with its list, and the receiving posting is
			// open with it. (What follows the merge goes on if these fail: the
			// outcome is checked with or without them.)
			assert.EqualValues(t, healRecentBit|healKeptBit, h.state[scene.m], "doc %d is recent, with its list", scene.m)
			if mr := h.recents[uint32(scene.m)]; assert.NotNil(t, mr, "doc %d is recent", scene.m) {
				assert.True(t, mr.keeps)
			}
			assert.NotNil(t, h.postings[scene.into], "posting %d is open", scene.into)
			noticed := 0
			for _, u := range kept {
				if g.holds(uint64(u)) && g.st.side.postingOf[u] != scene.into {
					assert.Contains(t, h.notices[u], uint32(scene.m), "doc %d holds a notice of doc %d", u, scene.m)
					noticed++
				}
			}
			assert.Positive(t, noticed, "edges of doc %d out of its posting", scene.m)
			merged := f.healView(t)
			assert.Equal(t, kept, merged.edges[scene.m], "doc %d keeps its list through the merge", scene.m)
			stats, _ := f.index.healStats()
			assert.Positive(t, stats.Merges-was.Merges)
			assert.Positive(t, stats.Requeued-was.Requeued)
			f.healChecked(t, "merged")

			if test.restart {
				f.restart(t)
				g, h = f.index.g, f.index.g.heal
				f.healChecked(t, "restarted")
				assert.EqualValues(t, healRecentBit|healKeptBit, h.state[scene.m])
				if mr := h.recents[uint32(scene.m)]; assert.NotNil(t, mr, "doc %d is recent after a restart", scene.m) {
					assert.True(t, mr.keeps, "doc %d keeps its list after a restart", scene.m)
				}
				assert.Equal(t, kept, f.healView(t).edges[scene.m])
			}

			stats = f.healed(t, "healed")
			view := f.healView(t)
			assert.Contains(t, view.edges[r], uint32(scene.m), "doc %d, which arrived, has its nearest vector outside "+
				"its posting, doc %d, which came by the merge", r, scene.m)
			assert.Contains(t, view.edges[scene.m], uint32(r), "doc %d, which came by the merge, has doc %d", scene.m, r)
			// Of the list it had, an edge went only for a nearer one, or because
			// it leads into its posting: what went is not nearer than the
			// farthest the list holds now (an old list trades its farthest for
			// a nearer offer, full or not).
			after, afterDists := view.edges[scene.m], view.dists[scene.m]
			worst := float32(math.Inf(1))
			if len(after) > 0 {
				worst = afterDists[len(after)-1]
			}
			for i, u := range kept {
				if slices.Contains(after, u) || !g.holds(uint64(u)) || view.posting[uint64(u)] == scene.into {
					continue
				}
				assert.GreaterOrEqual(t, keptDists[i], worst, "doc %d lost its edge to doc %d, at %v, and its list holds one "+
					"farther, at %v", scene.m, u, keptDists[i], worst)
			}
			if test.restart {
				// What the index counts starts again when it opens: those made
				// recent again are recent with their lists when it opens.
				assert.Positive(t, stats.RequeuedHealed)
			} else {
				assert.EqualValues(t, stats.Requeued, stats.RequeuedHealed, "every vector made recent again became old")
			}
			assert.Positive(t, stats.RequeuedBlocks)
			assert.Positive(t, stats.RequeuedRanked)
			t.Logf("%d merges, %d made recent again: %d blocks with them ranking (%d rankings), %d only theirs in %v; "+
				"%d blocks in all", stats.Merges, stats.Requeued, stats.RequeuedBlocks, stats.RequeuedRanked,
				stats.RequeuedOnlyBlocks, stats.RequeuedOnlyTime, stats.Blocks)
		})
	}
}
