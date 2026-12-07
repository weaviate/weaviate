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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// memLayout tells how the fixture's index in memory is laid out: by posting,
// and whether it is in memory at all.
func (f *persistentFixture) memLayout(t *testing.T) (inMemory, byPosting bool) {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	require.NotNil(t, f.index.g)
	m := f.index.g.mem
	return m != nil, m != nil && m.byPosting
}

// searched returns the answers of the fixture's queries with their distances.
func (f *persistentFixture) answersWithDists(t *testing.T, k int) ([][]uint64, [][]float32) {
	t.Helper()
	ctx := persistentCtx()
	ids, dists := make([][]uint64, len(f.queries)), make([][]float32, len(f.queries))
	for i, query := range f.queries {
		var err error
		ids[i], dists[i], err = f.index.SearchByVector(ctx, query, k, nil)
		require.NoError(t, err, "query %d", i)
	}
	return ids, dists
}

// The user's order of 4 December, on the layout by posting: «con un solo
// llamador y el mismo orden de llegada, las listas, las distancias y las
// respuestas tienen que ser idénticas a las del control». The control of
// today, the index in memory in pages by doc id with the insert of always
// (no healing), against the same index laid out by posting (memBlock), which
// its search reads in place: one caller, the same writes in the same order.
// Every list, every distance and every answer with its distance, and every
// posting, the same after the base, through the splits of the growth, a
// cleanup that takes vectors out and merges postings, doc ids given to new
// vectors, and the growth that follows; and each index whole as its rows
// hold it (checkMem, checkBlocks).
func TestPersistentMemBlocksEqualPages(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 400
	layouts := []struct {
		name  string
		pages bool
	}{{name: "pages", pages: true}, {name: "blocks"}}
	fixtures := make([]*persistentFixture, len(layouts))
	for i, layout := range layouts {
		fixtures[i] = memFixture(t, total, func(cfg *PersistentConfig) {
			cfg.noBackground = true
			cfg.memPages = layout.pages
			// The split of a posting published after its batch, which only
			// the layout by posting has (grow_late.go), splits at another
			// point of the growth than the control: the two compared are the
			// layouts, with the splits where they ever were. The batches of
			// the blocks still deliver after they let the index go, which
			// writes the same.
			cfg.noLateSplit = true
		})
	}
	same := func(at string) {
		t.Helper()
		var views []healView
		var ids [][][]uint64
		var dists [][][]float32
		for i, f := range fixtures {
			inMemory, byPosting := f.memLayout(t)
			require.True(t, inMemory, "%s: %s in memory", at, layouts[i].name)
			require.Equal(t, !layouts[i].pages, byPosting, "%s: %s laid out by posting", at, layouts[i].name)
			f.covered(t, at)
			views = append(views, f.healView(t))
			answer, dist := f.answersWithDists(t, 10)
			ids, dists = append(ids, answer), append(dists, dist)
		}
		require.Equal(t, views[0].posting, views[1].posting, "%s: the postings", at)
		require.Equal(t, views[0].edges, views[1].edges, "%s: the lists", at)
		require.Equal(t, views[0].dists, views[1].dists, "%s: the distances", at)
		require.Equal(t, ids[0], ids[1], "%s: the answers", at)
		require.Equal(t, dists[0], dists[1], "%s: the distances of the answers", at)
	}
	for _, f := range fixtures {
		f.add(t, 0, persistentBase)
	}
	same("the base")
	for _, f := range fixtures {
		f.add(t, persistentBase, total-80)
	}
	same("grown")
	// A seventh taken out, and of the two smallest postings all members but
	// two, which leaves them to merge; their doc ids given to other vectors.
	var gone []uint64
	for id := uint64(0); id < total-80; id += 7 {
		gone = append(gone, id)
	}
	{
		f := fixtures[0]
		f.index.mu.RLock()
		g := f.index.g
		members := map[uint32][]uint64{}
		for id := range uint64(total - 80) {
			if p := g.st.side.postingOf[id]; p != unplaced && id%7 != 0 {
				members[p] = append(members[p], id)
			}
		}
		f.index.mu.RUnlock()
		var smallest []uint32
		for p := range members {
			smallest = append(smallest, p)
		}
		slices.SortFunc(smallest, func(a, b uint32) int {
			if d := len(members[a]) - len(members[b]); d != 0 {
				return d
			}
			return int(a) - int(b)
		})
		require.GreaterOrEqual(t, len(smallest), 3, "postings to merge")
		for _, p := range smallest[:2] {
			gone = append(gone, members[p][2:]...)
		}
		slices.Sort(gone)
	}
	more := near(fixtures[0].vectors[3], len(gone), 11)
	for _, f := range fixtures {
		require.NoError(t, f.index.Delete(gone...))
		require.NoError(t, f.index.clean(persistentCtx()))
	}
	same("cleaned")
	for _, f := range fixtures {
		require.NoError(t, f.index.AddBatch(persistentCtx(), gone, more))
		f.add(t, total-80, total)
	}
	same("doc ids given again, and grown")
	for _, f := range fixtures {
		f.index.mu.RLock()
		g := f.index.g
		splits, merges, removed := g.meta.Splits, g.meta.Merges, g.cleaned.Removed
		f.index.mu.RUnlock()
		require.Positive(t, splits, "the postings split")
		require.Positive(t, merges, "the cleanup merged postings")
		require.Positive(t, removed, "the cleanup took vectors out")
	}
}

// The dump: a posting's block encodes straight into the rows of today
// (memBlock.rows), byte for byte what the index with its edges in rows holds
// for the same posting after the same writes: the values of its row of
// members, in their order; its row of edges as that index writes it when the
// posting settles (writeRow: its row with what waits of it in memory over
// it), and as it is on disk where nothing waits; and the distances of every
// member. Through the growth with splits and a cleanup that takes vectors out
// and merges postings. Nothing is written by the blocks.
func TestPersistentMemBlocksEncodeToRows(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 300
	rows := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		cfg.noBackground = true
		cfg.rowEdges = true
	})
	blocks := memFixture(t, total, func(cfg *PersistentConfig) { cfg.noBackground = true })
	for _, f := range []*persistentFixture{rows, blocks} {
		f.add(t, 0, total)
	}
	compare := func(at string) {
		t.Helper()
		require.NoError(t, rows.index.Flush())
		rows.index.writeMu.Lock()
		defer rows.index.writeMu.Unlock()
		rows.index.mu.Lock()
		defer rows.index.mu.Unlock()
		blocks.index.mu.RLock()
		defer blocks.index.mu.RUnlock()
		r, b := rows.index.g, blocks.index.g
		require.True(t, b.mem != nil && b.mem.byPosting, "%s: laid out by posting", at)
		require.Nil(t, r.mem, "%s: in rows", at)
		require.Equal(t, r.meta.Postings, b.meta.Postings, "%s: the postings", at)
		words := b.meta.ScanCodeWords
		var dp diskPosting
		encoded, onDisk := 0, 0
		for p := range uint32(b.meta.Postings) {
			require.Equal(t, r.retired[p], b.retired[p], "%s: posting %d retired", at, p)
			if b.retired[p] {
				continue
			}
			members, edges, dists, err := b.mem.block(p).rows(words)
			require.NoError(t, err)
			values, err := r.postings.Bucket.SetList(diskKey(p, diskBlockMembers))
			require.NoError(t, err)
			require.Equal(t, values, members, "%s: the row of members of posting %d", at, p)
			require.NoError(t, readMembers(r.postings.Bucket, words, p, int(r.size[p]), &dp))
			_, ids, lists, err := r.readEdges(p)
			require.NoError(t, err)
			settled, err := growEdgesBlock(ids, lists)
			require.NoError(t, err)
			require.Equal(t, settled, edges, "%s: the row of edges of posting %d, settled", at, p)
			if r.pending[p] == nil {
				row, err := r.getRow(p)
				require.NoError(t, err)
				require.Equal(t, row, edges, "%s: the row of edges of posting %d, on disk", at, p)
				onDisk++
			}
			require.Equal(t, dp.docIDs, ids, "%s: the members of posting %d, in the row of edges", at, p)
			for i, docID := range dp.docIDs {
				stored, _, err := r.distsOf(p, docID, len(lists[i]))
				require.NoError(t, err)
				require.Equal(t, growDistsValue(stored), dists[i], "%s: the distances of doc %d", at, docID)
			}
			encoded += len(members)
		}
		require.Equal(t, int(b.meta.Live), encoded, "%s: every vector encoded", at)
		require.Positive(t, onDisk, "%s: postings whose row of edges is on disk as it is", at)
	}
	compare("grown")
	var gone []uint64
	for id := uint64(0); id < total; id += 5 {
		gone = append(gone, id)
	}
	for _, f := range []*persistentFixture{rows, blocks} {
		require.NoError(t, f.index.Delete(gone...))
		require.NoError(t, f.index.clean(persistentCtx()))
	}
	compare("cleaned")
}
