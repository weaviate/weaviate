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
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// The rows of an index switched from memory (memedges-diag/design-switch.md,
// section 4): the values of distances the dump wrote carry, after the
// distances, the owner hash of the list and a tag an edge (dumpDistsValue),
// 5·degree + 4 bytes, where the rows mode writes 4·degree. An index in rows
// whose values are those of the dump reads the distances of every list as
// they were, and goes on: its inserts check their inverse edges against those
// distances, its cleanup keeps them in order, and what it writes again is in
// the format of the rows. Without the reader by degree, the first inverse
// edge that lands on such a list fails the insert.
func TestPersistentRowsReadDumpedDistances(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total = persistentBase + 300
	f := newPersistentFixtureWith(t, total, nil)
	f.add(t, 0, persistentBase+150)
	require.NoError(t, f.index.Settle(ctx))

	// Every value of distances in its bucket, of a list that does not wait,
	// written again as the dump writes it. Nothing fails the test with the
	// index held: what closes it takes it.
	want := map[uint64][]float32{}
	rewrite := func() error {
		f.index.writeMu.Lock()
		defer f.index.writeMu.Unlock()
		f.index.mu.Lock()
		defer f.index.mu.Unlock()
		g := f.index.g
		if g.mem != nil {
			return errors.New("the index is in memory, not in rows")
		}
		for p := range uint32(g.meta.Postings) {
			if g.retired[p] {
				continue
			}
			_, ids, lists, err := g.readEdges(p)
			if err != nil {
				return err
			}
			pend := g.pendingOf(p)
			for i, docID := range ids {
				if pend != nil {
					if _, waiting := pend.dists[docID]; waiting {
						continue
					}
				}
				stored, err := g.dists.Get(growDocKey(docID))
				if err != nil {
					return err
				}
				if len(stored) != 4*len(lists[i]) {
					return errors.Errorf("doc %d: %d bytes of distances for %d edges", docID, len(stored), len(lists[i]))
				}
				dists := make([]float32, len(lists[i]))
				for e := range dists {
					dists[e] = getFloat32(stored[4*e:])
				}
				want[docID] = dists
				tags := make([]uint8, len(dists))
				for e := range tags {
					tags[e] = uint8(e*37 + 1)
				}
				owner := 0x5eed0001 + uint32(docID)
				if err := g.dists.Bucket.Put(growDocKey(docID), dumpDistsValue(dists, owner, tags)); err != nil {
					return err
				}
			}
		}
		return nil
	}
	require.NoError(t, rewrite())
	require.Greater(t, len(want), persistentBase, "values written again as the dump writes them")

	view := f.healView(t)
	for docID, dists := range want {
		require.Equal(t, dists, view.dists[docID], "doc %d: the distances of its dumped value", docID)
	}

	// The inserts land inverse edges on those lists, and a cleanup takes
	// vectors out of them.
	f.add(t, persistentBase+150, total)
	var gone []uint64
	for id := uint64(3); id < persistentBase; id += 9 {
		gone = append(gone, id)
	}
	require.NoError(t, f.index.Delete(gone...))
	require.NoError(t, f.index.clean(ctx))
	require.NoError(t, f.index.Settle(ctx))
	f.covered(t, "grown over the dumped values")
	require.Greater(t, f.recall(t, total, 10, func(id uint64) bool {
		for _, d := range gone {
			if d == id {
				return false
			}
		}
		return true
	}), 0.85)
	f.restart(t)
	f.covered(t, "opened again")
}
