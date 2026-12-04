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
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
)

// What the tests and the benchmarks check an index that grows on disk
// (grow.go) with, and the control of its reorganization: none of it is part
// of the index. It was in grow_test.go with the index until the index moved
// to the package.

// cleanCentroidGraph removes the deleted centroids from the graph for good.
func (g *growIndex) cleanCentroidGraph() error {
	return g.st.centroids.graph.CleanUpTombstonedNodes(func() bool { return false })
}

// checkCoverage checks the invariant of the inserts against what is on disk,
// as the streaming index checks it against its memory
// (streamIndex.checkCoverage): every live vector is in exactly one posting,
// the one the persisted map gives it, with a routing code; no live posting
// holds anything else; every member has one list of edges, which lead to
// live vectors outside its own posting, with a distance each; and the
// centroid graph holds the live postings and none of the retired ones. Where
// the postings carry their halo, that of every live posting has the endpoint
// of every edge of its members, with the routing code the index keeps for it.
// It reads every row of the store.
func (g *growIndex) checkCoverage() error {
	st := g.st
	keys := len(g.live)
	mapped := make([]uint32, keys)
	for i := range mapped {
		mapped[i] = unplaced
	}
	inMap := 0
	err := growScan(g.posts.Bucket, func(key, value []byte) error {
		docID := binary.BigEndian.Uint32(key)
		if int(docID) >= keys {
			return errors.Errorf("the map on disk holds doc %d, past the %d keys", docID, keys)
		}
		mapped[docID] = binary.LittleEndian.Uint32(value)
		inMap++
		return nil
	})
	if err != nil {
		return err
	}
	if inMap != g.meta.Live {
		return errors.Errorf("the map on disk holds %d docs, %d are live", inMap, g.meta.Live)
	}
	for docID, p := range mapped {
		if p != st.side.postingOf[docID] {
			return errors.Errorf("the map on disk puts doc %d in posting %d, the one in memory in %d", docID, p, st.side.postingOf[docID])
		}
		if g.live[docID] != (p != unplaced) {
			return errors.Errorf("doc %d is live: %v, and the map on disk puts it in %d", docID, g.live[docID], p)
		}
	}
	coded := 0
	words := st.side.codeWords
	// The codes as their bucket holds them, which is all an index opened
	// without them in memory has.
	onDisk := make([]uint64, keys*words)
	err = growScan(g.routing.Bucket, func(key, value []byte) error {
		docID := binary.BigEndian.Uint32(key)
		if int(docID) >= keys || !g.live[docID] {
			return errors.Errorf("a routing code on disk for doc %d, which is not live", docID)
		}
		if len(value) != 8*words {
			return errors.Errorf("the routing code of doc %d takes %d bytes on disk", docID, len(value))
		}
		for i := range words {
			onDisk[int(docID)*words+i] = binary.LittleEndian.Uint64(value[8*i:])
			if !g.noCodes && onDisk[int(docID)*words+i] != st.side.codes[int(docID)*words+i] {
				return errors.Errorf("doc %d has another routing code on disk than in memory", docID)
			}
		}
		coded++
		return nil
	})
	if g.noCodes && len(st.side.codes) != 0 {
		return errors.Errorf("an index opened with no codes in memory holds %d words of them", len(st.side.codes))
	}
	if err != nil {
		return err
	}
	if coded != g.meta.Live {
		return errors.Errorf("%d routing codes on disk for %d live docs", coded, g.meta.Live)
	}

	// With codes the centroids are in the graph alone, and nothing of them in
	// float32: the graph holds the live ones (below).
	centroids := len(st.centroids.vectors)
	if st.centroids.codes {
		if centroids != 0 {
			return errors.Errorf("a centroid graph with codes holds %d centroids in float32", centroids)
		}
		centroids = g.meta.Postings
	}
	if len(g.retired) != g.meta.Postings || len(g.size) != g.meta.Postings || centroids != g.meta.Postings {
		return errors.Errorf("%d postings, %d retired flags, %d sizes and %d centroids",
			g.meta.Postings, len(g.retired), len(g.size), centroids)
	}
	count := make([]uint8, keys)
	var dp diskPosting
	var halo growHalo
	for p := range uint32(g.meta.Postings) {
		if g.retired[p] {
			if g.size[p] != 0 {
				return errors.Errorf("retired posting %d counts %d vectors", p, g.size[p])
			}
			if st.centroids.graph.ContainsDoc(uint64(p)) {
				return errors.Errorf("retired posting %d is still in the centroid graph", p)
			}
			if g.consolidated() {
				// Its row of edges went with it, and nothing of it waits.
				// Next to the members the store may still hold the row,
				// with the members, until a compaction skips its keys.
				var row []byte
				if !g.meta.RowsWithMembers {
					var err error
					if row, err = g.getRow(p); err != nil {
						return errors.Wrapf(err, "read the row of edges of posting %d", p)
					}
				}
				if row != nil || g.pending[p] != nil {
					return errors.Errorf("retired posting %d still has a row of edges, or changes waiting", p)
				}
			}
			continue
		}
		if !st.centroids.graph.ContainsDoc(uint64(p)) {
			return errors.Errorf("live posting %d is not in the centroid graph", p)
		}
		if err := g.fetchMembers(p, &dp); err != nil {
			return err
		}
		if err := g.fetchLists(p, &dp); err != nil {
			return err
		}
		if err := g.joinLists(p, &dp); err != nil {
			return err
		}
		if len(dp.docIDs) == 0 {
			return errors.Errorf("live posting %d is empty", p)
		}
		if g.haloed() {
			if _, err := g.fetchHalo(p, &halo); err != nil {
				return err
			}
			for i, docID := range dp.docIDs {
				for _, endpoint := range dp.edgesOfMember(i) {
					code := halo.find(endpoint)
					if code == nil {
						return errors.Errorf("doc %d, in posting %d, has an edge to doc %d, which is not in the halo of the posting",
							docID, p, endpoint)
					}
					if int(endpoint) < keys && !slices.Equal(code, onDisk[int(endpoint)*words:(int(endpoint)+1)*words]) {
						return errors.Errorf("the halo of posting %d has another code for doc %d than the index keeps for it", p, endpoint)
					}
				}
			}
		} else if values, err := g.postings.Bucket.SetRawList(diskKey(p, diskBlockHalo)); err != nil || len(values) > 0 {
			return errors.Errorf("posting %d of an index without halos has %d values of one (%v)", p, len(values), err)
		}
		if g.consolidated() {
			// Its row of edges and what waits hold a list for its members
			// and for nobody else: joinLists found one for each.
			lists := len(dp.row.ids)
			if pend := g.pending[p]; pend != nil {
				for _, docID := range pend.order {
					if !slices.Contains(dp.row.ids, uint32(docID)) {
						lists++
					}
				}
			}
			if lists != len(dp.docIDs) {
				return errors.Errorf("posting %d has %d members and %d lists of edges, in its row and waiting", p, len(dp.docIDs), lists)
			}
		}
		for i, docID := range dp.docIDs {
			if docID >= uint64(keys) || !g.live[docID] {
				return errors.Errorf("posting %d holds doc %d, which is not live", p, docID)
			}
			if mapped[docID] != p {
				return errors.Errorf("posting %d holds doc %d, which the map puts in %d", p, docID, mapped[docID])
			}
			if count[docID]++; count[docID] > 1 {
				return errors.Errorf("doc %d is in two postings", docID)
			}
			edges := dp.edgesOfMember(i)
			for _, endpoint := range edges {
				if int(endpoint) >= keys || !g.live[endpoint] {
					return errors.Errorf("doc %d has an edge to doc %d, which is not live", docID, endpoint)
				}
				// A merge of two postings leaves the edges between them
				// as they were.
				if mapped[endpoint] == p && g.meta.Merges == 0 {
					return errors.Errorf("doc %d has an edge into its own posting %d, to doc %d", docID, p, endpoint)
				}
			}
			stored, _, err := g.distsOf(p, docID, len(edges))
			if err != nil {
				return err
			}
			if len(stored) != len(edges) {
				return errors.Errorf("doc %d has %d edges and %d bytes of distances", docID, len(edges), 4*len(stored))
			}
		}
	}
	for docID, live := range g.live {
		if live && count[docID] != 1 {
			return errors.Errorf("live doc %d is in %d postings", docID, count[docID])
		}
	}
	if err := g.checkMem(); err != nil {
		return err
	}
	if err := g.checkWaiting(); err != nil {
		return err
	}
	if err := g.checkBuilt(); err != nil {
		return err
	}
	if err := g.checkMarkedPostings(); err != nil {
		return err
	}
	return g.checkSlots()
}

// checkMarkedPostings checks, in an index that keeps which postings hold a
// vector marked deleted (growOpen.postingMarks), that the table has an entry
// for every posting, tells of every posting that holds a marked vector, and is
// the one the searches read. A posting it tells of that holds none is not an
// error: the scan of it reads the marks of its members, as every scan does
// without the table. An index that does not keep the table gives the searches
// none.
func (g *growIndex) checkMarkedPostings() error {
	read := g.st.markedPostings
	if g.markedPostings == nil {
		if read != nil {
			return errors.Errorf("the index keeps no table of the postings that hold a marked vector, and its searches read one of %d", len(read))
		}
		return nil
	}
	if len(g.markedPostings) != g.meta.Postings {
		return errors.Errorf("the table of the postings that hold a marked vector has %d entries, for %d postings",
			len(g.markedPostings), g.meta.Postings)
	}
	if len(read) != len(g.markedPostings) || (len(read) > 0 && &read[0] != &g.markedPostings[0]) {
		return errors.Errorf("the searches read a table of %d postings that hold a marked vector, and not the one of %d the index keeps",
			len(read), len(g.markedPostings))
	}
	for docID, gone := range g.deleted {
		if !gone {
			continue
		}
		p := g.st.side.postingOf[docID]
		if p == unplaced || int(p) >= len(g.markedPostings) {
			return errors.Errorf("doc %d is marked deleted, and the map puts it in posting %d", docID, p)
		}
		if !g.markedPostings[p] {
			return errors.Errorf("doc %d, in posting %d, is marked deleted, and the table does not tell of its posting", docID, p)
		}
	}
	return nil
}

// checkBuilt checks that the index knows when the edges of every vector it
// holds were built, of no other, and that the file says what the memory does.
func (g *growIndex) checkBuilt() error {
	if g.built == nil {
		return errors.New("the index does not keep when the edges of its vectors were built")
	}
	raw, err := os.ReadFile(filepath.Join(g.dir, growBuiltFile))
	if err != nil {
		return err
	}
	if g.builtAt == nil {
		// No table in memory: the file alone says when the edges of the
		// vectors were built, and must still know every vector held.
		for docID, live := range g.live {
			onDisk := uint32(0)
			if 4*docID+4 <= len(raw) {
				onDisk = binary.LittleEndian.Uint32(raw[4*docID:])
			}
			if live != (onDisk > 0) {
				return errors.Errorf("doc %d is live: %v, and the file has its edges built with %d vectors", docID, live, onDisk)
			}
		}
		return nil
	}
	if len(g.builtAt) != len(g.live) {
		return errors.Errorf("the edges of %d doc ids have a time, with %d doc ids", len(g.builtAt), len(g.live))
	}
	for docID, live := range g.live {
		built := g.builtAt[docID]
		if live != (built > 0) {
			return errors.Errorf("doc %d is live: %v, and its edges were built with %d vectors", docID, live, built)
		}
		onDisk := uint32(0)
		if 4*docID+4 <= len(raw) {
			onDisk = binary.LittleEndian.Uint32(raw[4*docID:])
		}
		if onDisk != built {
			return errors.Errorf("the edges of doc %d were built with %d vectors in memory and %d on disk", docID, built, onDisk)
		}
	}
	return nil
}

// checkWaiting checks, in an index that keeps what waits of its edges in a
// bucket, that the bucket holds what waits in memory and nothing else: the
// same members, each with the same list and the same distances.
func (g *growIndex) checkWaiting() error {
	if g.waiting == nil {
		return nil
	}
	inBucket := int64(0)
	err := growScan(g.waiting.Bucket, func(key, value []byte) error {
		docID := uint64(binary.BigEndian.Uint32(key))
		if docID >= uint64(len(g.live)) || !g.live[docID] {
			return errors.Errorf("a change to the edges of doc %d waits on disk, and the doc is not live", docID)
		}
		p := g.st.side.postingOf[docID]
		pend := g.pending[p]
		if pend == nil {
			return errors.Errorf("a change to the edges of doc %d waits on disk, and nothing of posting %d waits in memory", docID, p)
		}
		list, dists, err := growPendingDecode(value)
		if err != nil {
			return err
		}
		inMemory, waits := pend.lists[docID]
		if !waits || !slices.Equal(inMemory, list) || !slices.Equal(pend.dists[docID], dists) {
			return errors.Errorf("doc %d has the edges %v waiting on disk, and %v in memory (waiting: %v)", docID, list, inMemory, waits)
		}
		inBucket++
		return nil
	})
	if err != nil {
		return err
	}
	if inBucket != g.pendingMembers {
		return errors.Errorf("%d changes to the edges wait on disk, and %d in memory", inBucket, g.pendingMembers)
	}
	return nil
}

// checkSlots checks, in an index whose vectors have slots, that every live
// doc has one of its own, under the next one to give, and that the table on
// disk is the one in memory.
func (g *growIndex) checkSlots() error {
	if g.meta.VectorGen == 0 {
		return nil
	}
	if len(g.slotOf) != len(g.live) {
		return errors.Errorf("a table of %d slots for %d doc ids", len(g.slotOf), len(g.live))
	}
	raw, err := os.ReadFile(filepath.Join(g.dir, growSlotsName(g.meta.VectorGen)))
	if err != nil {
		return err
	}
	taken := make(map[uint32]int, g.meta.Live)
	for docID, live := range g.live {
		slot := g.slotOf[docID]
		if !live {
			continue
		}
		if slot == diskNoSlot || slot >= g.nextSlot {
			return errors.Errorf("live doc %d has the slot %d, with %d given", docID, slot, g.nextSlot)
		}
		if other, twice := taken[slot]; twice {
			return errors.Errorf("docs %d and %d share the slot %d", other, docID, slot)
		}
		taken[slot] = docID
		if 4*docID+4 > len(raw) || binary.LittleEndian.Uint32(raw[4*docID:]) != slot+1 {
			return errors.Errorf("doc %d has the slot %d in memory and another on disk", docID, slot)
		}
	}
	return nil
}

// sameAs tells the first difference between the index on disk and a
// streaming index that grew by the same inserts: the postings with their
// members in order, their codes and their edges, read from the store, the
// posting map and the routing codes. Nil when there is none.
func (g *growIndex) sameAs(s *streamIndex) error {
	lists := s.st.postings.lists
	if len(lists) != g.meta.Postings {
		return errors.Errorf("%d postings on disk, %d in memory", g.meta.Postings, len(lists))
	}
	if !slices.Equal(g.live, s.live) {
		return errors.New("the live docs differ")
	}
	if !slices.Equal(g.st.side.postingOf, s.st.side.postingOf) {
		return errors.New("the posting maps differ")
	}
	if g.noCodes {
		// The codes of the index are in their bucket alone.
		for docID, held := range g.live {
			if !held {
				continue
			}
			code, _, err := g.routingCode(uint64(docID))
			if err != nil {
				return err
			}
			if !slices.Equal(code, s.st.side.code(uint32(docID))) {
				return errors.Errorf("the routing code of doc %d differs", docID)
			}
		}
	} else if !slices.Equal(g.st.side.codes, s.st.side.codes) {
		return errors.New("the routing codes differ")
	}
	if !slices.Equal(g.retired, s.retired) {
		return errors.New("the retired postings differ")
	}
	var dp diskPosting
	for p := range uint32(len(lists)) {
		l := &lists[p]
		if g.retired[p] {
			continue
		}
		if err := g.fetchMembers(p, &dp); err != nil {
			return err
		}
		if err := g.fetchLists(p, &dp); err != nil {
			return err
		}
		if err := g.joinLists(p, &dp); err != nil {
			return err
		}
		switch {
		case !slices.Equal(dp.docIDs, l.docIDs):
			return errors.Errorf("posting %d holds other members on disk, or in another order: %d and %d of them",
				p, len(dp.docIDs), len(l.docIDs))
		case !slices.Equal(dp.codes, l.codes):
			return errors.Errorf("posting %d holds other codes on disk", p)
		}
		for i, docID := range dp.docIDs {
			if !slices.Equal(dp.edgesOfMember(i), l.edgesOf(i)) {
				return errors.Errorf("doc %d, in posting %d, has the edges %v on disk and %v in memory",
					docID, p, dp.edgesOfMember(i), l.edgesOf(i))
			}
		}
	}
	return nil
}

// reorganizeGrowIndex writes to dir, which must exist and be empty, the index
// src holds, laid out again as a reorganization in the background would
// leave it, without the compaction of the store: the control of v5.0
// (bench-report.md, "control de reorganización"). Every row of every live
// posting is read from src and added to a new bucket that is flushed once,
// so that it ends as one segment, with nothing that was replaced in it. The
// format of the rows is the same. The other buckets are written again entry
// by entry, and the centroids and their graph are copied.
//
// With consolidated edges (the combined control of v5.1) the row of edges of
// every live posting, which is one value already, is written to a new bucket
// of rows that is flushed once too, with its lists in the order of the
// members of the posting. Nothing may be waiting in memory: what waits is
// written first (flushPending).
//
// With orderVectors the exact vectors are written again too, those of every
// posting in a row, in the order of its members, and the index gets the
// table that tells where the vector of every doc id is. Without it the
// vectors file is the one of src, linked.
func reorganizeGrowIndex(ctx context.Context, logger logrus.FieldLogger, src *growIndex, dir string, orderVectors bool,
) (err error) {
	if entries, err := os.ReadDir(dir); err != nil {
		return err
	} else if len(entries) > 0 {
		return errors.Errorf("%s is not empty", dir)
	}
	if src.frozen {
		return errors.New("the index was laid out again already")
	}
	if src.meta.VectorGen > 0 {
		return errors.New("the vectors of the index have slots: it lays them out again itself (growIndex.layOut)")
	}
	if len(src.pending) > 0 {
		return errors.Errorf("%d postings have changes to their edges waiting in memory: they are written first", len(src.pending))
	}
	if err := src.sync(); err != nil {
		return err
	}
	path := func(name string) string { return filepath.Join(dir, name) }
	for _, name := range []string{diskMeanFile, diskCentroidFile} {
		raw, err := os.ReadFile(filepath.Join(src.dir, name))
		if err != nil {
			return err
		}
		if err := os.WriteFile(path(name), raw, 0o644); err != nil {
			return err
		}
	}
	if err := os.CopyFS(path(diskGraphDir), os.DirFS(filepath.Join(src.dir, diskGraphDir))); err != nil {
		return errors.Wrap(err, "copy the centroid graph")
	}

	dst := &growIndex{dir: dir, logger: logger, provider: src.provider, meta: src.meta}
	if err := dst.openStore(ctx, growOpen{}); err != nil {
		return err
	}
	defer func() {
		if shut := dst.lsm.Shutdown(ctx); err == nil {
			err = errors.Wrap(shut, "close the store")
		}
	}()
	// Nothing is flushed until everything is written: the store only
	// flushes when its cycles are called, and nothing calls them here.
	for _, buckets := range [][2]*lsmkv.Bucket{
		{src.posts.Bucket, dst.posts.Bucket}, {src.routing.Bucket, dst.routing.Bucket}, {src.dists.Bucket, dst.dists.Bucket},
	} {
		err := growScan(buckets[0], func(key, value []byte) error {
			return buckets[1].Put(slices.Clone(key), slices.Clone(value))
		})
		if err != nil {
			return errors.Wrap(err, "write a bucket again")
		}
	}

	dims, words := src.meta.Dims, src.meta.ScanCodeWords
	var slotOf []uint32
	var vectors *os.File
	if orderVectors {
		slotOf = make([]uint32, src.meta.Keys)
		for i := range slotOf {
			slotOf[i] = diskNoSlot
		}
		if vectors, err = os.OpenFile(path(diskVectorFile), os.O_RDWR|os.O_CREATE, 0o644); err != nil {
			return err
		}
		defer func() {
			if closed := vectors.Close(); err == nil {
				err = closed
			}
		}()
	}
	var dp diskPosting
	var raw, batch []byte
	slot := uint32(0)
	for p := range uint32(src.meta.Postings) {
		if src.retired[p] {
			continue
		}
		if err := src.fetchMembers(p, &dp); err != nil {
			return err
		}
		if err := src.fetchLists(p, &dp); err != nil {
			return err
		}
		if err := src.joinLists(p, &dp); err != nil {
			return err
		}
		n := len(dp.docIDs)
		members, lists := make([][]byte, n), make([][]byte, n)
		// With consolidated edges, the lists of the row, by member.
		var rowLists [][]uint32
		if src.consolidated() {
			rowLists = make([][]uint32, n)
		}
		batch = batch[:0]
		first := slot
		for i, docID := range dp.docIDs {
			members[i] = growMemberValue(docID, dp.codes[i*words:(i+1)*words])
			if src.consolidated() {
				rowLists[i] = dp.edgesOfMember(i)
			} else {
				lists[i] = growEdgesValue(docID, dp.edgesOfMember(i))
			}
			if orderVectors {
				if raw, _, err = src.exact(docID, raw, nil); err != nil {
					return err
				}
				batch = append(batch, raw...)
				slotOf[docID] = slot
				slot++
			}
		}
		if err := dst.postings.SetAdd(diskKey(p, diskBlockMembers), members); err != nil {
			return errors.Wrapf(err, "write the members of posting %d", p)
		}
		if src.consolidated() {
			block, err := growEdgesBlock(dp.docIDs, rowLists)
			if err != nil {
				return errors.Wrapf(err, "the row of edges of posting %d", p)
			}
			if err := dst.putRow(p, nil, block); err != nil {
				return errors.Wrapf(err, "write the row of edges of posting %d", p)
			}
		} else if err := dst.postings.SetAdd(diskKey(p, diskBlockEdges), lists); err != nil {
			return errors.Wrapf(err, "write the edges of posting %d", p)
		}
		if orderVectors {
			// The vectors of a posting, in a row.
			if _, err := vectors.WriteAt(batch, int64(first)*int64(4*dims)); err != nil {
				return errors.Wrapf(err, "write the vectors of posting %d", p)
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if orderVectors {
		if err := writeArray(path(growSlotsFile), 4, binary.LittleEndian.PutUint32, slotOf); err != nil {
			return errors.Wrap(err, "write where the vectors are")
		}
	} else if err := os.Link(filepath.Join(src.dir, diskVectorFile), path(diskVectorFile)); err != nil {
		return errors.Wrap(err, "link the vectors")
	}
	if err := dst.flushAll(); err != nil {
		return err
	}
	return dst.writeMeta()
}

// sizeOnDisk returns the bytes of the files under a directory.
func sizeOnDisk(dir string) (int64, error) {
	total := int64(0)
	err := filepath.WalkDir(dir, func(_ string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	return total, err
}

// checkMem checks what an index in memory keeps there (grow_mem.go) against
// its rows of members on disk and its tables: the members of every live
// posting, in the order of its row, with the code of each as the row holds
// it; nothing for the postings that are retired; a page for every doc it
// holds; no list, and no code, for a doc it does not hold; no list longer
// than the meta allows. An index with its edges in rows has nothing to check.
// checkBlocks checks the index in memory laid out by posting, past what
// checkMem checks of every layout: the arrays of every block of a length of
// its members, no block for a retired posting, every live doc in the block
// of its posting at its place, with no more edges than a list holds, and no
// doc that is not live in a block.
func (g *growIndex) checkBlocks() error {
	m := g.mem
	words := m.codeWords
	inBlocks := 0
	for p, b := range m.blocks {
		if b == nil {
			continue
		}
		if p >= len(g.retired) || g.retired[p] {
			return errors.Errorf("posting %d is retired and has a block of %d members", p, b.len())
		}
		n := b.len()
		if len(b.codes) != n*words || len(b.deg) != n || len(b.edges) != n*memDegree || len(b.dists) != n*memDegree {
			return errors.Errorf("the block of posting %d has %d members, %d words of codes, %d degrees, %d and %d places "+
				"of edges and distances", p, n, len(b.codes), len(b.deg), len(b.edges), len(b.dists))
		}
		if cap(b.docIDs)%memBlockStep != 0 {
			return errors.Errorf("the block of posting %d has room for %d members, not a step of %d", p, cap(b.docIDs),
				memBlockStep)
		}
		for i, docID := range b.docIDs {
			if int(docID) >= len(m.place) || int(m.place[docID]) != i {
				return errors.Errorf("doc %d is member %d of the block of posting %d, and its place says otherwise", docID, i, p)
			}
			if int(docID) >= len(g.live) || !g.live[docID] || g.st.side.postingOf[docID] != uint32(p) {
				return errors.Errorf("doc %d is in the block of posting %d, and the index does not hold it there", docID, p)
			}
			if int(b.deg[i]) > g.meta.Neighbors {
				return errors.Errorf("doc %d has %d edges in memory, a list holds %d", docID, b.deg[i], g.meta.Neighbors)
			}
		}
		inBlocks += n
	}
	live := 0
	for docID, held := range g.live {
		if !held {
			continue
		}
		live++
		if b, _ := m.where(uint32(docID)); b == nil {
			return errors.Errorf("doc %d is live and in no block in memory", docID)
		}
	}
	if inBlocks != live {
		return errors.Errorf("the blocks hold %d members, the index %d live vectors", inBlocks, live)
	}
	return nil
}

func (g *growIndex) checkMem() error {
	m := g.mem
	if m == nil {
		return nil
	}
	if !g.meta.MemEdges || g.meta.Version != growFormatMemEdges || g.dists != nil || g.waiting != nil || g.edges != nil {
		return errors.Errorf("an index in memory with the meta %+v, and buckets of edges: %t", g.meta, g.dists != nil)
	}
	words := g.meta.ScanCodeWords
	var dp diskPosting
	for p := range uint32(g.meta.Postings) {
		members := m.membersOf(p)
		if g.retired[p] {
			if len(members) != 0 {
				return errors.Errorf("retired posting %d has %d members in memory", p, len(members))
			}
			continue
		}
		// The row as the store holds it, read past the count of what the index
		// reads (growIndex.storeRead): the check is not the index.
		if err := readMembers(g.postings.Bucket, words, p, int(g.size[p]), &dp); err != nil {
			return err
		}
		if len(members) != len(dp.docIDs) {
			return errors.Errorf("posting %d has %d members in memory and %d in its row", p, len(members), len(dp.docIDs))
		}
		for i, docID := range dp.docIDs {
			if uint64(members[i]) != docID {
				return errors.Errorf("member %d of posting %d is doc %d in memory and doc %d in its row", i, p, members[i], docID)
			}
			if !slices.Equal(m.code(members[i]), dp.codes[i*words:(i+1)*words]) {
				return errors.Errorf("doc %d has another scan code in memory than in the row of posting %d", docID, p)
			}
		}
	}
	if m.byPosting {
		return g.checkBlocks()
	}
	for docID, live := range g.live {
		edges, dists := m.list(uint32(docID))
		if len(edges) != len(dists) || len(edges) > g.meta.Neighbors {
			return errors.Errorf("doc %d has %d edges and %d distances in memory, a list holds %d", docID, len(edges),
				len(dists), g.meta.Neighbors)
		}
		page, _ := m.page(uint32(docID))
		switch {
		case live && page == nil:
			return errors.Errorf("doc %d is live and has no page in memory", docID)
		case !live && len(edges) > 0:
			return errors.Errorf("doc %d is not live and has %d edges in memory", docID, len(edges))
		case !live && page != nil && slices.ContainsFunc(m.code(uint32(docID)), func(w uint64) bool { return w != 0 }):
			return errors.Errorf("doc %d is not live and has a scan code in memory", docID)
		}
	}
	return nil
}
