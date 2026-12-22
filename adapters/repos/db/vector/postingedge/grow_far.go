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
	"os"
	"path/filepath"
	"slices"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

// growFar is the list of far vectors of an index on disk as it changes
// (far.go): the histogram, and every vector of the list with its posting and
// its code. What a search reads is the list it publishes (state.far).
type growFar struct {
	hist    *farHist
	members map[uint64]growFarMember
	// refused counts the far vectors left out of a full list.
	refused int
	// dirty tells that the file of the list is behind.
	dirty bool
	// from tells how the index had its list when it opened (farFrom...).
	from string
	// rebuild is the pass that makes the list again next to the searches
	// and the writes, nil once the list is whole: an index that opens with
	// no file of its list it can trust opens without waiting for it, and
	// until it ends its searches have no list (Persistent.rebuildFar).
	rebuild *farRebuild
}

// farRebuild is a pass over the postings that makes the list again a few
// postings at a time. What the writes do to a vector meanwhile is kept, the
// last of it, and overrides what the pass read of that vector when it ends:
// a vector that a write moved, before the pass read it or after, is where
// the write left it.
type farRebuild struct {
	gather *farGather
	// next is the posting the pass reads next.
	next uint32
	// touched is, by doc id, the last that a write did to a vector since
	// the pass began.
	touched map[uint64]farTouch
}

// farTouch is the last that a write did to a vector while the list was made
// again: it left the index, or it is in posting at dist from its centroid,
// with the code that posting holds.
type farTouch struct {
	gone    bool
	posting uint32
	code    []uint64
	dist    float32
}

type growFarMember struct {
	posting uint32
	code    []uint64
}

// How an index on disk had its list when it opened: the one its base was
// written with, the one of its file, or made again with a pass over it.
const (
	farFromFile = "file"
	farFromPass = "pass"
)

// scanCodec is the codec of the codes the postings hold.
func scanCodec(st *state) codec {
	if st.scanQuantizer != nil {
		return st.scanQuantizer
	}
	return st.quantizer
}

// writeBaseFar writes the list of an index built in batch next to the index
// on disk it is written as, keyed by doc id. A state with no histogram, one
// not built in batch, writes none: the index makes it when it opens.
func writeBaseFar(dir string, st *state) error {
	if st.farHist == nil {
		return nil
	}
	var docIDs []uint64
	if st.far != nil {
		docIDs = slices.Clone(st.far.docIDs)
	}
	return writeFarFile(dir, st.farHist, docIDs, 0)
}

// openFar gives an index that opens its list: the one of its file, or, after
// a crash or without a file, one made again with a pass over its postings.
// With later, the pass is left to whoever opened the index, to make it in
// the background (Persistent.rebuildFar): the index opens without a list,
// and without the file of one, which would be behind the index once a sync
// emptied the journal. The caller has the index otherwise open.
func (g *growIndex) openFar(afterCrash, later bool) error {
	if !farApplies(g.meta.Distance) {
		return nil
	}
	g.far = &growFar{members: make(map[uint64]growFarMember)}
	if !afterCrash {
		f, found, err := readFarFile(g.dir)
		if err != nil {
			return err
		}
		if found {
			if err := g.loadFar(f); err != nil {
				return err
			}
			g.far.from = farFromFile
			g.publishFar()
			return nil
		}
	}
	g.far.from = farFromPass
	if !later {
		return g.farPass()
	}
	if err := os.Remove(filepath.Join(g.dir, farFileName)); err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "remove the list of far vectors the index is ahead of")
	}
	g.far.rebuild = &farRebuild{gather: newFarGather(), touched: make(map[uint64]farTouch)}
	return nil
}

// farRebuildStep reads the next n postings of the pass that makes the list
// again, and tells whether it has read them all. A vector that a write
// touched since the pass began is left to what the write did. The caller
// holds the lock of the index for reading at least, and is the only one to
// take steps.
func (g *growIndex) farRebuildStep(n int) (bool, error) {
	r := g.far.rebuild
	words := g.meta.ScanCodeWords
	for read := 0; read < n; {
		if int(r.next) >= len(g.retired) {
			return true, nil
		}
		p := r.next
		r.next++
		if g.retired[p] || g.size[p] == 0 {
			continue
		}
		read++
		var dp diskPosting
		if err := g.fetchMembers(p, &dp); err != nil {
			return false, errors.Wrapf(err, "read posting %d for the list of far vectors", p)
		}
		estimator, err := g.centroidEstimator(p)
		if err != nil {
			return false, err
		}
		for i, docID := range dp.docIDs {
			if g.deleted != nil && g.deleted[docID] {
				continue
			}
			if _, touched := r.touched[docID]; touched {
				continue
			}
			code := dp.codes[i*words : (i+1)*words]
			dist, err := estimator.Distance(code)
			if err != nil {
				return false, errors.Wrapf(err, "estimate the distance of doc %d to the centroid of its posting", docID)
			}
			r.gather.add(dist, farEntry{key: uint32(docID), docID: docID, posting: p, code: code})
		}
	}
	return false, nil
}

// finishFarRebuild ends the pass that made the list again: what it read,
// but for the vectors a write touched meanwhile, which are where the last
// write left them, judged by the histogram of the pass and of the vectors
// that arrived. The histogram may miss a vector that a split or a merge
// moved before the pass read it: the median of all the others is the same.
// The caller holds the lock of the index.
func (g *growIndex) finishFarRebuild() {
	r := g.far.rebuild
	g.far.rebuild = nil
	threshold, known := r.gather.hist.threshold()
	live := func(docID uint64) bool { return docID < uint64(len(g.live)) && g.live[docID] }
	members := make(map[uint64]growFarMember)
	for _, e := range r.gather.far() {
		if _, touched := r.touched[e.docID]; touched || !live(e.docID) {
			continue
		}
		members[e.docID] = growFarMember{posting: e.posting, code: e.code}
	}
	refused := 0
	for docID, t := range r.touched {
		if t.gone || !live(docID) || !known || t.dist < threshold {
			continue
		}
		if len(members) >= farMaxList {
			refused++
			continue
		}
		members[docID] = growFarMember{posting: t.posting, code: t.code}
	}
	g.far.hist, g.far.members, g.far.refused, g.far.dirty = r.gather.hist, members, refused, true
	g.publishFar()
}

// touch keeps what a write did to a vector while the list is made again.
func (r *farRebuild) touch(docID uint64, t farTouch) {
	if t.code != nil {
		t.code = slices.Clone(t.code)
	}
	r.touched[docID] = t
}

// loadFar takes the list of a file, with the code of every vector of it from
// its posting. A vector the index no longer holds is left out.
func (g *growIndex) loadFar(f farFile) error {
	g.far.hist, g.far.refused = f.Hist, f.Refused
	words := g.meta.ScanCodeWords
	byPosting := make(map[uint32][]uint64)
	for _, docID := range f.DocIDs {
		if docID >= uint64(len(g.live)) || !g.live[docID] {
			g.far.dirty = true
			continue
		}
		p := g.st.side.postingOf[docID]
		byPosting[p] = append(byPosting[p], docID)
	}
	for p, docIDs := range byPosting {
		var dp diskPosting
		if err := g.fetchMembers(p, &dp); err != nil {
			return errors.Wrapf(err, "read posting %d for the list of far vectors", p)
		}
		for _, docID := range docIDs {
			at := slices.Index(dp.docIDs, docID)
			if at < 0 {
				return errors.Errorf("doc %d of the list of far vectors is not in posting %d, where the map has it", docID, p)
			}
			g.far.members[docID] = growFarMember{
				posting: p, code: slices.Clone(dp.codes[at*words : (at+1)*words]),
			}
		}
	}
	return nil
}

// farPass makes the list again from every vector the index holds, by the
// estimate of its distance to the centroid of its posting from the code the
// posting holds: the histogram of those distances, and the far ones. A
// vector marked deleted is left out.
func (g *growIndex) farPass() error {
	gather := newFarGather()
	words := g.meta.ScanCodeWords
	for p := range uint32(len(g.retired)) {
		if g.retired[p] {
			continue
		}
		var dp diskPosting
		if err := g.fetchMembers(p, &dp); err != nil {
			return errors.Wrapf(err, "read posting %d for the list of far vectors", p)
		}
		if len(dp.docIDs) == 0 {
			continue
		}
		estimator, err := g.centroidEstimator(p)
		if err != nil {
			return err
		}
		for i, docID := range dp.docIDs {
			if g.deleted != nil && g.deleted[docID] {
				continue
			}
			code := dp.codes[i*words : (i+1)*words]
			dist, err := estimator.Distance(code)
			if err != nil {
				return errors.Wrapf(err, "estimate the distance of doc %d to the centroid of its posting", docID)
			}
			gather.add(dist, farEntry{key: uint32(docID), docID: docID, posting: p, code: code})
		}
	}
	far := gather.far()
	g.far.hist, g.far.members, g.far.dirty = gather.hist, make(map[uint64]growFarMember, len(far)), true
	for _, e := range far {
		g.far.members[e.docID] = growFarMember{posting: e.posting, code: e.code}
	}
	g.publishFar()
	return nil
}

// centroidEstimator estimates distances from the centroid of posting p, as a
// query, to the codes the postings hold. The caller holds the lock of the
// index.
func (g *growIndex) centroidEstimator(p uint32) (codeEstimator, error) {
	centroid, err := g.centroidOf(p)
	if err != nil {
		return nil, err
	}
	return scanCodec(g.st).NewEstimator(centroid), nil
}

// centroidOf is the centroid of posting p as a vector is compared with it,
// in a slice of its own.
func (g *growIndex) centroidOf(p uint32) ([]float32, error) {
	centroid, err := g.exactCentroid(p)
	if err != nil {
		return nil, err
	}
	return g.ix.normalized(centroid), nil
}

// exactCentroid is the centroid of posting p in float32, in a slice of its
// own. A graph with codes holds none in memory, and what it decodes from a
// code is an estimate, at the dimensions of the rotation, which pad those of
// the vectors: it is read from the file of the centroids, or from the step
// of the journal that writes it there.
func (g *growIndex) exactCentroid(p uint32) ([]float32, error) {
	if !g.st.centroids.codes {
		centroid, err := g.st.centroids.vector(p)
		if err != nil {
			return nil, err
		}
		return slices.Clone(centroid), nil
	}
	size := int64(4 * g.meta.Dims)
	at := int64(p) * size
	raw := make([]byte, size)
	found := false
	if j := g.journal; j.readable() {
		// A split writes the centroids of its halves in one write: the
		// chunk that holds this one may begin before it.
		for offset, written := range j.chunks[growTargetCentroids] {
			if offset <= at && at+size <= offset+int64(len(written)) {
				copy(raw, written[at-offset:])
				found = true
				break
			}
		}
	}
	if !found {
		if _, err := g.centroids.ReadAt(raw, at); err != nil {
			return nil, errors.Wrapf(err, "read the centroid of posting %d", p)
		}
	}
	centroid := make([]float32, g.meta.Dims)
	for i := range centroid {
		centroid[i] = getFloat32(raw[4*i:])
	}
	return centroid, nil
}

// judgeFar puts a vector in the list or takes it out by its distance to the
// centroid of its posting, and, for one that arrives, counts that distance.
// It tells whether the list changed: a vector in or out, or one of it in
// another posting.
func (g *growIndex) judgeFar(docID uint64, p uint32, code []uint64, dist float32, arrival bool) bool {
	f := g.far
	if arrival {
		f.hist.add(dist)
		f.dirty = true
	}
	threshold, known := f.hist.threshold()
	far := known && dist >= threshold
	held, in := f.members[docID]
	switch {
	case far && !in:
		if len(f.members) >= farMaxList {
			if f.refused == 0 {
				g.logger.WithFields(logrus.Fields{
					"action": "postingedge_far_list_full", "dir": g.dir, "max": farMaxList,
				}).Warnf("the list of the vectors far from every centroid is full at %d: doc %d, at %.4f from the "+
					"centroid of its posting, is left out of it, and a search of it may not find it", farMaxList, docID, dist)
			}
			f.refused++
			f.dirty = true
			return false
		}
		f.members[docID] = growFarMember{posting: p, code: slices.Clone(code)}
	case !far && in:
		delete(f.members, docID)
	case in && held.posting != p:
		held.posting = p
		f.members[docID] = held
	default:
		return false
	}
	f.dirty = true
	return true
}

// publishFar makes the list a search reads from the vectors of the list.
func (g *growIndex) publishFar() {
	g.farOwed = false
	entries := make([]farEntry, 0, len(g.far.members))
	for docID, m := range g.far.members {
		entries = append(entries, farEntry{key: uint32(docID), docID: docID, posting: m.posting, code: m.code})
	}
	g.st.far = newFarList(entries, g.meta.ScanCodeWords)
}

// farArrived judges a vector that arrives in posting p, by its exact distance
// to the centroid. The arrival that gives the histogram the vectors it needs
// to tell has the list made with a pass over the index, so that the vectors
// that came before are judged too.
func (g *growIndex) farArrived(docID uint64, p uint32, vector []float32, code []uint64) error {
	if g.far == nil {
		return nil
	}
	centroid, err := g.centroidOf(p)
	if err != nil {
		return err
	}
	dist, err := g.provider.SingleDist(vector, centroid)
	if err != nil {
		return err
	}
	shared := g.sharedWrite()
	if r := g.far.rebuild; r != nil {
		if shared {
			// Never: an insert holds the index for writing while the list is
			// made again (sharesInsert).
			return errors.Errorf("doc %d arrived next to the searches while the list of far vectors is made again", docID)
		}
		// It counts in the histogram as it arrives, and the pass does not
		// read it again.
		r.gather.hist.add(dist)
		r.touch(docID, farTouch{posting: p, code: code, dist: dist})
		return nil
	}
	before := g.far.hist.Total
	if shared && before+1 == uint64(farMinCount) {
		// Never: the insert that fills the histogram holds the index for
		// writing (sharesInsert).
		return errors.Errorf("doc %d arrived next to the searches and fills the histogram of the far vectors", docID)
	}
	changed := g.judgeFar(docID, p, code, dist, true)
	if before < uint64(farMinCount) && g.far.hist.Total >= uint64(farMinCount) {
		return g.farPass()
	}
	if changed {
		if shared {
			// The searches read the list: it is published by a hold of the
			// index for writing, right after the write (payOwed).
			g.farOwed = true
		} else {
			g.publishFar()
		}
	}
	return nil
}

// farSplit judges every member of a posting that split against the centroid
// of its half, by its exact distance to it. A member whose vector is lost
// keeps its place in the list, in its half, until the pass over the deleted
// vectors takes it out.
func (g *growIndex) farSplit(dp *diskPosting, sideOf []int, first uint32, vectors [][]float32, means [2][]float32) error {
	if g.far == nil {
		return nil
	}
	centroids := [2][]float32{g.ix.normalized(slices.Clone(means[0])), g.ix.normalized(slices.Clone(means[1]))}
	words := g.meta.ScanCodeWords
	if r := g.far.rebuild; r != nil {
		// Every member where it goes, by its exact distance to the
		// centroid of its half, or by its code when its vector is lost.
		var estimators [2]codeEstimator
		for i, docID := range dp.docIDs {
			c := sideOf[i]
			code := dp.codes[i*words : (i+1)*words]
			var dist float32
			var err error
			if vectors[i] != nil {
				dist, err = g.provider.SingleDist(vectors[i], centroids[c])
			} else {
				if estimators[c] == nil {
					estimators[c] = scanCodec(g.st).NewEstimator(centroids[c])
				}
				dist, err = estimators[c].Distance(code)
			}
			if err != nil {
				return err
			}
			r.touch(docID, farTouch{posting: first + uint32(c), code: code, dist: dist})
		}
		return nil
	}
	changed := false
	for i, docID := range dp.docIDs {
		c := sideOf[i]
		child := first + uint32(c)
		code := dp.codes[i*words : (i+1)*words]
		if vectors[i] == nil {
			if held, in := g.far.members[docID]; in {
				held.posting = child
				g.far.members[docID] = held
				changed = true
			}
			continue
		}
		dist, err := g.provider.SingleDist(vectors[i], centroids[c])
		if err != nil {
			return err
		}
		if g.judgeFar(docID, child, code, dist, false) {
			changed = true
		}
	}
	if changed {
		g.publishFar()
	}
	return nil
}

// farMoved judges the vectors a merge moved into posting target, by the
// estimate of their distance to its centroid from their codes.
func (g *growIndex) farMoved(target uint32, docIDs []uint64, codes []uint64) error {
	if g.far == nil {
		return nil
	}
	estimator, err := g.centroidEstimator(target)
	if err != nil {
		return err
	}
	words := g.meta.ScanCodeWords
	changed := false
	for i, docID := range docIDs {
		code := codes[i*words : (i+1)*words]
		dist, err := estimator.Distance(code)
		if err != nil {
			return errors.Wrapf(err, "estimate the distance of doc %d to the centroid of posting %d", docID, target)
		}
		if r := g.far.rebuild; r != nil {
			r.touch(docID, farTouch{posting: target, code: code, dist: dist})
			continue
		}
		if g.judgeFar(docID, target, code, dist, false) {
			changed = true
		}
	}
	if changed {
		g.publishFar()
	}
	return nil
}

// farForget takes a vector that leaves the index for good out of the list.
func (g *growIndex) farForget(docID uint64) {
	if g.far == nil {
		return
	}
	if r := g.far.rebuild; r != nil {
		r.touch(docID, farTouch{gone: true})
		return
	}
	if _, in := g.far.members[docID]; in {
		delete(g.far.members, docID)
		g.far.dirty = true
		g.publishFar()
	}
}

// writeFar writes the file of the list when it is behind, and none while
// the list is made again.
func (g *growIndex) writeFar() error {
	if g.far == nil || g.far.rebuild != nil || !g.far.dirty {
		return nil
	}
	docIDs := make([]uint64, 0, len(g.far.members))
	for docID := range g.far.members {
		docIDs = append(docIDs, docID)
	}
	slices.Sort(docIDs)
	if err := writeFarFile(g.dir, g.far.hist, docIDs, g.far.refused); err != nil {
		return err
	}
	g.far.dirty = false
	return nil
}
