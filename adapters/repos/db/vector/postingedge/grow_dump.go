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
	"math"
	"runtime"
	"time"

	"github.com/pkg/errors"
)

// The dump of the edges of an index in memory laid out by posting to lsmkv
// (bench-report.md, "El volcado de las aristas a lsmkv, sobre los bloques",
// and the proposal it follows). The edges of such an index are in memory
// alone; the dump writes them as the rows of today, so that the index opens
// again from them with nothing to rebuild after a clean close, and only what
// came since the last dump after a crash.
//
// The rows, by posting, of the postings whose lists changed since their last
// dump (memEdges.dirty), nothing else:
//
//   - the row of edges of the posting, as the index with its rows next to its
//     members writes it (growEdgesBlock, under diskKey(p, diskBlockEdges) in
//     the bucket of postings): the doc id and the degree of every member, in
//     the order of the row of members, and their edges;
//   - the value of every member in the bucket of distances (growBucketDists,
//     under growDocKey): the distance of every edge, as today
//     (growDistsValue), and after them, what a list needs to be trusted when
//     it is read again (dumpDistsValue): the owner hash, 4 B, of the scan code
//     of the vector and of its list, and an endpoint tag, 1 B an edge, of the
//     routing code of the vector each edge leads to.
//
// A list is read again only if its owner hash is that of the vector the doc
// id has now and of the list the row gives it: a doc id given to another
// vector since the dump, and a row of edges and a value of distances that are
// not of the same dump (a crash between the two, or with the same degree and
// another edge), both fail it. An edge whose endpoint is not live, or is
// another vector than when it was dumped (its doc id was given again, which
// its tag tells), is dropped. A vector with no list it can trust is repaired
// with the search of the insert, as an insert plans it, with its own list and
// its inverse edges, before the index takes any insert (repairLists).
//
// The rows are only ever written by the dump, which holds the lock of the
// index for reading while it encodes a posting, one at a time, and writes it
// with nothing held: the writes of the index are of other rows (the members)
// and other buckets. An index of version 1 refuses an index in memory
// (growFormatMemEdges): no reader of the rows of that version reads the
// values of distances with what the dump puts after them.

// dumpFNV are the offset and the prime of FNV-1a, 32 bits.
const (
	dumpFNVOffset = 2166136261
	dumpFNVPrime  = 16777619
)

// dumpMix folds the given low bytes of a word into an FNV-1a hash.
func dumpMix(h uint32, word uint64, bytes int) uint32 {
	for range bytes {
		h ^= uint32(word & 0xff)
		h *= dumpFNVPrime
		word >>= 8
	}
	return h
}

// dumpOwnerHash is the owner hash of a list: of the scan code of its vector
// and of its edges, in order.
func dumpOwnerHash(code []uint64, edges []uint32) uint32 {
	h := uint32(dumpFNVOffset)
	for _, w := range code {
		h = dumpMix(h, w, 8)
	}
	for _, e := range edges {
		h = dumpMix(h, uint64(e), 4)
	}
	return h
}

// dumpTag is the tag of a vector an edge leads to: a byte of the hash of its
// routing code.
func dumpTag(code []uint64) uint8 {
	h := uint32(dumpFNVOffset)
	for _, w := range code {
		h = dumpMix(h, w, 8)
	}
	return uint8(h ^ h>>8 ^ h>>16 ^ h>>24)
}

// dumpDistsValue is the value of a list in the bucket of distances: its
// distances (growDistsValue), its owner hash and the tag of every edge.
func dumpDistsValue(dists []float32, owner uint32, tags []uint8) []byte {
	value := make([]byte, 4*len(dists)+4+len(tags))
	for i, d := range dists {
		binary.LittleEndian.PutUint32(value[4*i:], math.Float32bits(d))
	}
	binary.LittleEndian.PutUint32(value[4*len(dists):], owner)
	copy(value[4*len(dists)+4:], tags)
	return value
}

// dumpDecodeDists reads a value of the bucket of distances of a list of deg
// edges: false if it is not of that length.
func dumpDecodeDists(value []byte, deg int, dists []float32) (owner uint32, tags []byte, ok bool) {
	if len(value) != 5*deg+4 {
		return 0, nil, false
	}
	for i := range deg {
		dists[i] = math.Float32frombits(binary.LittleEndian.Uint32(value[4*i:]))
	}
	return binary.LittleEndian.Uint32(value[4*deg:]), value[4*deg+4:], true
}

// dumpRows encodes a block as the dump writes it: its row of edges, and the
// value of distances of every member, in the order of the row. tagOf gives
// the tag of a vector an edge leads to.
func (b *memBlock) dumpRows(words int, tagOf func(uint32) uint8) (row []byte, dists [][]byte, err error) {
	n := b.len()
	lists := make([][]uint32, n)
	dists = make([][]byte, n)
	for i := range n {
		list, d := b.list(i)
		lists[i] = list
		tags := make([]uint8, len(list))
		for e, u := range list {
			tags[e] = tagOf(u)
		}
		dists[i] = dumpDistsValue(d, dumpOwnerHash(b.code(i, words), list), tags)
	}
	if row, err = growEdgesBlock(b.docIDs, lists); err != nil {
		return nil, nil, err
	}
	return row, dists, nil
}

// growDumpStats counts the dumps of an index since it opened.
type growDumpStats struct {
	// Rounds is the dumps that ran, and Dumps those that wrote something;
	// Postings the rows of edges written, Retired those deleted, Gone the
	// values of distances deleted of vectors that left, and Bytes what was
	// written. Time is what the rounds took in all, and LockTime of it what
	// they held the index to encode.
	Rounds   int64         `json:"rounds"`
	Dumps    int64         `json:"dumps"`
	Postings int64         `json:"postings"`
	Retired  int64         `json:"retired"`
	Gone     int64         `json:"gone"`
	Bytes    int64         `json:"bytes"`
	Time     time.Duration `json:"timeNs"`
	LockTime time.Duration `json:"lockTimeNs"`
	// Close is the dump at close, apart: what it wrote and took.
	ClosePostings int64         `json:"closePostings"`
	CloseBytes    int64         `json:"closeBytes"`
	CloseTime     time.Duration `json:"closeTimeNs"`
	// Log is what an index that keeps the log of its lists wrote to it and
	// to its checkpoints, in place of all the above (grow_edgelog.go).
	Log growEdgeLogStats `json:"log"`
}

// growDumpLoad is what an index read of its dump when it opened, and what it
// repaired.
type growDumpLoad struct {
	// Valid tells that the index had a dump it could read (growMeta.EdgesDumped).
	Valid bool `json:"valid"`
	// The rows of edges read and those that could not be decoded; the lists
	// loaded; those dropped, by why: no value of distances, a value of
	// another length than the degree of the row, an owner hash of another
	// vector or another list, or a member of the row that is not in the
	// posting; and the edges dropped of the lists loaded, to a doc id that is
	// not live or to a vector that is not the one it was.
	Rows         int64         `json:"rows"`
	RowsRetired  int64         `json:"rowsOfRetiredPostings"`
	RowsInvalid  int64         `json:"rowsInvalid"`
	ListsLoaded  int64         `json:"listsLoaded"`
	NoDists      int64         `json:"droppedNoDists"`
	BadLength    int64         `json:"droppedBadLength"`
	BadOwner     int64         `json:"droppedBadOwner"`
	NotMember    int64         `json:"droppedNotMember"`
	EdgesNotLive int64         `json:"edgesDroppedNotLive"`
	EdgesStale   int64         `json:"edgesDroppedStale"`
	ReadBytes    int64         `json:"readBytes"`
	LoadTime     time.Duration `json:"loadTimeNs"`
	Repaired     int64         `json:"repaired"`
	RepairTime   time.Duration `json:"repairTimeNs"`
	RepairFailed int64         `json:"repairFailed,omitempty"`
	// Why says why the index had no log or dump it could read, where it had
	// none (Valid): what whoever opens it is told before every list is built
	// again.
	Why string `json:"why,omitempty"`
	// From is where the lists were read from: loadedFromEdgeLog,
	// loadedFromDump or loadedFromRows; empty where none was read.
	From   string `json:"from,omitempty"`
	repair []uint32
}

// Where an index in memory laid out by posting read its lists from when it
// opened (growDumpLoad.From): its last checkpoint and the log since it; the
// dump to its rows; or its rows, which a switch to rows that did not end
// said held every list.
const (
	loadedFromEdgeLog = "checkpoint_and_log"
	loadedFromDump    = "dump"
	loadedFromRows    = "rows_of_a_switch"
)

// ListsDropped is the lists the open did not take from the dump.
func (l growDumpLoad) ListsDropped() int64 { return l.NoDists + l.BadLength + l.BadOwner + l.NotMember }

// tagOf returns the tag of the vector of a doc id, from its routing code.
func (g *growIndex) tagOf(docID uint32) uint8 { return dumpTag(g.st.side.code(docID)) }

// dumpPosting is what a dump writes of one posting, encoded while the index
// is held: nothing of the index is read to write it.
type dumpPosting struct {
	p       uint32
	retired bool
	row     []byte
	docs    []uint64
	dists   [][]byte
}

// encodeDump encodes posting q as the dump writes it. The caller holds the
// index, for reading at least.
func (g *growIndex) encodeDump(q uint32, out *dumpPosting) error {
	m := g.mem
	out.p, out.retired, out.row, out.docs, out.dists = q, false, nil, nil, nil
	if int(q) >= len(g.retired) || g.retired[q] || int(q) >= len(m.blocks) || m.blocks[q] == nil {
		out.retired = true
		return nil
	}
	b := m.blocks[q]
	row, dists, err := b.dumpRows(m.codeWords, g.tagOf)
	if err != nil {
		return errors.Wrapf(err, "encode the dump of posting %d", q)
	}
	out.row, out.dists = row, dists
	out.docs = append(out.docs, b.docIDs...)
	return nil
}

// writeDump writes a posting the dump encoded: its row of edges in place of
// the one there is, or none for a retired posting, and the value of
// distances of every member. It reads only the row it replaces. The caller
// is the dump: nobody else writes these rows.
func (g *growIndex) writeDump(d *dumpPosting) (int, error) {
	postings := g.postings.Bucket
	key := diskKey(d.p, diskBlockEdges)
	old, err := postings.SetList(key)
	if err != nil {
		return 0, errors.Wrapf(err, "read the dumped row of edges of posting %d", d.p)
	}
	for _, value := range old {
		if err := postings.SetDeleteSingle(key, value); err != nil {
			return 0, errors.Wrapf(err, "take out the dumped row of edges of posting %d", d.p)
		}
	}
	if d.retired {
		return 0, nil
	}
	if err := postings.SetAdd(key, [][]byte{d.row}); err != nil {
		return 0, errors.Wrapf(err, "dump the row of edges of posting %d", d.p)
	}
	bytes := len(d.row)
	for i, docID := range d.docs {
		if err := g.dumpDists.Put(growDocKey(docID), d.dists[i]); err != nil {
			return 0, errors.Wrapf(err, "dump the distances of doc %d", docID)
		}
		bytes += len(d.dists[i])
	}
	return bytes, nil
}

// errDumpStopped is a dump that stopped before its end: the index closed or
// changed under it. What it did not write stays dirty.
var errDumpStopped = errors.New("the dump stopped: the index closed or changed")

// dumpRound dumps every posting that is dirty, a posting at a time: hold
// runs what reads the index with it held for reading, and lets it go between
// two postings, or, at close, with the index held as it is. The values of
// distances of the vectors that left go first, so that a doc id given again
// since is written after. The writes are pushed to the logs of their buckets
// at the end, so that a process that dies after the round keeps them. The
// caller holds dumpMu.
func (g *growIndex) dumpRound(ctx context.Context, hold func(func() error) error) (postings int64, bytes int64, err error) {
	m := g.mem
	clock := time.Now()
	var lockTime time.Duration
	defer func() {
		g.dump.Rounds++
		if postings > 0 {
			g.dump.Dumps++
		}
		g.dump.Postings += postings
		g.dump.Bytes += bytes
		g.dump.Time += time.Since(clock)
		g.dump.LockTime += lockTime
	}()
	var dirty, gone []uint32
	held := time.Now()
	err = hold(func() error {
		for p, d := range m.dirty {
			if d {
				dirty = append(dirty, uint32(p))
			}
		}
		gone, m.gone = m.gone, nil
		// From here on the store has dumped distances: those of whoever
		// leaves are taken out by the next round.
		m.noGone = false
		return nil
	})
	lockTime += time.Since(held)
	if err != nil {
		return 0, 0, err
	}
	for _, docID := range gone {
		if err := g.dumpDists.Delete(growDocKey(uint64(docID))); err != nil {
			return 0, 0, errors.Wrapf(err, "take out the dumped distances of doc %d", docID)
		}
		g.dump.Gone++
	}
	var enc dumpPosting
	for _, q := range dirty {
		if err := ctx.Err(); err != nil {
			return postings, bytes, err
		}
		took := false
		held = time.Now()
		err = hold(func() error {
			if int(q) >= len(m.dirty) || !m.dirty[q] {
				return nil
			}
			m.dirty[q] = false
			m.dirtyN.Add(-1)
			took = true
			return g.encodeDump(q, &enc)
		})
		lockTime += time.Since(held)
		if err != nil {
			return postings, bytes, err
		}
		if !took {
			continue
		}
		n, err := g.writeDump(&enc)
		if err != nil {
			return postings, bytes, err
		}
		// Written: it waits for its first dump no more. Under the hold, as
		// the writers change fresh too.
		if err := hold(func() error {
			m.dumped(q)
			return nil
		}); err != nil {
			return postings, bytes, err
		}
		if enc.retired {
			g.dump.Retired++
		} else {
			postings++
		}
		bytes += int64(n)
	}
	for _, bucket := range []interface{ WriteWAL() error }{g.postings.Bucket, g.dumpDists} {
		if err := bucket.WriteWAL(); err != nil {
			return postings, bytes, errors.Wrap(err, "write the log of a dumped bucket")
		}
	}
	held = time.Now()
	err = hold(func() error {
		if m.freshN == 0 {
			// Every posting the index had when it opened with no dump it
			// could read has been dumped since, and every one made since is
			// dumped only by this index: no row of edges of before is left
			// to be taken, and the dump can be read again.
			g.dumpWhole.Store(true)
		}
		return nil
	})
	lockTime += time.Since(held)
	return postings, bytes, err
}

// dumpAtClose dumps every posting that is dirty, with the index held as the
// close holds it. Only an index in memory laid out by posting dumps.
func (g *growIndex) dumpAtClose(ctx context.Context) error {
	if g.mem == nil || !g.mem.byPosting || g.dumpDists == nil || g.elog != nil {
		// Not an index that dumps, or one whose lists are in their log
		// (grow_edgelog.go).
		return nil
	}
	g.dumpMu.Lock()
	defer g.dumpMu.Unlock()
	clock := time.Now()
	postings, bytes, err := g.dumpRound(ctx, func(fn func() error) error { return fn() })
	g.dump.ClosePostings += postings
	g.dump.CloseBytes += bytes
	g.dump.CloseTime += time.Since(clock)
	return err
}

// dumpStats returns the counts of the dumps.
func (g *growIndex) dumpStats() growDumpStats {
	g.dumpMu.Lock()
	defer g.dumpMu.Unlock()
	return g.dump
}

// loadDump fills the blocks of an index in memory laid out by posting with
// the lists its dump holds, as openMem made them from the rows of members,
// and lists the live vectors that have no list it can trust, to be repaired
// (repairLists). side is the sidecar the index opens with.
//
// A list is taken by the doc id of its vector, from the dumped row of edges
// of whatever posting it was dumped with: of the posting the vector is in, or
// of one retired since, whose row the next dump would have deleted. So the
// members of a posting split, or merged, after its dump keep the lists they
// were dumped with. A vector is in at most one list that its owner hash
// passes: the value of distances, by doc id, is of the list of its last dump.
func (g *growIndex) loadDump(side *sidecar) error {
	m := g.mem
	clock := time.Now()
	load := &g.dumpLoad
	load.Valid = true
	var row growBlock
	var dists [memDegree]float32
	var edges [memDegree]uint32
	var kept [memDegree]float32
	live := func(u uint32) bool {
		return int(u) < len(g.live) && g.live[u] && side.postingOf[u] != unplaced
	}
	// loaded has, by doc id, whether the vector has its list: dense, for the
	// open only.
	loaded := make([]bool, len(g.live))
	for p := range uint32(len(g.retired)) {
		values, err := g.postings.Bucket.SetList(diskKey(p, diskBlockEdges))
		if err != nil {
			return errors.Wrapf(err, "read the dumped row of edges of posting %d", p)
		}
		switch {
		case len(values) == 0:
			continue
		case len(values) == 1 && row.decode(values[0]) == nil:
			load.Rows++
			load.ReadBytes += int64(len(values[0]))
			if g.retired[p] {
				load.RowsRetired++
			}
		default:
			// More than one row, or one that does not decode: none of it is
			// trusted.
			load.RowsInvalid++
			continue
		}
		for i, id := range row.ids {
			list := row.edges[row.start[i]:row.start[i+1]]
			if !live(id) || loaded[id] {
				// Not a vector of the index now, or one that has its list.
				continue
			}
			q := side.postingOf[id]
			b, at := m.at(q, id)
			if b == nil || len(list) > memDegree {
				load.NotMember++
				continue
			}
			value, err := g.dumpDists.Get(growDocKey(uint64(id)))
			if err != nil {
				return errors.Wrapf(err, "read the dumped distances of doc %d", id)
			}
			if value == nil {
				load.NoDists++
				continue
			}
			load.ReadBytes += int64(len(value))
			owner, tags, ok := dumpDecodeDists(value, len(list), dists[:])
			switch {
			case !ok:
				load.BadLength++
				continue
			case owner != dumpOwnerHash(b.code(at, m.codeWords), list):
				load.BadOwner++
				continue
			}
			n := 0
			for e, u := range list {
				switch {
				case !live(u):
					load.EdgesNotLive++
				case dumpTag(side.code(u)) != tags[e]:
					load.EdgesStale++
				default:
					edges[n], kept[n] = u, dists[e]
					n++
				}
			}
			b.setList(at, edges[:n], kept[:n])
			loaded[id] = true
			load.ListsLoaded++
			if n < len(list) || q != p {
				// Its list is not as the row of its posting holds it.
				m.touch(q)
			}
		}
	}
	for p, b := range m.blocks {
		if b == nil {
			continue
		}
		for _, docID := range b.docIDs {
			if !loaded[docID] {
				load.repair = append(load.repair, uint32(docID))
				m.touch(uint32(p))
			}
		}
	}
	load.LoadTime = time.Since(clock)
	return nil
}

// repairLists gives every vector the open found with no list it can trust
// (loadDump) its list, with the search of the insert: as an insert plans it,
// from its exact vector, with its own list and its inverse edges, in the
// posting it is in. It runs before the index takes any insert, with nothing
// next to it: the plans of a batch at once (planBatch), over the index as the
// batch before left it, as the plans of callers that insert at once, and
// their writes one after another.
func (g *growIndex) repairLists(ctx context.Context) error {
	load := &g.dumpLoad
	if len(load.repair) == 0 {
		return nil
	}
	clock := time.Now()
	defer func() { load.RepairTime += time.Since(clock) }()
	searchers := runtime.GOMAXPROCS(0)
	batch := 8 * searchers
	plans := make([]*growPlan, batch)
	for i := range plans {
		plans[i] = newGrowPlan()
	}
	docs := make([]uint64, 0, batch)
	vectors := make([][]float32, 0, batch)
	for from := 0; from < len(load.repair); from += batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		docs, vectors = docs[:0], vectors[:0]
		for _, u := range load.repair[from:min(from+batch, len(load.repair))] {
			if int(u) >= len(g.live) || !g.live[u] || g.st.side.postingOf[u] == unplaced {
				continue
			}
			_, vector, err := g.exact(uint64(u), nil, nil)
			if err != nil {
				return errors.Wrapf(err, "repair doc %d", u)
			}
			docs, vectors = append(docs, uint64(u)), append(vectors, vector)
		}
		if err := g.planBatch(ctx, plans[:len(docs)], docs, vectors, searchers); err != nil {
			return errors.Wrap(err, "plan the repair")
		}
		// With the log of the lists, what a batch of the repair changes of
		// them is a step, with its frame (grow_edgelog.go).
		if err := g.elogStep(func() error {
			for i, u := range docs {
				if err := g.repairOne(plans[i], uint32(u), vectors[i]); err != nil {
					return errors.Wrapf(err, "repair doc %d", u)
				}
				load.Repaired++
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// repairOne writes what the plan of a vector that is in its posting found:
// its list, of the neighbors outside its posting, with their exact
// distances, and its inverse edges, as the apply of an insert writes them.
func (g *growIndex) repairOne(plan *growPlan, u uint32, vector []float32) error {
	st := g.st
	p := st.side.postingOf[u]
	neighbors, dists := g.heldNeighbors(plan.neighbors, plan.dists)
	g.begin(plan)
	g.kept, g.keptAt, g.captured = plan.kept, plan.keptAt, plan.captured
	defer func() { plan.kept = g.kept }()
	edges := make([]uint32, 0, len(neighbors))
	edgeDists := make([]float32, 0, len(neighbors))
	for _, nb := range neighbors {
		if nb == uint64(u) || st.side.postingOf[nb] == p {
			continue
		}
		to, err := g.vectorOfNeighbor(nb)
		if err != nil {
			return err
		}
		dist, err := g.provider.SingleDist(vector, to)
		if err != nil {
			return err
		}
		edges, edgeDists = append(edges, uint32(nb)), append(edgeDists, dist)
	}
	if plan.estimated {
		g.sortOwn(edges, edgeDists)
	}
	if err := g.mem.setIn(p, u, edges, edgeDists); err != nil {
		return err
	}
	return g.enterNeighbors(uint64(u), vector, st.side.code(u), p, neighbors, dists, plan.estimated, edges, edgeDists)
}
