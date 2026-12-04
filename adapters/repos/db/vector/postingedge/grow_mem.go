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
	"sync/atomic"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
)

// The index in memory (bench-report.md, "Prototipo: las aristas en memoria",
// its amendment 1 and the user's change of 4 December at 11:28;
// memedges-diag/agent-report-audit.md): an index whose meta says MemEdges
// keeps in memory everything it consults but the exact vectors. Its postings
// on disk hold their members, the doc id and the scan code of each, as ever,
// which only an index that opens reads, to fill its memory; nothing of the
// edges is on disk. In memory, by doc id, in pages: the scan code of every
// vector, its list of edges and the exact distance of every edge. By
// posting: the list of its members, in the order of its row. With the routing
// codes and the posting map of the sidecar, a search, an arrival and the
// healing read nothing from the store: only the exact vectors, from their
// file. Nothing of the edges survives the process: an index that opens has
// every vector recent, and its healing builds the edges again
// (growHeal.openHeal).
//
// The rule of the locks (the invariants I1 to I3 of the audit):
//
//   - the posting map (sidecar.postingOf), the lists of members, the scan
//     codes and the directory of the pages change only with the lock of the
//     index held for writing (Persistent.mu): an insert, a split, a step of
//     the cleanup, an extension of the doc ids;
//   - the list of a vector changes with the lock of the index held for
//     writing, or, by the apply of a block of the healing alone, with the
//     stripe of its posting held for writing (grow_heal_locks.go);
//   - it is read with the stripe of its posting held for reading, or with the
//     lock of the index held, for writing, or for reading by the one writer
//     (writeMu), which the apply of the healing needs too.
//
// A vector that changes posting does so with nobody reading, and nothing of
// it moves: it is kept by doc id.

const (
	// memPageBits is the doc ids of a page, in bits: 65 536.
	memPageBits  = 16
	memPageSlots = 1 << memPageBits
	memPageMask  = memPageSlots - 1
	// memDegree is the room of a list: the most edges a vector has
	// (growMeta.Neighbors), which an index in memory may not pass.
	memDegree = 16
)

// memPage holds what is kept of memPageSlots doc ids in a row. Its arrays
// hold no pointer, and codes, the scan codes of the doc ids by codeWords
// words each, is its only pointer and its first field: the collector looks
// at one word of the page and none of its codes.
type memPage struct {
	codes []uint64
	deg   [memPageSlots]uint8
	edges [memPageSlots * memDegree]uint32
	dists [memPageSlots * memDegree]float32
}

// memListBytes is the heap of the lists of a page: the degrees, the edges and
// their distances, 129 B a doc id.
const memListBytes = memPageSlots * (1 + 8*memDegree)

// memDir is the directory of the pages: page i holds the doc ids
// [i<<memPageBits, (i+1)<<memPageBits), nil until one of them comes in. A
// directory is never changed once published: whoever grows it publishes
// another with the same pages, so that a reader that holds the old one reads
// pages that are still those of the index.
type memDir struct {
	pages []*memPage
}

// memEdges is what the index in memory keeps by doc id and by posting.
type memEdges struct {
	dir atomic.Pointer[memDir]
	// codeWords is the words of a scan code.
	codeWords int
	// members has, by posting, its members in the order of its row of
	// members, nil for a posting that is retired or was never given out.
	members [][]uint32
	// pagesMade counts the pages there are.
	pagesMade int
}

func newMemEdges(keys, codeWords int) *memEdges {
	m := &memEdges{codeWords: codeWords}
	m.dir.Store(&memDir{})
	m.grow(keys)
	return m
}

// grow gives the directory room for the doc ids [0, keys). The caller holds
// the lock of the index for writing.
func (m *memEdges) grow(keys int) {
	old := m.dir.Load()
	want := (keys + memPageSlots - 1) / memPageSlots
	if want <= len(old.pages) {
		return
	}
	pages := make([]*memPage, want)
	copy(pages, old.pages)
	m.dir.Store(&memDir{pages: pages})
}

// ensure gives the page of a doc id, which the directory has room for, its
// memory. The caller holds the lock of the index for writing.
func (m *memEdges) ensure(docID uint32) error {
	old := m.dir.Load()
	at := int(docID >> memPageBits)
	if at >= len(old.pages) {
		return errors.Errorf("doc %d is past the %d pages of the index in memory", docID, len(old.pages))
	}
	if old.pages[at] != nil {
		return nil
	}
	pages := slices.Clone(old.pages)
	pages[at] = &memPage{codes: make([]uint64, memPageSlots*m.codeWords)}
	m.pagesMade++
	m.dir.Store(&memDir{pages: pages})
	return nil
}

// page returns the page of a doc id and its place in it, nil if it has no
// memory yet.
func (m *memEdges) page(docID uint32) (*memPage, int) {
	dir := m.dir.Load()
	at := int(docID >> memPageBits)
	if at >= len(dir.pages) {
		return nil, 0
	}
	return dir.pages[at], int(docID & memPageMask)
}

// list returns the edges of a doc and their distances, in the memory of its
// page: whoever keeps them past its lock copies them. A doc with no page has
// none.
func (m *memEdges) list(docID uint32) ([]uint32, []float32) {
	page, slot := m.page(docID)
	if page == nil {
		return nil, nil
	}
	from := slot * memDegree
	to := from + int(page.deg[slot])
	return page.edges[from:to:to], page.dists[from:to:to]
}

// degree returns how many edges a doc has.
func (m *memEdges) degree(docID uint32) int {
	page, slot := m.page(docID)
	if page == nil {
		return 0
	}
	return int(page.deg[slot])
}

// set gives a doc its list, with the distance of every edge. The page of the
// doc must have its memory: set never makes it, so that the apply of a block
// of the healing, which writes next to the readers, can call it.
func (m *memEdges) set(docID uint32, edges []uint32, dists []float32) error {
	if len(edges) != len(dists) {
		return errors.Errorf("doc %d: %d edges and %d distances", docID, len(edges), len(dists))
	}
	if len(edges) > memDegree {
		return errors.Errorf("STOP: doc %d would have %d edges, a list in memory holds %d", docID, len(edges), memDegree)
	}
	page, slot := m.page(docID)
	if page == nil {
		return errors.Errorf("STOP: doc %d has no page in memory: it never arrived", docID)
	}
	from := slot * memDegree
	copy(page.edges[from:from+len(edges)], edges)
	copy(page.dists[from:from+len(dists)], dists)
	page.deg[slot] = uint8(len(edges))
	return nil
}

// clear takes the list and the code of a doc out: one taken out of the index,
// whose doc id may be given again.
func (m *memEdges) clear(docID uint32) {
	if page, slot := m.page(docID); page != nil {
		page.deg[slot] = 0
		clear(page.codes[slot*m.codeWords : (slot+1)*m.codeWords])
	}
}

// setCode keeps the scan code of a doc, whose page has its memory. The caller
// holds the lock of the index for writing.
func (m *memEdges) setCode(docID uint32, code []uint64) error {
	if len(code) != m.codeWords {
		return errors.Errorf("a scan code of %d words for doc %d, the index keeps %d", len(code), docID, m.codeWords)
	}
	page, slot := m.page(docID)
	if page == nil {
		return errors.Errorf("STOP: doc %d has no page in memory", docID)
	}
	copy(page.codes[slot*m.codeWords:(slot+1)*m.codeWords], code)
	return nil
}

// code returns the scan code of a doc, in the memory of its page, nil if it
// has no page.
func (m *memEdges) code(docID uint32) []uint64 {
	page, slot := m.page(docID)
	if page == nil {
		return nil
	}
	return page.codes[slot*m.codeWords : (slot+1)*m.codeWords : (slot+1)*m.codeWords]
}

// fetchMembers lays out in dp the members of posting p, which has size of
// them, with their scan codes: what the row of members holds, from memory.
// The caller holds what a search holds.
func (m *memEdges) fetchMembers(p uint32, size int, dp *diskPosting) error {
	members := m.membersOf(p)
	if len(members) != size {
		return errors.Errorf("posting %d has %d members in memory, the index counts %d", p, len(members), size)
	}
	words := m.codeWords
	dp.docIDs, dp.codes = resized(dp.docIDs, len(members)), resized(dp.codes, len(members)*words)
	for i, docID := range members {
		code := m.code(docID)
		if code == nil {
			return errors.Errorf("STOP: doc %d, a member of posting %d, has no page in memory", docID, p)
		}
		dp.docIDs[i] = uint64(docID)
		copy(dp.codes[i*words:(i+1)*words], code)
	}
	dp.bytes[diskBlockMembers] = 0
	return nil
}

// room gives the lists of members room for the postings [0, postings).
func (m *memEdges) room(postings int) {
	if postings > len(m.members) {
		m.members = append(m.members, make([][]uint32, postings-len(m.members))...)
	}
}

// membersOf returns the members of a posting, in the order of its row, nil
// for none. The caller holds what a search holds, and does not change them.
func (m *memEdges) membersOf(p uint32) []uint32 {
	if int(p) >= len(m.members) {
		return nil
	}
	return m.members[p]
}

// addMember puts a doc last in the members of posting p, as its row gets it.
func (m *memEdges) addMember(p, docID uint32) {
	m.room(int(p) + 1)
	m.members[p] = append(m.members[p], docID)
}

// setMembers gives posting p its members, in the order of its row.
func (m *memEdges) setMembers(p uint32, docIDs []uint64) {
	m.room(int(p) + 1)
	members := make([]uint32, len(docIDs))
	for i, docID := range docIDs {
		members[i] = uint32(docID)
	}
	m.members[p] = members
}

// moveMembers puts the given members of posting from last in those of
// posting to, in their order, as the row of to gets them, and leaves from
// with none.
func (m *memEdges) moveMembers(from, to uint32, docIDs []uint64) {
	m.room(int(max(from, to)) + 1)
	for _, docID := range docIDs {
		m.members[to] = append(m.members[to], uint32(docID))
	}
	m.members[from] = nil
}

// removeMember takes a doc out of the members of posting p, keeping the
// order of the others, as the row of p reads once its tombstone is resolved.
func (m *memEdges) removeMember(p, docID uint32) {
	if int(p) >= len(m.members) {
		return
	}
	if at := slices.Index(m.members[p], docID); at >= 0 {
		m.members[p] = slices.Delete(m.members[p], at, at+1)
	}
}

// retire leaves posting p with no members.
func (m *memEdges) retire(p uint32) {
	if int(p) < len(m.members) {
		m.members[p] = nil
	}
}

// memHeapStats is what the index in memory takes of what this file keeps.
type memHeapStats struct {
	Pages int `json:"pages"`
	// ListBytes is the lists: the degrees, the edges and their distances;
	// CodeBytes the scan codes.
	ListBytes    int64 `json:"listBytes"`
	CodeBytes    int64 `json:"codeBytes"`
	Directory    int   `json:"directoryPages"`
	MemberBytes  int64 `json:"memberBytes"`
	MemberSlices int   `json:"memberSlices"`
	Members      int64 `json:"members"`
	CodeWords    int   `json:"codeWords"`
}

// heap counts what is kept here: the pages, and the lists of members by
// their capacity, with a slice header a posting.
func (m *memEdges) heap() memHeapStats {
	s := memHeapStats{
		Pages: m.pagesMade, ListBytes: int64(m.pagesMade) * memListBytes,
		CodeBytes: int64(m.pagesMade) * memPageSlots * int64(8*m.codeWords),
		Directory: len(m.dir.Load().pages), CodeWords: m.codeWords,
	}
	for _, members := range m.members {
		s.MemberBytes += int64(4*cap(members)) + 24
		s.Members += int64(len(members))
	}
	s.MemberSlices = len(m.members)
	return s
}

// growMem keeps the edges of an index in memory (memEdges), behind what every
// store of edges does (growEdges). What the store of rows reads and writes in
// its buckets is in the pages here, by doc id; the members, which the callers
// keep, are theirs.
type growMem struct {
	g *growIndex
}

func (s growMem) buckets() []*lsmkv.Bucket { return nil }

// writePosting has nothing to write: the lists of the base are given to the
// index once it is open (growOpen.baseEdges), and a split moves no list.
func (s growMem) writePosting(uint32, []uint64, [][]uint32, bool) error { return nil }

// fetch reads nothing: the lists are in memory.
func (s growMem) fetch(_ uint32, dp *diskPosting) error {
	dp.lists, dp.block = nil, nil
	dp.bytes[diskBlockEdges] = 0
	return nil
}

// join lays out the lists of the members of dp, as fetched, from memory. The
// caller holds the stripe of the posting for reading, or the lock of the
// index (memEdges).
func (s growMem) join(_ uint32, dp *diskPosting) error {
	m := s.g.mem
	n := len(dp.docIDs)
	dp.edgeStart, dp.edges = resized(dp.edgeStart, n+1), dp.edges[:0]
	dp.edgeStart[0] = 0
	for i, docID := range dp.docIDs {
		edges, _ := m.list(uint32(docID))
		dp.edges = append(dp.edges, edges...)
		dp.edgeStart[i+1] = uint32(len(dp.edges))
	}
	return nil
}

func (s growMem) add(_ uint32, docID uint64, edges []uint32, dists []float32) error {
	s.g.touched = s.g.touched[:0]
	return s.g.mem.set(uint32(docID), edges, dists)
}

func (s growMem) replace(_ uint32, docID uint64, _, updated []uint32, dists []float32) error {
	return s.g.mem.set(uint32(docID), updated, dists)
}

// distsOf returns a copy of the distances of the edges of a doc. Nothing is
// read from the store.
func (s growMem) distsOf(_ uint32, docID uint64) ([]float32, int, error) {
	_, dists := s.g.mem.list(uint32(docID))
	return slices.Clone(dists), 0, nil
}

func (s growMem) retire(uint32) error { return nil }

func (s growMem) settle() error { return nil }

func (s growMem) flush() error { return nil }

// growBaseEdges are the lists of the base of an index in memory, with their
// distances, as the build wrote them (writeGrowIndex): the index that opens
// over the base takes them (growOpen.baseEdges). The lists of doc docIDs[i]
// are edges[start[i]:start[i+1]].
type growBaseEdges struct {
	docIDs []uint64
	start  []int
	edges  []uint32
	dists  []float32
}

func (b *growBaseEdges) add(docID uint64, edges []uint32, dists []float32) {
	if len(b.start) == 0 {
		b.start = append(b.start, 0)
	}
	b.docIDs = append(b.docIDs, docID)
	b.edges, b.dists = append(b.edges, edges...), append(b.dists, dists...)
	b.start = append(b.start, len(b.edges))
}

// openMem gives an index in memory what it keeps there when it opens: a page
// for every doc it holds, with its scan code, and the members of every
// posting, both read from the row of members of every posting once, in the
// order of the row; and the lists of the base when the index is the base just
// written (base). Without them every list is empty, and the healing builds
// them (growHeal.openHeal). The posting map, the sizes and the retired
// postings are read already; side is the sidecar that becomes the index's.
func (g *growIndex) openMem(side *sidecar, base *growBaseEdges) error {
	m := newMemEdges(g.meta.Keys, g.meta.ScanCodeWords)
	m.room(g.meta.Postings)
	words := g.meta.ScanCodeWords
	var dp diskPosting
	for p, size := range g.size {
		if size == 0 {
			continue
		}
		if err := readMembers(g.postings, words, uint32(p), int(size), &dp); err != nil {
			return errors.Wrap(err, "read the members of the postings, for the index in memory")
		}
		for i, docID := range dp.docIDs {
			if int(docID) >= len(side.postingOf) || side.postingOf[docID] != uint32(p) {
				return errors.Errorf("doc %d is in the row of posting %d, and the map does not have it there", docID, p)
			}
			if err := m.ensure(uint32(docID)); err != nil {
				return err
			}
			if err := m.setCode(uint32(docID), dp.codes[i*words:(i+1)*words]); err != nil {
				return err
			}
		}
		m.setMembers(uint32(p), dp.docIDs)
	}
	if base != nil {
		for i, docID := range base.docIDs {
			if int(docID) >= len(g.live) || !g.live[docID] {
				return errors.Errorf("the base has a list for doc %d, which the index does not hold", docID)
			}
			from, to := base.start[i], base.start[i+1]
			if err := m.set(uint32(docID), base.edges[from:to], base.dists[from:to]); err != nil {
				return err
			}
		}
	}
	// Nothing waits for a row: the changes to the edges are the edges.
	g.pendingBudget, g.budgetRows = 0, 0
	g.mem, g.memBase = m, base != nil
	return nil
}

// memArrive keeps in memory a vector that comes into posting p with the
// given scan code: its page, its code and its place last among the members.
// Its list is the caller's to give (growEdges.add). The caller holds the lock
// of the index for writing.
func (g *growIndex) memArrive(p uint32, docID uint64, scanCode []uint64) error {
	m := g.mem
	if m == nil {
		return nil
	}
	if err := m.ensure(uint32(docID)); err != nil {
		return err
	}
	if err := m.setCode(uint32(docID), scanCode); err != nil {
		return err
	}
	m.addMember(p, uint32(docID))
	return nil
}

// fetchMem is fetch for an index in memory: the members of every posting
// given, with their codes and their lists, copied from memory, and nothing
// read from the store. The members and the codes change only with the lock of
// the index held for writing, which a search holds for reading; the lists of
// the postings are copied with them locked for reading, where the apply of a
// block of the healing writes them next to the searches.
func (g *growIndex) fetchMem(round *diskRound, picks []scored) error {
	if cap(round.postings) < len(picks) {
		round.postings = append(round.postings[:cap(round.postings)], make([]diskPosting, len(picks)-cap(round.postings))...)
	}
	round.postings = round.postings[:len(picks)]
	for i, pick := range picks {
		dp := &round.postings[i]
		dp.bytes, dp.took = [3]int{}, [3]time.Duration{}
		if err := g.fetchMembers(uint32(pick.id), dp); err != nil {
			return err
		}
	}
	if h := g.heal; h != nil {
		round.stripes = round.stripes[:0]
		for _, pick := range picks {
			round.stripes = append(round.stripes, uint32(pick.id))
		}
		round.stripes = healStripesOf(round.stripes)
		h.stripes.rlock(round.stripes)
		defer h.stripes.runlock(round.stripes)
		if err := g.brokenErr(); err != nil {
			return err
		}
	}
	for i, pick := range picks {
		dp := &round.postings[i]
		if err := g.joinLists(uint32(pick.id), dp); err != nil {
			return err
		}
		dp.post = posting{docIDs: dp.docIDs, codes: dp.codes, edges: dp.edges, edgeStart: dp.edgeStart, byDocID: true}
		if g.heal != nil {
			// The notices its members hold are followed as their edges are.
			g.heal.withNotices(uint32(pick.id), dp)
		}
	}
	return nil
}

// memWhole tells that the lists of the index are whole by posting, in rows
// written whole or in memory: what the healing, the cleanup and the reads
// with no lock held of the healing need.
func (g *growIndex) memWhole() bool { return g.consolidated() || g.mem != nil }

// storeBucket is the bucket of the timing of the healing (grow_heal_timing.go)
// a read of what the store holds goes to: the given one, or, in memory,
// where nothing is read, the work held under the lock of the index.
func (g *growIndex) storeBucket(b healBucket) healBucket {
	if g.mem != nil {
		return healComputeHeld
	}
	return b
}
