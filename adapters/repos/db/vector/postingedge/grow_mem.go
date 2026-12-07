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
	"github.com/sirupsen/logrus"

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
//
// The layout by posting (memEdges.byPosting, the test of 4 December, "la
// disposición por posting sin copia, sobre el control"): the same things, kept
// by posting instead of by doc id. A posting is one block (memBlock), struct of
// arrays in the order of its row of members: the doc ids, the scan codes, the
// degrees, and the lists of memDegree edges with their distances. A doc id
// keeps only where its vector is: its posting (sidecar.postingOf) and its
// place in the block (place). The search reads a block in place, without a
// copy (view): the blocks change only with the lock of the index held for
// writing, and the search of an insert, as every search, holds it for
// reading. A split or a merge copies the members that move into the blocks
// they go to. It is the layout of an index in memory that does not heal by
// blocks: the healing writes the lists next to the searches, under the
// stripes of the postings, and keeps the pages by doc id (openMem).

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

	// byPosting tells the layout by posting: blocks has a block by posting,
	// nil for a posting that is retired or was never given out, and place the
	// place of every doc id in the block of its posting, which postingOf
	// returns the map of (the sidecar's). dir, members and pagesMade are not
	// used.
	byPosting bool
	blocks    []*memBlock
	place     []uint32
	postingOf func() []uint32
	// dirty has, by posting, whether its lists changed since its rows were
	// last dumped (grow_dump.go), and dirtyN how many have; gone has the doc
	// ids taken out of a block since the last dump, whose distances the
	// next dump deletes. Laid out by posting only; changed with the lock of
	// the index held for writing, and by the dump, which holds it for
	// reading and is alone (Persistent.dumpMu). dirtyN is read by whoever
	// looks whether a dump is due with the index held for reading alone,
	// next to a dump that is not theirs (the one of a backup, or of a switch
	// to rows): it is atomic.
	dirty  []bool
	dirtyN atomic.Int64
	gone   []uint32
	// noGone tells that no doc id gone is kept: the index keeps the log of
	// its lists and its store has no dumped distances, so there is nothing a
	// dump would take out for a vector that left, and nothing would ever let
	// go of the list while the index dumps to no row (grow_edgelog.go). A
	// dump that writes to the store, the one of a switch to rows, clears it.
	noGone bool
	// fresh has, by posting, whether a posting the index had when it opened
	// with no dump it could read still waits for its first dump, and freshN
	// how many do: until none does, a row of edges of before may be in the
	// store, and the dump is not read again (growMeta.EdgesDumped).
	fresh  []bool
	freshN int
	// log is the log of the changes to the lists, of an index that keeps one
	// (grow_edgelog.go), nil otherwise: whoever changes a list tells it, with
	// the lock of the index held for writing. Laid out by posting only.
	log *edgeLog
}

// freshen marks every posting with a block dirty and waiting for its first
// dump: those of an index that opened with no dump it could read.
func (m *memEdges) freshen() {
	for p, b := range m.blocks {
		if b == nil {
			continue
		}
		m.touch(uint32(p))
		for p >= len(m.fresh) {
			m.fresh = append(m.fresh, false)
		}
		if !m.fresh[p] {
			m.fresh[p] = true
			m.freshN++
		}
	}
}

// dumped notes that posting p was dumped: it waits for its first dump no
// more.
func (m *memEdges) dumped(p uint32) {
	if int(p) < len(m.fresh) && m.fresh[p] {
		m.fresh[p] = false
		m.freshN--
	}
}

// touch marks posting p dirty: its rows are dumped again.
func (m *memEdges) touch(p uint32) {
	if !m.byPosting {
		return
	}
	for int(p) >= len(m.dirty) {
		m.dirty = append(m.dirty, false)
	}
	if !m.dirty[p] {
		m.dirty[p] = true
		m.dirtyN.Add(1)
	}
}

func newMemEdges(keys, codeWords int) *memEdges {
	m := &memEdges{codeWords: codeWords}
	m.dir.Store(&memDir{})
	m.grow(keys)
	return m
}

// newMemBlocks returns the index in memory laid out by posting, for the doc
// ids [0, keys), whose posting map postingOf returns.
func newMemBlocks(keys, codeWords int, postingOf func() []uint32) *memEdges {
	m := &memEdges{codeWords: codeWords, byPosting: true, postingOf: postingOf}
	m.dir.Store(&memDir{})
	m.grow(keys)
	return m
}

// grow gives the directory room for the doc ids [0, keys), or, laid out by
// posting, the places. The caller holds the lock of the index for writing.
func (m *memEdges) grow(keys int) {
	if m.byPosting {
		for len(m.place) < keys {
			m.place = append(m.place, diskNoSlot)
		}
		return
	}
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
// memory: nothing laid out by posting, where a doc has its memory in the
// block of its posting. The caller holds the lock of the index for writing.
func (m *memEdges) ensure(docID uint32) error {
	if m.byPosting {
		return nil
	}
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
// memory yet, or the index is laid out by posting.
func (m *memEdges) page(docID uint32) (*memPage, int) {
	if m.byPosting {
		return nil, 0
	}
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
	if m.byPosting {
		b, at := m.where(docID)
		return b.list(at)
	}
	page, slot := m.page(docID)
	if page == nil {
		return nil, nil
	}
	from := slot * memDegree
	to := from + int(page.deg[slot])
	return page.edges[from:to:to], page.dists[from:to:to]
}

// listIn is list of a doc of posting p: laid out by posting it does not read
// the posting map, which an arrival writes after its list.
func (m *memEdges) listIn(p, docID uint32) ([]uint32, []float32) {
	if m.byPosting {
		b, at := m.at(p, docID)
		return b.list(at)
	}
	return m.list(docID)
}

// degree returns how many edges a doc has.
func (m *memEdges) degree(docID uint32) int {
	if m.byPosting {
		b, at := m.where(docID)
		if b == nil {
			return 0
		}
		return int(b.deg[at])
	}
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
	if m.byPosting {
		return m.setIn(m.postingOf()[docID], docID, edges, dists)
	}
	return m.setPage(docID, edges, dists)
}

// setIn is set of a doc of posting p: laid out by posting it does not read the
// posting map, which an arrival writes after its list.
func (m *memEdges) setIn(p, docID uint32, edges []uint32, dists []float32) error {
	if !m.byPosting {
		return m.setPage(docID, edges, dists)
	}
	if err := memListFits(docID, edges, dists); err != nil {
		return err
	}
	b, at := m.at(p, docID)
	if b == nil {
		return errors.Errorf("STOP: doc %d is not in the block of posting %d in memory", docID, p)
	}
	if m.log != nil {
		old, oldDists := b.list(at)
		m.log.changed(docID, old, oldDists, edges, dists)
	}
	b.setList(at, edges, dists)
	m.touch(p)
	if m.log != nil {
		return m.log.loose()
	}
	return nil
}

// memListFits tells whether a list fits in memory: as many distances as edges,
// memDegree edges at most.
func memListFits(docID uint32, edges []uint32, dists []float32) error {
	if len(edges) != len(dists) {
		return errors.Errorf("doc %d: %d edges and %d distances", docID, len(edges), len(dists))
	}
	if len(edges) > memDegree {
		return errors.Errorf("STOP: doc %d would have %d edges, a list in memory holds %d", docID, len(edges), memDegree)
	}
	return nil
}

// setPage is set in the pages by doc id.
func (m *memEdges) setPage(docID uint32, edges []uint32, dists []float32) error {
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
	if m.byPosting {
		if b, at := m.where(docID); b != nil {
			b.deg[at] = 0
			clear(b.code(at, m.codeWords))
			if m.log != nil {
				m.log.gone(docID)
				m.log.looseQuiet()
			}
		}
		return
	}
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
	if m.byPosting {
		b, at := m.where(docID)
		if b == nil {
			return errors.Errorf("STOP: doc %d is in no block in memory", docID)
		}
		copy(b.code(at, m.codeWords), code)
		return nil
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
	if m.byPosting {
		b, at := m.where(docID)
		if b == nil {
			return nil
		}
		return b.code(at, m.codeWords)
	}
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
	if m.byPosting {
		b := m.block(p)
		if b.len() != size {
			return errors.Errorf("posting %d has %d members in memory, the index counts %d", p, b.len(), size)
		}
		dp.docIDs = append(dp.docIDs[:0], b.docIDs...)
		dp.codes = append(dp.codes[:0], b.codes...)
		dp.bytes[diskBlockMembers] = 0
		return nil
	}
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

// room gives the lists of members, or the blocks, room for the postings [0,
// postings).
func (m *memEdges) room(postings int) {
	if m.byPosting {
		if postings > len(m.blocks) {
			m.blocks = append(m.blocks, make([]*memBlock, postings-len(m.blocks))...)
		}
		return
	}
	if postings > len(m.members) {
		m.members = append(m.members, make([][]uint32, postings-len(m.members))...)
	}
}

// membersOf returns the members of a posting, in the order of its row, nil
// for none. The caller holds what a search holds, and does not change them.
func (m *memEdges) membersOf(p uint32) []uint32 {
	if m.byPosting {
		// A copy, of what the block keeps as the row does.
		b := m.block(p)
		if b.len() == 0 {
			return nil
		}
		members := make([]uint32, b.len())
		for i, docID := range b.docIDs {
			members[i] = uint32(docID)
		}
		return members
	}
	if int(p) >= len(m.members) {
		return nil
	}
	return m.members[p]
}

// arrive puts a doc last in the members of posting p, as its row gets it,
// with its scan code and no edge yet. The caller holds the lock of the index
// for writing.
func (m *memEdges) arrive(p, docID uint32, code []uint64) error {
	if !m.byPosting {
		if err := m.ensure(docID); err != nil {
			return err
		}
		if err := m.setCode(docID, code); err != nil {
			return err
		}
		m.room(int(p) + 1)
		m.members[p] = append(m.members[p], docID)
		return nil
	}
	if len(code) != m.codeWords {
		return errors.Errorf("a scan code of %d words for doc %d, the index keeps %d", len(code), docID, m.codeWords)
	}
	m.room(int(p) + 1)
	m.grow(int(docID) + 1)
	b := m.blocks[p]
	if b == nil {
		b = &memBlock{}
		m.blocks[p] = b
	}
	m.place[docID] = uint32(b.len())
	b.push(uint64(docID), code, nil, nil, m.codeWords)
	m.touch(p)
	return nil
}

// load gives posting p its members with their scan codes, in the order of its
// row, as an index that opens reads them: none of them has edges yet.
func (m *memEdges) load(p uint32, docIDs []uint64, codes []uint64) error {
	words := m.codeWords
	if len(codes) != len(docIDs)*words {
		return errors.Errorf("posting %d: %d members and %d words of codes", p, len(docIDs), len(codes))
	}
	if !m.byPosting {
		for i, docID := range docIDs {
			if err := m.ensure(uint32(docID)); err != nil {
				return err
			}
			if err := m.setCode(uint32(docID), codes[i*words:(i+1)*words]); err != nil {
				return err
			}
		}
		m.setMembers(p, docIDs)
		return nil
	}
	m.room(int(p) + 1)
	b := &memBlock{}
	b.room(len(docIDs), words)
	for i, docID := range docIDs {
		m.grow(int(docID) + 1)
		m.place[docID] = uint32(i)
		b.push(docID, codes[i*words:(i+1)*words], nil, nil, words)
	}
	m.blocks[p] = b
	return nil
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

// splitMembers gives posting p, a half of posting from, the given members of
// from, in the order of its row: laid out by posting, their codes and their
// lists are copied out of the block of from into a block of p, and their
// places are those in it. The block of from stays as it was until it is
// retired, and the posting map is the caller's to change.
func (m *memEdges) splitMembers(from, p uint32, docIDs []uint64) error {
	if !m.byPosting {
		m.setMembers(p, docIDs)
		return nil
	}
	src := m.block(from)
	m.room(int(p) + 1)
	b := &memBlock{}
	b.room(len(docIDs), m.codeWords)
	for _, docID := range docIDs {
		at, ok := src.find(uint32(docID), m.place)
		if !ok {
			return errors.Errorf("STOP: doc %d is not in the block of posting %d, which is split", docID, from)
		}
		m.place[docID] = uint32(b.len())
		b.pushFrom(src, at, m.codeWords)
	}
	m.blocks[p] = b
	m.touch(p)
	return m.moved(b, 0)
}

// moved logs again the lists of the members of a block from a place on, which
// just came into it from another posting, while a checkpoint is being
// written (edgeLog.moving): the posting they came from, or the one they came
// into, may be in the checkpoint already, without them.
func (m *memEdges) moved(b *memBlock, from int) error {
	if m.log == nil || !m.log.moving {
		return nil
	}
	for i := from; i < b.len(); i++ {
		edges, dists := b.list(i)
		m.log.set(uint32(b.docIDs[i]), edges, dists)
	}
	return m.log.loose()
}

// moveMembers puts the given members of posting from last in those of
// posting to, in their order, as the row of to gets them, and leaves from
// with none: laid out by posting, with their codes and their lists, copied
// into the block of to. The posting map is the caller's to change.
func (m *memEdges) moveMembers(from, to uint32, docIDs []uint64) error {
	m.room(int(max(from, to)) + 1)
	if !m.byPosting {
		for _, docID := range docIDs {
			m.members[to] = append(m.members[to], uint32(docID))
		}
		m.members[from] = nil
		return nil
	}
	src, dst := m.block(from), m.blocks[to]
	if dst == nil {
		dst = &memBlock{}
		m.blocks[to] = dst
	}
	first := dst.len()
	dst.room(first+len(docIDs), m.codeWords)
	for _, docID := range docIDs {
		at, ok := src.find(uint32(docID), m.place)
		if !ok {
			return errors.Errorf("STOP: doc %d is not in the block of posting %d, which merges", docID, from)
		}
		m.place[docID] = uint32(dst.len())
		dst.pushFrom(src, at, m.codeWords)
	}
	m.blocks[from] = nil
	m.touch(from)
	m.touch(to)
	return m.moved(dst, first)
}

// removeMember takes a doc out of the members of posting p, keeping the
// order of the others, as the row of p reads once its tombstone is resolved:
// laid out by posting, those after it in the block move up one place.
func (m *memEdges) removeMember(p, docID uint32) {
	if m.byPosting {
		b := m.block(p)
		at, ok := b.find(docID, m.place)
		if !ok {
			return
		}
		b.remove(at, m.codeWords)
		for i := at; i < b.len(); i++ {
			m.place[b.docIDs[i]] = uint32(i)
		}
		m.place[docID] = diskNoSlot
		m.touch(p)
		if !m.noGone {
			m.gone = append(m.gone, docID)
		}
		return
	}
	if int(p) >= len(m.members) {
		return
	}
	if at := slices.Index(m.members[p], docID); at >= 0 {
		m.members[p] = slices.Delete(m.members[p], at, at+1)
	}
}

// retire leaves posting p with no members.
func (m *memEdges) retire(p uint32) {
	if m.byPosting {
		if int(p) < len(m.blocks) {
			m.blocks[p] = nil
		}
		m.touch(p)
		return
	}
	if int(p) < len(m.members) {
		m.members[p] = nil
	}
}

// block returns the block of posting p, an empty one if it has none. The
// caller does not change an empty one.
func (m *memEdges) block(p uint32) *memBlock {
	if int(p) < len(m.blocks) && m.blocks[p] != nil {
		return m.blocks[p]
	}
	return &memBlock{}
}

// at returns the block of posting p and the place of a doc in it, nil if the
// doc is not there.
func (m *memEdges) at(p, docID uint32) (*memBlock, int) {
	if int(p) >= len(m.blocks) || m.blocks[p] == nil {
		return nil, 0
	}
	b := m.blocks[p]
	at, ok := b.find(docID, m.place)
	if !ok {
		return nil, 0
	}
	return b, at
}

// where returns the block of the posting of a doc and its place in it, nil if
// it is in none.
func (m *memEdges) where(docID uint32) (*memBlock, int) {
	postingOf := m.postingOf()
	if int(docID) >= len(postingOf) {
		return nil, 0
	}
	return m.at(postingOf[docID], docID)
}

// view lays posting p, which has size members, out in post as it is in its
// block, with no copy: the search reads the block in place. The blocks change
// only with the lock of the index held for writing, and the caller holds it
// for reading until it is done with post.
func (m *memEdges) view(p uint32, size int, post *posting) error {
	b := m.block(p)
	n := b.len()
	if n != size {
		return errors.Errorf("posting %d has %d members in memory, the index counts %d", p, n, size)
	}
	words := m.codeWords
	*post = posting{
		docIDs: b.docIDs[:n:n], codes: b.codes[: n*words : n*words],
		edges: b.edges[: n*memDegree : n*memDegree], deg: b.deg[:n:n], byDocID: true,
	}
	return nil
}

// memBlockStep is how many members the capacity of a block grows by.
const memBlockStep = 32

// memBlock is a posting of the index in memory laid out by posting: its
// members in the order of its row of members, struct of arrays. Member i is
// docIDs[i], with its scan code at codes[i*codeWords:], and its list, the
// first deg[i] of edges[i*memDegree:] with their distances at the same
// places of dists. The capacity of the arrays grows by memBlockStep members.
type memBlock struct {
	docIDs []uint64
	codes  []uint64
	deg    []uint8
	edges  []uint32
	dists  []float32
}

func (b *memBlock) len() int { return len(b.docIDs) }

// find returns the place of a doc in the block, by the place the doc ids keep.
func (b *memBlock) find(docID uint32, place []uint32) (int, bool) {
	if int(docID) >= len(place) {
		return 0, false
	}
	at := int(place[docID])
	if at >= len(b.docIDs) || b.docIDs[at] != uint64(docID) {
		return 0, false
	}
	return at, true
}

// code returns the scan code of member at, in the block.
func (b *memBlock) code(at, words int) []uint64 {
	return b.codes[at*words : (at+1)*words : (at+1)*words]
}

// list returns the edges and the distances of member at, in the block: nil
// for a nil block.
func (b *memBlock) list(at int) ([]uint32, []float32) {
	if b == nil {
		return nil, nil
	}
	from := at * memDegree
	to := from + int(b.deg[at])
	return b.edges[from:to:to], b.dists[from:to:to]
}

// setList gives member at its list, which fits (memListFits).
func (b *memBlock) setList(at int, edges []uint32, dists []float32) {
	from := at * memDegree
	copy(b.edges[from:from+len(edges)], edges)
	copy(b.dists[from:from+len(dists)], dists)
	clear(b.edges[from+len(edges) : from+memDegree])
	clear(b.dists[from+len(dists) : from+memDegree])
	b.deg[at] = uint8(len(edges))
}

// room gives the block the capacity of n members at least, in steps of
// memBlockStep: past it, its arrays are copied into larger ones.
func (b *memBlock) room(n, words int) {
	if n <= cap(b.docIDs) {
		return
	}
	c := (n + memBlockStep - 1) / memBlockStep * memBlockStep
	b.docIDs = append(make([]uint64, 0, c), b.docIDs...)
	b.codes = append(make([]uint64, 0, c*words), b.codes...)
	b.deg = append(make([]uint8, 0, c), b.deg...)
	b.edges = append(make([]uint32, 0, c*memDegree), b.edges...)
	b.dists = append(make([]float32, 0, c*memDegree), b.dists...)
}

// push puts a member last, with its code and its list, which fits.
func (b *memBlock) push(docID uint64, code []uint64, edges []uint32, dists []float32, words int) {
	b.room(b.len()+1, words)
	at := b.len()
	b.docIDs = append(b.docIDs, docID)
	b.codes = append(b.codes, code...)
	b.deg = append(b.deg, 0)
	b.edges = b.edges[:(at+1)*memDegree]
	b.dists = b.dists[:(at+1)*memDegree]
	b.setList(at, edges, dists)
}

// pushFrom puts member at of block src last, with its code and its list.
func (b *memBlock) pushFrom(src *memBlock, at, words int) {
	edges, dists := src.list(at)
	b.push(src.docIDs[at], src.code(at, words), edges, dists, words)
}

// rows encodes the block into the rows of the index on disk as they are
// written today, with nothing written: what the dump to lsmkv by posting
// writes, a posting at a time. The values of its row of members, in the order
// of the row (growMemberValue: the doc id and the scan code), its row of
// edges (growEdgesBlock: the doc id and the degree of every member, then
// their edges, member after member), and the value of the distances of every
// member, in the bucket of distances under its doc id (growDocKey,
// growDistsValue).
func (b *memBlock) rows(words int) (members [][]byte, edges []byte, dists [][]byte, err error) {
	n := b.len()
	members, dists = make([][]byte, n), make([][]byte, n)
	lists := make([][]uint32, n)
	for i := range n {
		members[i] = growMemberValue(b.docIDs[i], b.code(i, words))
		list, d := b.list(i)
		lists[i], dists[i] = list, growDistsValue(d)
	}
	if edges, err = growEdgesBlock(b.docIDs, lists); err != nil {
		return nil, nil, nil, err
	}
	return members, edges, dists, nil
}

// remove takes member at out, the members after it one place up.
func (b *memBlock) remove(at, words int) {
	b.docIDs = slices.Delete(b.docIDs, at, at+1)
	b.codes = slices.Delete(b.codes, at*words, (at+1)*words)
	b.deg = slices.Delete(b.deg, at, at+1)
	b.edges = slices.Delete(b.edges, at*memDegree, (at+1)*memDegree)
	b.dists = slices.Delete(b.dists, at*memDegree, (at+1)*memDegree)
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
	// Laid out by posting: the blocks, the room their capacity has for
	// members, and the places by doc id (PlaceBytes). ListBytes, CodeBytes and
	// MemberBytes are then of the blocks, by capacity.
	ByPosting  bool  `json:"byPosting"`
	Blocks     int   `json:"blocks"`
	BlockRoom  int64 `json:"blockRoom"`
	PlaceBytes int64 `json:"placeBytes"`
}

// heap counts what is kept here: the pages, and the lists of members by
// their capacity, with a slice header a posting; or the blocks by their
// capacity, with their headers, and the places.
func (m *memEdges) heap() memHeapStats {
	if m.byPosting {
		s := memHeapStats{ByPosting: true, CodeWords: m.codeWords, PlaceBytes: int64(4 * cap(m.place))}
		s.MemberSlices = len(m.blocks)
		s.MemberBytes = int64(8 * cap(m.blocks))
		for _, b := range m.blocks {
			if b == nil {
				continue
			}
			s.Blocks++
			s.Members += int64(b.len())
			s.BlockRoom += int64(cap(b.docIDs))
			s.MemberBytes += int64(8*cap(b.docIDs)) + 5*24
			s.CodeBytes += int64(8 * cap(b.codes))
			s.ListBytes += int64(cap(b.deg) + 4*cap(b.edges) + 4*cap(b.dists))
		}
		return s
	}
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
func (s growMem) join(p uint32, dp *diskPosting) error {
	m := s.g.mem
	n := len(dp.docIDs)
	dp.edgeStart, dp.edges = resized(dp.edgeStart, n+1), dp.edges[:0]
	dp.edgeStart[0] = 0
	for i, docID := range dp.docIDs {
		edges, _ := m.listIn(p, uint32(docID))
		dp.edges = append(dp.edges, edges...)
		dp.edgeStart[i+1] = uint32(len(dp.edges))
	}
	return nil
}

func (s growMem) add(p uint32, docID uint64, edges []uint32, dists []float32) error {
	s.g.touched = s.g.touched[:0]
	return s.g.mem.setIn(p, uint32(docID), edges, dists)
}

func (s growMem) replace(p uint32, docID uint64, _, updated []uint32, dists []float32) error {
	return s.g.mem.setIn(p, uint32(docID), updated, dists)
}

// distsOf returns a copy of the distances of the edges of a doc. Nothing is
// read from the store.
func (s growMem) distsOf(p uint32, docID uint64, _ int) ([]float32, int, error) {
	_, dists := s.g.mem.listIn(p, uint32(docID))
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
//
// byPosting lays it out by posting (memBlock): a block for every posting,
// with the codes of its members, in the order of the row, and their lists.
// The index takes it where it does not heal by blocks.
func (g *growIndex) openMem(side *sidecar, base *growBaseEdges, byPosting bool) error {
	m := newMemEdges(g.meta.Keys, g.meta.ScanCodeWords)
	if byPosting {
		m = newMemBlocks(g.meta.Keys, g.meta.ScanCodeWords, func() []uint32 { return g.st.side.postingOf })
	}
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
		for _, docID := range dp.docIDs {
			if int(docID) >= len(side.postingOf) || side.postingOf[docID] != uint32(p) {
				return errors.Errorf("doc %d is in the row of posting %d, and the map does not have it there", docID, p)
			}
		}
		if err := m.load(uint32(p), dp.docIDs, dp.codes[:len(dp.docIDs)*words]); err != nil {
			return err
		}
	}
	if base != nil {
		for i, docID := range base.docIDs {
			if int(docID) >= len(g.live) || !g.live[docID] {
				return errors.Errorf("the base has a list for doc %d, which the index does not hold", docID)
			}
			from, to := base.start[i], base.start[i+1]
			// By the map the index opens with: the state of the index has no
			// sidecar yet.
			if err := m.setIn(side.postingOf[docID], uint32(docID), base.edges[from:to], base.dists[from:to]); err != nil {
				return err
			}
		}
	}
	// Nothing waits for a row: the changes to the edges are the edges.
	g.pendingBudget, g.budgetRows = 0, 0
	g.mem, g.memBase = m, base != nil
	// Whether it opens from the log of its lists and its last checkpoint
	// (grow_edgelog.go). A log the index does not go on with, of an index
	// opened to dump to its rows, or one that never had its first
	// checkpoint, is no log: nothing would keep it up.
	logged := byPosting && base == nil && g.elogWanted && g.meta.EdgeLog.Checkpoint > 0
	if !logged && g.meta.EdgeLog != (growEdgeLogMeta{}) {
		if g.meta.EdgeLog.Checkpoint > 0 {
			// The log held every list, and is dropped: said before it is.
			g.listsDropped("the log of its lists and its last checkpoint", byPosting)
		}
		g.meta.EdgeLog = growEdgeLogMeta{}
		if err := g.writeMeta(); err != nil {
			return err
		}
		g.elogForget()
	}
	switch {
	case logged:
		// What the checkpoint and the log hold is the index.
		if err := g.loadEdgeLog(side); err != nil {
			return err
		}
		g.dumpLoad.From = loadedFromEdgeLog
		if g.dumpLoad.Valid || !g.meta.EdgesDumped {
			return nil
		}
		// The log is not whole, and the meta says that the rows hold every
		// list: it is the meta a switch to rows writes before its turn, with
		// its rows flushed (Persistent.SwitchToRows, step 6), and no list has
		// changed since, or the meta would not say so. It is what a machine
		// that went down after the turn leaves when it keeps the meta of
		// before and not the files of the log, which were removed. The lists
		// are read from the rows, as an index that dumps to them reads them,
		// with nothing repaired, and the log starts again with its first
		// checkpoint (elogStart).
		why := g.dumpLoad.Why
		g.dumpLoad = growDumpLoad{}
		g.dumpWhole.Store(true)
		if err := g.loadDump(side); err != nil {
			return err
		}
		g.dumpLoad.From = loadedFromRows
		g.logger.WithField("action", "postingedge_lists_from_rows").
			Warnf("the posting-edge index in memory could not read the log of its lists (%s): its meta says its rows "+
				"hold them all, and it read %d lists from them", why, g.dumpLoad.ListsLoaded)
		return nil
	case !byPosting:
		if g.meta.EdgesDumped {
			// The lists the pages hold are not dumped: what was dumped before
			// is not the index any more once it changes. Said before the meta
			// stops telling of it.
			g.listsDropped("the dump of its lists in its rows", byPosting)
			g.meta.EdgesDumped = false
			if err := g.writeMeta(); err != nil {
				return err
			}
		}
	case base != nil:
		// The lists of the base, which no dump has yet.
		m.freshen()
	case g.meta.EdgesDumped:
		// What the dump holds is the index, but for what it repairs.
		g.dumpWhole.Store(true)
		g.dumpLoad.From = loadedFromDump
		return g.loadDump(side)
	default:
		// No dump it can read: every live vector is repaired, and every
		// posting dumped again (repairLists).
		g.dumpLoad.Valid = false
		g.dumpLoad.Why = "its meta says its rows do not hold its lists, and it kept no log of them"
		m.freshen()
		for _, b := range m.blocks {
			if b == nil {
				continue
			}
			for _, docID := range b.docIDs {
				g.dumpLoad.repair = append(g.dumpLoad.repair, uint32(docID))
			}
		}
	}
	return nil
}

// memArrive keeps in memory a vector that comes into posting p with the
// given scan code: its page, its code and its place last among the members.
// Its list is the caller's to give (growEdges.add). The caller holds the lock
// of the index for writing.
func (g *growIndex) memArrive(p uint32, docID uint64, scanCode []uint64) error {
	if g.mem == nil {
		return nil
	}
	return g.mem.arrive(p, uint32(docID), scanCode)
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
	if g.mem.byPosting {
		return g.viewMem(round, picks)
	}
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

// viewMem is fetchMem laid out by posting: every posting given is laid out
// as its block is, with no copy (memEdges.view). No healing reads or writes
// the blocks (openMem), so no posting is locked: they change only with the
// lock of the index held for writing, which the search holds for reading.
func (g *growIndex) viewMem(round *diskRound, picks []scored) error {
	for i, pick := range picks {
		dp := &round.postings[i]
		dp.bytes, dp.took = [3]int{}, [3]time.Duration{}
		p := uint32(pick.id)
		if err := g.mem.view(p, int(g.size[p]), &dp.post); err != nil {
			return err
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

// listsDropped says that an index in memory opens in a mode that does not go
// on with the lists it had on disk, and so drops them: the log of its lists
// with its checkpoint, or the dump of them in its rows. It is said before
// anything is dropped, at warning level, as an index that is about to build
// every list again says so (postingedge_lists_rebuild): the index never
// loses its lists, or sets out to make them all again, without a word.
//
// With its lists in pages by doc id, which is how it opens to heal by blocks
// (POSTINGEDGE_BLOCK_HEAL), it keeps no log and no dump: every vector is
// healed again in the background, the answers are other until it is, and
// opened again without the healing it has no list on disk and builds every
// one again with a search before it opens.
func (g *growIndex) listsDropped(had string, byPosting bool) {
	why := "it opens to heal by blocks, with its lists in pages by doc id, which keep no log and no dump of them: " +
		"every vector is healed again in the background, and its answers are other until it is"
	if byPosting {
		why = "it opens to dump its lists to its rows, and keeps no log of them"
	}
	g.logger.WithFields(logrus.Fields{
		"action":  "postingedge_lists_dropped",
		"vectors": g.meta.Live,
		"had":     had,
	}).Warnf("the posting-edge index in memory drops the lists it had on disk, %s, of %d vectors: %s. Opened again "+
		"as it was before, it has no list on disk and builds every one again with a search before it opens",
		had, g.meta.Live, why)
}
