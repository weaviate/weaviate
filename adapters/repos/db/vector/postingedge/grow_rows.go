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
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/usecases/byteops"
)

// The consolidated edges of v5.1 and v5.3 (bench-report.md, "v5.1: aristas
// consolidadas" and "v5.3: la fila de aristas en un valor, junto a la de
// miembros"): the edges of a posting as one row, written whole, with the
// changes since it was written waiting in memory. It is the other way of
// keeping the edges behind growEdges, next to a value per list (growLists,
// v5.0), and the one the index a shard opens is written with: the row in the
// bucket of the postings, next to the members (v5.3), which is what a search
// reads least from disk for.
//
// What waits in memory is in the index itself (growIndex.pending), which is
// where the benchmarks read it. Where the index is asked to (growOpen.
// keepPending) every change that waits is in a bucket too, from the moment it
// is made until the row that holds it is written: what a sync leaves on disk
// is then the whole index, and an index that opens finds what waited when it
// closed, or when it stopped. No search reads that bucket.

// growRows keeps the edges of every posting in one row (growEdges).
type growRows struct {
	g *growIndex
}

func (r growRows) buckets() []*lsmkv.Bucket {
	var buckets []*lsmkv.Bucket
	if r.g.edges != nil {
		buckets = append(buckets, r.g.edges.Bucket)
	}
	if r.g.waiting != nil {
		buckets = append(buckets, r.g.waiting.Bucket)
	}
	return buckets
}

// growPendingValue is a change that waits, as its bucket holds it: a byte
// that tells the format, the list, and the distance of every edge of it.
func growPendingValue(list []uint32, dists []float32) []byte {
	value := make([]byte, 1+4*len(list)+4*len(dists))
	value[0] = growPendingFormat
	for i, endpoint := range list {
		binary.LittleEndian.PutUint32(value[1+4*i:], endpoint)
	}
	at := 1 + 4*len(list)
	for i, dist := range dists {
		putFloat32(value[at+4*i:], dist)
	}
	return value
}

func growPendingDecode(value []byte) (list []uint32, dists []float32, err error) {
	if len(value) < 1 || value[0] != growPendingFormat || (len(value)-1)%8 != 0 {
		return nil, nil, errors.Errorf("a change to the edges that waits takes %d bytes, or is of another format", len(value))
	}
	n := (len(value) - 1) / 8
	list, dists = make([]uint32, n), make([]float32, n)
	for i := range n {
		list[i] = binary.LittleEndian.Uint32(value[1+4*i:])
		dists[i] = getFloat32(value[1+4*n+4*i:])
	}
	return list, dists, nil
}

// loadPending reads what waited when the index was last synced back into
// memory, by the posting the map has every member in now. The changes of a
// posting are counted as one per member that waits: how many times each list
// changed is not kept.
func (g *growIndex) loadPending() error {
	if g.waiting == nil {
		return nil
	}
	side := g.st.side
	err := growScan(g.waiting.Bucket, func(key, value []byte) error {
		if len(key) != 4 {
			return errors.Errorf("a change to the edges that waits with a key of %d bytes", len(key))
		}
		docID := binary.BigEndian.Uint32(key)
		if int(docID) >= len(g.live) || !g.live[docID] {
			return errors.Errorf("a change to the edges of doc %d waits, and the doc is not in the map", docID)
		}
		list, dists, err := growPendingDecode(value)
		if err != nil {
			return errors.Wrapf(err, "doc %d", docID)
		}
		g.keepPending(side.postingOf[docID], uint64(docID), list, dists)
		return nil
	})
	// No insert has changed anything yet.
	g.touched = g.touched[:0]
	return errors.Wrap(err, "read the changes to the edges that waited")
}

// writePosting writes the row of a posting that has none. From a split it is
// counted as a row written by one.
func (r growRows) writePosting(p uint32, docIDs []uint64, lists [][]uint32, split bool) error {
	block, err := growEdgesBlock(docIDs, lists)
	if err != nil {
		return err
	}
	if err := r.g.putRow(p, nil, block); err != nil {
		return errors.Wrapf(err, "write the row of edges of posting %d", p)
	}
	if split {
		r.g.stats.RowWrites.add(1, len(block))
		r.g.stats.RowWritesSplit++
	}
	return nil
}

// fetch reads the row of a posting: one value with the whole row, the last
// one written.
func (r growRows) fetch(p uint32, dp *diskPosting) error {
	block, err := r.g.getRow(p)
	if err != nil {
		return errors.Wrapf(err, "read the row of edges of posting %d", p)
	}
	dp.lists, dp.block = nil, block
	dp.bytes[diskBlockEdges] = len(block)
	return nil
}

func (r growRows) join(p uint32, dp *diskPosting) error {
	return r.g.joinRows(p, dp)
}

// add leaves the list of a new member, and its distances, waiting with the
// other changes of its posting. It is the first change of an insert.
func (r growRows) add(p uint32, docID uint64, edges []uint32, dists []float32) error {
	r.g.touched = r.g.touched[:0]
	return r.g.setPending(p, docID, edges, dists)
}

// replace leaves the new list waiting in memory, with its distances, until
// the row of its posting is written.
func (r growRows) replace(p uint32, docID uint64, _, updated []uint32, dists []float32) error {
	return r.g.setPending(p, docID, updated, dists)
}

// distsOf returns the distances of the edges of a member of posting p: the
// ones that wait with its list, or the ones in their bucket. read is the
// bytes it read from the bucket, 0 when they were waiting.
func (r growRows) distsOf(p uint32, docID uint64) (dists []float32, read int, err error) {
	if pend := r.g.pendingOf(p); pend != nil {
		if dists, waiting := pend.distsOf(docID); waiting {
			return dists, 0, nil
		}
	}
	return r.g.storedDists(docID)
}

// retire forgets what waited of a posting that was split, with its distances
// written first, and deletes its row: the rows of its halves hold its lists.
func (r growRows) retire(p uint32) error {
	if err := r.g.dropPending(p, true); err != nil {
		return err
	}
	if err := r.g.dropRow(p); err != nil {
		return errors.Wrapf(err, "delete the row of edges of posting %d", p)
	}
	r.g.stats.RowDeletes++
	return nil
}

// settle writes the rows of edges of the postings the insert changed, once
// they have their share of changes. A posting that split has none left. Next
// to the searches (sharedWrite) it writes those alone, the postings of the
// write, which it holds locked: what waits past its budget would be rows of
// other postings, and is written after it, with the index held for writing
// (capOwed).
func (r growRows) settle() error {
	g := r.g
	for _, q := range g.touched {
		if pend := g.pending[q]; pend != nil && pend.changes >= g.meta.Consolidate {
			if err := g.writeRow(q, &g.stats.RowWritesFull); err != nil {
				return err
			}
		}
	}
	if g.sharedWrite() {
		return nil
	}
	return g.capPending()
}

// capOwed tells whether what waits is past its budget, or the holds have not
// yet written it down to nine tenths of it: what a write next to the
// searches leaves to a hold of its own (capHold). The caller writes alone.
func (g *growIndex) capOwed() bool {
	return g.pendingBudget > 0 && (g.capping || g.pendingHeap() > g.pendingBudget)
}

// capHold writes what waits past its budget, as a write of its own in a hold
// with the quota of rows of one (beginHold): what the apply of a block of the
// healing left, applied next to the searches. The caller writes alone, with
// the index held for writing.
func (g *growIndex) capHold() error {
	g.beginHold()
	defer g.endHold()
	return g.step(g.capPending)
}

// The heap a change that waits takes besides its edges and their distances,
// in its maps and in the order of its posting, and the heap of a posting
// that has changes waiting: measured on 4 000 postings with 8 to 48 changes
// of 16 edges each, the estimate is within 11 % of the heap. Since what
// waits is kept in slices and an open table (growPending.find), the same
// measure gives an estimate 1.07 (48 changes) to 1.24 (8 changes) times the
// heap: it is kept as it was, so that the rows are written past the budget
// as before.
const (
	growPendingMemberHeap  = 112
	growPendingPostingHeap = 150
)

// pendingHeap estimates the heap of the changes to the edges that wait for
// the rows of their postings.
func (g *growIndex) pendingHeap() int64 {
	return g.pendingBytes + growPendingMemberHeap*g.pendingMembers + growPendingPostingHeap*int64(len(g.pending))
}

// capPending writes, when what waits takes more heap than its budget, the
// rows of the postings with the most waiting, before their share of
// changes, until it takes nine tenths of the budget: each of those rows is
// written whole a few changes earlier than it would have been, and the
// budget is met again only after a tenth of it has come back.
//
// A write of a hold with a quota of rows (beginHold) goes by the same rule, a
// few rows a hold (capPendingInHold).
func (g *growIndex) capPending() error {
	if g.pendingBudget <= 0 {
		return nil
	}
	if g.budgetHeld {
		return g.capPendingInHold()
	}
	if g.pendingHeap() <= g.pendingBudget {
		return nil
	}
	postings := g.pendingByBytes(make([]uint32, 0, len(g.pending)))
	low := g.pendingBudget / 10 * 9
	for _, p := range postings {
		if g.pendingHeap() <= low {
			break
		}
		if err := g.writeRow(p, &g.stats.RowWritesBudget); err != nil {
			return err
		}
	}
	// Whatever the holds had left to write is written.
	g.capping, g.capOrder, g.capAt = false, g.capOrder[:0], 0
	return nil
}

// pendingByBytes adds to postings the postings that have changes waiting,
// the one with the most bytes of them first, and returns them.
func (g *growIndex) pendingByBytes(postings []uint32) []uint32 {
	for p := range g.pending {
		postings = append(postings, p)
	}
	slices.SortFunc(postings, func(a, b uint32) int {
		if c := cmp.Compare(g.pending[b].bytes, g.pending[a].bytes); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	return postings
}

// beginHold starts a hold of the index by a batch of inserts
// (Persistent.applyBatch): the writes that run until endHold write between
// them at most budgetRows rows because what waits is past its budget, and
// leave the rest to the holds that follow. A write of a row is what a hold
// costs whoever waits for the index: at 10M vectors the insert that passed the
// budget wrote some two thousand of them at once. Without budgetRows it
// changes nothing, and whoever writes outside a hold goes by the budget as
// ever. The caller writes alone, as for a step.
func (g *growIndex) beginHold() {
	g.budgetHeld, g.budgetLeft = g.budgetRows > 0, g.budgetRows
}

// endHold ends the hold beginHold started.
func (g *growIndex) endHold() {
	g.budgetHeld = false
}

// capPendingInHold is capPending for a write of a hold with a quota of rows:
// once what waits takes more heap than its budget, this hold and the ones
// that follow write the rows of the postings with the most waiting, each hold
// up to its quota, until what waits takes nine tenths of the budget. The
// postings are taken in the order they had when the budget was passed, which
// is not taken again for every hold: one whose row was written since, by its
// share of changes or by a split, is passed over, and the order is taken again
// if it runs out before what waits is down.
func (g *growIndex) capPendingInHold() error {
	if !g.capping {
		if g.pendingHeap() <= g.pendingBudget {
			return nil
		}
		g.capping, g.capOrder, g.capAt = true, g.pendingByBytes(g.capOrder[:0]), 0
	}
	low := g.pendingBudget / 10 * 9
	for g.pendingHeap() > low {
		if g.budgetLeft <= 0 {
			// The holds that follow go on from here.
			return nil
		}
		if g.capAt >= len(g.capOrder) {
			g.capOrder, g.capAt = g.pendingByBytes(g.capOrder[:0]), 0
			if len(g.capOrder) == 0 {
				// Nothing waits: there is no row left to write.
				break
			}
		}
		p := g.capOrder[g.capAt]
		g.capAt++
		if g.pending[p] == nil {
			continue
		}
		if err := g.writeRow(p, &g.stats.RowWritesBudget); err != nil {
			return err
		}
		g.budgetLeft--
	}
	g.capping, g.capOrder, g.capAt = false, g.capOrder[:0], 0
	return nil
}

// flush writes the row of edges of every posting that has changes waiting.
// After it nothing waits: what the index is, is in its store.
func (r growRows) flush() error {
	g := r.g
	postings := make([]uint32, 0, len(g.pending))
	for p := range g.pending {
		postings = append(postings, p)
	}
	slices.Sort(postings)
	for _, p := range postings {
		if err := g.writeRow(p, &g.stats.RowWritesClose); err != nil {
			return err
		}
	}
	return nil
}

// growPostingKey is the key of a posting in the bucket of edges.
func growPostingKey(p uint32) []byte {
	key := make([]byte, 4)
	binary.BigEndian.PutUint32(key, p)
	return key
}

// growEdgesBlock is the row of edges of a posting as one value: how many
// members, the doc id and the degree of each, in the order of the row of
// members, and then their edges, member after member.
func growEdgesBlock(ids []uint64, lists [][]uint32) ([]byte, error) {
	total := 0
	for _, list := range lists {
		if len(list) > math.MaxUint8 {
			return nil, errors.Errorf("a list of %d edges, a row holds up to %d a member", len(list), math.MaxUint8)
		}
		total += len(list)
	}
	block := make([]byte, 4+5*len(ids)+4*total)
	binary.LittleEndian.PutUint32(block, uint32(len(ids)))
	at := 4 + 5*len(ids)
	for i, id := range ids {
		binary.LittleEndian.PutUint32(block[4+5*i:], uint32(id))
		block[4+5*i+4] = uint8(len(lists[i]))
		for _, endpoint := range lists[i] {
			binary.LittleEndian.PutUint32(block[at:], endpoint)
			at += 4
		}
	}
	return block, nil
}

// decode reads a row of edges (growEdgesBlock) into the block, in the room it
// has. The edges are copied whole (byteops.CopyBytesToSlice), as the row lays
// them out: little-endian, one after the other. Read one at a time they were
// 5.6 % of the CPU of the healing in an import at 300k (group 2 of the round
// of 10 December; the user's order of that night), three quarters of the
// time of decode; the doc ids and degrees, five bytes a member, are read one
// at a time.
func (b *growBlock) decode(block []byte) error {
	if len(block) < 4 {
		return errors.Errorf("a row of edges of %d bytes", len(block))
	}
	n := int(binary.LittleEndian.Uint32(block))
	if len(block) < 4+5*n {
		return errors.Errorf("a row of edges of %d bytes for %d members", len(block), n)
	}
	b.ids, b.start = resized(b.ids, n), resized(b.start, n+1)
	b.start[0] = 0
	for i := range n {
		b.ids[i] = binary.LittleEndian.Uint32(block[4+5*i:])
		b.start[i+1] = b.start[i] + uint32(block[4+5*i+4])
	}
	rest := block[4+5*n:]
	if len(rest) != 4*int(b.start[n]) {
		return errors.Errorf("a row of edges with %d bytes of edges, its degrees add up to %d edges", len(rest), b.start[n])
	}
	b.edges = resized(b.edges, int(b.start[n]))
	byteops.CopyBytesToSlice(b.edges, rest)
	return nil
}

// getRow reads the row of edges of posting p of an index with consolidated
// edges: nil if it has none. Next to the members it is the row under the key
// of its version (rowAt), and the first read of p checks that version against
// the store (checkRow). A retired posting is never read: the store may have
// dropped its keys.
func (g *growIndex) getRow(p uint32) ([]byte, error) {
	if !g.meta.RowsWithMembers {
		return g.edges.Get(growPostingKey(p))
	}
	ver := g.rowVerOf(p)
	row, err := rowAt(g.postings, p, ver)
	if err != nil {
		return nil, err
	}
	if err := g.checkRow(p, ver, true); err != nil {
		return nil, err
	}
	return row, nil
}

// getRowFree is getRow for a read with no lock of the index held
// (healBlock.prefetch): the row as the store holds it, which is what getRow
// reads whenever no step of the index runs, and nothing of the index in
// memory. withMembers is growMeta.RowsWithMembers, and ver the version of the
// row (rowVerOf), which the caller read under the lock.
func (g *growIndex) getRowFree(p uint32, withMembers bool, ver uint32) ([]byte, error) {
	if !withMembers {
		return g.edges.Bucket.Get(growPostingKey(p))
	}
	return rowAt(g.postings.Bucket, p, ver)
}

// growFormatRowVersions is the format version of an index with its rows of
// edges next to the members (growMeta.RowsWithMembers).
const growFormatRowVersions = 2

// growVersionOf is the format version of an index with its rows of edges next
// to the members or apart.
func growVersionOf(withMembers bool) int {
	if withMembers {
		return growFormatRowVersions
	}
	return growFormatVersion
}

// growRowVersionsFile holds, for every posting, the version of its row of
// edges next to the members, 0 for none.
const growRowVersionsFile = "rowver.u32"

// rowKeyBytes is the key of a version of a row of edges (rowKey).
const rowKeyBytes = diskKeyBytes + 4

// rowKey is the key of version ver of the row of edges of posting p: the key
// of the row (diskKey) and the version, big-endian.
func rowKey(p, ver uint32) []byte {
	key := make([]byte, rowKeyBytes)
	binary.BigEndian.PutUint32(key, p)
	key[4] = diskBlockEdges
	binary.BigEndian.PutUint32(key[diskKeyBytes:], ver)
	return key
}

// rowAt reads version ver of the row of edges of posting p: nil for version
// 0. A journal read again may have added the row twice; no value under the
// key, or two that differ, stops whatever asked.
func rowAt(set growSetReader, p, ver uint32) ([]byte, error) {
	if ver == 0 {
		return nil, nil
	}
	values, err := set.SetRawList(rowKey(p, ver))
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, errors.Errorf("STOP: the store holds no row of edges for posting %d at version %d", p, ver)
	}
	for _, value := range values[1:] {
		if !bytes.Equal(value, values[0]) {
			return nil, errors.Errorf("STOP: the store holds %d rows of edges for posting %d at version %d, not one",
				len(values), p, ver)
		}
	}
	return values[0], nil
}

// rowVerOf returns the version of the row of edges of posting p. The caller
// holds what a search holds.
func (g *growIndex) rowVerOf(p uint32) uint32 {
	if int(p) >= len(g.rowVer) {
		return 0
	}
	return g.rowVer[p]
}

// keepRowVersion has the store keep, of the row of edges of posting p, the
// versions from ver on (skipKey).
func (g *growIndex) keepRowVersion(p, ver uint32) {
	g.retiredMu.Lock()
	defer g.retiredMu.Unlock()
	if int(p) >= len(g.rowKept) {
		g.rowKept = append(g.rowKept, make([]uint32, int(p)+1-len(g.rowKept))...)
	}
	g.rowKept[p] = max(g.rowKept[p], ver)
}

// openRowVersions reads the versions of the rows of edges and opens their
// file to be written, next to the members. The journal was read again into
// the file and the store. It reads nothing of the store: the store drops no
// version of a posting before its first use checks it (checkRow).
func (g *growIndex) openRowVersions() error {
	if !g.meta.RowsWithMembers {
		g.rowVer, g.rowChecked = make([]uint32, g.meta.Postings), make([]uint32, g.meta.Postings)
		return nil
	}
	path := filepath.Join(g.dir, growRowVersionsFile)
	vers, err := readArray(path, 4, g.meta.Postings, binary.LittleEndian.Uint32)
	if err != nil {
		return errors.Wrap(err, "read the versions of the rows of edges")
	}
	g.rowVer, g.rowChecked = vers, make([]uint32, len(vers))
	g.retiredMu.Lock()
	g.rowKept = make([]uint32, len(vers))
	g.retiredMu.Unlock()
	g.rowVers, err = os.OpenFile(path, os.O_RDWR, 0o644)
	return errors.Wrap(err, "open the versions of the rows of edges")
}

// checkRow checks, at the first use of the row of edges of posting p, that
// ver, its version in rowVer, is in the store and the next one is not, and
// only then lets the store drop the versions before ver. held tells that the
// caller has just read ver from the store. The caller holds p as a read of
// its row does: readers of p may check it at once, and nobody writes it.
//
// A store whose next version is not ver+1 but a later one is not seen: ver is
// read as if it were the newest, until a write of p reaches the version the
// store holds and rowAt finds two rows under its key.
func (g *growIndex) checkRow(p, ver uint32, held bool) error {
	known := int(p) < len(g.rowChecked)
	if known && atomic.LoadUint32(&g.rowChecked[p]) != 0 {
		return nil
	}
	if !held {
		if _, err := rowAt(g.postings, p, ver); err != nil {
			return err
		}
	}
	if ver < math.MaxUint32 {
		values, err := g.postings.SetRawList(rowKey(p, ver+1))
		if err != nil {
			return err
		}
		if len(values) > 0 {
			return errors.Errorf("STOP: %s names version %d of the row of edges of posting %d, the store holds version %d",
				growRowVersionsFile, ver, p, ver+1)
		}
	}
	if ver > 0 {
		g.keepRowVersion(p, ver)
	}
	if known {
		atomic.StoreUint32(&g.rowChecked[p], 1)
	}
	return nil
}

// rowWritten counts a write to the row of members or to the row of edges of
// posting p (growIndex.rowSeq). Every write to either calls it, in the step
// that writes. The caller writes alone; next to the searches, the apply of a
// block of the healing, with p locked, and the count already has room for p.
func (g *growIndex) rowWritten(p uint32) {
	if int(p) >= len(g.rowSeq) {
		g.rowSeq = append(g.rowSeq, make([]uint64, int(p)+1-len(g.rowSeq))...)
	}
	if int(p) >= len(g.rowVer) {
		g.rowVer = append(g.rowVer, make([]uint32, int(p)+1-len(g.rowVer))...)
	}
	if int(p) >= len(g.rowChecked) {
		g.rowChecked = append(g.rowChecked, make([]uint32, int(p)+1-len(g.rowChecked))...)
	}
	g.rowSeq[p]++
}

// membersWritten counts a write to the row of members of posting p, as a
// write to its rows (rowWritten) and as one to its members alone
// (growIndex.memberSeq), and has the healing forget the members it keeps of
// it. Every write to that row calls it, in the step that writes, instead of
// rowWritten. The caller writes alone.
func (g *growIndex) membersWritten(p uint32) {
	g.rowWritten(p)
	if int(p) >= len(g.memberSeq) {
		g.memberSeq = append(g.memberSeq, make([]uint64, int(p)+1-len(g.memberSeq))...)
	}
	g.memberSeq[p]++
	if g.heal != nil {
		g.heal.forgetMembers(p)
	}
}

// memberSeqOf returns the count of the writes to the row of members of
// posting p. The caller holds what a search holds.
func (g *growIndex) memberSeqOf(p uint32) uint64 {
	if int(p) >= len(g.memberSeq) {
		return 0
	}
	return g.memberSeq[p]
}

// rowSeqOf returns the count of the writes to the rows of posting p. The
// caller holds what a search holds.
func (g *growIndex) rowSeqOf(p uint32) uint64 {
	if int(p) >= len(g.rowSeq) {
		return 0
	}
	return g.rowSeq[p]
}

// putRow writes the row of edges of posting p, whose row so far is old, nil
// if it has none. In a bucket of its own the new row replaces it. Next to the
// members it goes under the key of the next version (putRowVersion).
func (g *growIndex) putRow(p uint32, old, block []byte) error {
	g.rowWritten(p)
	if !g.meta.RowsWithMembers {
		return g.edges.Put(growPostingKey(p), block)
	}
	if old != nil && bytes.Equal(old, block) {
		return nil
	}
	return g.putRowVersion(p, block)
}

// putRowVersion writes block as the next version of the row of edges of
// posting p, and that version to its file, in one step, once the version so
// far is checked (checkRow). The caller counted the write (rowWritten).
func (g *growIndex) putRowVersion(p uint32, block []byte) error {
	if g.rowVer[p] == math.MaxUint32 {
		return errors.Errorf("the row of edges of posting %d is at the last version a key has room for", p)
	}
	if err := g.checkRow(p, g.rowVer[p], false); err != nil {
		return err
	}
	ver := g.rowVer[p] + 1
	err := g.step(func() error {
		if err := g.postings.SetAdd(rowKey(p, ver), [][]byte{block}); err != nil {
			return err
		}
		var raw [4]byte
		binary.LittleEndian.PutUint32(raw[:], ver)
		return g.writeFile(growTargetRowVersions, raw[:], int64(p)*4)
	})
	if err != nil {
		return err
	}
	g.rowVer[p] = ver
	if g.journal == nil {
		// The row went to the store as it was written. With a journal the
		// older versions go only once the record of this one is appended
		// (hand): a crash before it must find them.
		g.keepRowVersion(p, ver)
	}
	return nil
}

// dropRow takes out the row of edges of posting p, which is retired. Next to
// the members there is nothing to write: the keys of a retired posting are
// the ones the store is told to skip (skipKey), its row of edges with its
// row of members, as in v5.0. A tombstone for it would be skipped too, when
// its memtable is flushed, and the row it takes out may be in an older
// segment: until a compaction gets to it the store still holds that row,
// which nothing reads, because the posting is never loaded again.
func (g *growIndex) dropRow(p uint32) error {
	// Counted as a write either way: the rows of p are not what they were.
	g.rowWritten(p)
	if !g.meta.RowsWithMembers {
		return g.edges.Delete(growPostingKey(p))
	}
	return nil
}

// joinRows lays the edges of a fetched posting out by member, in the order
// of its members, from its row with what waits in memory over it.
func (g *growIndex) joinRows(p uint32, dp *diskPosting) error {
	if err := dp.decodeRow(p); err != nil {
		return err
	}
	return g.mergeRow(p, dp)
}

// decodeRow decodes the row of edges of posting p that was read (dp.block)
// into dp.row, empty if the posting has none. It reads nothing of the index:
// a read with no lock of the index held decodes there (healBlock.prefetch).
func (dp *diskPosting) decodeRow(p uint32) error {
	row := &dp.row
	if dp.block == nil {
		row.ids, row.start, row.edges = row.ids[:0], append(row.start[:0], 0), row.edges[:0]
		return nil
	}
	if err := row.decode(dp.block); err != nil {
		return errors.Wrapf(err, "posting %d", p)
	}
	return nil
}

// mergeRow is the rest of joinRows, over the row decodeRow decoded: the
// edges laid out by member, with what waits in memory over the row. Next to
// the apply of a block of the healing, the caller holds the posting locked
// (grow_heal_locks.go).
//
// It takes nothing of the heap once dp has grown (the healing keeps it from
// one block to the next): what waits is found by its table (growPending.find)
// and the row is followed in the order of the members, skipping those taken
// out since it was written; a row in another order is looked up by a table
// of its own, kept with it (growBlock.index). It used to look up a map of
// what waits for every member, and to make a map of the row whenever a
// member was not at its place in it: the lookups were 4.6 % of the CPU of
// the healing in an import at 300k (group 2 of the round of 10 December;
// the user's order of that night).
func (g *growIndex) mergeRow(p uint32, dp *diskPosting) error {
	row := &dp.row
	pend := g.pendingOf(p)
	n := len(dp.docIDs)
	dp.edgeStart, dp.edges = resized(dp.edgeStart, n+1), slices.Grow(dp.edges[:0], len(row.edges))
	dp.edgeStart[0] = 0
	// next is the place in the row after the last member found in it, where
	// the next is looked for first.
	next, indexed := 0, false
	for i, docID := range dp.docIDs {
		var list []uint32
		found := false
		if pend != nil {
			list, found = pend.listOf(docID)
		}
		if !found {
			at := -1
			if !indexed {
				at = row.after(docID, next)
			}
			if at < 0 && len(row.ids) > 0 {
				if !indexed {
					row.index()
					indexed = true
				}
				at = row.lookup(docID)
			}
			if at < 0 {
				return errors.Errorf("doc %d, a member of posting %d, has no list of edges: neither in its row nor waiting", docID, p)
			}
			next = at + 1
			list = row.edges[row.start[at]:row.start[at+1]]
		}
		dp.edges = append(dp.edges, list...)
		dp.edgeStart[i+1] = uint32(len(dp.edges))
	}
	return nil
}

// after returns the place of doc docID in the row from place from on, -1 if
// it is not there.
func (b *growBlock) after(docID uint64, from int) int {
	for k := from; k < len(b.ids); k++ {
		if uint64(b.ids[k]) == docID {
			return k
		}
	}
	return -1
}

// index makes the table of the places of the members of the row (lookup):
// open, at most half full, its capacity kept for the next row.
func (b *growBlock) index() {
	size := 8
	for size < 2*len(b.ids) {
		size *= 2
	}
	b.byDoc = resized(b.byDoc, size)
	clear(b.byDoc)
	mask := uint64(size - 1)
	for k, id := range b.ids {
		i := growPendingHash(uint64(id)) & mask
		for b.byDoc[i] != 0 {
			i = (i + 1) & mask
		}
		b.byDoc[i] = int32(k + 1)
	}
}

// lookup returns the place of doc docID in the row by its table (index), -1
// if it has none.
func (b *growBlock) lookup(docID uint64) int {
	mask := uint64(len(b.byDoc) - 1)
	for i := growPendingHash(docID) & mask; ; i = (i + 1) & mask {
		switch at := b.byDoc[i]; {
		case at == 0:
			return -1
		case uint64(b.ids[at-1]) == docID:
			return int(at - 1)
		}
	}
}

// find returns the place in order of doc docID, -1 when nothing of it waits.
// at is an open table of those places plus one, 0 where it holds none, at
// most half full and probed one slot after the other from the hash of the
// doc id. Nothing is taken out of it: a posting forgets what waits of it
// whole (dropPending).
func (pend *growPending) find(docID uint64) int {
	if len(pend.at) == 0 {
		return -1
	}
	mask := uint64(len(pend.at) - 1)
	for i := growPendingHash(docID) & mask; ; i = (i + 1) & mask {
		switch at := pend.at[i]; {
		case at == 0:
			return -1
		case pend.order[at-1] == docID:
			return int(at - 1)
		}
	}
}

// growPendingHash spreads the doc ids, which come in runs, over a table:
// the high half of their product by the golden ratio (Fibonacci hashing).
func growPendingHash(docID uint64) uint64 {
	return (docID * 0x9E3779B97F4A7C15) >> 32
}

// listOf returns the list of doc docID that waits, if one does.
func (pend *growPending) listOf(docID uint64) ([]uint32, bool) {
	if at := pend.find(docID); at >= 0 {
		return pend.listAt[at], true
	}
	return nil, false
}

// distsOf returns the distances of the edges of doc docID that wait, if they
// do.
func (pend *growPending) distsOf(docID uint64) ([]float32, bool) {
	if at := pend.find(docID); at >= 0 {
		return pend.distsAt[at], true
	}
	return nil, false
}

// add puts doc docID, of which nothing waited, after the others.
func (pend *growPending) add(docID uint64, list []uint32, dists []float32) {
	pend.order = append(pend.order, docID)
	pend.listAt = append(pend.listAt, list)
	pend.distsAt = append(pend.distsAt, dists)
	if 2*len(pend.order) <= len(pend.at) {
		pend.place(len(pend.order) - 1)
		return
	}
	pend.at = make([]int32, max(8, 2*len(pend.at)))
	for at := range pend.order {
		pend.place(at)
	}
}

// place puts the place at of order in the table (find).
func (pend *growPending) place(at int) {
	mask := uint64(len(pend.at) - 1)
	i := growPendingHash(pend.order[at]) & mask
	for pend.at[i] != 0 {
		i = (i + 1) & mask
	}
	pend.at[i] = int32(at + 1)
}

// setPending leaves the list of a member of posting p, and the distances of
// its edges, waiting in memory: a change of the posting. Where what waits is
// kept in a bucket, it is written there first.
func (g *growIndex) setPending(p uint32, docID uint64, list []uint32, dists []float32) error {
	if g.waiting != nil {
		value := growPendingValue(list, dists)
		if err := g.waiting.Put(growDocKey(docID), value); err != nil {
			return errors.Wrapf(err, "write the change to the edges of doc %d", docID)
		}
		g.stats.PendingLog.add(1, len(value))
	}
	g.keepPending(p, docID, list, dists)
	return nil
}

// pendingOf returns what waits of posting p, nil if nothing does. Where the
// index heals by blocks the entry is looked up under pendingMu: the apply of a
// block adds and takes entries next to the searches (grow_heal_locks.go).
// What the entry holds is read with its posting locked, or by the writer.
func (g *growIndex) pendingOf(p uint32) *growPending {
	if g.heal == nil {
		return g.pending[p]
	}
	g.pendingMu.RLock()
	defer g.pendingMu.RUnlock()
	return g.pending[p]
}

// pendingSet sets what waits of posting p, nil to forget it, under pendingMu
// where the index heals by blocks (pendingOf). The caller writes alone.
func (g *growIndex) pendingSet(p uint32, pend *growPending) {
	if g.heal != nil {
		g.pendingMu.Lock()
		defer g.pendingMu.Unlock()
	}
	if pend == nil {
		delete(g.pending, p)
		return
	}
	g.pending[p] = pend
}

// keepPending is setPending in memory alone.
func (g *growIndex) keepPending(p uint32, docID uint64, list []uint32, dists []float32) {
	pend := g.pending[p]
	if pend == nil {
		pend = &growPending{}
		g.pendingSet(p, pend)
	}
	kept, keptDists := slices.Clone(list), slices.Clone(dists)
	if at := pend.find(docID); at >= 0 {
		old := int64(4*len(pend.listAt[at]) + 4*len(pend.distsAt[at]))
		pend.bytes -= old
		g.pendingBytes -= old
		pend.listAt[at], pend.distsAt[at] = kept, keptDists
	} else {
		pend.add(docID, kept, keptDists)
		g.pendingMembers++
	}
	pend.bytes += int64(4*len(list) + 4*len(dists))
	g.pendingBytes += int64(4*len(list) + 4*len(dists))
	pend.changes++
	if g.pendingBytes > g.stats.PendingPeakBytes {
		g.stats.PendingPeakBytes, g.stats.PendingPeak, g.stats.PendingPeakPosts = g.pendingBytes, g.pendingMembers, len(g.pending)
	}
	if !slices.Contains(g.touched, p) {
		g.touched = append(g.touched, p)
	}
}

// dropPending forgets what waits of posting p. With its distances written
// first, which is what a split and the writing of a row want: the lists then
// are in a row on disk. Only then do they leave the bucket of what waits,
// where they are kept in one: a change is in it, in a row, or in both.
func (g *growIndex) dropPending(p uint32, writeDists bool) error {
	pend := g.pending[p]
	if pend == nil {
		return nil
	}
	if writeDists {
		// And in memory, while the healing has a backlog
		// (grow_heal_dists.go): whoever writes holds posting p locked for
		// writing, or the index held for writing.
		var kept *healEdgeDists
		if g.heal != nil {
			kept = g.heal.distsToWrite()
		}
		for at, docID := range pend.order {
			dists := pend.distsAt[at]
			value := growDistsValue(dists)
			if err := g.dists.Put(growDocKey(docID), value); err != nil {
				return errors.Wrapf(err, "write the distances of the edges of doc %d", docID)
			}
			if kept != nil {
				kept.set(docID, dists)
			}
			g.stats.RowDists.add(1, len(value))
		}
	}
	if g.waiting != nil {
		// The row that holds these changes and their distances are handed to
		// the system before the changes leave the bucket of what waits: every
		// bucket has a log of its own, written when it fills, and a process
		// that died with the row still in one and the deletes already out of
		// the other would leave members without edges.
		rows := g.postings
		if g.edges != nil {
			rows = g.edges
		}
		if err := rows.WriteWAL(); err != nil {
			return errors.Wrap(err, "write the log of the rows of edges")
		}
		if err := g.dists.WriteWAL(); err != nil {
			return errors.Wrap(err, "write the log of the distances of the edges")
		}
		for _, docID := range pend.order {
			if err := g.waiting.Delete(growDocKey(docID)); err != nil {
				return errors.Wrapf(err, "take the change to the edges of doc %d out of those that wait", docID)
			}
		}
	}
	g.pendingMembers -= int64(len(pend.order))
	g.pendingBytes -= pend.bytes
	g.pendingSet(p, nil)
	return nil
}

// writeRow writes the row of edges of posting p whole, as a new version: the
// one on disk with what waits in memory over it. The members it has no list
// of yet, the ones that came since it was written, go after the others, in
// the order they came. why counts what had it written.
func (g *growIndex) writeRow(p uint32, why *int) error {
	pend := g.pending[p]
	if pend == nil {
		return nil
	}
	old, err := g.getRow(p)
	if err != nil {
		return errors.Wrapf(err, "read the row of edges of posting %d", p)
	}
	g.stats.RowReads.add(1, len(old))
	var row growBlock
	if old != nil {
		if err := row.decode(old); err != nil {
			return errors.Wrapf(err, "posting %d", p)
		}
	}
	ids := make([]uint64, 0, len(row.ids)+len(pend.order))
	lists := make([][]uint32, 0, len(row.ids)+len(pend.order))
	inRow := make(map[uint64]bool, len(row.ids))
	for i, id := range row.ids {
		docID := uint64(id)
		inRow[docID] = true
		list, waiting := pend.listOf(docID)
		if !waiting {
			list = row.edges[row.start[i]:row.start[i+1]]
		}
		ids, lists = append(ids, docID), append(lists, list)
	}
	for at, docID := range pend.order {
		if !inRow[docID] {
			ids, lists = append(ids, docID), append(lists, pend.listAt[at])
		}
	}
	block, err := growEdgesBlock(ids, lists)
	if err != nil {
		return err
	}
	if err := g.putRow(p, old, block); err != nil {
		return errors.Wrapf(err, "write the row of edges of posting %d", p)
	}
	g.stats.RowWrites.add(1, len(block))
	*why++
	// All the lists of the posting are at hand: its halo is written whole
	// again if too much has been added to it.
	if err := g.trimHalo(p, lists); err != nil {
		return err
	}
	return g.dropPending(p, true)
}
