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
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/entities/diskio"
)

// The log of the changes to the lists of an index in memory laid out by
// posting, with checkpoints (bench-report.md, "Propuesta: volcar sin
// reescribir postings enteros", option A; the user's order of 5 December).
//
// The lists of such an index are in memory alone. The dump of before
// (grow_dump.go) writes the rows of a posting whole, to the store, every time
// one of its lists changed: at 10M every round wrote nearly every posting
// again, 120 GB handed to the store in a load, and what came after the last
// dump of a posting was repaired with a search when a process died. An insert
// changes little: its own list, and one edge in the list of some six
// neighbors. This writes only that, once, in the order it happened, and from
// time to time the lists whole:
//
//   - the log, edges-<gen>.log: a frame a step of the journal, with the
//     changes of the step to the lists, in their order. The list of a vector
//     set whole (its arrival, its repair, a cleanup), one edge that enters a
//     list at its place while its last edge leaves (an inverse edge), or a
//     vector gone. The frame is appended to its file before the record of
//     the step is written to the journal, and the meta of the record says how
//     much of the file is the index (growEdgeLogMeta.Bytes): a process that
//     dies between the two leaves bytes no record tells of, which the next
//     frame is written over. So the lists and the rows of the members of a
//     step are in the index together, or neither is;
//   - the checkpoint, edges-<gen>.ckpt: the lists of every posting, a posting
//     at a time, with the index held for reading for each and let go between
//     two. It is written to a file of another name, synced, and given its
//     name; then the meta makes it the one of the index, in a step. A
//     checkpoint that did not end is a file nothing reads.
//
// A checkpoint starts a segment of the log, and every posting it writes
// carries how long the segment was when it was read (its LSN). An index that
// opens reads the last checkpoint that is whole and applies the log since it
// started, in order, leaving out of the first segment what a posting had
// already when it was written. A change of a list is told by the doc id of
// its vector, and a vector that changes posting keeps its list: where one
// moves while a checkpoint is written, into a posting that may be written
// already, its list is logged again whole. Nothing is repaired with a search;
// the repair of before stays for a vector the open finds with no list it can
// trust (growDumpLoad.repair), which a log read whole never leaves.
//
// The checkpoint is due when the log since the last one is as long as it:
// the index has grown by two thirds, so the checkpoints of an index that
// grows to n lists are some log(n) of them, about 2.5 times its last one in
// all. The log is written with the lock of the index held for writing, by
// whoever writes the step; the checkpoints, one at a time (ckptMu).
//
// The rows of the store hold nothing of the lists meanwhile: every posting
// is dirty for the dump of before, which only a switch to rows runs
// (persistent_switch.go), and which then writes them all.

const (
	// edgeCkptMagic and edgeCkptVersion head a checkpoint, and edgeCkptEnd is
	// the length its last frame says: the one that counts the others.
	edgeCkptMagic   = 0x54504b45
	edgeCkptVersion = 1
	edgeCkptEnd     = math.MaxUint32
	// edgeLogFloor is the least log a checkpoint is written for.
	edgeLogFloor = 1 << 20
	// edgeLogHold is how many postings a checkpoint encodes with the index
	// held once, unless the index was opened with another number.
	edgeLogHold = 64
	// edgeFrameLimit is the longest frame a log or a checkpoint is read with:
	// past it the length is not one this code wrote.
	edgeFrameLimit = 1 << 30
)

// The kinds of change the log tells, in the three high bits of the first byte
// of each: the list of a vector set whole, with its degree in the low bits;
// an edge that enters a list at the place in the low bits, the last edge of
// the list leaving; and a vector gone, its list with it.
const (
	edgeOpSet    = 1
	edgeOpInsert = 2
	edgeOpGone   = 3
)

func edgeLogName(gen int) string  { return fmt.Sprintf("edges-%d.log", gen) }
func edgeCkptName(gen int) string { return fmt.Sprintf("edges-%d.ckpt", gen) }

// growEdgeLogMeta is where the log of the lists of an index stands, in its
// meta.
type growEdgeLogMeta struct {
	// Checkpoint is the generation of the last checkpoint that is whole, 0
	// while the index has none, and CheckpointBytes its size.
	Checkpoint      int   `json:"checkpoint,omitempty"`
	CheckpointBytes int64 `json:"checkpointBytes,omitempty"`
	// Segment is the generation of the segment of the log the index appends
	// to, 0 for an index that keeps no log, and Bytes how much of it is the
	// index. It is the generation of the checkpoint, or the next one while
	// that checkpoint is being written.
	Segment int   `json:"segment,omitempty"`
	Bytes   int64 `json:"bytes,omitempty"`
	// Tail is the checksum of the last frame of those bytes: the next frame
	// is written from it, and a segment is the index's only if its last frame
	// has it (edgeFrameSum). It says nothing while the segment has no frame.
	Tail uint32 `json:"tail,omitempty"`
	// Sealed is how much of the segment of the generation of the checkpoint
	// is the index, while the one after it is being written, and SealedTail
	// the checksum of its last frame.
	Sealed     int64  `json:"sealed,omitempty"`
	SealedTail uint32 `json:"sealedTail,omitempty"`
}

// since is how long the log is since the last checkpoint started.
func (s *growEdgeLogMeta) since() int64 {
	if s.Segment > s.Checkpoint {
		return s.Sealed + s.Bytes
	}
	return s.Bytes
}

// growEdgeLogStats counts what an index wrote to the log of its lists and to
// its checkpoints since it opened.
type growEdgeLogStats struct {
	Frames  int64 `json:"frames"`
	Sets    int64 `json:"sets"`
	Inserts int64 `json:"inserts"`
	Gones   int64 `json:"gones"`
	Bytes   int64 `json:"bytes"`
	// Checkpoints is those that ended; their postings, their lists, their
	// bytes, what they took, and of it what they held the index.
	Checkpoints        int64         `json:"checkpoints"`
	CheckpointBlocks   int64         `json:"checkpointBlocks"`
	CheckpointLists    int64         `json:"checkpointLists"`
	CheckpointBytes    int64         `json:"checkpointBytes"`
	CheckpointTime     time.Duration `json:"checkpointTimeNs"`
	CheckpointLockTime time.Duration `json:"checkpointLockTimeNs"`
}

// edgeLogStepError is a step of the journal that failed while the log of the
// lists changed hands: what the index has in memory is no longer what is on
// disk, and whoever holds the index stops using it.
type edgeLogStepError struct{ err error }

func (e edgeLogStepError) Error() string { return e.err.Error() }
func (e edgeLogStepError) Unwrap() error { return e.err }

// edgeLog is the log of the lists of an index that keeps one. Everything of
// it changes with the lock of the index held for writing, but for the write
// of a frame of a step whose record is written after the index is let go
// (growIndex.deliver), which the writer makes with writeMu alone: file,
// spare and failed, which nobody reads next to it but the writer.
type edgeLog struct {
	g *growIndex
	// file is the segment the index appends to (growEdgeLogMeta.Segment).
	file *os.File
	// pending is the frame of the step that runs: room for its length and its
	// checksum, and the changes so far. Empty between two steps. spare is the
	// buffer of the last frame written, for the next step to log into.
	pending []byte
	spare   []byte
	// moving tells that a checkpoint is being written, or was and did not
	// end: the list of a vector that changes posting is logged again.
	moving bool
	// failed is the first write of the log that failed where nobody could be
	// told: the next step fails with it.
	failed error
	stats  growEdgeLogStats
	// crash, in the tests, is called at every point a process can die at.
	crash func(point string, n int)
}

func (l *edgeLog) died(point string, n int) {
	if l.crash != nil {
		l.crash(point, n)
	}
}

// open starts the frame of the step that runs, if it has none.
func (l *edgeLog) open() {
	if len(l.pending) == 0 {
		l.pending = append(l.pending, 0, 0, 0, 0, 0, 0, 0, 0)
	}
}

// set logs the list of a vector, whole.
func (l *edgeLog) set(docID uint32, edges []uint32, dists []float32) {
	l.open()
	l.pending = appendEdgeSet(l.pending, docID, edges, dists)
	l.stats.Sets++
}

// insert logs an edge that enters the list of a vector at a place, the last
// edge of the list leaving.
func (l *edgeLog) insert(docID uint32, at int, neighbor uint32, dist float32) {
	l.open()
	l.pending = appendEdgeInsert(l.pending, docID, at, neighbor, dist)
	l.stats.Inserts++
}

// gone logs a vector that left the index, its list with it.
func (l *edgeLog) gone(docID uint32) {
	l.open()
	l.pending = appendEdgeGone(l.pending, docID)
	l.stats.Gones++
}

// changed logs the list of a vector that goes from old to edges: nothing if
// it is the same, the one edge that entered if that is all that happened, the
// list whole otherwise. A vector with no edges that is given a list, even an
// empty one, is logged: it is how the log tells of a vector that arrived.
func (l *edgeLog) changed(docID uint32, old []uint32, oldDists []float32, edges []uint32, dists []float32) {
	switch at, change := edgeListChange(old, oldDists, edges, dists); change {
	case edgeChangeNone:
	case edgeChangeInsert:
		l.insert(docID, at, edges[at], dists[at])
	default:
		l.set(docID, edges, dists)
	}
}

// loose ends the changes that were logged with no step of the journal around
// them, as a step of their own: between two steps nothing waits, which is
// what a checkpoint that reads the index counts on.
func (l *edgeLog) loose() error {
	g := l.g
	switch {
	case l.failed != nil:
		return l.failed
	case len(l.pending) <= 8:
		return nil
	case g.journal == nil:
		return g.elogFlush()
	case g.journal.depth > 0:
		return nil
	}
	return g.step(func() error { return nil })
}

// looseQuiet is loose for whoever has no error to return: the next step fails
// with what it found.
func (l *edgeLog) looseQuiet() {
	if err := l.loose(); err != nil && l.failed == nil {
		l.failed = err
	}
}

const (
	edgeChangeSet = iota
	edgeChangeNone
	edgeChangeInsert
)

// edgeListChange tells how a list went from old to edges: not at all, by one
// edge that entered at a place while the last one left, or otherwise.
func edgeListChange(old []uint32, oldDists []float32, edges []uint32, dists []float32) (int, int) {
	n := len(old)
	if n == 0 || len(edges) != n {
		return 0, edgeChangeSet
	}
	same := func(i, j int) bool {
		return edges[i] == old[j] && math.Float32bits(dists[i]) == math.Float32bits(oldDists[j])
	}
	at := 0
	for at < n && same(at, at) {
		at++
	}
	if at == n {
		return 0, edgeChangeNone
	}
	for i := at + 1; i < n; i++ {
		if !same(i, i-1) {
			return 0, edgeChangeSet
		}
	}
	return at, edgeChangeInsert
}

func appendEdgeSet(buf []byte, docID uint32, edges []uint32, dists []float32) []byte {
	buf = append(buf, byte(edgeOpSet<<5|len(edges)))
	buf = binary.LittleEndian.AppendUint32(buf, docID)
	for _, e := range edges {
		buf = binary.LittleEndian.AppendUint32(buf, e)
	}
	for _, d := range dists {
		buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(d))
	}
	return buf
}

func appendEdgeInsert(buf []byte, docID uint32, at int, neighbor uint32, dist float32) []byte {
	buf = append(buf, byte(edgeOpInsert<<5|at))
	buf = binary.LittleEndian.AppendUint32(buf, docID)
	buf = binary.LittleEndian.AppendUint32(buf, neighbor)
	return binary.LittleEndian.AppendUint32(buf, math.Float32bits(dist))
}

func appendEdgeGone(buf []byte, docID uint32) []byte {
	buf = append(buf, byte(edgeOpGone<<5))
	return binary.LittleEndian.AppendUint32(buf, docID)
}

// decodeEdgeOps calls visit with every change of the payload of a frame, in
// order: its kind, its doc id, and for a list set its edges and distances,
// for an edge that entered its place, its endpoint and its distance. The
// slices are only valid during the call. It tells whether the payload was
// whole.
func decodeEdgeOps(payload []byte, visit func(kind int, docID uint32, at int, edges []uint32, dists []float32)) bool {
	var edges [memDegree]uint32
	var dists [memDegree]float32
	for len(payload) > 0 {
		if len(payload) < 5 {
			return false
		}
		kind, low := int(payload[0]>>5), int(payload[0]&31)
		docID := binary.LittleEndian.Uint32(payload[1:])
		payload = payload[5:]
		switch kind {
		case edgeOpSet:
			if low > memDegree || len(payload) < 8*low {
				return false
			}
			for i := range low {
				edges[i] = binary.LittleEndian.Uint32(payload[4*i:])
				dists[i] = math.Float32frombits(binary.LittleEndian.Uint32(payload[4*(low+i):]))
			}
			payload = payload[8*low:]
			visit(kind, docID, 0, edges[:low], dists[:low])
		case edgeOpInsert:
			if low >= memDegree || len(payload) < 8 {
				return false
			}
			edges[0] = binary.LittleEndian.Uint32(payload)
			dists[0] = math.Float32frombits(binary.LittleEndian.Uint32(payload[4:]))
			payload = payload[8:]
			visit(kind, docID, low, edges[:1], dists[:1])
		case edgeOpGone:
			visit(kind, docID, 0, nil, nil)
		default:
			return false
		}
	}
	return true
}

// edgeFrameSum is the checksum a frame of a segment is written with: that of
// its payload, started from the checksum of the frame before it (tail), or
// from the generation of the segment for its first frame. A frame is so the
// index's only where it was written and after what was written before it: one
// of a step that never happened, left where the frame of a later step was to
// go and did not reach the disk, is not taken for it, and neither is what
// follows it.
func edgeFrameSum(gen int, first bool, tail uint32, payload []byte) uint32 {
	if first {
		tail = uint32(gen)
	}
	return crc32.Update(tail, crc32.IEEETable, payload)
}

// elogFlush appends the changes of the step that ends to the log, as one
// frame, and counts them in the meta: before the record of the step, which
// carries that meta, is written. The caller holds the index for writing.
func (g *growIndex) elogFlush() error {
	var sealed growSealed
	if err := g.elogSeal(&sealed); err != nil {
		return err
	}
	return g.elogWrite(&sealed)
}

// elogSeal ends the frame of the changes of the step that ends and counts it
// in the meta, where the record of the step says how long the log is: the
// frame is handed to sealed, to be written at its place (elogWrite), nil for
// none. The caller holds the index for writing.
func (g *growIndex) elogSeal(sealed *growSealed) error {
	sealed.frame, sealed.frameAt = nil, 0
	l := g.elog
	if l == nil {
		return nil
	}
	if l.failed != nil {
		return l.failed
	}
	if len(l.pending) <= 8 {
		l.pending = l.pending[:0]
		return nil
	}
	payload := l.pending[8:]
	state := &g.meta.EdgeLog
	sum := edgeFrameSum(state.Segment, state.Bytes == 0, state.Tail, payload)
	binary.LittleEndian.PutUint32(l.pending, uint32(len(payload)))
	binary.LittleEndian.PutUint32(l.pending[4:], sum)
	sealed.frame, sealed.frameAt = l.pending, state.Bytes
	// The next step logs into the buffer of the frame before, which its
	// write gave back.
	l.pending, l.spare = l.spare[:0], nil
	state.Bytes += int64(len(sealed.frame))
	state.Tail = sum
	l.stats.Frames++
	l.stats.Bytes += int64(len(sealed.frame))
	return nil
}

// elogWrite writes the frame elogSeal ended, if there is one, at its place in
// the segment the index appends to. It runs before the record of its step is
// written, with the index held or let go: the caller is the writer, and the
// log does not change hands until it returns. A write that fails stops every
// step after it (edgeLog.failed).
func (g *growIndex) elogWrite(sealed *growSealed) error {
	if sealed.frame == nil {
		return nil
	}
	l := g.elog
	if _, err := l.file.WriteAt(sealed.frame, sealed.frameAt); err != nil {
		l.failed = errors.Wrap(err, "append to the log of the lists")
		return l.failed
	}
	l.spare, sealed.frame = sealed.frame[:0], nil
	l.died("after the log", 0)
	return nil
}

// elogStep runs what changes lists as a step of the journal where the index
// keeps their log, so that they are one frame of it, and as it is otherwise.
func (g *growIndex) elogStep(apply func() error) error {
	if g.elog != nil {
		return g.step(apply)
	}
	return apply()
}

// elogDiscard forgets the changes of a step that failed.
func (g *growIndex) elogDiscard() {
	if g.elog != nil {
		g.elog.pending = g.elog.pending[:0]
	}
}

// elogKept tells whether the index is one that keeps the log of its lists: in
// memory, laid out by posting, and asked to.
func (g *growIndex) elogKept() bool {
	return g.elogWanted && g.mem != nil && g.mem.byPosting && g.dumpDists != nil
}

// elogDue tells whether a checkpoint is due: the log since the last one is as
// long as it. The caller holds the index, for reading at least.
func (g *growIndex) elogDue() bool {
	if g.elog == nil {
		return false
	}
	floor := g.elogFloor
	if floor <= 0 {
		floor = edgeLogFloor
	}
	state := &g.meta.EdgeLog
	return state.since() >= max(state.CheckpointBytes, floor)
}

// elogOpen gives an index that opened from its checkpoint and its log
// (loadEdgeLog) the log to go on with, before anything changes a list. One
// with no checkpoint starts its log later, with its first one (elogStart).
func (g *growIndex) elogOpen() error {
	if !g.elogKept() || g.meta.EdgeLog.Checkpoint == 0 {
		return nil
	}
	return g.elogAttach()
}

// elogAttach opens the segment the meta says the index appends to, and has
// the lists log their changes from here on.
func (g *growIndex) elogAttach() error {
	state := &g.meta.EdgeLog
	file, err := os.OpenFile(filepath.Join(g.dir, edgeLogName(state.Segment)), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return errors.Wrap(err, "open the log of the lists")
	}
	l := &edgeLog{g: g, file: file, crash: g.elogCrash}
	g.elog, g.mem.log = l, l
	// Whether the store has dumped distances, of the index that dumped to its
	// rows before it kept this log: only then does a vector that leaves have
	// something there for a dump to take out (memEdges.noGone).
	cursor := g.dumpDists.Cursor()
	key, _ := cursor.First()
	cursor.Close()
	g.mem.noGone = key == nil
	if state.Checkpoint > 0 {
		g.elogRowsStale()
		g.elogSweepDurably()
	}
	return nil
}

// elogRowsStale notes that the rows of the store do not hold the lists: none
// is read again, and every posting waits for the dump of a switch to rows.
func (g *growIndex) elogRowsStale() {
	g.dumpWhole.Store(false)
	g.meta.EdgesDumped = false
	g.mem.freshen()
}

// elogStart starts the log of an index that keeps one and has none: one just
// built, one that dumped its lists to its rows, or one whose log could not be
// read and was repaired. Its lists are whole in memory, and nothing has
// changed them since: the log starts empty, and the first checkpoint is
// written before the index takes an insert. Nobody else has the index.
func (g *growIndex) elogStart(ctx context.Context) error {
	if !g.elogKept() || g.elog != nil {
		return nil
	}
	g.elogForget()
	g.meta.EdgeLog = growEdgeLogMeta{Segment: 1}
	path := filepath.Join(g.dir, edgeLogName(1))
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		return errors.Wrap(err, "start the log of the lists")
	}
	if err := g.elogAttach(); err != nil {
		return err
	}
	if err := g.step(func() error { return nil }); err != nil {
		return err
	}
	direct := func(fn func() error) error { return fn() }
	return g.checkpoint(ctx, g.elog, direct, direct, direct, 0)
}

// elogForget removes every file of the log and of its checkpoints.
func (g *growIndex) elogForget() {
	entries, err := os.ReadDir(g.dir)
	if err != nil {
		return
	}
	if g.elogCrash != nil {
		g.elogCrash("forget listed", len(entries))
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "edges-") {
			_ = os.Remove(filepath.Join(g.dir, entry.Name()))
		}
	}
}

// elogLeftover removes the files of a log of the lists that an index in rows
// finds when it opens: those of a switch to rows that was cut after its turn,
// with the meta of the index in rows written, and before it removed them
// (Persistent.SwitchToRows). The rows hold the lists, and nothing of those
// files is read.
func (g *growIndex) elogLeftover() {
	if g.mem != nil || g.meta.EdgeLog != (growEdgeLogMeta{}) {
		return
	}
	g.elogForget()
}

// elogStale lists the files of the log and of its checkpoints that the meta
// has no use for: the checkpoints of other generations than its own, the
// segments before it, and whatever a checkpoint that did not end left. No
// checkpoint is being written.
func (g *growIndex) elogStale() []string {
	state := g.meta.EdgeLog
	entries, err := os.ReadDir(g.dir)
	if err != nil {
		return nil
	}
	var stale []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "edges-") {
			continue
		}
		keep := false
		if gen, isLog := edgeFileGen(name, ".log"); isLog {
			keep = gen == state.Checkpoint || gen == state.Segment
		} else if gen, isCkpt := edgeFileGen(name, ".ckpt"); isCkpt {
			keep = gen == state.Checkpoint
		}
		if !keep {
			stale = append(stale, name)
		}
	}
	return stale
}

// elogSweep removes the files of the log and of its checkpoints that the meta
// has no use for (elogStale). A removal is not taken back: whoever calls has
// handed to the disk, first, what tells that the meta has no use for them
// (elogDurable).
func (g *growIndex) elogSweep() {
	for _, name := range g.elogStale() {
		_ = os.Remove(filepath.Join(g.dir, name))
	}
}

// elogDurable hands to the disk what names the checkpoint of the index and
// what the index is read with from it: the journal, whose records since it
// was last emptied tell that the checkpoint is the one of the index; the meta
// those records are applied to; the segment of the log the index appends to,
// of the given generation, which holds every change to the lists since the
// checkpoint started; and the directory, which gives the checkpoint, the
// segment and the meta their names. The checkpoint itself was synced before
// it had its name (checkpoint).
//
// Nothing of the index is synced with every write, and a machine that goes
// down keeps of it what the system had written by then; what it must never
// keep is a meta and a journal that tell of a checkpoint and a segment that
// were removed, which is what removing them before this would leave: an index
// that builds every list again when it opens. It protects the files of the
// log of the lists and nothing else: what the logs of the store had not
// written is lost as before.
//
// Nobody else writes to the index or empties its journal meanwhile, and the
// index is not held: the searches go on.
func (g *growIndex) elogDurable(segment int) error {
	sync := g.fsync
	if sync == nil {
		sync = diskio.Fsync
	}
	names := make([]string, 0, 3)
	if g.journal != nil {
		// The journal before the segment, as a record tells of bytes of the
		// segment that were written before it; with nobody else writing,
		// neither grows between the two.
		names = append(names, growJournalFile)
	}
	names = append(names, diskMetaFile, edgeLogName(segment))
	for _, name := range names {
		if err := sync(filepath.Join(g.dir, name)); err != nil {
			return errors.Wrapf(err, "sync %s", name)
		}
	}
	return errors.Wrap(sync(g.dir), "sync the directory of the index")
}

// elogSweepDurably is elogSweep for whoever has the index to itself, an open:
// if there is anything to remove, what tells so reaches the disk first, and
// if it cannot, nothing is removed.
func (g *growIndex) elogSweepDurably() {
	if len(g.elogStale()) == 0 {
		return
	}
	if err := g.elogDurable(g.meta.EdgeLog.Segment); err != nil {
		g.elogKeptStale(err)
		return
	}
	g.elogSweep()
}

// elogKeptStale says that the files of the log of the lists the index has no
// use for stay, because what tells so could not be handed to the disk. The
// next checkpoint, or the next open, removes them.
func (g *growIndex) elogKeptStale(err error) {
	g.logger.WithField("action", "postingedge_edge_log").Warnf("the files of the log of the lists of the "+
		"posting-edge index that it has no use for are not removed: what names its last checkpoint could not be "+
		"synced, and a machine that went down would be left with a meta that tells of files that are gone: %v", err)
}

// edgeFileGen reads the generation of a file of the log or of a checkpoint
// from its name, and tells whether the name is one with that ending.
func edgeFileGen(name, ending string) (int, bool) {
	number, found := strings.CutSuffix(strings.TrimPrefix(name, "edges-"), ending)
	if !found {
		return 0, false
	}
	gen, err := strconv.Atoi(number)
	return gen, err == nil
}

// elogClose lets go of the file of the log.
func (g *growIndex) elogClose() error {
	l := g.elog
	if l == nil {
		return nil
	}
	g.elog = nil
	if g.mem != nil {
		g.mem.log = nil
	}
	return l.file.Close()
}

// elogBegin starts a checkpoint: the segment of the log the index appends to
// is sealed and the next one started, unless a checkpoint that did not end
// started it already. From here on the list of a vector that changes posting
// is logged again. It returns the generation of the checkpoint to write. The
// caller holds the index for writing, with no step running.
func (g *growIndex) elogBegin() (int, error) {
	l := g.elog
	state := &g.meta.EdgeLog
	if state.Segment == state.Checkpoint {
		next := state.Segment + 1
		file, err := os.OpenFile(filepath.Join(g.dir, edgeLogName(next)), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return 0, errors.Wrap(err, "start the next segment of the log of the lists")
		}
		sealed := l.file
		err = g.step(func() error {
			state.Sealed, state.SealedTail = state.Bytes, state.Tail
			state.Segment, state.Bytes, state.Tail = next, 0, 0
			l.file = file
			return nil
		})
		if err != nil {
			// The index stops here; the segment it does not append to is let
			// go of all the same.
			if l.file == file {
				_ = sealed.Close()
			} else {
				_ = file.Close()
			}
			return 0, edgeLogStepError{errors.Wrap(err, "start the next segment of the log of the lists")}
		}
		_ = sealed.Close()
	}
	l.moving = true
	return state.Segment, nil
}

// elogPublish makes the checkpoint of a generation, written whole and named,
// the one of the index: the meta says so in a step, and the segment before
// its own is needed no more. The caller holds the index for writing, with no
// step running.
func (g *growIndex) elogPublish(gen int, size, blocks, lists int64, took, held time.Duration) error {
	l := g.elog
	state := &g.meta.EdgeLog
	if state.Segment != gen || state.Checkpoint != gen-1 {
		return errors.Errorf("the checkpoint %d of the lists is not the next of an index at checkpoint %d and segment %d",
			gen, state.Checkpoint, state.Segment)
	}
	first := state.Checkpoint == 0
	err := g.step(func() error {
		state.Checkpoint, state.CheckpointBytes, state.Sealed, state.SealedTail = gen, size, 0, 0
		if first {
			// The rows of the store, if the index dumped to them before, are
			// not its lists from here on.
			g.dumpWhole.Store(false)
			g.meta.EdgesDumped = false
		}
		return nil
	})
	if err != nil {
		return edgeLogStepError{errors.Wrap(err, "make the checkpoint of the lists the one of the index")}
	}
	if first {
		g.mem.freshen()
	}
	l.moving = false
	l.stats.Checkpoints++
	l.stats.CheckpointBlocks += blocks
	l.stats.CheckpointLists += lists
	l.stats.CheckpointBytes += size
	l.stats.CheckpointTime += took
	l.stats.CheckpointLockTime += held
	return nil
}

// checkpoint appends the block to buf as a checkpoint holds it, a frame: its
// length, its checksum, and the LSN it was read at, its posting, and the doc
// id, the degree, the edges and the distances of every member.
func (b *memBlock) checkpoint(buf []byte, p uint32, lsn int64) []byte {
	start := len(buf)
	buf = append(buf, 0, 0, 0, 0, 0, 0, 0, 0)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(lsn))
	buf = binary.LittleEndian.AppendUint32(buf, p)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(b.len()))
	for i := range b.len() {
		edges, dists := b.list(i)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(b.docIDs[i]))
		buf = append(buf, byte(len(edges)))
		for _, e := range edges {
			buf = binary.LittleEndian.AppendUint32(buf, e)
		}
		for _, d := range dists {
			buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(d))
		}
	}
	payload := buf[start+8:]
	binary.LittleEndian.PutUint32(buf[start:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[start+4:], crc32.ChecksumIEEE(payload))
	return buf
}

// checkpoint writes a checkpoint of the lists and makes it the one of the
// index. shared runs what reads the index with it held for reading, and
// exclusive what starts and ends the checkpoint with it held for writing and
// nobody else writing; both fail if the index is no longer this one, or
// keeps no log. l is the log of the index, which the caller read with the
// index held, and hold how many postings are read with the index held once,
// edgeLogHold if 0. quiet runs what hands the index to the disk with nobody
// else writing to it and the index not held. The caller holds ckptMu: a
// checkpoint at a time.
//
// The postings are read in the order of their ids, as many as there are when
// each is reached: one made by a split while the checkpoint runs is after
// every one there was. A checkpoint that fails leaves its segment started and
// the file it was writing removed; the next one writes it again from the
// start.
func (g *growIndex) checkpoint(ctx context.Context, l *edgeLog, shared, exclusive, quiet func(func() error) error,
	hold int,
) (err error) {
	if l == nil {
		return errors.New("the index keeps no log of its lists")
	}
	if hold <= 0 {
		hold = edgeLogHold
	}
	clock := time.Now()
	var lockTime time.Duration
	locked := func(run func(func() error) error, fn func() error) error {
		held := time.Now()
		defer func() { lockTime += time.Since(held) }()
		return run(fn)
	}
	gen := 0
	if err := locked(exclusive, func() (err error) {
		gen, err = g.elogBegin()
		return err
	}); err != nil {
		return err
	}
	l.died("checkpoint begun", 0)

	path := filepath.Join(g.dir, edgeCkptName(gen))
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return errors.Wrap(err, "create the checkpoint of the lists")
	}
	named := false
	defer func() {
		if !named {
			_ = file.Close()
			_ = os.Remove(tmp)
		}
	}()
	out := bufio.NewWriterSize(file, 1<<20)
	head := make([]byte, 0, 16)
	head = binary.LittleEndian.AppendUint32(head, edgeCkptMagic)
	head = binary.LittleEndian.AppendUint32(head, edgeCkptVersion)
	head = binary.LittleEndian.AppendUint64(head, uint64(gen))
	if _, err := out.Write(head); err != nil {
		return errors.Wrap(err, "write the checkpoint of the lists")
	}
	size := int64(len(head))
	var blocks, lists int64
	var buf []byte
	// ends has where the frame of every posting read in a hold ends in buf.
	var ends []int
	for p, end := uint32(0), false; !end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf, ends = buf[:0], ends[:0]
		members := int64(0)
		if err := locked(shared, func() error {
			m := g.mem
			lsn := g.meta.EdgeLog.Bytes
			for read := 0; read < hold; p++ {
				if int(p) >= len(m.blocks) {
					end = true
					return nil
				}
				b := m.blocks[p]
				if b == nil || b.len() == 0 {
					continue
				}
				buf = b.checkpoint(buf, p, lsn)
				ends = append(ends, len(buf))
				members += int64(b.len())
				read++
			}
			return nil
		}); err != nil {
			return err
		}
		from := 0
		for _, to := range ends {
			if _, err := out.Write(buf[from:to]); err != nil {
				return errors.Wrap(err, "write the checkpoint of the lists")
			}
			from = to
			blocks++
			if l.crash != nil {
				// What a process that dies here leaves is what reached the
				// file.
				if err := out.Flush(); err != nil {
					return errors.Wrap(err, "write the checkpoint of the lists")
				}
				l.crash("checkpoint block", int(blocks))
			}
		}
		size += int64(len(buf))
		lists += members
	}
	foot := make([]byte, 8, 24)
	foot = binary.LittleEndian.AppendUint64(foot, uint64(blocks))
	foot = binary.LittleEndian.AppendUint64(foot, uint64(lists))
	binary.LittleEndian.PutUint32(foot, edgeCkptEnd)
	binary.LittleEndian.PutUint32(foot[4:], crc32.ChecksumIEEE(foot[8:]))
	if _, err := out.Write(foot); err != nil {
		return errors.Wrap(err, "write the checkpoint of the lists")
	}
	size += int64(len(foot))
	if err := out.Flush(); err != nil {
		return errors.Wrap(err, "write the checkpoint of the lists")
	}
	// The segment before this checkpoint goes once it is the one of the
	// index: it reaches the disk first.
	if err := file.Sync(); err != nil {
		return errors.Wrap(err, "sync the checkpoint of the lists")
	}
	if err := file.Close(); err != nil {
		return errors.Wrap(err, "close the checkpoint of the lists")
	}
	l.died("checkpoint written", int(blocks))
	if err := os.Rename(tmp, path); err != nil {
		return errors.Wrap(err, "name the checkpoint of the lists")
	}
	named = true
	l.died("checkpoint renamed", int(blocks))
	if err := locked(exclusive, func() error {
		return g.elogPublish(gen, size, blocks, lists, time.Since(clock), lockTime)
	}); err != nil {
		var step edgeLogStepError
		if !errors.As(err, &step) {
			// No meta has it and none will: the index is no longer this one,
			// or keeps no log. Whoever took the files of the log away may
			// have listed them before this one had its name.
			_ = os.Remove(path)
		}
		return err
	}
	l.died("checkpoint published", int(blocks))
	// The checkpoint and the segment before these go, if the index is still
	// this one: nothing writes a checkpoint next to this. What names the new
	// ones reaches the disk first, with the index not held (elogDurable); if
	// it cannot, the old ones stay for the next checkpoint to remove.
	stale := 0
	_ = shared(func() error {
		stale = len(g.elogStale())
		return nil
	})
	if stale == 0 {
		l.died("checkpoint swept", int(blocks))
		return nil
	}
	if err := quiet(func() error { return g.elogDurable(gen) }); err != nil {
		if !errors.Is(err, errDumpStopped) {
			g.elogKeptStale(err)
		}
		return nil
	}
	_ = shared(func() error {
		g.elogSweep()
		return nil
	})
	l.died("checkpoint swept", int(blocks))
	return nil
}

// readEdgeCheckpoint reads the checkpoint of a generation and calls visit
// with every list it holds: the place of its posting among those of the
// checkpoint, the LSN the posting was read at, the doc id of its vector, its
// edges and their distances, which are only valid during the call. It tells
// whether the checkpoint was whole: one that is not there, that is of another
// generation, that ends before its last frame or whose frames do not add up
// was not, whatever was visited before that was found.
func readEdgeCheckpoint(path string, gen int, visit func(block int, lsn int64, docID uint32, edges []uint32, dists []float32),
) (whole bool, blocks, bytes int64, err error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return false, 0, 0, nil
	}
	if err != nil {
		return false, 0, 0, errors.Wrap(err, "open the checkpoint of the lists")
	}
	defer file.Close()
	in := bufio.NewReaderSize(file, 1<<20)
	var head [16]byte
	if _, err := io.ReadFull(in, head[:]); err != nil {
		return false, 0, 0, nil
	}
	if binary.LittleEndian.Uint32(head[:]) != edgeCkptMagic || binary.LittleEndian.Uint32(head[4:]) != edgeCkptVersion ||
		binary.LittleEndian.Uint64(head[8:]) != uint64(gen) {
		return false, 0, 0, nil
	}
	bytes = int64(len(head))
	var edges [memDegree]uint32
	var dists [memDegree]float32
	var payload []byte
	var lists int64
	for {
		if _, err := io.ReadFull(in, head[:8]); err != nil {
			return false, blocks, bytes, nil
		}
		length, sum := binary.LittleEndian.Uint32(head[:]), binary.LittleEndian.Uint32(head[4:])
		if length == edgeCkptEnd {
			if _, err := io.ReadFull(in, head[:]); err != nil {
				return false, blocks, bytes, nil
			}
			bytes += 24
			whole = crc32.ChecksumIEEE(head[:]) == sum && binary.LittleEndian.Uint64(head[:]) == uint64(blocks) &&
				binary.LittleEndian.Uint64(head[8:]) == uint64(lists)
			return whole, blocks, bytes, nil
		}
		if length < 16 || length > edgeFrameLimit {
			return false, blocks, bytes, nil
		}
		payload = resized(payload, int(length))
		if _, err := io.ReadFull(in, payload); err != nil {
			return false, blocks, bytes, nil
		}
		if crc32.ChecksumIEEE(payload) != sum {
			return false, blocks, bytes, nil
		}
		bytes += 8 + int64(length)
		lsn := int64(binary.LittleEndian.Uint64(payload))
		members := int(binary.LittleEndian.Uint32(payload[12:]))
		rest := payload[16:]
		for range members {
			if len(rest) < 5 {
				return false, blocks, bytes, nil
			}
			docID, deg := binary.LittleEndian.Uint32(rest), int(rest[4])
			rest = rest[5:]
			if deg > memDegree || len(rest) < 8*deg {
				return false, blocks, bytes, nil
			}
			for i := range deg {
				edges[i] = binary.LittleEndian.Uint32(rest[4*i:])
				dists[i] = math.Float32frombits(binary.LittleEndian.Uint32(rest[4*(deg+i):]))
			}
			rest = rest[8*deg:]
			visit(int(blocks), lsn, docID, edges[:deg], dists[:deg])
			lists++
		}
		if len(rest) != 0 {
			return false, blocks, bytes, nil
		}
		blocks++
	}
}

// readEdgeLog reads the first bytes of the segment of a generation of the
// log, which its meta says are the index, and calls visit with the payload of
// every frame and where the frame starts, in order. The payload is only valid
// during the call. It tells whether those bytes were whole frames, every one
// with the checksum it was written with after the one before it, the last
// with the checksum tail, which the meta has. A frame with no changes is none
// the index wrote: bytes the system never wrote read so. A segment with no
// bytes of the index need not be there.
func readEdgeLog(path string, gen int, bytes int64, tail uint32, visit func(offset int64, payload []byte) bool,
) (whole bool, err error) {
	if bytes == 0 {
		return true, nil
	}
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.Wrap(err, "open the log of the lists")
	}
	defer file.Close()
	in := bufio.NewReaderSize(io.LimitReader(file, bytes), 1<<20)
	var head [8]byte
	var payload []byte
	var sum uint32
	for offset := int64(0); offset < bytes; {
		if _, err := io.ReadFull(in, head[:]); err != nil {
			return false, nil
		}
		length := int64(binary.LittleEndian.Uint32(head[:]))
		if length == 0 || length > edgeFrameLimit || offset+8+length > bytes {
			return false, nil
		}
		payload = resized(payload, int(length))
		if _, err := io.ReadFull(in, payload); err != nil {
			return false, nil
		}
		sum = edgeFrameSum(gen, offset == 0, sum, payload)
		if sum != binary.LittleEndian.Uint32(head[4:]) {
			return false, nil
		}
		if !visit(offset, payload) {
			return false, nil
		}
		offset += 8 + length
	}
	return sum == tail, nil
}

// loadEdgeLog fills the blocks of an index in memory laid out by posting, as
// openMem made them from the rows of members, with the lists of its last
// checkpoint and the changes the log tells since that checkpoint started, in
// their order. side is the sidecar the index opens with.
//
// A list is of the doc id of its vector, wherever the vector is now: of the
// posting it was written with in the checkpoint, the last of them if it
// moved while the checkpoint was written, and of every change of the log
// that is not older than that posting was when it was read (its LSN, in the
// first segment). A change to a vector that is not in the index now is of
// one that left since. A vector gone and its doc id given again is told in
// that order, and the list of the first never becomes that of the second.
//
// What cannot be read whole is not trusted at all: a checkpoint or a log
// that is not what the meta says leaves every vector to be repaired with the
// search of the insert, as an index with no dump did (repairLists), and the
// log to be started again (elogStart). So does any vector the log leaves
// with no list, which a log that is whole never does.
func (g *growIndex) loadEdgeLog(side *sidecar) error {
	m := g.mem
	clock := time.Now()
	load := &g.dumpLoad
	state := g.meta.EdgeLog
	keys := len(side.postingOf)
	member := func(docID uint32) (*memBlock, int) {
		if int(docID) >= keys || side.postingOf[docID] == unplaced {
			return nil, 0
		}
		return m.at(side.postingOf[docID], docID)
	}
	// known has, by doc id, whether the vector has its list; blockOf the
	// posting of the checkpoint its list came from, one past its place among
	// them, and lsns the LSN of each. Dense, for the open only.
	known := make([]bool, keys)
	blockOf := make([]uint32, keys)
	var lsns []int64
	whole, blocks, bytes, err := readEdgeCheckpoint(filepath.Join(g.dir, edgeCkptName(state.Checkpoint)), state.Checkpoint,
		func(block int, lsn int64, docID uint32, edges []uint32, dists []float32) {
			for len(lsns) <= block {
				lsns = append(lsns, lsn)
			}
			b, at := member(docID)
			if b == nil {
				return
			}
			b.setList(at, edges, dists)
			known[docID], blockOf[docID] = true, uint32(block+1)
		})
	if err != nil {
		return err
	}
	if !whole {
		load.Why = fmt.Sprintf("the checkpoint of its lists, %s, is not there or is not whole", edgeCkptName(state.Checkpoint))
	}
	load.Rows, load.ReadBytes = blocks, bytes

	type segment struct {
		gen   int
		bytes int64
		tail  uint32
	}
	segments := []segment{{state.Checkpoint, state.Bytes, state.Tail}}
	if state.Segment > state.Checkpoint {
		segments = []segment{{state.Checkpoint, state.Sealed, state.SealedTail}, {state.Segment, state.Bytes, state.Tail}}
	}
	for _, s := range segments {
		if !whole {
			break
		}
		first := s.gen == state.Checkpoint
		ok, err := readEdgeLog(filepath.Join(g.dir, edgeLogName(s.gen)), s.gen, s.bytes, s.tail, func(offset int64, payload []byte) bool {
			return decodeEdgeOps(payload, func(kind int, docID uint32, at int, edges []uint32, dists []float32) {
				b, place := member(docID)
				if b == nil {
					// Of a vector that left since.
					return
				}
				if first && blockOf[docID] != 0 && offset < lsns[blockOf[docID]-1] {
					// Its posting was read with this change in it.
					return
				}
				switch kind {
				case edgeOpSet:
					b.setList(place, edges, dists)
					known[docID] = true
				case edgeOpInsert:
					list, listDists := b.list(place)
					n := len(list)
					if !known[docID] || at >= n {
						// A change to a list the index does not have: of a
						// vector that left before its posting was read, or of
						// a log that is not this index's.
						known[docID] = false
						return
					}
					copy(list[at+1:], list[at:n-1])
					copy(listDists[at+1:], listDists[at:n-1])
					list[at], listDists[at] = edges[0], dists[0]
				case edgeOpGone:
					b.setList(place, nil, nil)
					known[docID] = false
				}
			})
		})
		if err != nil {
			return err
		}
		whole = ok
		if !ok {
			load.Why = fmt.Sprintf("the log of its lists, %s, is not there or is not the %d bytes its meta says", edgeLogName(s.gen),
				s.bytes)
		}
		load.ReadBytes += s.bytes
	}

	load.Valid = whole
	for _, b := range m.blocks {
		if b == nil {
			continue
		}
		for i, docID := range b.docIDs {
			switch {
			case whole && known[docID]:
				load.ListsLoaded++
			default:
				// Whatever it was given is not its list.
				b.setList(i, nil, nil)
				load.repair = append(load.repair, uint32(docID))
			}
		}
	}
	if !whole {
		// Nothing of the log is the index: it starts again once the lists are
		// repaired.
		g.meta.EdgeLog = growEdgeLogMeta{}
	}
	load.LoadTime = time.Since(clock)
	return nil
}
