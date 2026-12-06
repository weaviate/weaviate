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
	"slices"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
)

// The switch of an index in memory to rows (memedges-diag/design-switch.md,
// adopted by the pre-registration of bench-report.md, "El cambio de modo de
// RAM a filas"): what the growIndex does of it. The order, the locks and the
// final dump are Persistent.switchToRows (persistent_switch.go).
//
// An index in memory laid out by posting whose lists are all dumped has on
// disk what an index in rows next to its members reads: its rows of members,
// which it kept all along, a row of edges by posting in the format of the
// rows (growEdgesBlock, under diskKey(p, diskBlockEdges)), and a value of
// distances by member, in the format of the dump, which the rows read by the
// degree of the list (growDecodeDists). The switch opens what the rows have
// and memory does not (the bucket of what waits), and turns the index into
// one in rows: its meta, its store of edges, the journaled bucket of
// distances, and its lists in memory let go, which the collector frees.

// openPendingForRows opens the bucket of what waits of an index in rows,
// with the options of the other buckets of the index, for an index in memory
// about to switch: empty, since nothing of an index in memory waits for a
// row. A bucket of that name that holds something is not of this index, and
// is refused.
//
// A switch that stopped after it opened the bucket left it open, among those
// the index closes: a switch after it takes it as it is.
func (g *growIndex) openPendingForRows(ctx context.Context) (*lsmkv.Bucket, error) {
	name := g.bucketName(growBucketPending)
	if !slices.Contains(g.opened, name) {
		if err := g.openBucket(ctx, growBucketPending, g.makeOptions(lsmkv.StrategyReplace, g.commonOptions...)); err != nil {
			return nil, err
		}
	}
	bucket := g.lsm.Bucket(name)
	held := 0
	if err := growScan(bucket, func(_, _ []byte) error {
		held++
		return nil
	}); err != nil {
		return nil, errors.Wrap(err, "read the bucket of what waits")
	}
	if held > 0 {
		return nil, errors.Errorf("the bucket of what waits of an index in memory holds %d changes: it is not of this index",
			held)
	}
	return bucket, nil
}

// growRowsAfterSwitch is what an index in rows takes of how it was opened,
// which an index in memory has no use for (growOpen): whether what waits
// is kept in its bucket, and the budget of what waits in memory.
type growRowsAfterSwitch struct {
	pending       *lsmkv.Bucket
	pendingBudget int64
	budgetRows    int
}

// becomeRows turns an index in memory laid out by posting, with every list
// dumped and nothing dirty, into an index in rows next to its members, of
// version growFormatRowsDumped, and writes its meta: the meta on disk is the
// one of memory or the one of rows, whole. The caller holds the lock of the
// index for writing and is the only writer; nothing is read from the store.
// It tells whether the index kept a log of its lists, whose files are the
// caller's to remove once it has released the index (elogForget): the meta
// written here no longer names them. The time of its steps goes to stats.
func (g *growIndex) becomeRows(rows growRowsAfterSwitch, stats *growSwitchStats) (logged bool, err error) {
	m := g.mem
	switch {
	case m == nil || !m.byPosting || g.dumpDists == nil:
		return false, errors.New("the index is not in memory laid out by posting, with its lists dumped")
	case g.heal != nil:
		return false, errors.New("the index heals by blocks: its lists are not dumped")
	case m.dirtyN.Load() > 0 || len(m.gone) > 0 || m.freshN > 0 || !g.dumpWhole.Load():
		return false, errors.Errorf("the lists are not all dumped: %d postings dirty, %d doc ids gone, %d postings never "+
			"dumped", m.dirtyN.Load(), len(m.gone), m.freshN)
	}
	g.meta.Version, g.meta.MemEdges, g.meta.EdgesDumped = growFormatRowsDumped, false, false
	g.meta.Consolidate, g.meta.RowsWithMembers = DefaultConsolidate, true
	g.dists = g.bucketOf(growTargetDists, g.dumpDists)
	g.dumpDists = nil
	if rows.pending != nil {
		g.waiting = g.bucketOf(growTargetPending, rows.pending)
	}
	g.pending = make(map[uint32]*growPending)
	g.pendingBudget, g.budgetRows = rows.pendingBudget, rows.budgetRows
	g.edgeStore = growRows{g}
	// The log of the lists ends here: the rows hold them, and the meta says
	// so before its files go (grow_edgelog.go). Closing it hands nothing to
	// the disk: a log is never synced.
	logged = g.elog != nil
	clock := time.Now()
	_ = g.elogClose()
	stats.TurnClose = time.Since(clock)
	g.meta.EdgeLog = growEdgeLogMeta{}
	// The lists in memory, their scan codes, the members and their places:
	// nothing of the index points at them from here on.
	g.mem, g.memBase = nil, false
	clock = time.Now()
	err = g.sync()
	stats.TurnMeta = time.Since(clock)
	return logged, err
}

// heapReleased is the heap of what an index in memory keeps of its lists
// that a switch to rows lets go: the scan codes, the lists with their
// distances and degrees, the members and their places, as heap counts them.
func (m *memEdges) heapReleased() int64 {
	h := m.heap()
	return h.CodeBytes + h.ListBytes + h.MemberBytes + h.PlaceBytes
}
