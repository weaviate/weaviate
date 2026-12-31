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

package lsmkv

import (
	"context"
	stderrors "errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringsetrange"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// findCompactionCandidates looks for pair of segments eligible for compaction
// into single segment.
// Segments use level property to mark how many times they were compacted.
//
// By default pair of segments with lowest matching levels is searched. If there are more
// than 2 segments of the same level, the oldest ones are picked.
// Behaviour of the method can be changed with 2 segment group settings:
// - maxSegmentSize (prevents segments being compacted into single segment of too large size)
// - compactLeftOverSegments (allows picking for compaction segments of not equal levels)
// Regardless of compaction settings, following constraints have to be met:
// - only consecutive segments can be merged to keep order of creations/updates/deletions of data stored
// - newer segments have levels lower or equal than levels of older segments (descendent order is kept)
//
// E.g. out of segments: s1(4), s2(3), s3(3), s4(2), s5(2), s6(2), s7(1), s8(0), s4+s5 will be
// selected for compaction first producing single segment s4s5(3), then s2+s3 producing s2s3(4),
// then s1+s2s3 producing s1s2s3(5). Until new segment s9(0) will be added to segment group,
// no next pair will be returned, as all segments will have different levels.
//
// If maxSegmentSize is set, estimated total size of compacted segment must not exceed given limit.
// Only pair of segments having sum of sizes <= maxSegmentSize can be returned by the method. If there
// exist older segments with same lavel as level of selected pair, level of compacted segment will
// not be changed to ensure no new segment have higher level than older ones. If there is no segment
// having same level as selected pair, new segment's level will be incremented.
// E.g. out of segments: s1(4), s2(3), s3(3), s4(2), s5(2), s6(2), s7(1), s8(0),
// when s4.size+s5.size > maxSegmentSize, but s5.size+s6.size <= maxSegmentSize, s5+s6 will be selected
// first for compaction producing segment s5s6(2) (note same level, due to older s2(2)).
// If s2.size+s3.size <= maxSegmentSize, then s2+s3 producing s2s3(4) (note incremented level,
// due to no older segment of level 3). If s1.size+s2s3.size <= maxSegmentSize s1s2s3(5) will be produced,
// if not, no other pair will be returned until new segments will be added to segment group.
//
// If compactLeftOverSegments is set, pair of segments of lowest levels, though similar in sizes
// can be returned if no pair of matching levels will be found. Segment sizes need to be close to each
// other to prevent merging large segments (GiB) with tiny one (KiB). Level of newly produced segment
// will be the same as level of larger(left) segment.
// maxSegmentSize ise respected for pair of leftover segments.
func (sg *SegmentGroup) findCompactionCandidates() (pair []int, level uint16) {
	// if true, the parent shard has indicated that it has
	// entered an immutable state. During this time, the
	// SegmentGroup should refrain from flushing until its
	// shard indicates otherwise
	if sg.isReadyOnly() {
		sg.logger.WithField("action", "lsm_compaction").
			WithField("path", sg.dir).
			Debug("compaction halted due to shard READONLY status")
		return nil, 0
	}

	sg.maintenanceLock.RLock()
	defer sg.maintenanceLock.RUnlock()
	// a merge of a segment whose count is unknown would have no count to save
	skips := func(pos int) bool { return sg.calcCountNetAdditions && !countKnown(sg.segments[pos]) }
	// also for a pair the unordered levels below pick, which ignore fit
	defer func() {
		if pair != nil && (skips(pair[0]) || skips(pair[1])) {
			pair, level = nil, 0
		}
	}()

	// Nothing to compact
	if len(sg.segments) < 2 {
		return nil, 0
	}

	// Due to sg.segments array being sometimes build in the incorrect order (not by ascending
	// timestamps), segments' levels due to ongoing compactions might have gotten mixed up resulting
	// in some segments never being picked up for further compactions.
	// Introduced change fixes segment's levels by selecting pairs with unordered levels and computing
	// new level for compacted segment to restore descending order of segments' levels eventually.
	// Unordered segments are compacted only when ordered pair was not found (fixed in lazy manner).
	// Segment's size limit is IGNORED when unordered segments are merged.
	//
	// For given segments and their levels
	// 		s20 s19 s18 s17 s16 s15 s14 s13 s12 s11 s10 s09 s08 s07 s06 s05 s04 s03 s02 s01
	//		 06  07  09  08  07  06  05  04  03  05  04  03  02  07  06  12  11  10  09  08
	// ordered segments are s05-s01, unordered are s20-s06.
	// lastOrderedPos=15 (s05), lastOrderedLvl=12 (s05)
	//
	// More examples of candidates selection for further compactions can be found in
	// TestSegmentGroup_CompactionPairToFixLevelsOrder
	isUnordered := false
	var lPos, lastOrderedPos int
	var lLvl, rLvl, lastOrderedLvl uint16
	var lSeg, rSeg Segment
	maxSize := int64(sg.maxSegmentSize.Get())

	matchingPairFound := false
	leftoverPairFound := false
	var matchingPos, leftoverPos int
	var matchingLvl, leftoverLvl uint16

	// as newest segments are prioritized, loop in reverse order
	for i := len(sg.segments) - 2; i >= 0; i-- {
		lPos = i
		lSeg, rSeg = sg.segments[lPos], sg.segments[lPos+1]
		lLvl, rLvl = lSeg.getLevel(), rSeg.getLevel()

		// nothing merges across a segment that cannot be counted, so the pairs
		// above it keep rising in level
		if skips(lPos) || skips(lPos+1) {
			break
		}

		// unordered levels discovered, stop further search and move on
		// to fixing segment levels if no matching/leftover pair was found so far
		if lLvl < rLvl {
			isUnordered = true
			lastOrderedLvl = rLvl
			lastOrderedPos = lPos + 1
			break
		}

		if lLvl == rLvl {
			if compactionFitsSizeLimit(lSeg, rSeg, maxSize) {
				// max size not exceeded
				matchingPairFound = true
				matchingPos = lPos
				matchingLvl = lLvl + 1
				// this is for bucket migrations with re-ingestion, specifically
				// for the new incoming data (ingest) bucket.
				// we don't want to change the level of the segments on ingest data,
				// so that, when we copy the segments to the bucket with the reingested
				// data, the levels are all still at zero, and they can be compacted
				// with the existing re-ingested segments.
				if sg.keepLevelCompaction {
					matchingLvl = lLvl
				}
			} else if matchingPairFound {
				// older segment of same level as pair's level exist.
				// keep unchanged level
				matchingLvl = lLvl
			}
		} else {
			if matchingPairFound {
				// moving to segments of higher level, but matching pair is already found.
				// stop further search
				break
			}
			if sg.compactLeftOverSegments && !leftoverPairFound {
				// leftover segments enabled, none leftover pair found yet
				if compactionFitsSizeLimit(lSeg, rSeg, maxSize) && isSimilarSegmentSizes(lSeg.Size(), rSeg.Size()) {
					// max size not exceeded, segment sizes similar despite different levels
					leftoverPairFound = true
					leftoverPos = lPos
					leftoverLvl = lLvl
				}
			}
		}
	}

	if matchingPairFound {
		return []int{matchingPos, matchingPos + 1}, matchingLvl
	}
	if leftoverPairFound {
		return []int{leftoverPos, leftoverPos + 1}, leftoverLvl
	}

	// no pair found, but unordered levels discovered
	if isUnordered {
		// just one unordered segment (left). merge with right one, keep right one's level
		if lastOrderedPos == 1 {
			return []int{0, 1}, lastOrderedLvl
		}

		var candidatePos int
		var candidateLvl uint16
		candidatePairFound := false
		for i := lastOrderedPos - 2; i >= 0; i-- {
			lPos = i
			lLvl, rLvl = sg.segments[lPos].getLevel(), sg.segments[lPos+1].getLevel()

			if lLvl > rLvl {
				if !candidatePairFound {
					// if left segment is the 1st one (right being 2nd), take max ordered level new compacted one
					// to match ordered segments, otherwise keep left+right ones' level
					if lPos == 0 && lastOrderedLvl > lLvl {
						return []int{0, 1}, lastOrderedLvl
					}
					return []int{lPos, lPos + 1}, lLvl
				}
				break
			}
			if lLvl == rLvl {
				candidatePos = lPos
				candidateLvl = lLvl + 1
				candidatePairFound = true
			}
		}
		if candidatePairFound {
			return []int{candidatePos, candidatePos + 1}, candidateLvl
		}
		// no pair was found, meaning left level < right level
		// if only 2 segments are unordered, new level should match last one ordered
		if lastOrderedPos == 2 {
			return []int{0, 1}, lastOrderedLvl
		}
		// if more segments are unordered, get right level as new one
		return []int{0, 1}, rLvl
	}

	return nil, 0
}

func isSimilarSegmentSizes(leftSize, rightSize int64) bool {
	MiB := int64(1024 * 1024)
	GiB := 1024 * MiB

	threshold1 := 10 * MiB
	threshold2 := 100 * MiB
	threshold3 := GiB
	threshold4 := 10 * GiB

	factor2 := int64(10)
	factor3 := int64(5)
	factor4 := int64(3)
	factorDef := int64(2)

	// if both sizes less then 10 MiB
	if leftSize <= threshold1 && rightSize <= threshold1 {
		return true
	}

	lowerSize, higherSize := leftSize, rightSize
	if leftSize > rightSize {
		lowerSize, higherSize = rightSize, leftSize
	}

	// if higher size less than 100 MiB and not 10x bigger than lower
	if higherSize <= threshold2 && lowerSize*factor2 >= higherSize {
		return true
	}
	// if higher size less than 1 GiB and not 5x bigger than lower
	if higherSize <= threshold3 && lowerSize*factor3 >= higherSize {
		return true
	}
	// if higher size less than 10 GiB and not 3x bigger than lower
	if higherSize <= threshold4 && lowerSize*factor4 >= higherSize {
		return true
	}
	// if higher size not 2x bigger than lower
	return lowerSize*factorDef >= higherSize
}

func segmentPathForID(dir string, id int64) string {
	return filepath.Join(dir, fmt.Sprintf("segment-%d", id))
}

// segmentFilePrefix is what every file belonging to one segment id begins with.
// segmentExistsWithID selects a segment by this prefix, so removeSegmentDerivedFiles
// is correct only while it deletes by the same one.
func segmentFilePrefix(id string) string {
	return fmt.Sprintf("segment-%s.", id)
}

// isSegmentWALName reports whether a file is spelled the way a commit logger
// writes a segment's write-ahead-log. A name that merely ends in .wal is
// something else: segmentID cuts it at the first dot, naming a segment it does
// not own.
func isSegmentWALName(name string) bool {
	// the comparison below formats a string and cuts the name apart, and
	// removeSegmentsOfSurvivingWALs asks this of every file in the directory
	if !strings.HasSuffix(name, ".wal") {
		return false
	}

	return name == segmentFilePrefix(segmentID(name))+"wal"
}

func segmentID(path string) string {
	filename := filepath.Base(path)
	filename, _, _ = strings.Cut(filename, ".")
	return strings.TrimPrefix(filename, "segment-")
}

func segmentExtraInfo(level uint16, strategy segmentindex.Strategy) string {
	return fmt.Sprintf(".l%d.s%d", level, strategy)
}

// discardSegmentFile closes f and removes path, for a new segment file that is
// not going to be switched in. Failures are joined into err: a leftover .tmp
// would be renamed onto a live segment name by a later init.
func discardSegmentFile(f *os.File, path string, err error) error {
	// f is already closed if the failure came after the write finished
	if closeErr := f.Close(); closeErr != nil && !stderrors.Is(closeErr, os.ErrClosed) {
		err = stderrors.Join(err, fmt.Errorf("close new segment file %q: %w", path, closeErr))
	}
	if removeErr := os.Remove(path); removeErr != nil && !stderrors.Is(removeErr, os.ErrNotExist) {
		err = stderrors.Join(err, fmt.Errorf("remove new segment file %q: %w", path, removeErr))
	}
	return err
}

// abortPollInterval bounds how often the poller reads shouldAbort.
const abortPollInterval = 50 * time.Millisecond

// compactOnce performs one compaction iteration.
func (sg *SegmentGroup) compactOnce(ctx context.Context) (bool, error) {
	return sg.compactOnceAbortable(ctx, nil)
}

// watchAbort returns a context cancelled once shouldAbort turns true. The poller
// lives until the returned cancel runs, so callers must always call it.
func (sg *SegmentGroup) watchAbort(ctx context.Context,
	shouldAbort cyclemanager.ShouldAbortCallback,
) (context.Context, context.CancelFunc) {
	// read before deriving, so a panicking callback leaves no context behind
	aborting := shouldAbort()
	ctx, cancel := context.WithCancel(ctx)
	if aborting {
		cancel()
		return ctx, cancel
	}

	enterrors.GoWrapper(func() {
		t := time.NewTicker(abortPollInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if shouldAbort() {
					cancel()
					return
				}
			}
		}
	}, sg.logger)
	return ctx, cancel
}

// compactOnceAbortable performs one compaction iteration. Cancelling ctx, or
// shouldAbort turning true, aborts the in-flight merge (sampled every
// compactor.AbortCheckEveryN keys). Its shouldAbort bridge is built only once
// there is a pair to merge, so an idle cycle needs no context, goroutine or ticker.
func (sg *SegmentGroup) compactOnceAbortable(ctx context.Context,
	shouldAbort cyclemanager.ShouldAbortCallback,
) (compacted bool, err error) {
	// Is it safe to only occasionally lock instead of the entire duration? Yes,
	// because other than compaction the only change to the segments array could
	// be an append because of a new flush cycle, so we do not need to guarantee
	// that the array contents stay stable over the duration of an entire
	// compaction. We do however need to protect against a read-while-write (race
	// condition) on the array. Thus any read from sg.segments need to protected
	start := time.Now()

	sg.metrics.IncCompactionCount(sg.strategy)
	sg.metrics.IncCompactionInProgress(sg.strategy)

	defer func() {
		sg.metrics.DecCompactionInProgress(sg.strategy)

		if err != nil {
			sg.metrics.IncCompactionFailureCount(sg.strategy)
			return
		}

		if !compacted {
			sg.metrics.IncCompactionNoOp(sg.strategy)
			return
		}

		sg.metrics.ObserveCompactionDuration(sg.strategy, time.Since(start))
	}()

	sg.healCounts(func() bool { return ctx.Err() != nil || (shouldAbort != nil && shouldAbort()) })
	pair, level := sg.findCompactionCandidates()
	if pair == nil {
		// nothing to do
		return false, nil
	}

	if sg.allocChecker != nil {
		// allocChecker is optional
		if err := sg.allocChecker.CheckAlloc(100 * 1024 * 1024); err != nil {
			// if we don't have at least 100MB to spare, don't start a compaction. A
			// compaction does not actually need a 100MB, but it will create garbage
			// that needs to be cleaned up. If we're so close to the memory limit, we
			// can increase stability by preventing anything that's not strictly
			// necessary. Compactions can simply resume when the cluster has been
			// scaled.
			sg.logger.WithFields(logrus.Fields{
				"action": "lsm_compaction",
				"event":  "compaction_skipped_oom",
				"path":   sg.dir,
			}).WithError(err).
				Warnf("skipping compaction due to memory pressure")

			return false, nil
		}
	}

	// only mark actual compaction work as active: candidate probing and OOM
	// skips above are not real runs
	backgroundDone := monitoring.GetBackgroundProcessMetrics().Started(monitoring.ProcessCompaction)
	defer backgroundDone()

	if shouldAbort != nil {
		var cancel context.CancelFunc
		ctx, cancel = sg.watchAbort(ctx, shouldAbort)
		defer cancel()
	}

	var left, right Segment
	func() {
		sg.maintenanceLock.RLock()
		defer sg.maintenanceLock.RUnlock()

		left = sg.segments[pair[0]]
		right = sg.segments[pair[1]]
	}()

	strategy := left.getStrategy()
	leftPath := left.getPath()
	rightPath := right.getPath()

	// before the merge, so a pair that cannot be counted is not merged in vain:
	// the sum loads a lazy segment, whose count can fail, see healCounts
	var count int
	if sg.calcCountNetAdditions {
		if count, err = sg.sumCountNetAdditions(pair); err != nil {
			if !stderrors.Is(err, errCountUnknown) && !stderrors.Is(err, errCountShifted) {
				return false, err
			}
			sg.logger.WithField("action", "lsm_compaction").WithField("path", sg.dir).
				Warnf("compaction leaves out %s and %s until their count is computed: %v", leftPath, rightPath, err)
			return false, nil
		}
	}

	var filename string
	if sg.writeSegmentInfoIntoFileName {
		filename = "segment-" + segmentID(leftPath) + "_" + segmentID(rightPath) + segmentExtraInfo(level, strategy) + ".db.tmp"
	} else {
		filename = "segment-" + segmentID(leftPath) + "_" + segmentID(rightPath) + ".db.tmp"
	}
	path := filepath.Join(sg.dir, filename)

	f, err := os.Create(path)
	if err != nil {
		return false, err
	}

	// Until switchOnDisk marks a source segment for deletion, both sources still
	// hold everything this file has, so discarding it on every exit before the
	// switch costs nothing and leaves no .tmp for a later init to adopt.
	discardNewSegment := true
	defer func() {
		if discardNewSegment {
			err = discardSegmentFile(f, path, err)
		}
	}()

	secondaryIndices := left.getSecondaryIndexCount()
	cleanupTombstones := !sg.keepTombstones && pair[0] == 0
	maxNewFileSize := left.Size() + right.Size()

	// set by the StrategyReplace case; consumed by the bookkeeping after the switch.
	var builtOps []ActiveOp

	// aborted=true tells the caller to bail without reporting an error
	runCompactor := func(do func(context.Context) error) (aborted bool, err error) {
		if err := do(ctx); err != nil {
			if stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded) {
				return true, nil
			}
			return false, err
		}
		return false, nil
	}

	switch strategy {

	// TODO: call metrics just once with variable strategy label

	case segmentindex.StrategyReplace:
		// Replace is the only strategy that consumes a transformer.
		var transformer valueTransformer
		if sg.editOps != nil {
			transformer, builtOps, err = sg.editOps.BuildCurrentTransformer()
			if err != nil {
				return false, err
			}
		}

		c := newCompactorReplace(f, left.newReplaceCursorReusable(), right.newReplaceCursorReusable(),
			level, secondaryIndices, cleanupTombstones,
			sg.enableChecksumValidation, maxNewFileSize, sg.allocChecker, transformer)
		// recycle the cursor read buffers on every exit, including a panic in do()
		defer func() {
			c.c1.releaseReader()
			c.c2.releaseReader()
		}()

		aborted, err := runCompactor(c.do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}
	case segmentindex.StrategySetCollection:
		c := newCompactorSetCollection(f, left.newCollectionCursorReusable(), right.newCollectionCursorReusable(),
			level, secondaryIndices, cleanupTombstones,
			sg.enableChecksumValidation, maxNewFileSize, sg.allocChecker, sg.shouldSkipKey)

		aborted, err := runCompactor(c.do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}
	case segmentindex.StrategyMapCollection:
		c := newCompactorMapCollection(f, left.newCollectionCursorReusable(), right.newCollectionCursorReusable(),
			level, secondaryIndices, sg.mapRequiresSorting, cleanupTombstones,
			sg.enableChecksumValidation, maxNewFileSize, sg.allocChecker)

		aborted, err := runCompactor(c.do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}
	case segmentindex.StrategyRoaringSet:
		c := roaringset.NewCompactor(f, left.newRoaringSetCursor(), right.newRoaringSetCursor(),
			level, cleanupTombstones,
			sg.enableChecksumValidation, maxNewFileSize)

		aborted, err := runCompactor(c.Do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}

	case segmentindex.StrategyRoaringSetRange:
		c := roaringsetrange.NewCompactor(f, left.newRoaringSetRangeCursor(), right.newRoaringSetRangeCursor(),
			level, cleanupTombstones, sg.enableChecksumValidation, maxNewFileSize)

		aborted, err := runCompactor(c.Do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}
	case segmentindex.StrategyInverted:
		avgPropLen, _ := sg.GetAveragePropertyLength()
		b := float64(config.DefaultBM25b)
		k1 := float64(config.DefaultBM25k1)
		if sg.bm25config != nil {
			b = sg.bm25config.B
			k1 = sg.bm25config.K1
		}

		// open the (possibly lazy-loaded) segments via the cursors before reading
		// isPropertyLengthsLoaded: an unloaded lazySegment reports false, which
		// would wrongly free an eagerly-loaded map on an aborted compaction.
		// After this, the flag is false only for a map this compaction will load.
		leftCursor := left.newInvertedCursorReusable()
		rightCursor := right.newInvertedCursorReusable()
		if !left.isPropertyLengthsLoaded() {
			defer left.freePropertyLengths()
		}
		if !right.isPropertyLengthsLoaded() {
			defer right.freePropertyLengths()
		}

		c := newCompactorInverted(f, leftCursor, rightCursor,
			level, secondaryIndices, cleanupTombstones,
			k1, b, avgPropLen, maxNewFileSize, sg.allocChecker, sg.enableChecksumValidation)

		aborted, err := runCompactor(c.do)
		if err != nil {
			return false, err
		}
		if aborted {
			return false, nil
		}
	default:
		return false, errors.Errorf("unrecognized strategy %v", strategy)
	}

	if err := f.Sync(); err != nil {
		return false, errors.Wrap(err, "fsync compacted segment file")
	}

	if err := f.Close(); err != nil {
		return false, errors.Wrap(err, "close compacted segment file")
	}

	if sg.countShifted(leftPath) {
		if err := sg.extendCleanupReach(rightPath); err != nil {
			return false, err
		}
	}
	newSegment, err := sg.preinitializeNewSegment(path, count)
	if err != nil {
		return false, errors.Wrap(err, "preinitialize new segment")
	}

	replacer := newSegmentReplacer(sg, pair[0], pair[1], newSegment)
	oldLeft, oldRight, err := replacer.switchOnDisk(func() {
		discardNewSegment = false
	})
	if err != nil {
		return false, fmt.Errorf("replace compacted segments on disk: %w", err)
	}

	if err := replacer.switchInMemory(); err != nil {
		return false, fmt.Errorf("replace compacted segments (blocking): %w", err)
	}

	if strategy == segmentindex.StrategyInverted {
		sg.reconcileAveragePropertyLength(oldLeft, oldRight, newSegment)
	}

	sg.addSegmentsToAwaitingDrop(oldLeft, oldRight)

	if strategy == segmentindex.StrategyReplace && sg.editOps != nil {
		if err := sg.recordCompactionEditOps(segmentID(leftPath), segmentID(rightPath), builtOps); err != nil {
			return false, err
		}
	}

	sg.metrics.DecSegmentTotalByStrategy(sg.strategy)
	sg.metrics.ObserveSegmentSize(sg.strategy, newSegment.Size())

	return true, nil
}

const (
	// compactionBookkeepingAttempts bounds retries of the edit-ops bookkeeping
	// transaction; compactionBookkeepingBackoff spaces them.
	compactionBookkeepingAttempts = 3
	compactionBookkeepingBackoff  = 50 * time.Millisecond
)

// recordCompactionEditOps commits the compaction's edit-ops bookkeeping, with a
// retry and a fallback repair.
//
// It matters because the segments are ALREADY swapped by the time this runs: a
// failure leaves the sidecar describing a layout that no longer exists, with
// the left input's row naming a deleted file. Nothing on a running node prunes
// such a row — the cleanup pass deliberately skips it rather than mark it done,
// and Reconcile only runs at shard load — so it would block this drop's
// finalize and this shard's replica movement until something reloads the shard.
// Retrying costs a few milliseconds and clears a transient bolt error; the
// repair then covers the case where only the smaller write gets through.
func (sg *SegmentGroup) recordCompactionEditOps(leftID, rightID string, builtOps []ActiveOp) error {
	var err error
	for attempt := range compactionBookkeepingAttempts {
		if err = sg.editOps.RecordCompaction(leftID, rightID, builtOps); err == nil {
			return nil
		}
		if attempt+1 < compactionBookkeepingAttempts {
			time.Sleep(compactionBookkeepingBackoff)
		}
	}

	if repairErr := sg.editOps.RepairCompactionRows(leftID, rightID); repairErr == nil {
		sg.logger.WithField("action", "lsm_compaction").WithField("path", sg.dir).
			Warnf("segment edit ops compaction bookkeeping failed (%v); repaired the affected rows so the merged output stays covered", err)
		return nil
	} else {
		sg.logger.WithField("action", "lsm_compaction").WithField("path", sg.dir).
			Errorf("segment edit ops compaction bookkeeping failed (%v) and the repair failed too (%v); "+
				"segment %q is gone but still recorded as owed, which blocks this collection's drop-vector finalize "+
				"and this shard's replica movement until the shard is reloaded", err, repairErr, leftID)
	}
	return fmt.Errorf("segment edit ops compaction bookkeeping: %w", err)
}

// preinitializeNewSegment writes the derived files of a new segment, with the
// count of the segments it replaces, see sumCountNetAdditions. They are synced,
// so a load can adopt them with the segment if a switch is interrupted.
func (sg *SegmentGroup) preinitializeNewSegment(newPathTmp string, count int) (*segment, error) {
	// WIP: we could add a random suffix to the tmp file to avoid conflicts

	// as a guardrail validate that the segment is considered a .tmp segment.
	// This way we can be sure that we're not accidentally operating on a live
	// segment as the segment group completely ignores .tmp segment files
	if !strings.HasSuffix(newPathTmp, ".tmp") {
		return nil, fmt.Errorf("pre computing a segment expects a .tmp segment path")
	}

	seg, err := newSegment(newPathTmp, sg.logger, sg.metrics, nil,
		segmentConfig{
			mmapContents:                 sg.mmapContents,
			useBloomFilter:               sg.useBloomFilter,
			calcCountNetAdditions:        sg.calcCountNetAdditions,
			overwriteDerived:             true,
			enableChecksumValidation:     sg.enableChecksumValidation,
			sequentialAccess:             sg.sequentialAccess,
			MinMMapSize:                  sg.MinMMapSize,
			allocChecker:                 sg.allocChecker,
			precomputedCountNetAdditions: &count,
			fileList:                     make(map[string]int64), // empty to not check if bloom/cna files already exist
			writeMetadata:                sg.writeMetadata,
			deleteMarkerCounter:          sg.deleteMarkerCounter.Add(1),
			lazyPropertyLengths:          sg.lazyPropertyLengths,
		})
	if err != nil {
		return nil, fmt.Errorf("initialize new segment: %w", err)
	}
	for _, path := range seg.metaPaths {
		if err := diskio.Fsync(path); err != nil {
			return nil, stderrors.Join(fmt.Errorf("fsync %s: %w", filepath.Base(path), err), seg.close())
		}
	}

	return seg, nil
}

// sumCountNetAdditions sums the counts of the segments at positions, the count
// of the segment that replaces them: one computed from the new segment would
// miss the rows cleanup dropped below the old ones.
func (sg *SegmentGroup) sumCountNetAdditions(positions []int) (int, error) {
	// a view rather than the lock: the counts can load lazy segments
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	sum := 0
	for _, pos := range positions {
		count, err := segments[pos].getCountNetAdditions()
		if err != nil {
			return 0, fmt.Errorf("count net additions of %s: %w", segments[pos].getPath(), err)
		}
		sum += count
	}
	return sum, nil
}

func (sg *SegmentGroup) waitForReferenceCountToReachZero(segments ...Segment) {
	if len(segments) == 0 {
		return
	}

	const (
		tickerInterval = 100 * time.Millisecond
		warnThreshold  = 10 * time.Second
		warnInterval   = 10 * time.Second
	)

	start := time.Now()
	var lastWarn time.Time
	t := time.NewTicker(tickerInterval)
	for {
		// these segments are already swapped out of the active set, so their refs
		// only decrease; an atomic read per segment is sufficient.
		allZero := true
		var pos, count int
		for i, seg := range segments {
			if refs := seg.getRefs(); refs != 0 {
				allZero = false
				pos = i
				count = refs
				break
			}
		}

		if allZero {
			return
		}

		now := time.Now()
		if sinceStart := now.Sub(start); sinceStart >= warnThreshold {
			if lastWarn.IsZero() || now.Sub(lastWarn) >= warnInterval {
				sg.logger.WithFields(logrus.Fields{
					"action":           "lsm_compaction_wait_refcount",
					"path":             sg.dir,
					"segment_position": pos,
					"refcount":         count,
					"total_wait":       sinceStart,
				}).Warnf("still waiting for segments to reach refcount=0 (waited %.2fs so far)", sinceStart.Seconds())
				lastWarn = now
			}
		}

		<-t.C
	}
}

// Compacted or cleaned up segments are pushed to the array to be dropped later.
// Immediate drop may not be possible due to files being in use by ongoing reads.
func (sg *SegmentGroup) addSegmentsToAwaitingDrop(segments ...Segment) {
	// as compaction / cleanup can not run in parallel, concurrent access to segmentsAwaitingDrop
	// is not possible, therefore no synchornization is used
	now := time.Now()
	for _, seg := range segments {
		sg.segmentsAwaitingDrop = append(sg.segmentsAwaitingDrop, struct {
			seg  Segment
			time time.Time
		}{seg: seg, time: now})
	}
}

// Compacted or cleaned up segments are closed and dropped only if there are
// no active references (segments are not read at the moment).
// Drop method should be called periodically to handle files that are no longer in use / read.
// As segments are already replaced by new ones, reference counter is expected only to decrease over time.
// Once it reaches 0, segment can be safely closed and its files removed from disk.
func (sg *SegmentGroup) dropSegmentsAwaiting() (dropped int, err error) {
	if len(sg.segmentsAwaitingDrop) == 0 {
		return 0, nil
	}

	warnThreshold := 10 * time.Second
	warnInterval := 10 * time.Second

	now := time.Now()
	skipWarning := sg.segmentsAwaitingLastWarn.Add(warnInterval).After(now)
	waitingCount := 0
	var maxWaitingDuration time.Duration
	var maxWaitingSegment Segment
	var maxWaitingRefs int

	// segmentsAwaitingDrop is only touched by the (serial) compaction/cleanup
	// cycle, and getRefs is an atomic read, so no lock is needed here.
	toDrop := []Segment{}
	i := 0
	for _, st := range sg.segmentsAwaitingDrop {
		if refs := st.seg.getRefs(); refs == 0 {
			toDrop = append(toDrop, st.seg)
		} else {
			sg.segmentsAwaitingDrop[i] = st
			i++

			if !skipWarning {
				if d := now.Sub(st.time); d >= warnThreshold {
					waitingCount++
					if d > maxWaitingDuration {
						maxWaitingDuration = d
						maxWaitingSegment = st.seg
						maxWaitingRefs = refs
					}
				}
			}
		}
	}
	sg.segmentsAwaitingDrop = sg.segmentsAwaitingDrop[:i]

	if !skipWarning && maxWaitingDuration > 0 {
		sg.segmentsAwaitingLastWarn = now
		sg.logger.WithFields(logrus.Fields{
			"action":         "lsm_drop_segments_awaiting",
			"path":           sg.dir,
			"segment":        filepath.Base(maxWaitingSegment.getPath()),
			"refcount":       maxWaitingRefs,
			"wait":           maxWaitingDuration.String(),
			"total_segments": waitingCount,
		}).Warnf("skipping segments with refcounts (longest waiting %.2fs so far)", maxWaitingDuration.Seconds())
	}

	if len(toDrop) == 0 {
		return 0, nil
	}

	ec := errorcompounder.New()
	for _, seg := range toDrop {
		// refCount is 0 here, so no reader can still hold the property lengths map
		seg.freePropertyLengths()
		if err := seg.close(); err != nil {
			ec.Add(fmt.Errorf("close segment: %w", err))
			continue
		}
		if err := seg.dropMarked(); err != nil {
			ec.Add(fmt.Errorf("drop marked: %w", err))
			continue
		}
		dropped++
	}
	return dropped, ec.ToError()
}

func (sg *SegmentGroup) monitorSegments() {
	if sg.metrics == nil || sg.metrics.groupClasses {
		return
	}

	// Keeping metering to only the critical buckets helps
	// cut down on noise when monitoring
	if sg.metrics.criticalBucketsOnly {
		bucket := path.Base(sg.dir)
		if bucket != helpers.ObjectsBucketLSM &&
			!strings.HasPrefix(bucket, helpers.VectorsCompressedBucketLSM) {
			return
		}
		if bucket == helpers.ObjectsBucketLSM {
			sg.metrics.ObjectsBucketSegments.With(prometheus.Labels{
				"strategy": sg.strategy,
				"path":     sg.dir,
			}).Set(float64(sg.Len()))
		}
		if strings.HasPrefix(bucket, helpers.VectorsCompressedBucketLSM) {
			sg.metrics.CompressedVecsBucketSegments.With(prometheus.Labels{
				"strategy": sg.strategy,
				"path":     sg.dir,
			}).Set(float64(sg.Len()))
		}
		sg.reportSegmentStats()
		return
	}

	sg.metrics.ActiveSegments.With(prometheus.Labels{
		"strategy": sg.strategy,
		"path":     sg.dir,
	}).Set(float64(sg.Len()))
	sg.reportSegmentStats()
}

func (sg *SegmentGroup) reportSegmentStats() {
	stats := sg.segmentLevelStats()
	stats.fillMissingLevels()
	stats.report(sg.metrics, sg.strategy, sg.dir)
}

type segmentLevelStats struct {
	indexes  map[uint16]int
	payloads map[uint16]int
	count    map[uint16]int
	unloaded int
}

func newSegmentLevelStats() segmentLevelStats {
	return segmentLevelStats{
		indexes:  map[uint16]int{},
		payloads: map[uint16]int{},
		count:    map[uint16]int{},
		unloaded: 0,
	}
}

func (sg *SegmentGroup) segmentLevelStats() segmentLevelStats {
	sg.maintenanceLock.RLock()
	defer sg.maintenanceLock.RUnlock()

	stats := newSegmentLevelStats()

	for _, seg := range sg.segments {
		if !seg.isLoaded() {
			stats.unloaded++
			continue
		}
		level := seg.getLevel()
		stats.count[level]++

		cur := stats.indexes[level]
		cur += seg.indexSize()
		stats.indexes[level] = cur

		cur = stats.payloads[level]
		cur += seg.payloadSize()
		stats.payloads[level] = cur
	}

	return stats
}

// fill missing levels
//
// Imagine we had exactly two segments of level 4 before, and there were just
// compacted to single segment of level 5. As a result, there should be no
// more segments of level 4. However, our current logic only loops over
// existing segments. As a result, we need to check what the highest level
// is, then for every level lower than the highest check if we are missing
// data. If yes, we need to explicitly set the gauges to 0.
func (s *segmentLevelStats) fillMissingLevels() {
	maxLevel := uint16(0)
	for level := range s.count {
		if level > maxLevel {
			maxLevel = level
		}
	}

	if maxLevel > 0 {
		for level := uint16(0); level < maxLevel; level++ {
			if _, ok := s.count[level]; ok {
				continue
			}

			// there is no entry for this level, we must explicitly set it to 0
			s.count[level] = 0
			s.indexes[level] = 0
			s.payloads[level] = 0
		}
	}
}

func (s *segmentLevelStats) report(metrics *Metrics,
	strategy, dir string,
) {
	for level, size := range s.indexes {
		metrics.SegmentSize.With(prometheus.Labels{
			"strategy": strategy,
			"unit":     "index",
			"level":    fmt.Sprint(level),
			"path":     dir,
		}).Set(float64(size))
	}

	for level, size := range s.payloads {
		metrics.SegmentSize.With(prometheus.Labels{
			"strategy": strategy,
			"unit":     "payload",
			"level":    fmt.Sprint(level),
			"path":     dir,
		}).Set(float64(size))
	}

	for level, count := range s.count {
		metrics.SegmentCount.With(prometheus.Labels{
			"strategy": strategy,
			"level":    fmt.Sprint(level),
			"path":     dir,
		}).Set(float64(count))
	}

	metrics.SegmentUnloaded.With(prometheus.Labels{
		"strategy": strategy,
		"path":     dir,
	}).Set(float64(s.unloaded))
}

func compactionFitsSizeLimit(left, right Segment, maxSize int64) bool {
	if maxSize == 0 {
		// no limit is set, always return true
		return true
	}

	totalSize := left.Size() + right.Size()
	return totalSize <= maxSize
}
