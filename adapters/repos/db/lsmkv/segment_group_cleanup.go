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
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/lsmkv"
	bolt "go.etcd.io/bbolt"
)

const (
	cleanupDbFileName     = "cleanup.db.bolt"
	emptyIdx              = -1
	minCleanupSizePercent = 10
	// cleanupAllocCheckBytes is the headroom required before starting a rewrite;
	// matches the heuristic cleanup path's guard.
	cleanupAllocCheckBytes = 100 * 1024 * 1024
)

// errCleanupPaused signals an edit-ops cleanup pass to stop without counting the
// segment as a failed attempt (a pause under memory pressure, not a
// quarantine-eligible error).
var errCleanupPaused = errors.New("cleanup paused due to memory pressure")

// errCleanupAborted is returned by the segment rewrite when shouldAbort fires
// mid-pass (e.g. shutdown). Like errCleanupPaused it is NOT a quarantine-eligible
// failure: an interrupted-but-otherwise-healthy segment must not be bumped toward
// quarantine just because a shutdown or a frequently-firing abort cut the rewrite
// short. Matches the heuristic path, which persists no attempt counter at all.
var errCleanupAborted = errors.New("cleanup aborted")

// errCleanupWaitsForCount stops a cleanup, without counting a failed attempt,
// while a segment's count is unknown: the cleanup would shift it, see
// cleanupReachFileName, so only a count of all segments below could compute it.
var errCleanupWaitsForCount = errors.New("cleanup waits for an unknown object count")

// cleanupWaitsForCount fails with errCleanupWaitsForCount for an unknown count
// in the segments a cleanup decides on, see healCounts. It warns once per wait.
func (sg *SegmentGroup) cleanupWaitsForCount(segments []Segment) error {
	if !sg.calcCountNetAdditions {
		return nil
	}
	for _, seg := range segments {
		if countKnown(seg) {
			continue
		}
		if _, err := seg.getCountNetAdditions(); err != nil {
			if !sg.countWaitWarned.Swap(true) {
				sg.logger.WithField("action", "lsm_cleanup").WithField("path", sg.dir).
					Warnf("cleanup waits until the object count is computed again: %v", err)
			}
			return fmt.Errorf("%w: %w", errCleanupWaitsForCount, err)
		}
	}
	sg.countWaitWarned.Store(false)
	return nil
}

var (
	cleanupDbBucketSegments       = []byte("segments")
	cleanupDbBucketMeta           = []byte("meta")
	cleanupDbKeyMetaNextAllowedTs = []byte("nextAllowedTs")
)

type segmentCleaner interface {
	close() error
	cleanupOnce(shouldAbort cyclemanager.ShouldAbortCallback) (cleaned bool, err error)
}

func newSegmentCleaner(sg *SegmentGroup) (segmentCleaner, error) {
	if sg.cleanupInterval <= 0 {
		// A disabled heuristic cleanup must not disable the edit-ops drain: with the
		// default interval (0) the pending set would otherwise only shrink via
		// compaction, which never touches a quiescent bucket — a drop task would
		// poll forever. Edit-ops-only mode runs no heuristic pass and opens no
		// cleanup.db bookkeeping.
		if sg.editOps != nil && sg.strategy == StrategyReplace {
			return &segmentCleanerCommon{sg: sg, editOpsOnly: true}, nil
		}
		return &segmentCleanerNoop{}, nil
	}

	switch sg.strategy {
	case StrategyReplace:
		cleaner := &segmentCleanerCommon{sg: sg}
		if err := cleaner.init(); err != nil {
			return nil, err
		}
		return cleaner, nil
	case StrategyMapCollection,
		StrategySetCollection,
		StrategyRoaringSet,
		StrategyRoaringSetRange,
		StrategyInverted:
		return &segmentCleanerNoop{}, nil
	default:
		return nil, fmt.Errorf("unrecognized strategy %q", sg.strategy)
	}
}

// ================================================================

type segmentCleanerNoop struct{}

func (c *segmentCleanerNoop) close() error {
	return nil
}

func (c *segmentCleanerNoop) cleanupOnce(shouldAbort cyclemanager.ShouldAbortCallback) (bool, error) {
	return false, nil
}

// ================================================================

// segmentCleanerCommon uses bolt db to persist data relevant to cleanup
// progress.
// db is stored in file named [cleanupDbFileName] in bucket directory, next to
// segment files.
//
// db uses 2 buckets:
// - [cleanupDbBucketMeta] to store global cleanup data
// - [cleanupDbBucketSegments] to store each segments cleanup data
//
// [cleanupDbBucketMeta] holds single key [cleanupDbKeyMetaNextAllowedTs] with value of
// timestamp of earliest of last segments' cleanups or last execution timestamp of findCandidate
// if no eligible cleanup candidate was found.
// [cleanupDbBucketSegments] holds multiple keys (being segment ids) with values being combined:
// - timestamp of current segment's cleanup
// - segmentId of last segment used in current segment's cleanup
// - size of current segment after cleanup
// Entries of segmentIds of segments that were removed (left segments after compaction)
// are regularly removed from cleanup db while next cleanup candidate is searched.
//
// cleanupInterval indicates minimal interval that have to pass for segment to be cleaned again.
// Each segment has stored its last cleanup timestamp in cleanup bolt db.
// Additionally "global" earliest cleanup timestamp is stored ([cleanupDbKeyMetaNextAllowedTs])
// or last execution timestamp of findCandiate method. This timeout is used to quickly exit
// findCandidate method without necessity to verify if interval passed for each segment.
type segmentCleanerCommon struct {
	// editOpsOnly drives cleanup solely from the edit-ops pending set (heuristic
	// cleanup disabled via interval<=0): no heuristic pass, no cleanup.db (db nil).
	editOpsOnly bool
	sg          *SegmentGroup
	db          *bolt.DB
}

func (c *segmentCleanerCommon) init() error {
	path := filepath.Join(c.sg.dir, cleanupDbFileName)
	var db *bolt.DB
	var err error

	// Timeout: a leaked handle from a failed shard teardown holds the flock;
	// without it this open retries forever and wedges the loading goroutine.
	if db, err = bolt.Open(path, 0o600, &bolt.Options{Timeout: lsmkv.BoltFlockTimeout}); err != nil {
		return fmt.Errorf("open cleanup bolt db %q: %w", path, err)
	}

	if err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(cleanupDbBucketSegments); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(cleanupDbBucketMeta); err != nil {
			return err
		}
		return nil
	}); err != nil {
		// Close, or the flocked handle leaks and wedges every future load
		// attempt of this shard until restart.
		if closeErr := db.Close(); closeErr != nil {
			c.sg.logger.WithField("path", path).
				Warnf("close cleanup bolt db after failed init: %v", closeErr)
		}
		return fmt.Errorf("create bucket cleanup bolt db %q: %w", path, err)
	}

	c.db = db
	return nil
}

func (c *segmentCleanerCommon) close() error {
	if c.db == nil { // edit-ops-only mode never opened it
		return nil
	}
	if err := c.db.Close(); err != nil {
		return fmt.Errorf("close cleanup bolt db %q: %w", c.db.Path(), err)
	}
	return nil
}

// findCandidate returns index of segment that should be cleaned as next one,
// index of first newer segment to start cleanup from, index of last newer segment
// to finish cleanup on, callback to be executed after cleanup is successfully completed
// and error in case of issues occurred while finding candidate
func (c *segmentCleanerCommon) findCandidate(segments []Segment) (int, int, int, onCompletedFunc, error) {
	nowTs := time.Now().UnixNano()
	nextAllowedTs := nowTs - int64(c.sg.cleanupInterval)
	nextAllowedStoredTs := c.readNextAllowed()

	if nextAllowedStoredTs > nextAllowedTs {
		// too soon for next cleanup
		return emptyIdx, emptyIdx, emptyIdx, nil, nil
	}

	ids, sizes, err := c.getSegmentIdsAndSizes(segments)
	if err != nil {
		return emptyIdx, emptyIdx, emptyIdx, nil, err
	}
	if count := len(ids); count <= 1 {
		// too few segments for cleanup, update next allowed timestamp for cleanup to now
		if err := c.storeNextAllowed(nowTs); err != nil {
			return emptyIdx, emptyIdx, emptyIdx, nil, err
		}
		return emptyIdx, emptyIdx, emptyIdx, nil, nil
	}

	// get idx and cleanup timestamp of earliest cleaned segment,
	// take the opportunity to find obsolete segment keys to be deleted later from cleanup db
	candidateIdx, startIdx, lastIdx, earliestCleanedTs, nonExistentSegmentKeys := c.readEarliestCleaned(ids, sizes, nowTs)

	if err := c.deleteSegmentMetas(nonExistentSegmentKeys); err != nil {
		return emptyIdx, emptyIdx, emptyIdx, nil, err
	}

	if candidateIdx != emptyIdx && earliestCleanedTs <= nextAllowedTs {
		// candidate found and ready for cleanup
		id := ids[candidateIdx]
		lastProcessedId := ids[len(ids)-1]
		onCompleted := func(size int64) error {
			return c.storeSegmentMeta(id, lastProcessedId, size, nowTs)
		}
		return candidateIdx, startIdx, lastIdx, onCompleted, nil
	}

	// candidate not found or not ready for cleanup, update next allowed timestamp to earliest cleaned segment
	// (which is "now" if candidate was not found)
	if err := c.storeNextAllowed(earliestCleanedTs); err != nil {
		return emptyIdx, emptyIdx, emptyIdx, nil, err
	}

	return emptyIdx, emptyIdx, emptyIdx, nil, nil
}

func (c *segmentCleanerCommon) getSegmentIdsAndSizes(segments []Segment) ([]int64, []int64, error) {
	var ids []int64
	var sizes []int64
	if count := len(segments); count > 1 {
		ids = make([]int64, count)
		sizes = make([]int64, count)

		for i, seg := range segments {
			idStr := segmentID(seg.getPath())
			id, err := strconv.ParseInt(idStr, 10, 64)
			if err != nil {
				return nil, nil, fmt.Errorf("parse segment id %q: %w", idStr, err)
			}
			ids[i] = id
			sizes[i] = seg.Size()
		}
	}

	return ids, sizes, nil
}

func (c *segmentCleanerCommon) readNextAllowed() int64 {
	ts := int64(0)
	c.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(cleanupDbBucketMeta)
		v := b.Get(cleanupDbKeyMetaNextAllowedTs)
		if v != nil {
			ts = int64(binary.BigEndian.Uint64(v))
		}
		return nil
	})
	return ts
}

func (c *segmentCleanerCommon) storeNextAllowed(ts int64) error {
	if err := c.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(cleanupDbBucketMeta)
		bufV := make([]byte, 8)

		binary.BigEndian.PutUint64(bufV, uint64(ts))
		return b.Put(cleanupDbKeyMetaNextAllowedTs, bufV)
	}); err != nil {
		return fmt.Errorf("updating cleanup bolt db %q: %w", c.db.Path(), err)
	}
	return nil
}

func (c *segmentCleanerCommon) deleteSegmentMetas(segIds [][]byte) error {
	if len(segIds) > 0 {
		if err := c.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(cleanupDbBucketSegments)
			for _, k := range segIds {
				if err := b.Delete(k); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("deleting from cleanup bolt db %q: %w", c.db.Path(), err)
		}
	}
	return nil
}

// based of data stored in cleanup bolt db and existing segments in filesystem
// method returns:
// - index of candidate segment best suitable for cleanup,
// - index of segment, cleanup of candidate should be started from,
// - index of segment, cleanup of candidate should be finished on,
// - time of previous candidate's cleanup,
// - list of segmentIds stored in cleanup bolt db that no longer exist in filesystem
// - error (if occurred).
//
// First candidate to be returned is segment that was not cleaned before (if multiple
// uncleaned segments exist - the oldest one is returned).
// If there is no unclean segment, segment that was cleaned as the earliest is returned.
// For segment already cleaned before to be returned, new segments must have been created
// after previous cleanup and sum of their sizes should be greater than [minCleanupSizePercent]
// percent of size of cleaned segment, to increase the chance of segment being actually cleaned,
// not just copied.
func (c *segmentCleanerCommon) readEarliestCleaned(ids, sizes []int64, nowTs int64,
) (int, int, int, int64, [][]byte) {
	earliestCleanedTs := nowTs
	candidateIdx := emptyIdx
	startIdx := emptyIdx
	lastIdx := emptyIdx

	count := len(ids)
	nonExistentSegmentKeys := [][]byte{}
	emptyId := int64(-1)

	c.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(cleanupDbBucketSegments)
		cur := b.Cursor()

		// Loop through all segmentIds, the ones stored in cleanup db (cur)
		// and ones currently existing in filesystem (ids).
		// Note: both sets of segmentIds may have unique elements:
		// - cursor can contain segmentIds of segments already removed (by compaction)
		// - ids can contain segmentIds of newly created segments
		// Note: both sets are ordered, therefore in case of one element is missing
		// in set, only this set advances to next element
		idx := 0
		key, val := cur.First()
		for idx < count-1 || key != nil {
			id := emptyId
			storedId := emptyId

			if idx < count-1 {
				id = ids[idx]
			}
			if key != nil {
				storedId = int64(binary.BigEndian.Uint64(key))
			}

			// segment with segmentId stored in cleanup db (storedId) no longer exists,
			if id == emptyId || (storedId != emptyId && id > storedId) {
				// entry to be deleted
				nonExistentSegmentKeys = append(nonExistentSegmentKeys, key)
				// advance cursor
				key, val = cur.Next()
				continue
			}

			// segment with segmentId in filesystem (id) has no entry in cleanup db,
			if storedId == emptyId || (id != emptyId && id < storedId) {
				// as segment was not cleaned before (timestamp == 0), it becomes best
				// candidate for next cleanup.
				// (if there are more segments not yet cleaned, 1st one is selected)
				if earliestCleanedTs > 0 {
					earliestCleanedTs = 0
					candidateIdx = idx
					startIdx = idx + 1
					lastIdx = count - 1
				}
				// advance index
				idx++
				continue
			}

			// segmentId present in both sets, had to be cleaned before
			// id == cid

			storedCleanedTs := int64(binary.BigEndian.Uint64(val[0:8]))
			// check if cleaned before current candidate
			if earliestCleanedTs > storedCleanedTs {
				lastId := ids[count-1]
				storedLastId := int64(binary.BigEndian.Uint64(val[8:16]))
				// check if new segments created after last cleanup
				if storedLastId < lastId {
					// last segment's id in filesystem is higher than last id used for cleanup
					size := sizes[idx]
					storedSize := int64(binary.BigEndian.Uint64(val[16:24]))

					// In general segment could be cleaned considering only segments created
					// after its last cleanup. One exception is when segment was compacted
					// (previous and current sizes differ).
					// As after compaction cleanup db will contain only entry of right segment,
					// not the left one, it is unknown what was last segment used for cleanup of removed
					// left segment, therefore compacted segment will be cleaned again using all newer segments.
					possibleStartIdx := idx + 1
					// in case of using segments that were already used for cleanup, process them in reverse
					// order starting with newest ones, to maximize the chance of finding redundant entries
					// as soon as possible (leaving segments that were already used for cleanup as last ones)
					reverseOrder := true
					if size == storedSize {
						reverseOrder = false
						// size not changed (not compacted), clean using only newly created segments,
						// skipping segments already processed in previous cleanup
						for i := idx + 1; i < count; i++ {
							possibleStartIdx = i
							if ids[i] > storedLastId {
								break
							}
						}
					}

					// segment should be cleaned only if sum of sizes of segments to be cleaned
					// with exceeds [minCleanupSizePercent] of its current size, to increase
					// probability of redunand keys.
					sumSize := int64(0)
					for i := possibleStartIdx; i < count; i++ {
						sumSize += sizes[i]
					}
					if size*minCleanupSizePercent/100 <= sumSize {
						earliestCleanedTs = storedCleanedTs
						candidateIdx = idx
						startIdx = possibleStartIdx
						lastIdx = count - 1

						if reverseOrder {
							startIdx, lastIdx = lastIdx, startIdx
						}
					}
				}
			}
			// advance cursor and index
			key, val = cur.Next()
			idx++
		}
		return nil
	})
	return candidateIdx, startIdx, lastIdx, earliestCleanedTs, nonExistentSegmentKeys
}

func (c *segmentCleanerCommon) storeSegmentMeta(id, lastProcessedId, size, cleanedTs int64) error {
	bufK := make([]byte, 8)
	binary.BigEndian.PutUint64(bufK, uint64(id))

	bufV := make([]byte, 24)
	binary.BigEndian.PutUint64(bufV[0:8], uint64(cleanedTs))
	binary.BigEndian.PutUint64(bufV[8:16], uint64(lastProcessedId))
	binary.BigEndian.PutUint64(bufV[16:24], uint64(size))

	if err := c.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(cleanupDbBucketSegments)
		return b.Put(bufK, bufV)
	}); err != nil {
		return fmt.Errorf("updating cleanup bolt db %q: %w", c.db.Path(), err)
	}
	return nil
}

func (c *segmentCleanerCommon) cleanupOnce(shouldAbort cyclemanager.ShouldAbortCallback,
) (cleaned bool, err error) {
	if c.sg.isReadyOnly() {
		return false, nil
	}

	// While any edit operation has pending segments, cleanup is driven by the
	// pending set (every pending segment must be rewritten through the
	// transformer), bypassing the time/size heuristic and the cleanupInterval.
	// Normal cleanup resumes once there are no pending segments.
	if c.sg.editOps != nil && c.sg.strategy == StrategyReplace {
		cleaned, handled, err := c.cleanupOnceEditOps(shouldAbort)
		if handled || err != nil {
			return cleaned, err
		}
	}
	if c.editOpsOnly {
		// Heuristic cleanup is disabled (interval<=0); this cleaner exists only to
		// drain the edit-ops pending set.
		return false, nil
	}

	var candidateIdx, startIdx, lastIdx int
	var onCompleted onCompletedFunc
	var tmpSegmentPath string
	var newFile *os.File

	// the candidate segment still holds everything the new file has until
	// switchOnDisk starts marking, so discard it on every earlier exit
	discardNewSegment := false
	defer func() {
		if discardNewSegment {
			err = discardSegmentFile(newFile, tmpSegmentPath, err)
		}
	}()

	ok, err := func() (bool, error) {
		segments, release := c.sg.getConsistentViewOfSegments()
		defer release()

		var err error
		candidateIdx, startIdx, lastIdx, onCompleted, err = c.findCandidate(segments)
		if err != nil {
			return false, err
		}
		if candidateIdx == emptyIdx {
			return false, nil
		}
		if c.sg.cleanupWaitsForCount(segments) != nil {
			return false, nil
		}

		if c.sg.allocChecker != nil {
			// allocChecker is optional
			if err := c.sg.allocChecker.CheckAlloc(cleanupAllocCheckBytes); err != nil {
				// if we don't have at least 100MB to spare, don't start a cleanup. A
				// cleanup does not actually need a 100MB, but it will create garbage
				// that needs to be cleaned up. If we're so close to the memory limit, we
				// can increase stability by preventing anything that's not strictly
				// necessary. Cleanup can simply resume when the cluster has been
				// scaled.
				c.sg.logger.WithFields(logrus.Fields{
					"action": "lsm_cleanup",
					"event":  "cleanup_skipped_oom",
					"path":   c.sg.dir,
				}).WithError(err).
					Warnf("skipping cleanup due to memory pressure")

				return false, nil
			}
		}

		if shouldAbort() {
			c.sg.logger.WithFields(logrus.Fields{
				"action": "lsm_cleanup",
				"path":   c.sg.dir,
			}).Warnf("skipping cleanup due to shouldAbort")
			return false, nil
		}

		oldSegment := segments[candidateIdx]
		segmentId := segmentID(oldSegment.getPath())
		tmpSegmentPath = cleanedSegmentTmpPath(oldSegment)
		start := time.Now()
		c.sg.logger.WithFields(logrus.Fields{
			"action":       "lsm_cleanup",
			"path":         c.sg.dir,
			"candidateIdx": candidateIdx,
			"startIdx":     startIdx,
			"lastIdx":      lastIdx,
			"segmentId":    segmentId,
		}).Info("cleanup started with candidate")
		defer func() {
			l := c.sg.logger.WithFields(logrus.Fields{
				"action":    "lsm_cleanup",
				"path":      c.sg.dir,
				"segmentId": segmentId,
				"took":      time.Since(start),
			})
			if err == nil {
				l.Info("clenaup finished")
			} else {
				l.WithError(err).Error("cleanup failed")
			}
		}()

		file, err := os.Create(tmpSegmentPath)
		if err != nil {
			return false, err
		}
		newFile = file
		discardNewSegment = true

		switch c.sg.strategy {
		case StrategyReplace:
			var transformer valueTransformer
			if c.sg.editOps != nil {
				// Heuristic cleanup applies the transformer but neither re-queues nor
				// marks done. Safe because it keeps the segment ID, so any edit-ops
				// pending row still points at the live, now-stripped segment and the
				// edit-ops driver re-cleans it idempotently — never orphaned.
				transformer, _, err = c.sg.editOps.BuildCurrentTransformer()
				if err != nil {
					return false, err
				}
			}
			c := newSegmentCleanerReplace(file, oldSegment.newCursor(),
				c.sg.makeKeyExistsOnUpperSegments(segments, startIdx, lastIdx), oldSegment.getLevel(),
				oldSegment.getSecondaryIndexCount(), c.sg.enableChecksumValidation, transformer)
			if err = c.do(shouldAbort); err != nil {
				return false, err
			}
		default:
			err = fmt.Errorf("unsported strategy %q", c.sg.strategy)
			return false, err
		}

		if err = file.Sync(); err != nil {
			err = fmt.Errorf("fsync cleaned segment file: %w", err)
			return false, err
		}
		if err = file.Close(); err != nil {
			err = fmt.Errorf("close cleaned segment file: %w", err)
			return false, err
		}
		return true, nil
	}()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	segment, err := c.sg.replaceSegment(candidateIdx, tmpSegmentPath, func() {
		discardNewSegment = false
	})
	if err != nil {
		err = fmt.Errorf("replace compacted segments: %w", err)
		return false, err
	}
	if err = onCompleted(segment.size); err != nil {
		err = fmt.Errorf("callback cleaned segment file: %w", err)
		return false, err
	}

	return true, nil
}

// maxCleanupAttempts caps per-segment rewrite retries before quarantine (C6), so
// a permanently-failing segment can't retry forever.
const maxCleanupAttempts = 5

// editOpsSweepTimeout bounds the orphan sweep's liveness lookup. The lookup is a
// leader call (list distributed tasks); without a deadline a slow or partitioned
// leader would block this segment group's shared compact-or-cleanup goroutine —
// and shutdown — indefinitely, since the sweep runs outside the
// shouldAbort-bridged part of the pass.
const editOpsSweepTimeout = 15 * time.Second

// cleanupOnceEditOps drives cleanup from the edit-ops pending set, rewriting ONE
// pending segment per pass through the transformer, marking it done on success
// and bumping/quarantining on failure. handled is false (so the caller falls back
// to the default heuristic) only when there are no pending segments.
//
// One-segment-per-pass is deliberate: compaction and cleanup share this segment
// group's single compact-or-cleanup goroutine, so draining the whole pending set
// in one pass would starve compaction. Returning after one segment (cleaned=true
// re-runs the cycle promptly while work remains) lets the two interleave.
//
// Rows are marked done ONLY for ops the pass's transformer was built from
// (builtOps membership, mirroring RecordCompaction): an op whose factory is
// not registered in this binary (mixed-version cluster) contributes nothing
// to the rewrite, so clearing its row would drain its pending set without
// stripping — the drop would finalize with the data intact. Such rows stay
// pending until a binary with the factory processes them. The
// rewrite -> replaceSegment -> markRowsDone sequence is not one transaction, but
// it is crash-safe: cleanup keeps the segment ID, so a crash after replaceSegment
// leaves a stripped segment under the same ID with stale pending rows that the
// next pass re-cleans idempotently (no S8-style orphaning onto a renamed output).
func (c *segmentCleanerCommon) cleanupOnceEditOps(shouldAbort cyclemanager.ShouldAbortCallback,
) (cleaned bool, handled bool, err error) {
	sweepCtx, sweepCancel := context.WithTimeout(context.Background(), editOpsSweepTimeout)
	c.sg.editOps.SweepOrphans(sweepCtx)
	sweepCancel()

	pending, err := c.sg.editOps.AllPending()
	if err != nil {
		return false, true, fmt.Errorf("load pending edit-op segments: %w", err)
	}
	if len(pending) == 0 {
		return false, false, nil
	}

	transformer, builtOps, err := c.sg.editOps.BuildCurrentTransformer()
	if err != nil {
		return false, true, err
	}
	built := make(map[string]struct{}, len(builtOps))
	for _, op := range builtOps {
		built[op.ID] = struct{}{}
	}
	if transformer == nil {
		// Pending rows but no transformer to apply. Not a normal path: it means
		// orphan rows (an op deleted between AllPending and the build, before
		// Reconcile pruned them) or no builder wired. Skip rather than
		// passthrough-rewrite + markRowsDone, which would silently complete a drop
		// without stripping; Reconcile / a later pass resolves it. Logged because
		// it is unexpected.
		c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
			Warn("edit-ops cleanup: pending rows but no active transformer; skipping pass")
		return false, true, nil
	}

	if shouldAbort() {
		return false, true, nil
	}

	// Group rows per segment (preserving AllPending order) so each segment is
	// rewritten once even when several ops have it pending — the transformer
	// already covers all ops. Only ONE segment is processed per pass (see the
	// starvation note above); groups whose segment is absent from the live set
	// are skipped on the way, never completed.
	bySegment := map[string][]PendingSegment{}
	var segmentOrder []string
	for _, p := range pending {
		if _, ok := bySegment[p.SegmentID]; !ok {
			segmentOrder = append(segmentOrder, p.SegmentID)
		}
		bySegment[p.SegmentID] = append(bySegment[p.SegmentID], p)
	}

	for _, segID := range segmentOrder {
		rows := bySegment[segID]
		// Only rows of ops the transformer was built from can be completed by
		// this pass (see the godoc). A segment with NO such row is skipped
		// outright: rewriting it would strip nothing and mark nothing done —
		// reported as progress, that is an endless full rewrite of the same
		// segment on every prompt re-run, starving built-op rows on later
		// segments. warnMissingTransformers already surfaces the state.
		var strippedRows []PendingSegment
		for _, row := range rows {
			if _, ok := built[row.OpID]; ok {
				strippedRows = append(strippedRows, row)
			}
		}
		if len(strippedRows) == 0 {
			continue
		}
		idx, tmpPath, found, cerr := c.cleanPendingSegmentToTmp(segID, transformer, shouldAbort)
		if cerr != nil {
			if errors.Is(cerr, errCleanupWaitsForCount) {
				return false, true, nil
			}
			if errors.Is(cerr, errCleanupPaused) || errors.Is(cerr, errCleanupAborted) {
				// Memory pressure (pause) or a cycle-manager abort (e.g. shutdown):
				// stop without bumping attempts so a transient pause/abort can't push a
				// healthy segment toward quarantine. The heuristic path keeps no attempt
				// counter, so this matches its free-retry behaviour.
				c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
					Warnf("edit-ops cleanup interrupted before completing segment %q (not counted as a failed attempt): %v", segID, cerr)
				return false, true, nil
			}
			// The ONLY place this cause is surfaced. It is not returned (the
			// pass reports no error, so the retry budget rather than the cycle
			// decides what happens next) and the copy recorded on the row is
			// reset by the next round's requeue. Without this line a drop that
			// stalls on a quarantined segment reports which segment and never
			// why.
			c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
				Warnf("edit-ops cleanup failed to rewrite segment %q (attempt %d of %d before quarantine): %v",
					segID, strippedRows[0].Attempts+1, maxCleanupAttempts, cerr)
			// Only the rows this pass was working for accrue the failure;
			// factory-less rows must not drift toward quarantine over
			// rewrites that never ran their transform.
			if e := c.bumpOrQuarantine(strippedRows, cerr); e != nil {
				return false, true, e
			}
			return false, true, nil
		}
		if !found {
			// A pending row for a segment absent from the live set. NEVER mark it
			// done: compaction and cleanup are serialized on this group's single
			// goroutine and RecordCompaction migrates rows transactionally, so this
			// is not a concurrent merge's leftover — it means the live set is being
			// dismantled under us (shard shutdown mid-pass, reachable since tenant
			// deactivation stopped waiting for cleanups) or the row is stale after
			// a crash. Marking it done would drain the op's pending set and let the
			// drop finalize without stripping this segment's data. Skip it; the
			// load-time Recover prunes rows for segments truly gone from disk.
			c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
				Warnf("edit-ops cleanup: pending segment %q is not in the live set; skipping it, NOT marking it done", segID)
			continue
		}

		// idx still points at segID. Safe today only because compaction and cleanup
		// are serialized on this segment group's single goroutine and flush is
		// append-only, so no index-shifting op interleaves between the consistent view
		// in cleanPendingSegmentToTmp and this swap. Re-validate by ID so a future
		// scheduling change (e.g. moving cleanup to its own cycle) fails loudly here
		// instead of swapping the wrong segment.
		if !c.sg.segmentAtPositionHasID(idx, segID) {
			return false, true, fmt.Errorf(
				"edit-ops cleanup: segment at position %d is no longer %q; aborting swap", idx, segID)
		}
		// The tmp file is already synced and closed; until switchOnDisk commits it
		// is still a discardable copy, and leaving it behind would let a later init
		// rename it onto a live segment name.
		committed := false
		if _, e := c.sg.replaceSegment(idx, tmpPath, func() { committed = true }); e != nil {
			if !committed {
				if removeErr := os.Remove(tmpPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
					e = errors.Join(e, fmt.Errorf("remove new segment file %q: %w", tmpPath, removeErr))
				}
			}
			return false, true, fmt.Errorf("replace cleaned segment: %w", e)
		}
		if kept := len(rows) - len(strippedRows); kept > 0 {
			c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
				Warnf("edit-ops cleanup: segment %q rewritten, but %d row(s) belong to ops with no registered transformer; keeping them pending", segID, kept)
		}
		if e := c.markRowsDone(strippedRows); e != nil {
			return true, true, e
		}
		return true, true, nil
	}
	return false, true, nil
}

// cleanPendingSegmentToTmp locates the segment by id and rewrites it (minus keys
// shadowed by newer segments, transformer applied) into a .tmp file. found is
// false when the segment is no longer in the live segment set (merged away by a
// concurrent compaction); idx is consumed by replaceSegment. Returns
// errCleanupPaused if memory pressure should pause the pass before the rewrite.
func (c *segmentCleanerCommon) cleanPendingSegmentToTmp(segID string,
	transformer valueTransformer, shouldAbort cyclemanager.ShouldAbortCallback,
) (idx int, tmpPath string, found bool, err error) {
	segments, release := c.sg.getConsistentViewOfSegments()
	defer release()

	idx = emptyIdx
	for i, seg := range segments {
		if segmentID(seg.getPath()) == segID {
			idx = i
			break
		}
	}
	if idx == emptyIdx {
		return emptyIdx, "", false, nil
	}
	if err := c.sg.cleanupWaitsForCount(segments); err != nil {
		return emptyIdx, "", false, err
	}

	// Mirror the heuristic path's OOM guard: a rewrite produces a full copy of the
	// segment, so under memory pressure pause the pass (errCleanupPaused) rather
	// than push the system further. A pause must not count as a failed attempt.
	if c.sg.allocChecker != nil {
		if err := c.sg.allocChecker.CheckAlloc(cleanupAllocCheckBytes); err != nil {
			return emptyIdx, "", false, errCleanupPaused
		}
	}

	oldSegment := segments[idx]
	tmpPath = cleanedSegmentTmpPath(oldSegment)

	file, err := os.Create(tmpPath)
	if err != nil {
		return emptyIdx, "", false, err
	}

	// The last segment has no newer segments to shadow it; it is rewritten
	// purely to apply the transformer.
	var keyExists keyExistsOnUpperSegmentsFunc
	if idx >= len(segments)-1 {
		keyExists = func([]byte) (bool, error) { return false, nil }
	} else {
		keyExists = c.sg.makeKeyExistsOnUpperSegments(segments, idx+1, len(segments)-1)
	}

	cleaner := newSegmentCleanerReplace(file, oldSegment.newCursor(), keyExists,
		oldSegment.getLevel(), oldSegment.getSecondaryIndexCount(),
		c.sg.enableChecksumValidation, transformer)
	// Every failure past this point leaves a partial .tmp on disk. The caller
	// gets no path back, so it cannot compensate — and the biggest reason to be
	// here is ENOSPC, where the orphan is as large as the free space that ran
	// out and the retry needs that space back. Remove it on the way out.
	discardPartial := func(cause error) error {
		if rmErr := os.Remove(tmpPath); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			c.sg.logger.WithField("action", "lsm_cleanup_editops").WithField("path", c.sg.dir).
				Warnf("could not remove partial cleaned segment %q after a failed rewrite: %v", tmpPath, rmErr)
		}
		return cause
	}
	if err := cleaner.do(shouldAbort); err != nil {
		file.Close()
		return emptyIdx, "", false, discardPartial(err)
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return emptyIdx, "", false, discardPartial(fmt.Errorf("fsync cleaned segment file: %w", err))
	}
	if err := file.Close(); err != nil {
		return emptyIdx, "", false, discardPartial(fmt.Errorf("close cleaned segment file: %w", err))
	}

	return idx, tmpPath, true, nil
}

// cleanedSegmentTmpPath names the file cleanupOnce and cleanPendingSegmentToTmp
// rewrite seg into, so replaceSegment renames it over seg's own .db. A name built
// from writeSegmentInfoIntoFileName would leave the old .db to load on restart.
func cleanedSegmentTmpPath(seg Segment) string {
	return seg.getPath() + ".tmp"
}

func (c *segmentCleanerCommon) markRowsDone(rows []PendingSegment) error {
	for _, p := range rows {
		if err := c.sg.editOps.MarkSegmentDone(p.OpID, p.SegmentID); err != nil {
			return err
		}
	}
	return nil
}

// bumpOrQuarantine records a failed rewrite for each op that had the segment
// pending, quarantining it once it has failed maxCleanupAttempts times (C6).
func (c *segmentCleanerCommon) bumpOrQuarantine(rows []PendingSegment, cause error) error {
	for _, p := range rows {
		if err := c.sg.editOps.BumpAttempt(p.OpID, p.SegmentID, cause); err != nil {
			return err
		}
		if p.Attempts+1 >= maxCleanupAttempts {
			if err := c.sg.editOps.Quarantine(p.OpID, p.SegmentID); err != nil {
				return err
			}
		}
	}
	return nil
}

type onCompletedFunc func(size int64) error

// ================================================================

type keyExistsOnUpperSegmentsFunc func(key []byte) (bool, error)

func (sg *SegmentGroup) makeKeyExistsOnUpperSegments(segments []Segment, startIdx, lastIdx int) keyExistsOnUpperSegmentsFunc {
	var upperSegments []Segment
	if startIdx <= lastIdx {
		upperSegments = segments[startIdx : lastIdx+1]
	} else {
		upperSegments = make([]Segment, startIdx-lastIdx+1)
		for i := lastIdx; i <= startIdx; i++ {
			upperSegments[startIdx-i] = segments[i]
		}
	}

	return func(key []byte) (bool, error) {
		for i := range upperSegments {
			exists, err := upperSegments[i].indexContainsKey(key)
			if errors.Is(err, lsmkv.ErrCorruptIndex) {
				// answering "superseded" drops the row, so skip a segment that cannot
				// say: the row survives a cleanup it might not have needed, rather than
				// the run reclaiming nothing until the segment is repaired
				continue
			}
			if err != nil {
				return false, err
			}
			if exists {
				return true, nil
			}
		}
		return false, nil
	}
}

func (sg *SegmentGroup) replaceSegment(segmentPos int, tmpSegmentPath string,
	onCommitted func(),
) (*segment, error) {
	sg.maintenanceLock.RLock()
	paths := make([]string, len(sg.segments))
	for i, seg := range sg.segments {
		paths[i] = seg.getPath()
	}
	sg.maintenanceLock.RUnlock()
	if err := sg.extendCleanupReach(paths...); err != nil {
		return nil, err
	}

	count, err := sg.sumCountNetAdditions([]int{segmentPos})
	if err != nil {
		return nil, fmt.Errorf("precompute segment meta: %w", err)
	}
	newSegment, err := sg.preinitializeNewSegment(tmpSegmentPath, count)
	if err != nil {
		return nil, fmt.Errorf("precompute segment meta: %w", err)
	}

	replacer := newSegmentReplacer(sg, segmentPos, segmentPos, newSegment)
	_, oldSegment, err := replacer.switchOnDisk(onCommitted)
	if err != nil {
		return nil, fmt.Errorf("replace cleaned segment on disk: %w", err)
	}

	if err := replacer.switchInMemory(); err != nil {
		return nil, fmt.Errorf("replace cleaned segment (blocking): %w", err)
	}

	sg.addSegmentsToAwaitingDrop(oldSegment)

	return newSegment, nil
}
