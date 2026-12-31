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
	stderrors "errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/diskio"
)

func newSegmentReplacer(sg *SegmentGroup, oldLeftPos, oldRightPos int, newSeg Segment) *segmentReplacer {
	return &segmentReplacer{
		sg:                   sg,
		replaceSingleSegment: oldLeftPos == oldRightPos,
		oldLeftPos:           oldLeftPos,
		oldRightPos:          oldRightPos,
		newSeg:               newSeg,
	}
}

type segmentReplacer struct {
	sg                        *SegmentGroup
	replaceSingleSegment      bool
	oldLeftPos, oldRightPos   int
	oldLeftPath, oldRightPath string
	newSeg                    Segment
}

const replaceSegmentWarnThreshold = 300 * time.Millisecond

// switchOnDisk performs the segment switch on disk without affecting the
// currently running app. Therefore it is non-blocking to the current
// application. The in-memory switch has to be done separately.
//
// onCommitted is called once the switch starts marking old files, after which
// the new segment file is the only copy of the data and must not be discarded.
func (sr *segmentReplacer) switchOnDisk(onCommitted func()) (_, _ Segment, err error) {
	var leftSegment, rightSegment Segment
	var leftSegID, rightSegID string

	sr.sg.maintenanceLock.RLock()
	if !sr.replaceSingleSegment {
		leftSegment = sr.sg.segments[sr.oldLeftPos]
	}
	rightSegment = sr.sg.segments[sr.oldRightPos]
	sr.sg.maintenanceLock.RUnlock()

	// after the reads so a panic there still discards the new file, above both
	// arms so neither can start marking without it
	onCommitted()

	defer func() {
		if err != nil {
			err = stderrors.Join(err, sr.newSeg.close())
			sr.sg.stopMaintenance(err)
		}
	}()

	if sr.replaceSingleSegment {
		// In-place cleanup switch: the rewritten segment has the same canonical
		// name as the old one, so stripTmpExtensions renames the new .db.tmp
		// atomically onto the old .db — the canonical .db always names a complete
		// segment, so a crash can never leave it missing. Only the old sidecars
		// are marked for deletion (they no longer match the cleaned data); the
		// fsync makes those marks durable before the overwrite so a stale bloom
		// filter can't survive paired with the new .db. The old inode stays alive
		// for active readers via mmap/fd and is freed on close().
		if err := rightSegment.markForDeletionExceptSegment(); err != nil {
			return nil, nil, errors.Wrap(err, "mark old sidecars for deletion")
		}
		sr.oldRightPath = rightSegment.getPath()
		rightSegID = segmentID(sr.oldRightPath)

		if err := diskio.Fsync(filepath.Dir(sr.oldRightPath)); err != nil {
			return nil, nil, fmt.Errorf("fsync segment dir before in-place swap: %w", err)
		}

		if err := sr.newSeg.stripTmpExtensions(leftSegID, rightSegID); err != nil {
			return nil, nil, fmt.Errorf("strip .tmp extensions of new segment: %w", err)
		}

		return leftSegment, rightSegment, nil
	}

	if err := leftSegment.markForDeletion(); err != nil {
		return nil, nil, errors.Wrap(err, "drop disk segment")
	}
	sr.oldLeftPath = leftSegment.getPath()
	leftSegID = segmentID(sr.oldLeftPath)

	if err := rightSegment.markForDeletion(); err != nil {
		return nil, nil, errors.Wrap(err, "drop disk segment")
	}
	sr.oldRightPath = rightSegment.getPath()
	rightSegID = segmentID(sr.oldRightPath)

	// the old segments have been deleted, we can now safely remove the .tmp
	// extension from the new segment itself and the pre-computed files which
	// carried the name of the second old segment
	if err := sr.newSeg.stripTmpExtensions(leftSegID, rightSegID); err != nil {
		return nil, nil, fmt.Errorf("strip .tmp extensions of new segment: %w", err)
	}

	return leftSegment, rightSegment, nil
}

// stopMaintenance stops compaction and cleanup after a switch failed midway:
// sg.segments no longer matches the disk, and a compaction's .tmp may be the
// only copy of a source segment. The next load resolves what the switch left.
func (sg *SegmentGroup) stopMaintenance(err error) {
	if sg.maintenanceStopped.CompareAndSwap(false, true) {
		sg.logger.WithField("action", "lsm_compaction").WithField("path", sg.dir).
			Errorf("segment switch failed midway, compaction and cleanup stop until the bucket is reloaded: %v", err)
	}
}

func (sr *segmentReplacer) switchInMemory() error {
	start := time.Now()

	sr.sg.maintenanceLock.Lock()
	if time.Since(start) > 100*time.Millisecond {
		sr.sg.logger.WithField("duration", time.Since(start)).
			Debug("compaction took more than 100ms to acquire maintenance lock")
	}
	defer sr.sg.maintenanceLock.Unlock()

	sr.sg.segments[sr.oldRightPos] = sr.newSeg
	if !sr.replaceSingleSegment {
		sr.sg.segments = append(sr.sg.segments[:sr.oldLeftPos], sr.sg.segments[sr.oldLeftPos+1:]...)
	}

	sr.observeReplaceDuration(start)
	return nil
}

func (sr *segmentReplacer) observeReplaceDuration(start time.Time) {
	// observe duration - warn if it took too long
	took := time.Since(start)
	fields := sr.sg.logger.WithFields(logrus.Fields{
		"action":        "lsm_replace_segments_blocking",
		"segment_index": sr.oldLeftPos,
		"path_left":     sr.oldLeftPath,
		"path_right":    sr.oldRightPath,
		"took":          took,
	})
	msg := fmt.Sprintf("replacing segments took %s", took)
	if took > replaceSegmentWarnThreshold {
		fields.Warn(msg)
	} else {
		fields.Debug(msg)
	}
}
