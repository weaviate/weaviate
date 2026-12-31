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
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/usecases/byteops"
)

// ErrInvalidChecksum indicates that the read file should not be trusted. For
// any pre-computed data this is a recoverable issue, as the data can simply be
// re-computed at read-time.
var ErrInvalidChecksum = errors.New("invalid checksum")

// canRecomputeSidecar reports whether a failed load of a bloom filter, count net
// additions or metadata file can be resolved by computing it again: the file is
// corrupt, or it is gone even though the file list said it exists.
func canRecomputeSidecar(err error) bool {
	return errors.Is(err, ErrInvalidChecksum) || errors.Is(err, fs.ErrNotExist)
}

const CountNetAdditionsFileSuffix = ".cna"

// existOnLowerSegments is a simple function that can be passed at segment
// initialization time to check if any of the keys are truly new or previously
// seen. This can in turn be used to build up the net count additions. The
// reason this is abstract:
type existsOnLowerSegmentsFn func(key []byte) (bool, error)

func (s *segment) countNetPath() string {
	return s.buildPath("%s.cna")
}

const netAdditionsOutputBufferSize = 10e6

var netAdditionsBufferPool = sync.Pool{
	New: func() any {
		buf := make([]byte, netAdditionsOutputBufferSize)
		return &buf
	},
}

// errCountUnknown is the error of a count that could not be computed. The count
// returned with it is an upper bound: a key that could not be looked up counts
// as new. Only the exact Count fails on it.
var errCountUnknown = errors.New("object count unknown")

// errCountAborted is the error of a count that exists stopped, see abortable.
var errCountAborted = errors.New("object count aborted")

// abortable makes exists fail with errCountAborted once abort turns true,
// sampled every 128 lookups.
func abortable(exists existsOnLowerSegmentsFn, abort func() bool) existsOnLowerSegmentsFn {
	if abort == nil {
		return exists
	}
	n := 0
	return func(key []byte) (bool, error) {
		if n++; n%128 == 1 && abort() {
			return false, errCountAborted
		}
		return exists(key)
	}
}

// computeNetAdditions fails with errCountUnknown if exists cannot answer for
// any key, and stops with errCountAborted.
func (s *segment) computeNetAdditions(exists existsOnLowerSegmentsFn) (int, error) {
	var lookupErr error
	unanswered := 0
	countNet := 0
	var extr *bufferedKeyAndTombstoneExtractor
	cb := func(key []byte, tombstone bool) {
		existedOnPrior, err := exists(key)
		if errors.Is(err, errCountAborted) {
			extr.stopped = true
			return
		}
		if err != nil {
			lookupErr = err
			unanswered++
			existedOnPrior = false
		}

		if tombstone && existedOnPrior {
			countNet--
		}

		if !tombstone && !existedOnPrior {
			countNet++
		}
	}

	// a chunked replay builds one segment per chunk, so without the pool a run of
	// a hundred drops a gigabyte on the startup path chunking exists to keep quiet.
	// The buffer goes back only after do returns, which is after the last callback.
	buf := netAdditionsBufferPool.Get().(*[]byte)
	defer netAdditionsBufferPool.Put(buf)

	extr = newBufferedKeyAndTombstoneExtractor(s.contents, s.dataStartPos,
		s.dataEndPos, *buf, s.secondaryIndexCount, cb)
	extr.do()
	if extr.stopped {
		return 0, fmt.Errorf("count %s: %w", s.path, errCountAborted)
	}

	if lookupErr != nil {
		return countNet, fmt.Errorf("%w, %d keys could not be looked up in the lower segments, last error: %w",
			errCountUnknown, unanswered, lookupErr)
	}
	return countNet, nil
}

// initNetAdditions reports false, rather than failing a flush whose commit log
// is already gone, for a count it could not compute. That count stays unknown,
// so Count fails, and must not be persisted, so the next load computes it again.
func (s *segment) initNetAdditions(exists existsOnLowerSegmentsFn, precomputed *int) (ok bool) {
	if precomputed != nil {
		s.countNetAdditions = *precomputed
		return true
	}
	if s.countShifted {
		s.countNetAdditionsErr = errCountShifted
		return false
	}
	s.countNetAdditions, s.countNetAdditionsErr = s.computeNetAdditions(exists)
	if s.countNetAdditionsErr != nil {
		s.logger.WithField("path", s.path).
			Errorf("Count fails until the count is computed again: %v", s.countNetAdditionsErr)
		return false
	}
	return true
}

func (s *segment) initCountNetAdditions(exists existsOnLowerSegmentsFn, overwrite bool, precomputedCNAValue *int, existingFilesList map[string]int64) error {
	if s.strategy != segmentindex.StrategyReplace {
		// replace is the only strategy that supports counting
		return nil
	}

	path := s.countNetPath()

	loadFromDisk, err := fileExistsInList(existingFilesList, filepath.Base(path))
	if err != nil {
		return err
	}
	if loadFromDisk {
		if overwrite {
			err := os.Remove(path)
			if err != nil {
				return fmt.Errorf("delete existing net additions counter %s: %w", path, err)
			}
		} else {
			err = s.loadCountNetFromDisk()
			if err == nil {
				return nil
			}

			if !canRecomputeSidecar(err) {
				return err
			}

			// now continue re-calculating
		}
	}

	if !s.initNetAdditions(exists, precomputedCNAValue) {
		return nil
	}

	if err := s.storeCountNetOnDisk(); err != nil {
		return fmt.Errorf("store count net additions on disk: %w", err)
	}
	s.metaPaths = append(s.metaPaths, path)

	return nil
}

func (s *segment) storeCountNetOnDisk() error {
	return storeCountNetOnDisk(s.countNetPath(), s.countNetAdditions, s.observeMetaWrite)
}

// setCountNetAdditions sets the count the segment group computed for a segment
// whose count is shifted or unknown, with the error it computed it with. Only an
// exact count is stored: it goes into the .cna file, so a .metadata file the
// count could not be read from is removed.
func (s *segment) setCountNetAdditions(count int, countErr error) error {
	s.countLock.Lock()
	s.countNetAdditions, s.countNetAdditionsErr = count, countErr
	s.countLock.Unlock()
	if countErr != nil {
		return nil
	}
	if err := storeCountNetOnDisk(s.countNetPath(), count, s.observeMetaWrite); err != nil {
		return fmt.Errorf("store count net additions on disk: %w", err)
	}
	if err := os.Remove(s.metadataPath()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove unreadable metadata: %w", err)
	}
	return nil
}

// errCountShifted is the error of a count that cannot be computed alone: a
// cleanup dropped rows below the segment that its count was computed over.
var errCountShifted = errors.New("count shifted by a cleanup, it is computed with the other segments at load")

// cleanupReachFileName holds the cleanup reach: the newest segment ID whose
// count a cleanup may have shifted. A cleanup drops rows of a segment that newer
// segments hold, and keeps its count, so the counts still add up. A count
// computed again against the segments below would miss the dropped rows, so
// segments up to the reach are only counted together.
const cleanupReachFileName = "cleanup.reach"

// loadCleanupReach reads the cleanup reach from the files of a bucket. It also
// reaches every segment that has a count: an older version cleans without
// raising the reach, and a copy may lack the file. A segment flushed at
// shutdown has no count yet, so it still counts alone.
func loadCleanupReach(dir string, files map[string]int64) (int64, error) {
	var reach int64
	if _, ok := files[cleanupReachFileName]; ok {
		data, err := loadWithChecksum(filepath.Join(dir, cleanupReachFileName), 12, nil)
		if err == nil {
			reach = int64(binary.LittleEndian.Uint64(data[0:8]))
		} else if !canRecomputeSidecar(err) {
			return 0, fmt.Errorf("read cleanup reach: %w", err)
		}
	}

	for name := range files {
		if ext := filepath.Ext(name); !strings.HasPrefix(name, "segment-") ||
			(ext != CountNetAdditionsFileSuffix && ext != ".metadata") {
			continue
		}
		if id, err := strconv.ParseInt(segmentID(name), 10, 64); err == nil && id > reach {
			reach = id
		}
	}
	return reach, nil
}

// storeCleanupReach persists reach before the switch that shifts the counts, so
// a crash during the switch leaves them reached.
func storeCleanupReach(dir string, reach int64) error {
	path := filepath.Join(dir, cleanupReachFileName)
	tmp := path + ".tmp"
	if err := storeCountNetOnDisk(tmp, int(reach), nil); err != nil {
		return fmt.Errorf("write cleanup reach: %w", err)
	}
	if err := diskio.Fsync(tmp); err != nil {
		return fmt.Errorf("fsync cleanup reach: %w", err)
	}
	if err := diskio.RenameAndSync(tmp, path); err != nil {
		return fmt.Errorf("rename cleanup reach: %w", err)
	}
	return nil
}

func storeCountNetOnDisk(path string, value int, observeWrite diskio.MeteredWriterCallback) error {
	rw := byteops.NewReadWriter(make([]byte, byteops.Uint64Len+byteops.Uint32Len))
	rw.MoveBufferPositionForward(byteops.Uint32Len) // leave space for checksum
	rw.WriteUint64(uint64(value))

	return writeWithChecksum(rw, path, observeWrite)
}

func (s *segment) loadCountNetFromDisk() error {
	data, err := loadWithChecksum(s.countNetPath(), 12, s.metrics.ReadObserver("netAdditions"))
	if err != nil {
		return err
	}

	s.countNetAdditions = int(binary.LittleEndian.Uint64(data[0:8]))

	return nil
}

// ReadCountNetAdditionsFile reads a .cna file and returns the count net additions value
// Returns (count, nil) if successful, (0, error) if the file is invalid or corrupted
func ReadCountNetAdditionsFile(path string) (int64, error) {
	data, err := loadWithChecksum(path, 12, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to read .cna file: %w", err)
	}

	// Extract count value (first 8 bytes, uint64 little-endian)
	count := int64(binary.LittleEndian.Uint64(data[0:8]))

	return count, nil
}
