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
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringsetrange"

	"github.com/pkg/errors"

	"github.com/bits-and-blooms/bloom/v3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/entities/diskio"
	"github.com/weaviate/weaviate/entities/inverted"
	"github.com/weaviate/weaviate/entities/lsmkv"
	"github.com/weaviate/weaviate/entities/schema"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/mmap"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

type Segment interface {
	getPath() string
	setPath(path string)
	getStrategy() segmentindex.Strategy
	getSecondaryIndexCount() uint16
	getLevel() uint16
	Size() int64
	setSize(size int64)
	incRef()
	decRef()
	getRefs() int

	indexSize() int
	payloadSize() int
	close() error
	dropMarked() error
	get(key []byte) ([]byte, error)
	exists(key []byte) error
	getBySecondary(pos int, key []byte, buffer []byte) ([]byte, []byte, []byte, error)
	getCollection(key []byte) ([]value, error)
	getCollectionBytes(key []byte) ([][]byte, error)
	getInvertedData() *segmentInvertedData
	isLoaded() bool
	markForDeletion() error
	markForDeletionExceptSegment() error
	stripTmpExtensions(leftSegmentID, rightSegmentID string) error
	MergeTombstones(other *sroar.Bitmap) (*sroar.Bitmap, error)
	newCollectionCursor() innerCursorCollection
	newCollectionCursorReusable() *segmentCursorCollectionReusable
	newCursor() innerCursorReplaceAllKeys
	newReplaceCursorReusable() *segmentCursorReplaceReusable
	newReplaceCursorDigestReusable(valuePrefixLen int) *segmentCursorReplaceReusable
	newCursorWithSecondaryIndex(pos int) *segmentCursorReplace
	newMapCursor() innerCursorMap
	newNodeReader(offset nodeOffset, operation string) (*nodeReader, error)
	// targeted-scan support (bucket_targeted_scan.go): index walk, index split
	// for weighted task sizing, and a byte-range read that is zero-copy in mmap
	// mode and fills *buf (grown in place as needed) via pread otherwise.
	scanIndexNodes(from, to int, fn func(n segmentNodeRange) error) error
	indexNodeSplits(parts int) [][2]int
	readRange(offset nodeOffset, operation string, buf *[]byte) ([]byte, error)
	newRoaringSetCursor() roaringset.SegmentCursor
	newRoaringSetRangeCursor() roaringsetrange.SegmentCursor
	newRoaringSetRangeReader() roaringsetrange.InnerReader
	quantileKeys(q int) [][]byte
	ReadOnlyTombstones() (*sroar.Bitmap, error)
	replaceStratParseData(in []byte) ([]byte, []byte, error)
	roaringSetGet(key []byte, h inverted.BloomHash, bitmapBufPool roaringset.BitmapBufPool) (*sroar.Bitmap, func(), error)
	roaringSetMergeWith(key []byte, h inverted.BloomHash, additions *sroar.Bitmap, bitmapBufPool roaringset.BitmapBufPool, maxConc int) error

	// map/bmw specific
	getInvertedNodeAndDocCount(key []byte) (segmentindex.Node, uint64, bool)
	getPropertyLengths() (map[uint64]uint32, error)
	isPropertyLengthsLoaded() bool
	freePropertyLengths()
	propLengthsView() (propLengthsView, error)
	newInvertedCursorReusable() *segmentCursorInvertedReusable
	newSegmentBlockMax(node *segmentindex.Node, key []byte, queryTermIndex int, idf float64, propertyBoost float32, tombstones, memTombstones *sroar.Bitmap, filterDocIds helpers.AllowList, averagePropLength float64, config schema.BM25Config) *SegmentBlockMax

	// replace specific
	getCountNetAdditions() (int, error)
	computeNetAdditions(exists existsOnLowerSegmentsFn) (int, error)
	setCountNetAdditions(count int, countErr error) error
	// indexContainsKey reports whether this segment holds an entry for the key,
	// live or tombstoned — not whether the key is live. Callers deciding what a
	// newer segment supersedes want exactly that: a tombstone hides a lower
	// segment's row just as a value does.
	indexContainsKey(key []byte) (bool, error)
}

type segment struct {
	path                string
	metaPaths           []string
	level               uint16
	secondaryIndexCount uint16
	version             uint16
	segmentStartPos     uint64
	segmentEndPos       uint64
	dataStartPos        uint64
	dataEndPos          uint64
	contents            []byte
	contentFile         *os.File
	strategy            segmentindex.Strategy
	index               diskIndex
	secondaryIndices    []diskIndex
	logger              logrus.FieldLogger
	metrics             *Metrics
	size                int64
	readFromMemory      bool
	unMapContents       bool

	useBloomFilter        bool // see bucket for more datails
	bloomFilter           *bloom.BloomFilter
	secondaryBloomFilters []*bloom.BloomFilter

	// the net addition this segment adds with respect to all previous segments
	calcCountNetAdditions bool // see bucket for more datails
	countNetAdditions     int
	countNetAdditionsErr  error      // set when countNetAdditions could not be computed
	countLock             sync.Mutex // guards the count once the segment is in use, see setCountNetAdditions
	countShifted          bool       // the count is not computed alone, see cleanupReachFileName

	invertedHeader *segmentindex.HeaderInverted
	invertedData   *segmentInvertedData

	observeMetaWrite diskio.MeteredWriterCallback // used for precomputing meta (cna + bloom)
	refCount         atomic.Int64

	deleteMarkerSuffix string

	// corruptIndexReportOnce keeps one unreadable segment to one log line, spent by
	// whichever of its indexes fails first.
	corruptIndexReportOnce sync.Once

	// set when the .db was overwritten in place by a newer segment, so drop must
	// not look for a ".deleteme" copy of it. See markForDeletionExceptSegment.
	segmentFileSuperseded bool
}

// diskIndex is the segment's view of its on-disk search tree. Its lookups report
// an absent key as lsmkv.NotFound and Contains as (false, nil); any other error
// means the index could not be read, and taking it for absence drops keys the
// segment still holds.
//
// Seek and Next answer with a Node where offsets alone will not do, and are kept
// for that shape whether or not this repository reaches for them.
type diskIndex interface {
	// Get return lsmkv.NotFound in case no node can be found
	Get(key []byte) (segmentindex.Node, error)

	// GetOffsets returns only the payload position (start, end) of the
	// matching node; prefer it on hot paths that never read Node.Key.
	GetOffsets(key []byte) (start, end uint64, err error)

	// Seek returns lsmkv.NotFound in case the seek value is larger than
	// the highest value in the collection, otherwise it returns the next highest
	// value (or the exact value if present)
	Seek(key []byte) (segmentindex.Node, error)

	// SeekOffsets returns only the payload position (start, end) of the node
	// Seek would return; prefer it where Node.Key is not read.
	SeekOffsets(key []byte) (start, end uint64, err error)

	// Next returns the node holding the smallest key strictly greater than key,
	// or lsmkv.NotFound past the highest key.
	Next(key []byte) (segmentindex.Node, error)

	// AllKeys in no specific order, e.g. for building a bloom filter
	AllKeys() ([][]byte, error)

	// Size of the index in bytes
	Size() int

	QuantileKeys(q int) [][]byte

	// KeyCount returns the number of keys without allocating
	KeyCount() int

	// ForEachKey iterates over all keys without allocating a slice.
	// The key passed to fn is a subslice of the underlying data and must not
	// be retained or modified by the caller.
	ForEachKey(fn func(key []byte))

	// ForEachNodeInRange walks the serialized nodes packed in data[from:to) —
	// on-disk order, not key order — without allocating. The key passed to fn is
	// a subslice of the underlying data, valid only for the duration of fn.
	ForEachNodeInRange(from, to int, fn func(key []byte, start, end uint64) error) error

	// SplitNodeRanges returns node-aligned [from,to) byte ranges partitioning the
	// whole index into at most parts pieces of roughly equal byte size, for use
	// with ForEachNodeInRange.
	SplitNodeRanges(parts int) [][2]int

	// Contains reports whether key is present, without materializing it. An
	// absent key is (false, nil); an unreadable index is (false, err).
	Contains(key []byte) (bool, error)
}

type segmentConfig struct {
	mmapContents                 bool
	useBloomFilter               bool
	calcCountNetAdditions        bool
	overwriteDerived             bool
	enableChecksumValidation     bool
	sequentialAccess             bool // hint kernel for sequential read-ahead (export snapshots)
	MinMMapSize                  int64
	allocChecker                 memwatch.AllocChecker
	fileList                     map[string]int64
	precomputedCountNetAdditions *int
	countShifted                 bool
	writeMetadata                bool
	deleteMarkerCounter          int64
	lazyPropertyLengths          *configRuntime.DynamicValue[bool]
}

// newSegment creates a new segment structure, representing an LSM disk segment.
//
// This function is partially copied by a function called preComputeSegmentMeta.
// Any changes made here should likely be made in preComputeSegmentMeta as well,
// and vice versa. This is absolutely not ideal, but in the short time I was able
// to consider this, I wasn't able to find a way to unify the two -- there are
// subtle differences.
func newSegment(path string, logger logrus.FieldLogger, metrics *Metrics,
	existsLower existsOnLowerSegmentsFn, cfg segmentConfig,
) (_ *segment, rerr error) {
	// Every failure gives back what it took, from the defer that recovers: it is
	// the only one that runs once a panic has become rerr. A lazy segment retries
	// newSegment per read, so a leak here repeats per read.
	var file *os.File
	var contents []byte
	var unMapContents bool

	defer func() {
		if p := recover(); p != nil {
			rerr = fmt.Errorf("unexpected error loading segment %q: %v", path, p)
		}
		if rerr == nil {
			return
		}
		if unMapContents {
			mapped := mmap.MMap(contents)
			_ = mapped.Unmap()
		}
		if file != nil {
			file.Close()
		}
	}()

	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}

	if cfg.sequentialAccess {
		// Best-effort: hint the kernel to enable aggressive read-ahead.
		// Errors are ignored — fadvise is purely advisory.
		_ = fadviseSequential(file)
	}

	var size int64
	if cfg.fileList != nil {
		if fileSize, ok := cfg.fileList[file.Name()]; ok {
			size = fileSize
		}
	}

	// fallback to getting the filesize from disk in case it wasn't prefetched (for example, for new segments after compaction)
	if size == 0 {
		fileInfo, err := file.Stat()
		if err != nil {
			return nil, fmt.Errorf("stat file: %w", err)
		}
		size = fileInfo.Size()
	}

	// mmap has some overhead, we can read small files directly to memory
	var allocCheckerErr error

	if size <= cfg.MinMMapSize { // check if it is a candidate for full reading
		if cfg.allocChecker == nil {
			logger.WithFields(logrus.Fields{
				"path":        path,
				"size":        size,
				"minMMapSize": cfg.MinMMapSize,
			}).Info("allocChecker is nil, skipping memory pressure check for new segment")
		} else {
			allocCheckerErr = cfg.allocChecker.CheckAlloc(size) // check if we have enough memory
			if allocCheckerErr != nil {
				logger.Debugf("memory pressure: cannot fully read segment")
			}
		}
	}

	useBloomFilter := cfg.useBloomFilter
	readFromMemory := cfg.mmapContents
	if size > cfg.MinMMapSize || cfg.allocChecker == nil || allocCheckerErr != nil { // mmap the file if it's too large or if we have memory pressure
		contents2, err := mmap.MapRegion(file, int(size), mmap.RDONLY, 0, 0)
		if err != nil {
			return nil, fmt.Errorf("mmap file: %w", err)
		}
		contents = contents2
		unMapContents = true
	} else { // read the file into memory if it's small enough and we have enough memory
		meteredF := diskio.NewMeteredReader(file, diskio.MeteredReaderCallback(metrics.ReadObserver("readSegmentFile")))
		bufio.NewReader(meteredF)
		contents, err = io.ReadAll(meteredF)
		if err != nil {
			return nil, fmt.Errorf("read file: %w", err)
		}
		unMapContents = false
		readFromMemory = true
		useBloomFilter = false
	}
	header, err := segmentindex.ParseHeader(contents[:segmentindex.HeaderSize])
	if err != nil {
		return nil, fmt.Errorf("parse header: %w", err)
	}

	if err := segmentindex.CheckExpectedStrategy(header.Strategy); err != nil {
		return nil, fmt.Errorf("unsupported strategy in segment: %w", err)
	}

	if header.Version >= segmentindex.SegmentV1 && cfg.enableChecksumValidation {
		file.Seek(0, io.SeekStart)
		headerSize := int64(segmentindex.HeaderSize)
		if header.Strategy == segmentindex.StrategyInverted {
			headerSize += int64(segmentindex.HeaderInvertedSize)
		}
		segmentFile := segmentindex.NewSegmentFile(segmentindex.WithReader(file))
		if err := segmentFile.ValidateChecksum(size, headerSize); err != nil {
			return nil, fmt.Errorf("validate segment %q: %w", path, err)
		}
	}

	// PrimaryIndex slices contents on IndexStart, panicking into a recover that
	// reports no sentinel. Checksum validation would have caught it, but it is
	// opt-in and version-gated.
	if header.IndexStart > uint64(len(contents)) {
		return nil, fmt.Errorf("%w: index starts at %d, past the segment (%d bytes)",
			lsmkv.ErrCorruptIndex, header.IndexStart, len(contents))
	}

	primaryIndex, err := header.PrimaryIndex(contents)
	if err != nil {
		return nil, fmt.Errorf("extract primary index position: %w", err)
	}

	// if there are no secondary indices and checksum validation is enabled,
	// we need to remove the checksum bytes from the primary index
	// See below for the same logic if there are secondary indices
	if header.Version >= segmentindex.SegmentV1 && cfg.enableChecksumValidation && header.SecondaryIndices == 0 {
		primaryIndex = primaryIndex[:len(primaryIndex)-segmentindex.ChecksumSize]
	}

	dataStartPos := uint64(segmentindex.HeaderSize)
	dataEndPos := header.IndexStart

	var invertedHeader *segmentindex.HeaderInverted
	if header.Strategy == segmentindex.StrategyInverted {
		invertedHeader, err = segmentindex.LoadHeaderInverted(contents[segmentindex.HeaderSize : segmentindex.HeaderSize+segmentindex.HeaderInvertedSize])
		if err != nil {
			return nil, errors.Wrap(err, "load inverted header")
		}
		dataStartPos = invertedHeader.KeysOffset
		dataEndPos = invertedHeader.TombstoneOffset

		// LoadHeaderInverted checks neither, and these are bytes a cursor parses
		if dataStartPos < segmentindex.HeaderSize+segmentindex.HeaderInvertedSize {
			return nil, fmt.Errorf("%w: key region starts at %d, inside the header",
				lsmkv.ErrCorruptIndex, dataStartPos)
		}
	}

	// a node addresses the data section, and past IndexStart that is the index blob
	if dataEndPos < dataStartPos || dataEndPos > header.IndexStart {
		return nil, fmt.Errorf("%w: data section [%d,%d) ends outside the index at %d",
			lsmkv.ErrCorruptIndex, dataStartPos, dataEndPos, header.IndexStart)
	}

	// built after the inverted header moves them: those nodes address
	// [KeysOffset, TombstoneOffset), not the whole data section
	primaryDiskIndex := segmentindex.NewDiskTreeWithValueBounds(primaryIndex, dataStartPos, dataEndPos)

	stratLabel := header.Strategy.String()
	observeWrite := monitoring.GetMetrics().FileIOWrites.With(prometheus.Labels{
		"strategy":  stratLabel,
		"operation": "segmentMetadata",
	})

	if unMapContents {
		// a map was created, track it
		monitoring.GetMetrics().MmapOperations.With(prometheus.Labels{
			"operation": "mmap",
			"strategy":  stratLabel,
		}).Inc()
	}

	seg := &segment{
		level:                 header.Level,
		path:                  path,
		contents:              contents,
		version:               header.Version,
		secondaryIndexCount:   header.SecondaryIndices,
		segmentStartPos:       header.IndexStart,
		segmentEndPos:         uint64(size),
		strategy:              header.Strategy,
		dataStartPos:          dataStartPos,
		dataEndPos:            dataEndPos,
		index:                 primaryDiskIndex,
		logger:                logger,
		metrics:               metrics,
		size:                  size,
		readFromMemory:        readFromMemory,
		useBloomFilter:        useBloomFilter,
		calcCountNetAdditions: cfg.calcCountNetAdditions,
		countShifted:          cfg.countShifted,
		invertedHeader:        invertedHeader,
		invertedData: &segmentInvertedData{
			tombstones: sroar.NewBitmap(),
		},
		unMapContents:      unMapContents,
		observeMetaWrite:   func(n int64) { observeWrite.Observe(float64(n)) },
		deleteMarkerSuffix: fmt.Sprintf(".%013d%s", cfg.deleteMarkerCounter, DeleteMarkerSuffix),
	}

	// Using pread strategy requires file to remain open for segment lifetime
	if seg.readFromMemory {
		defer file.Close()
	} else {
		seg.contentFile = file
	}

	if seg.secondaryIndexCount > 0 {
		seg.secondaryIndices = make([]diskIndex, seg.secondaryIndexCount)
		for i := range seg.secondaryIndices {
			secondary, err := header.SecondaryIndex(contents, uint16(i))
			if err != nil {
				return nil, fmt.Errorf("get position for secondary index at %d: %w", i, err)
			}
			// if we are on the last secondary index and checksum validation is enabled,
			// we need to remove the checksum bytes from the secondary index
			if header.Version >= segmentindex.SegmentV1 && cfg.enableChecksumValidation && i == int(seg.secondaryIndexCount-1) {
				secondary = secondary[:len(secondary)-segmentindex.ChecksumSize]
			}
			seg.secondaryIndices[i] = segmentindex.NewDiskTreeWithValueBounds(secondary, seg.dataStartPos, seg.dataEndPos)
		}
	}

	metadataRead, err := seg.initMetadata(metrics, cfg.overwriteDerived, existsLower, cfg.precomputedCountNetAdditions, cfg.fileList, cfg.writeMetadata)
	if err != nil {
		return nil, fmt.Errorf("init metadata: %w", err)
	}

	if !metadataRead {
		if seg.useBloomFilter {
			if err := seg.initBloomFilters(metrics, cfg.overwriteDerived, cfg.fileList); err != nil {
				return nil, err
			}
		}
		// a count initMetadata could not compute is not tried again
		if seg.calcCountNetAdditions && seg.countNetAdditionsErr == nil {
			if err := seg.initCountNetAdditions(existsLower, cfg.overwriteDerived, cfg.precomputedCountNetAdditions, cfg.fileList); err != nil {
				return nil, err
			}
		}
	}

	if seg.strategy == segmentindex.StrategyInverted {
		_, err := seg.loadTombstones()
		if err != nil {
			return nil, fmt.Errorf("load tombstones: %w", err)
		}

		if cfg.lazyPropertyLengths.Get() {
			if err := seg.loadPropertyLengthsStats(); err != nil {
				return nil, fmt.Errorf("load property length stats: %w", err)
			}
		} else {
			if err := seg.loadPropertyLengths(); err != nil {
				return nil, fmt.Errorf("load property lengths: %w", err)
			}
		}
	}

	return seg, nil
}

func (s *segment) close() error {
	var munmapErr, fileCloseErr error
	if s.unMapContents {
		m := mmap.MMap(s.contents)
		munmapErr = m.Unmap()
		stratLabel := s.strategy.String()
		monitoring.GetMetrics().MmapOperations.With(prometheus.Labels{
			"operation": "munmap",
			"strategy":  stratLabel,
		}).Inc()
	}
	if s.contentFile != nil {
		fileCloseErr = s.contentFile.Close()
	}

	if munmapErr != nil || fileCloseErr != nil {
		return fmt.Errorf("close segment: munmap: %w, close contents file: %w", munmapErr, fileCloseErr)
	}

	return nil
}

// segmentSidecarExtensions lists the extensions of the files a segment writes beside
// its .db, the same set sidecarPaths builds per-segment paths for.
var segmentSidecarExtensions = []string{".bloom", CountNetAdditionsFileSuffix, MetadataFileSuffix}

// isSegmentSidecarName reports whether a file name is one of those files. It reads
// the extension alone, because what sits before it varies: a secondary bloom
// carries its index, and writeSegmentInfoIntoFileName adds a level and a strategy.
func isSegmentSidecarName(name string) bool {
	return slices.ContainsFunc(segmentSidecarExtensions, func(ext string) bool {
		return strings.HasSuffix(name, ext)
	})
}

// sidecarPaths returns the paths of the files derived from the segment: bloom
// filters, count net additions and metadata.
func (s *segment) sidecarPaths() []string {
	paths := make([]string, 0, 3+int(s.secondaryIndexCount))
	paths = append(paths, s.bloomFilterPath())
	for i := 0; i < int(s.secondaryIndexCount); i++ {
		paths = append(paths, s.bloomFilterSecondaryPath(i))
	}
	return append(paths, s.countNetPath(), s.metadataPath())
}

func (s *segment) dropImmediately() error {
	// support for persisting bloom filters and cnas was added in v1.17,
	// therefore the files may not be present on segments created with previous
	// versions. By using RemoveAll, which does not error on NotExists, these
	// drop calls are backward-compatible:
	for _, path := range s.sidecarPaths() {
		if err := os.RemoveAll(path); err != nil {
			return fmt.Errorf("drop %s: %w", filepath.Base(path), err)
		}
	}

	// for the segment itself, we're not using RemoveAll, but Remove. If there
	// was a NotExists error here, something would be seriously wrong, and we
	// don't want to ignore it.
	if err := os.Remove(s.path); err != nil {
		return fmt.Errorf("drop segment: %w", err)
	}

	return nil
}

func (s *segment) dropMarked() error {
	// support for persisting bloom filters and cnas was added in v1.17,
	// therefore the files may not be present on segments created with previous
	// versions. By using RemoveAll, which does not error on NotExists, these
	// drop calls are backward-compatible:
	for _, path := range s.sidecarPaths() {
		if err := s.removeAllMarked(path); err != nil {
			return fmt.Errorf("drop previously marked %s: %w", filepath.Base(path), err)
		}
	}

	if s.segmentFileSuperseded {
		// .db was overwritten in place; no ".deleteme" copy to remove, the old
		// inode is freed by the preceding close().
		return nil
	}

	// for the segment itself, we're not using RemoveAll, but Remove. If there
	// was a NotExists error here, something would be seriously wrong, and we
	// don't want to ignore it.
	if err := s.removeMarked(s.path); err != nil {
		return fmt.Errorf("drop previously marked segment: %w", err)
	}

	return nil
}

const DeleteMarkerSuffix = ".deleteme"

func (s *segment) markDeleted(path string) error {
	return os.Rename(path, path+s.deleteMarkerSuffix)
}

func (s *segment) removeAllMarked(path string) error {
	return os.RemoveAll(path + s.deleteMarkerSuffix)
}

func (s *segment) removeMarked(path string) error {
	return os.Remove(path + s.deleteMarkerSuffix)
}

func (s *segment) markForDeletion() error {
	if err := s.markSidecarsForDeletion(); err != nil {
		return err
	}

	// for the segment itself, we're not accepting a NotExists error. If there
	// was a NotExists error here, something would be seriously wrong, and we
	// don't want to ignore it.
	if err := s.markDeleted(s.path); err != nil {
		return fmt.Errorf("mark segment deleted: %w", err)
	}

	return nil
}

// markForDeletionExceptSegment marks the sidecars for deletion but leaves the
// .db in place, for the in-place cleanup switch where the new segment overwrites
// the old .db at the same path (see segment_group_replacer.go switchOnDisk).
func (s *segment) markForDeletionExceptSegment() error {
	if err := s.markSidecarsForDeletion(); err != nil {
		return err
	}
	s.segmentFileSuperseded = true
	return nil
}

// markSidecarsForDeletion renames the derived files (bloom filters, CNA,
// metadata) to their ".deleteme" markers.
func (s *segment) markSidecarsForDeletion() error {
	// support for persisting bloom filters and cnas was added in v1.17,
	// therefore the files may not be present on segments created with previous
	// versions. If we get a not exist error, we ignore it.
	for _, path := range s.sidecarPaths() {
		if err := s.markDeleted(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("mark %s deleted: %w", filepath.Base(path), err)
		}
	}

	return nil
}

func (s *segment) stripTmpExtensions(leftSegmentID, rightSegmentID string) error {
	newPath, err := stripTmpExtension(s.path, leftSegmentID, rightSegmentID)
	if err != nil {
		return err
	}
	s.path = newPath

	for i := range s.metaPaths {
		newPath, err := stripTmpExtension(s.metaPaths[i], leftSegmentID, rightSegmentID)
		if err != nil {
			return err
		}
		s.metaPaths[i] = newPath
	}

	dir := filepath.Dir(s.path)
	if err := diskio.Fsync(dir); err != nil {
		return fmt.Errorf("fsync segment directory %s: %w", dir, err)
	}

	return nil
}

func stripTmpExtension(path, leftSegmentID, rightSegmentID string) (string, error) {
	ext := filepath.Ext(path)
	if ext != ".tmp" {
		return "", errors.Errorf("path %q did not have .tmp extension", path)
	}

	newPath := strings.ReplaceAll(path[:len(path)-len(ext)], fmt.Sprintf("%s_%s", leftSegmentID, rightSegmentID), rightSegmentID)
	if err := os.Rename(path, newPath); err != nil {
		return "", errors.Wrapf(err, "rename %q -> %q", path, newPath)
	}

	return newPath, nil
}

// Size returns the total size of the segment in bytes, including the header
// and index
func (s *segment) Size() int64 {
	return s.size
}

func (s *segment) getPath() string {
	return s.path
}

func (s *segment) setPath(path string) {
	s.path = path
}

func (s *segment) getStrategy() segmentindex.Strategy {
	return s.strategy
}

func (s *segment) getSecondaryIndexCount() uint16 {
	return s.secondaryIndexCount
}

// getCountNetAdditions returns an upper bound with errCountUnknown, see there.
func (s *segment) getCountNetAdditions() (int, error) {
	s.countLock.Lock()
	defer s.countLock.Unlock()
	if s.countNetAdditionsErr != nil {
		return s.countNetAdditions, fmt.Errorf("object count of segment %s: %w", s.path, s.countNetAdditionsErr)
	}
	return s.countNetAdditions, nil
}

// reportIndexErr returns an index lookup's error unchanged, naming an
// unreadable segment on the way past. Reads that go on to swallow the error
// route through it too, which is the only place they become visible.
func (s *segment) reportIndexErr(err error) error {
	if errors.Is(err, lsmkv.ErrCorruptIndex) {
		// the path is what an operator has to repair, and the index cannot name
		// it: it holds no path
		s.corruptIndexReportOnce.Do(func() {
			s.logger.WithField("action", "lsmkv_corrupt_index").
				WithField("path", s.path).
				Errorf("segment index cannot be read: %v", err)
		})
	}
	return err
}

func (s *segment) getLevel() uint16 {
	return s.level
}

func (s *segment) setSize(size int64) {
	s.size = size
}

func (s *segment) getInvertedData() *segmentInvertedData {
	return s.invertedData
}

func (s *segment) isLoaded() bool {
	return true
}

// payloadSize is only the payload of the index, excluding the index
func (s *segment) payloadSize() int {
	return int(s.dataEndPos)
}

func (s *segment) indexSize() int {
	return s.index.Size()
}

// nodeReader streams one node off a segment. It bundles every reader either
// path needs, so that a pooled nodeReader serves a node read without allocating.
// Callers must Release it exactly once and not touch it afterwards: the next
// read, possibly on another goroutine, reuses it.
type nodeReader struct {
	// r is nil while the nodeReader sits in the pool
	r io.Reader

	mem   bytes.Reader
	file  meteredOffsetReader
	bufio *bufio.Reader
}

var nodeReaderPool = sync.Pool{
	New: func() any {
		return &nodeReader{bufio: bufio.NewReader(nil)}
	},
}

func (n *nodeReader) Read(b []byte) (int, error) {
	if n.r == nil {
		panic("nodeReader.Read called after Release")
	}
	return n.r.Read(b)
}

// Release is a no-op on a nodeReader that is already released, so a repeated
// call cannot pool it twice.
func (n *nodeReader) Release() {
	if n.r == nil {
		return
	}
	n.r = nil
	// drop the segment's contents, file and metrics before the next read reuses this
	n.mem.Reset(nil)
	n.file = meteredOffsetReader{}
	n.bufio.Reset(nil)
	nodeReaderPool.Put(n)
}

// meteredOffsetReader reads a file sequentially from off through ReadAt, so
// concurrent readers never share the file's own offset, and meters the bytes
// of each read, including those a read returns together with io.EOF.
type meteredOffsetReader struct {
	ra      readerAt
	off     int64
	observe BytesReadObserver
}

func (r *meteredOffsetReader) Read(p []byte) (int, error) {
	n, err := r.ra.ReadAt(p, r.off)
	r.off += int64(n)
	if err != nil && n == 0 {
		return n, err
	}
	// the observer records bytes only, so the read is not timed
	r.observe(int64(n), 0)
	return n, err
}

type nodeOffset struct {
	start, end uint64
}

const (
	copyNodeOp                      = "copyNode"
	loadBMWOp                       = "loadBMW"
	roaringSetReadOp                = "roaringSetRead"
	segmentCursorReplaceOp          = "segmentCursorReplace"
	segmentCursorMapOp              = "segmentCursorMap"
	segmentCursorCollectionOp       = "segmentCursorCollection"
	cursorCollectionReusableOp      = "CursorCollectionReusable"
	segmentCursorInvertedReusableOp = "segmentCursorInvertedReusable"
)

// readMetricName is the sync.Map key segment reads meter under. Joining it per
// call allocates, so the operations the switch lists are joined at compile time;
// the rest join per call in the default arm.
func readMetricName(operation string) string {
	switch operation {
	case copyNodeOp:
		return "ReadFromSegment" + copyNodeOp
	case loadBMWOp:
		return "ReadFromSegment" + loadBMWOp
	case roaringSetReadOp:
		// has always been metered without the prefix
		return roaringSetReadOp
	case segmentCursorReplaceOp:
		return "ReadFromSegment" + segmentCursorReplaceOp
	case segmentCursorMapOp:
		return "ReadFromSegment" + segmentCursorMapOp
	case segmentCursorCollectionOp:
		return "ReadFromSegment" + segmentCursorCollectionOp
	case cursorCollectionReusableOp:
		return "ReadFromSegment" + cursorCollectionReusableOp
	case segmentCursorInvertedReusableOp:
		return "ReadFromSegment" + segmentCursorInvertedReusableOp
	case targetedScanPeekOp:
		return "ReadFromSegment" + targetedScanPeekOp
	case targetedScanRangeOp:
		return "ReadFromSegment" + targetedScanRangeOp
	}
	return "ReadFromSegment" + operation
}

// newNodeReader streams the segment from offset.start. In memory the stream ends
// at offset.end, or at the end of the contents if that is 0; on disk offset.end
// is not enforced and the stream runs to the end of the file.
func (s *segment) newNodeReader(offset nodeOffset, operation string) (*nodeReader, error) {
	if s.readFromMemory {
		contents := s.contents[offset.start:]
		if offset.end != 0 {
			contents = s.contents[offset.start:offset.end]
		}
		if len(contents) == 0 {
			return nil, fmt.Errorf("new nodeReader: %w", lsmkv.NotFound)
		}

		n := nodeReaderPool.Get().(*nodeReader)
		n.mem.Reset(contents)
		n.r = &n.mem
		return n, nil
	}

	if s.contentFile == nil {
		return nil, fmt.Errorf("new nodeReader: nil contentFile for segment at %s", s.path)
	}

	n := nodeReaderPool.Get().(*nodeReader)
	n.file = meteredOffsetReader{
		ra:      s.contentFile,
		off:     int64(offset.start),
		observe: readObserver.GetOrCreate(readMetricName(operation), s.metrics),
	}
	n.bufio.Reset(&n.file)
	n.r = n.bufio
	return n, nil
}

func (s *segment) copyNode(b []byte, offset nodeOffset) error {
	if s.readFromMemory {
		copy(b, s.contents[offset.start:offset.end])
		return nil
	}
	return s.preadInto(b, offset.start, copyNodeOp)
}

// preadInto fills b from the segment file at off and meters what came off disk.
// The caller owns the buffer and the range it covers; this is the pread half
// copyNode and readRange share, and the operation names both the metric label
// and the error.
func (s *segment) preadInto(b []byte, off uint64, operation string) error {
	if s.contentFile == nil {
		return fmt.Errorf("%s: nil contentFile for segment at %s", operation, s.path)
	}

	// ReadAt errors on a short read; all io.ReadFull adds is io.ErrUnexpectedEOF in place of io.EOF
	n, err := s.contentFile.ReadAt(b, int64(off))
	if err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	observe := readObserver.GetOrCreate(readMetricName(operation), s.metrics)
	// the observer records bytes only, so the read is not timed
	observe(int64(n), 0)
	return nil
}

var readObserver = &readObserverCache{}

type readObserverCache struct {
	sync.Map
}

// GetOrCreate returns a BytesReadObserver for the given key if it exists or
// creates one if it doesn't.
//
// Note that the design is not atomic, so it is possible that a single key will
// be initialize multiple times. This is not a problem, it only adds a slight
// re-allocation penalty, but does not alter the behavior
func (c *readObserverCache) GetOrCreate(key string, metrics *Metrics) BytesReadObserver {
	if v, ok := c.Load(key); ok {
		return v.(BytesReadObserver)
	}

	observer := metrics.ReadObserver(key)
	c.Store(key, observer)
	return observer
}

// refCount is an atomic, so incRef/decRef/getRefs are individually thread-safe
// and need no external lock. Acquiring a consistent view of refs across ALL
// segments in a group is still serialized against compaction via the
// SegmentGroup.maintenanceLock: incRef happens under its RLock, segment swaps
// under its write lock, and segments awaiting drop only ever see refs decrease.
func (s *segment) incRef() {
	s.refCount.Add(1)
}

func (s *segment) decRef() {
	if s.refCount.Add(-1) < 0 {
		s.refCount.Add(1) // restore: a recovered panic must not pin the counter negative
		panic("refCount already zero")
	}
}

func (s *segment) getRefs() int {
	return int(s.refCount.Load())
}
