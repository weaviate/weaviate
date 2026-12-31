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
	"fmt"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/weaviate/sroar"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringsetrange"
	"github.com/weaviate/weaviate/entities/inverted"
	"github.com/weaviate/weaviate/entities/schema"
)

var (
	levelRegEx    = regexp.MustCompile(`\.l(\d+)\.`)
	strategyRegEx = regexp.MustCompile(`\.s(\d+)\.`)
)

type lazySegment struct {
	path string
	size int64

	logger      logrus.FieldLogger
	metrics     *Metrics
	existsLower existsOnLowerSegmentsFn
	cfg         segmentConfig

	level    atomic.Pointer[uint16]
	strategy atomic.Pointer[segmentindex.Strategy]

	segment *segment
	mux     sync.Mutex
	loaded  atomic.Bool
}

func newLazySegment(path string, logger logrus.FieldLogger, metrics *Metrics,
	existsLower existsOnLowerSegmentsFn, cfg segmentConfig,
) (*lazySegment, error) {
	if metrics != nil && metrics.LazySegmentInit != nil {
		metrics.LazySegmentInit.Inc()
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}

	defer func() {
		file.Close()
	}()

	fileInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat file: %w", err)
	}

	return &lazySegment{
		path:        path,
		size:        fileInfo.Size(),
		logger:      logger,
		metrics:     metrics,
		existsLower: existsLower,
		cfg:         cfg,
		loaded:      atomic.Bool{},
	}, nil
}

func (s *lazySegment) load() error {
	if s.loaded.Load() {
		return nil // fast path in case already loaded
	}
	s.mux.Lock()
	defer s.mux.Unlock()

	// double check after acquiring lock in case someone else loaded while we waited
	if s.loaded.Load() {
		return nil
	}

	if s.segment == nil {
		segment, err := newSegment(s.path, s.logger, s.metrics, s.existsLower, s.cfg)
		if err != nil {
			return err
		}
		s.segment = segment
		if s.metrics != nil && s.metrics.LazySegmentLoad != nil {
			s.metrics.LazySegmentLoad.Inc()
		}
		s.loaded.Store(true)
	}

	return nil
}

func (s *lazySegment) mustLoad() {
	if err := s.load(); err != nil {
		panic(fmt.Errorf("error loading segment %q: %w", s.path, err))
	}
}

func (s *lazySegment) getPath() string {
	return s.path
}

func (s *lazySegment) setPath(path string) {
	s.mustLoad()
	s.segment.setPath(path)
}

func (s *lazySegment) getStrategy() segmentindex.Strategy {
	ptr := s.strategy.Load()
	if ptr != nil {
		return *ptr
	}

	strategy, found := s.numberFromPath(strategyRegEx)
	if found {
		strtg := segmentindex.Strategy(strategy)
		s.strategy.Store(&strtg)
		return strtg
	}
	s.mustLoad()

	// store for next time to avoid running the regExp again
	strtg := s.segment.getStrategy()
	s.strategy.Store(&strtg)
	return strtg
}

func (s *lazySegment) getSecondaryIndexCount() uint16 {
	s.mustLoad()
	return s.segment.getSecondaryIndexCount()
}

func (s *lazySegment) getLevel() uint16 {
	ptr := s.level.Load()
	if ptr != nil {
		return *ptr
	}

	level, found := s.numberFromPath(levelRegEx)
	if found {
		lvl := uint16(level)
		s.level.Store(&lvl)
		return lvl
	}

	s.mustLoad()
	return s.segment.getLevel()
}

func (s *lazySegment) setSize(size int64) {
	s.mustLoad()
	s.segment.setSize(size)
}

func (s *lazySegment) indexSize() int {
	s.mustLoad()
	return s.segment.indexSize()
}

func (s *lazySegment) payloadSize() int {
	s.mustLoad()
	return s.segment.payloadSize()
}

func (s *lazySegment) Size() int64 {
	return s.size
}

func (s *lazySegment) close() error {
	s.mux.Lock()
	defer s.mux.Unlock()

	if s.metrics != nil && s.metrics.LazySegmentClose != nil {
		s.metrics.LazySegmentClose.Inc()
	}
	if s.segment == nil {
		return nil
	}
	if s.metrics != nil && s.metrics.LazySegmentUnLoad != nil {
		s.metrics.LazySegmentUnLoad.Inc()
	}
	return s.segment.close()
}

func (s *lazySegment) dropMarked() error {
	s.mustLoad()
	return s.segment.dropMarked()
}

func (s *lazySegment) get(key []byte) ([]byte, error) {
	s.mustLoad()
	return s.segment.get(key)
}

func (s *lazySegment) getBySecondary(pos int, key []byte, buffer []byte) ([]byte, []byte, []byte, error) {
	s.mustLoad()
	return s.segment.getBySecondary(pos, key, buffer)
}

func (s *lazySegment) getCollection(key []byte) ([]value, error) {
	s.mustLoad()
	return s.segment.getCollection(key)
}

func (s *lazySegment) getCollectionBytes(key []byte) ([][]byte, error) {
	s.mustLoad()
	return s.segment.getCollectionBytes(key)
}

func (s *lazySegment) getInvertedData() *segmentInvertedData {
	s.mustLoad()
	return s.segment.getInvertedData()
}

func (s *lazySegment) isLoaded() bool {
	s.mux.Lock()
	defer s.mux.Unlock()

	return s.segment != nil
}

func (s *lazySegment) markForDeletion() error {
	s.mustLoad()
	return s.segment.markForDeletion()
}

func (s *lazySegment) markForDeletionExceptSegment() error {
	s.mustLoad()
	return s.segment.markForDeletionExceptSegment()
}

func (s *lazySegment) MergeTombstones(other *sroar.Bitmap) (*sroar.Bitmap, error) {
	s.mustLoad()
	return s.segment.MergeTombstones(other)
}

func (s *lazySegment) newCollectionCursor() innerCursorCollection {
	s.mustLoad()
	return s.segment.newCollectionCursor()
}

func (s *lazySegment) newCollectionCursorReusable() *segmentCursorCollectionReusable {
	s.mustLoad()
	return s.segment.newCollectionCursorReusable()
}

func (s *lazySegment) newCursor() innerCursorReplaceAllKeys {
	s.mustLoad()
	return s.segment.newCursor()
}

func (s *lazySegment) newReplaceCursorReusable() *segmentCursorReplaceReusable {
	s.mustLoad()
	return s.segment.newReplaceCursorReusable()
}

func (s *lazySegment) newReplaceCursorDigestReusable(valuePrefixLen int) *segmentCursorReplaceReusable {
	s.mustLoad()
	return s.segment.newReplaceCursorDigestReusable(valuePrefixLen)
}

func (s *lazySegment) newCursorWithSecondaryIndex(pos int) *segmentCursorReplace {
	s.mustLoad()
	return s.segment.newCursorWithSecondaryIndex(pos)
}

func (s *lazySegment) newMapCursor() innerCursorMap {
	s.mustLoad()
	return s.segment.newMapCursor()
}

func (s *lazySegment) newNodeReader(offset nodeOffset, operation string) (*nodeReader, error) {
	s.mustLoad()
	return s.segment.newNodeReader(offset, operation)
}

func (s *lazySegment) newRoaringSetCursor() roaringset.SegmentCursor {
	s.mustLoad()
	return s.segment.newRoaringSetCursor()
}

func (s *lazySegment) newRoaringSetRangeCursor() roaringsetrange.SegmentCursor {
	s.mustLoad()
	return s.segment.newRoaringSetRangeCursor()
}

func (s *lazySegment) newRoaringSetRangeReader() roaringsetrange.InnerReader {
	s.mustLoad()
	return s.segment.newRoaringSetRangeReader()
}

func (s *lazySegment) quantileKeys(q int) [][]byte {
	s.mustLoad()
	return s.segment.quantileKeys(q)
}

func (s *lazySegment) scanIndexNodes(from, to int, fn func(n segmentNodeRange) error) error {
	s.mustLoad()
	return s.segment.scanIndexNodes(from, to, fn)
}

func (s *lazySegment) indexNodeSplits(parts int) [][2]int {
	s.mustLoad()
	return s.segment.indexNodeSplits(parts)
}

func (s *lazySegment) readRange(offset nodeOffset, operation string, buf *[]byte) ([]byte, error) {
	s.mustLoad()
	return s.segment.readRange(offset, operation, buf)
}

func (s *lazySegment) ReadOnlyTombstones() (*sroar.Bitmap, error) {
	s.mustLoad()
	return s.segment.ReadOnlyTombstones()
}

func (s *lazySegment) replaceStratParseData(in []byte) ([]byte, []byte, error) {
	s.mustLoad()
	return s.segment.replaceStratParseData(in)
}

func (s *lazySegment) roaringSetGet(key []byte, h inverted.BloomHash, bitmapBufPool roaringset.BitmapBufPool,
) (*sroar.Bitmap, func(), error) {
	s.mustLoad()
	return s.segment.roaringSetGet(key, h, bitmapBufPool)
}

func (s *lazySegment) roaringSetMergeWith(key []byte, h inverted.BloomHash, additions *sroar.Bitmap, bitmapBufPool roaringset.BitmapBufPool, maxConc int,
) error {
	s.mustLoad()
	return s.segment.roaringSetMergeWith(key, h, additions, bitmapBufPool, maxConc)
}

func (s *lazySegment) numberFromPath(re *regexp.Regexp) (int, bool) {
	match := re.FindStringSubmatch(s.path)
	if len(match) > 1 {
		num, err := strconv.Atoi(match[1])
		if err == nil {
			return num, true
		}
	}
	return 0, false
}

func (s *lazySegment) incRef() {
	s.mustLoad()
	s.segment.incRef()
}

func (s *lazySegment) decRef() {
	s.mustLoad()
	s.segment.decRef()
}

// getRefs reads the count without loading: a segment nobody could load holds no
// references, and shutdown polls this until every count reaches zero.
func (s *lazySegment) getRefs() int {
	if !s.loaded.Load() {
		return 0
	}
	return s.segment.getRefs()
}

func (s *lazySegment) getPropertyLengths() (map[uint64]uint32, error) {
	if err := s.load(); err != nil {
		return nil, fmt.Errorf("lazySegment::getPropertyLengths: %w", err)
	}
	return s.segment.getPropertyLengths()
}

func (s *lazySegment) isPropertyLengthsLoaded() bool {
	// an unloaded segment cannot have cached arrays, and checking must not load it
	if !s.isLoaded() {
		return false
	}
	return s.segment.isPropertyLengthsLoaded()
}

func (s *lazySegment) freePropertyLengths() {
	// freeing must not trigger a load: an unloaded segment has nothing cached
	if !s.isLoaded() {
		return
	}
	s.segment.freePropertyLengths()
}

func (s *lazySegment) propLengthsView() (propLengthsView, error) {
	if err := s.load(); err != nil {
		return propLengthsView{}, fmt.Errorf("lazySegment::propLengthsView: %w", err)
	}
	return s.segment.propLengthsView()
}

func (s *lazySegment) newInvertedCursorReusable() *segmentCursorInvertedReusable {
	s.mustLoad()
	return s.segment.newInvertedCursorReusable()
}

func (s *lazySegment) newSegmentBlockMax(node *segmentindex.Node, key []byte, queryTermIndex int, idf float64,
	propertyBoost float32, tombstones, memTombstones *sroar.Bitmap, filterDocIds helpers.AllowList,
	averagePropLength float64, config schema.BM25Config,
) *SegmentBlockMax {
	s.mustLoad()
	return s.segment.newSegmentBlockMax(node, key, queryTermIndex, idf, propertyBoost, tombstones, memTombstones, filterDocIds, averagePropLength, config)
}

func (s *lazySegment) getInvertedNodeAndDocCount(key []byte) (segmentindex.Node, uint64, bool) {
	s.mustLoad()
	return s.segment.getInvertedNodeAndDocCount(key)
}

func (s *lazySegment) getCountNetAdditions() (int, error) {
	if err := s.load(); err != nil {
		return 0, fmt.Errorf("lazySegment::getCountNetAdditions: %w", err)
	}
	return s.segment.getCountNetAdditions()
}

func (s *lazySegment) computeNetAdditions(exists existsOnLowerSegmentsFn) (int, error) {
	if err := s.load(); err != nil {
		return 0, fmt.Errorf("lazySegment::computeNetAdditions: %w", err)
	}
	return s.segment.computeNetAdditions(exists)
}

func (s *lazySegment) setCountNetAdditions(count int, countErr error) error {
	if err := s.load(); err != nil {
		return fmt.Errorf("lazySegment::setCountNetAdditions: %w", err)
	}
	return s.segment.setCountNetAdditions(count, countErr)
}

func (s *lazySegment) indexContainsKey(key []byte) (bool, error) {
	if err := s.load(); err != nil {
		return false, fmt.Errorf("lazySegment::indexContainsKey: %w", err)
	}
	return s.segment.indexContainsKey(key)
}

func (s *lazySegment) exists(key []byte) error {
	if err := s.load(); err != nil {
		return fmt.Errorf("lazySegment::exists: %w", err)
	}
	return s.segment.exists(key)
}

func (s *lazySegment) stripTmpExtensions(leftSegmentID, rightSegmentID string) error {
	if err := s.load(); err != nil {
		return fmt.Errorf("lazySegment::stripTmpExtensions: %w", err)
	}
	return s.segment.stripTmpExtensions(leftSegmentID, rightSegmentID)
}
