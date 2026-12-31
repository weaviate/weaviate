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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/bloomhash"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringsetrange"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/lsmkv"
)

// levelEnabled gates whether a hot-path log line is built at all, so a logger it
// cannot read must still be logged to rather than silently dropped.
func TestLevelEnabled(t *testing.T) {
	atLevel := func(level logrus.Level) *logrus.Logger {
		l, _ := test.NewNullLogger()
		l.SetLevel(level)
		return l
	}

	testCases := []struct {
		name     string
		logger   logrus.FieldLogger
		level    logrus.Level
		expected bool
	}{
		{name: "logger below trace", logger: atLevel(logrus.InfoLevel), level: logrus.TraceLevel, expected: false},
		{name: "logger at trace", logger: atLevel(logrus.TraceLevel), level: logrus.TraceLevel, expected: true},
		{name: "logger below debug", logger: atLevel(logrus.InfoLevel), level: logrus.DebugLevel, expected: false},
		{name: "logger at debug", logger: atLevel(logrus.DebugLevel), level: logrus.DebugLevel, expected: true},
		{name: "debug logger asked for trace", logger: atLevel(logrus.DebugLevel), level: logrus.TraceLevel, expected: false},
		{
			name:     "entry below trace",
			logger:   atLevel(logrus.InfoLevel).WithField("action", "lsm_compaction"),
			level:    logrus.TraceLevel,
			expected: false,
		},
		{
			name:     "entry at trace",
			logger:   atLevel(logrus.TraceLevel).WithField("action", "lsm_compaction"),
			level:    logrus.TraceLevel,
			expected: true,
		},
		{
			name:     "entry at debug",
			logger:   atLevel(logrus.DebugLevel).WithField("action", "lsm_compaction"),
			level:    logrus.DebugLevel,
			expected: true,
		},
		{name: "unreadable logger", logger: unreadableLogger{}, level: logrus.DebugLevel, expected: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, levelEnabled(tc.logger, tc.level))
		})
	}
}

// unreadableLogger is a FieldLogger whose level levelEnabled cannot inspect.
type unreadableLogger struct{ logrus.FieldLogger }

// slowSegment delays every point lookup, so a probe crosses the slow-probe
// log threshold.
type slowSegment struct {
	*fakeSegment
	delay time.Duration
}

func (s *slowSegment) get(key []byte) ([]byte, error) {
	time.Sleep(s.delay)
	return s.fakeSegment.get(key)
}

func (s *slowSegment) exists(key []byte) error {
	time.Sleep(s.delay)
	return s.fakeSegment.exists(key)
}

func (s *slowSegment) getBySecondary(pos int, key []byte, buffer []byte) ([]byte, []byte, []byte, error) {
	time.Sleep(s.delay)
	v, err := s.fakeSegment.get(key)
	return key, v, buffer, err
}

// Probes are only timed at debug level. A slow probe must still be reported
// there, and the lookup result must not depend on the level.
func TestSegmentGroup_SlowSegmentProbeLog(t *testing.T) {
	t.Parallel()

	probes := []struct {
		name   string
		action string
		probe  func(sg *SegmentGroup, key []byte, segments []Segment) error
	}{
		{
			name:   "get",
			action: "lsm_segment_group_get_individual_segment",
			probe: func(sg *SegmentGroup, key []byte, segments []Segment) error {
				_, err := sg.getWithSegmentList(key, segments)
				return err
			},
		},
		{
			name:   "exists",
			action: "lsm_segment_group_exists_individual_segment",
			probe: func(sg *SegmentGroup, key []byte, segments []Segment) error {
				return sg.existsWithSegmentList(key, segments)
			},
		},
		{
			name:   "getBySecondary",
			action: "lsm_segment_group_getbysecondary_individual_segment",
			probe: func(sg *SegmentGroup, key []byte, segments []Segment) error {
				_, _, _, _, err := sg.getBySecondaryWithSegmentList(0, key, nil, segments)
				return err
			},
		},
	}

	testCases := []struct {
		name         string
		level        logrus.Level
		delay        time.Duration
		key          string
		expectedErr  error
		expectedLogs int
		expectedMsg  string
	}{
		{name: "debug, slow hit", level: logrus.DebugLevel, delay: 110 * time.Millisecond, key: "key1", expectedLogs: 1},
		{
			name: "debug, slow miss", level: logrus.DebugLevel, delay: 110 * time.Millisecond, key: "missing",
			expectedErr: lsmkv.NotFound, expectedLogs: 1, expectedMsg: lsmkv.NotFound.Error(),
		},
		{name: "debug, fast hit", level: logrus.DebugLevel, key: "key1"},
		{name: "info, slow hit", level: logrus.InfoLevel, delay: 110 * time.Millisecond, key: "key1"},
		{name: "info, slow miss", level: logrus.InfoLevel, delay: 110 * time.Millisecond, key: "missing", expectedErr: lsmkv.NotFound},
	}

	for _, p := range probes {
		for _, tc := range testCases {
			t.Run(p.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()

				logger, hook := test.NewNullLogger()
				logger.SetLevel(tc.level)
				segments := []Segment{&slowSegment{
					fakeSegment: newFakeReplaceSegment(map[string][]byte{"key1": []byte("value1")}),
					delay:       tc.delay,
				}}
				sg := &SegmentGroup{logger: logger, strategy: StrategyReplace, segments: segments}

				err := p.probe(sg, []byte(tc.key), segments)
				if tc.expectedErr != nil {
					require.ErrorIs(t, err, tc.expectedErr)
				} else {
					require.NoError(t, err)
				}

				entries := hook.AllEntries()
				require.Len(t, entries, tc.expectedLogs)
				for _, entry := range entries {
					assert.Equal(t, logrus.DebugLevel, entry.Level)
					assert.Equal(t, p.action, entry.Data["action"])
					assert.Equal(t, 0, entry.Data["segment_pos"])
					assert.GreaterOrEqual(t, entry.Data["duration"], tc.delay)
					assert.Contains(t, entry.Message, tc.expectedMsg)
					assert.NotContains(t, entry.Data, logrus.ErrorKey)
				}
			})
		}
	}
}

// A miss probes every segment, which is where per-probe clock reads add up.
func BenchmarkSegmentGroup_ExistsMiss(b *testing.B) {
	segments := make([]Segment, 10)
	for i := range segments {
		segments[i] = newFakeReplaceSegment(map[string][]byte{"key1": []byte("value1")})
	}
	key := []byte("missing")

	for _, level := range []logrus.Level{logrus.InfoLevel, logrus.DebugLevel} {
		b.Run(level.String(), func(b *testing.B) {
			logger, _ := test.NewNullLogger()
			logger.SetLevel(level)
			sg := &SegmentGroup{logger: logger, strategy: StrategyReplace, segments: segments}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := sg.existsWithSegmentList(key, segments); !errors.Is(err, lsmkv.NotFound) {
					b.Fatalf("unexpected result: %v", err)
				}
			}
		})
	}
}

// This test proves two things:
//
// 1. If you have a consistent view of segments, any change of the segment list
// will not affect you.
// 2. Having a consistent view does not block the addition of new segments,
// those can happen concurrently.
func TestSegmentGroup_Replace_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()

	// initial segment
	segmentData := map[string][]byte{
		"key1": []byte("value1"),
	}
	sg := &SegmentGroup{
		logger:   nullLogger(),
		strategy: StrategyReplace,
		segments: []Segment{newFakeReplaceSegment(segmentData)},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()
	v, err := sg.getWithSegmentList([]byte("key1"), segments)
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), v, "k==v on initial state")

	// append new segment which overrides our key with a new value
	segment2Data := map[string][]byte{
		"key1": []byte("value2"),
	}
	sg.addInitializedSegment(newFakeReplaceSegment(segment2Data))

	// prove that our consistent view still shows the old value
	v, err = sg.getWithSegmentList([]byte("key1"), segments)
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), v, "k==v on changed state")

	// prove that new readers will see the most recent view
	segments, release = sg.getConsistentViewOfSegments()
	defer release()
	v, err = sg.getWithSegmentList([]byte("key1"), segments)
	require.NoError(t, err)
	require.Equal(t, []byte("value2"), v, "k==v on initial state")
}

func TestSegmentGroup_Replace_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()
	// initial segment
	segA := newFakeReplaceSegment(map[string][]byte{
		"key1": []byte("value1"),
	})
	segB := newFakeReplaceSegment(map[string][]byte{
		"key2": []byte("value2"),
	})
	sg := &SegmentGroup{
		logger:   logger,
		strategy: StrategyReplace,
		segments: []Segment{segA, segB},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	validateView := func(t *testing.T, segments []Segment) {
		v, err := sg.getWithSegmentList([]byte("key1"), segments)
		require.NoError(t, err)
		require.Equal(t, []byte("value1"), v, "k==v on initial state")
		v, err = sg.getWithSegmentList([]byte("key2"), segments)
		require.NoError(t, err)
		require.Equal(t, []byte("value2"), v, "k==v on initial state")

		n, err := sg.countWithSegmentList(segments)
		require.NoError(t, err)
		require.Equal(t, 2, n)
	}
	validateView(t, segments)

	// prep compacted segment
	segAB := newFakeReplaceSegment(map[string][]byte{
		"key1": []byte("value1"),
		"key2": []byte("value2"),
	})

	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments)

	// prove that our consistent view still works
	validateView(t, segments)
	require.Equal(t, 0, segAB.getCounter, "new segment should not have received call")

	// prove that a new view also works
	segments, release = sg.getConsistentViewOfSegments()
	defer release()
	validateView(t, segments)
	require.Greater(t, segAB.getCounter, 0, "new segment should have received call")
}

func TestSegmentGroup_RoaringSet_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()

	// initial segment
	segmentData := map[string]*sroar.Bitmap{
		"key1": bitmapFromSlice([]uint64{1}),
	}
	sg := &SegmentGroup{
		segments: []Segment{newFakeRoaringSetSegment(segmentData)},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()
	v, _, err := sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
	require.NoError(t, err)
	expected := []uint64{1}
	require.Equal(t, expected, v.ToArray(), "k==v on initial state")

	// append new segment
	segment2Data := map[string]*sroar.Bitmap{
		"key1": bitmapFromSlice([]uint64{2}),
	}
	sg.addInitializedSegment(newFakeRoaringSetSegment(segment2Data))

	// prove that our consistent view still shows the old value
	v, _, err = sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
	require.NoError(t, err)
	expected = []uint64{1}
	require.Equal(t, expected, v.ToArray(), "k==v after segment addition on old view")

	// prove that new readers will see the most recent view
	segments, release = sg.getConsistentViewOfSegments()
	defer release()
	v, _, err = sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
	require.NoError(t, err)
	expected = []uint64{1, 2}
	require.Equal(t, expected, v.ToArray(), "k==v on new view after segment addition")
}

func TestSegmentGroup_RoaringSet_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()
	logger, _ := test.NewNullLogger()

	// initial two segments: segA (key1 -> {1}), segB (key2 -> {2})
	segA := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
		"key1": bitmapFromSlice([]uint64{1}),
	})
	segB := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
		"key2": bitmapFromSlice([]uint64{2}),
	})
	sg := &SegmentGroup{
		logger:   logger,
		segments: []Segment{segA, segB},
	}

	// control: take a consistent view before any switch
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	// On the original view, key1 should be {1} (from segA), key2 should be {2} (from segB)
	validateView := func(t *testing.T, segments []Segment) {
		v, _, err := sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
		require.NoError(t, err)
		expected := []uint64{1}
		require.Equal(t, expected, v.ToArray(), "key1 on initial state")

		v, _, err = sg.roaringSetGet([]byte("key2"), bloomhash.Sum([]byte("key2")), segments, concurrency.SROAR_MERGE)
		require.NoError(t, err)
		expected = []uint64{2}
		require.Equal(t, expected, v.ToArray(), "key2 on initial state")
	}
	validateView(t, segments)

	// prepare compacted segment that merges segA and segB
	segAB := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
		"key1": bitmapFromSlice([]uint64{1}),
		"key2": bitmapFromSlice([]uint64{2}),
	})

	// perform in-memory switch (like compaction)
	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments, "segment list should contain only the compacted segment")

	// prove that the old consistent view is still valid (reads must not be affected)
	validateView(t, segments)
	require.Equal(t, segAB.getCounter, 0, "new segment should not have received calls")

	// prove that a new consistent view sees the (compacted) latest state
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	validateView(t, segments)
	require.Greater(t, segAB.getCounter, 0, "new segment should have received calls")
}

// TestSegmentGroup_RoaringSet_ReleasesFirstLayerOnMergeError pins a
// first-layer buffer leak on a later segment's merge error.
func TestSegmentGroup_RoaringSet_ReleasesFirstLayerOnMergeError(t *testing.T) {
	t.Parallel()

	mergeErr := errors.New("simulated disk read error during merge")

	t.Run("merge error frees first layer via defer, returns caller-safe noop", func(t *testing.T) {
		// seg0 holds key1 and hands out a pooled buffer (its release must fire).
		// seg1 fails mid-merge, which must not leak seg0's buffer.
		seg0 := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{1, 2, 3}),
		})
		seg1 := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{4, 5, 6}),
		})
		seg1.roaringSetMergeErr = mergeErr

		sg := &SegmentGroup{}
		segments := []Segment{seg0, seg1}

		out, release, err := sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
		require.ErrorIs(t, err, mergeErr)
		require.Nil(t, out)
		require.NotNil(t, release)

		require.Equal(t, 1, seg0.roaringSetReleases,
			"first layer's release must fire on merge error")

		release()
		require.Equal(t, 1, seg0.roaringSetReleases,
			"returned release must be a noop; buffer already freed by defer")
	})

	t.Run("success path defers nothing, caller owns the release", func(t *testing.T) {
		seg0 := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{1, 2, 3}),
		})
		seg1 := newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{4, 5, 6}),
		})

		sg := &SegmentGroup{}
		segments := []Segment{seg0, seg1}

		out, release, err := sg.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), segments, concurrency.SROAR_MERGE)
		require.NoError(t, err)
		require.NotNil(t, out)

		require.Equal(t, 0, seg0.roaringSetReleases,
			"success path must not release before the caller does")

		release()
		require.Equal(t, 1, seg0.roaringSetReleases,
			"caller's release must free the first layer exactly once")
	})
}

func TestSegmentGroup_RoaringSetRange_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()
	key1 := uint64(1)

	// initial segment
	segmentData := map[uint64]*sroar.Bitmap{
		key1: roaringset.NewBitmap(1),
	}
	sg := &SegmentGroup{
		segments: []Segment{newFakeRoaringSetRangeSegment(segmentData, sroar.NewBitmap())},
	}

	createReaderFromConsistentViewOfSegments := func() ReaderRoaringSetRange {
		segments, release := sg.getConsistentViewOfSegments()
		readers := make([]roaringsetrange.InnerReader, len(segments))
		for i := range segments {
			readers[i] = segments[i].newRoaringSetRangeReader()
		}
		return roaringsetrange.NewCombinedReader(readers, release, 1, logger)
	}

	// control before segment changes
	reader := createReaderFromConsistentViewOfSegments()
	defer reader.Close()

	v, release, err := reader.Read(context.Background(), key1, filters.OperatorEqual)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, v.ToArray(), "k==v on initial state")
	release()

	// append new segment
	segment2Data := map[uint64]*sroar.Bitmap{
		key1: roaringset.NewBitmap(2),
	}
	sg.addInitializedSegment(newFakeRoaringSetRangeSegment(segment2Data, sroar.NewBitmap()))

	// prove that our consistent view still shows the old value
	v, release, err = reader.Read(context.Background(), key1, filters.OperatorEqual)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, v.ToArray(), "k==v after segment addition on old view")
	release()

	// prove that new readers will see the most recent view
	reader2 := createReaderFromConsistentViewOfSegments()
	defer reader2.Close()

	v, release, err = reader2.Read(context.Background(), key1, filters.OperatorEqual)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, v.ToArray(), "k==v on new view after segment addition")
	release()
}

func TestSegmentGroup_RoaringSetRange_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()
	key1, key2 := uint64(1), uint64(2)

	// initial two segments: segA (key1 -> {1}), segB (key2 -> {2})
	segA := newFakeRoaringSetRangeSegment(map[uint64]*sroar.Bitmap{
		key1: roaringset.NewBitmap(1),
	}, sroar.NewBitmap())
	segB := newFakeRoaringSetRangeSegment(map[uint64]*sroar.Bitmap{
		key2: roaringset.NewBitmap(2),
	}, sroar.NewBitmap())
	sg := &SegmentGroup{
		logger:   logger,
		segments: []Segment{segA, segB},
	}

	createReaderFromConsistentViewOfSegments := func() ReaderRoaringSetRange {
		segments, release := sg.getConsistentViewOfSegments()
		readers := make([]roaringsetrange.InnerReader, len(segments))
		for i := range segments {
			readers[i] = segments[i].newRoaringSetRangeReader()
		}
		return roaringsetrange.NewCombinedReader(readers, release, 1, logger)
	}

	// control: take a consistent view before any switch
	reader := createReaderFromConsistentViewOfSegments()
	defer reader.Close()

	// On the original view, key1 should be {1} (from segA), key2 should be {2} (from segB)
	validateReader := func(t *testing.T, reader ReaderRoaringSetRange) {
		t.Helper()

		v, release, err := reader.Read(context.Background(), key1, filters.OperatorEqual)
		require.NoError(t, err)
		require.Equal(t, []uint64{1}, v.ToArray())
		release()

		v, release, err = reader.Read(context.Background(), key2, filters.OperatorEqual)
		require.NoError(t, err)
		require.Equal(t, []uint64{2}, v.ToArray())
		release()
	}
	validateReader(t, reader)

	// prepare compacted segment that merges segA and segB
	segAB := newFakeRoaringSetRangeSegment(map[uint64]*sroar.Bitmap{
		key1: roaringset.NewBitmap(1),
		key2: roaringset.NewBitmap(2),
	}, sroar.NewBitmap())

	// perform in-memory switch (like compaction)
	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments, "segment list should contain only the compacted segment")

	// prove that the old consistent view is still valid (reads must not be affected)
	validateReader(t, reader)
	require.Equal(t, segAB.getCounter, 0, "new segment should not have received calls")
	countA := segA.getCounter
	countB := segB.getCounter

	// prove that a new consistent view sees the (compacted) latest state
	reader2 := createReaderFromConsistentViewOfSegments()
	defer reader2.Close()

	validateReader(t, reader2)
	require.Greater(t, segAB.getCounter, 0, "new segment should have received calls")
	require.Equal(t, countA, segA.getCounter, "old segmentA should not have received calls")
	require.Equal(t, countB, segB.getCounter, "old segmentB should not have received calls")
}

func TestSegmentGroup_Set_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()

	// initial segment
	segmentData := map[string][][]byte{
		"key1": {[]byte("v1")},
	}
	sg := &SegmentGroup{
		segments: []Segment{newFakeSetSegment(segmentData)},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	raw, err := sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got := newSetDecoder().Do(raw)
	require.ElementsMatch(t, [][]byte{[]byte("v1")}, got, "k==v on initial state")

	// append new segment (Set semantics: union/accumulation)
	segment2Data := map[string][][]byte{
		"key1": {[]byte("v2")},
	}
	sg.addInitializedSegment(newFakeSetSegment(segment2Data))

	// old view remains unchanged
	raw, err = sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got = newSetDecoder().Do(raw)
	require.ElementsMatch(t, [][]byte{[]byte("v1")}, got, "old view unchanged after segment addition")

	// new readers see union from both segments
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	raw, err = sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got = newSetDecoder().Do(raw)
	require.ElementsMatch(t, [][]byte{[]byte("v1"), []byte("v2")}, got, "new view sees accumulated values")
}

func TestSegmentGroup_Set_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()

	// initial two segments
	segA := newFakeSetSegment(map[string][][]byte{
		"key1": {[]byte("a1")},
	})
	segB := newFakeSetSegment(map[string][][]byte{
		"key2": {[]byte("b2")},
	})

	sg := &SegmentGroup{
		logger:   logger,
		segments: []Segment{segA, segB},
	}

	// take a consistent view before switch
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	// old view should read from segA/segB as expected
	validateView := func(t *testing.T, segments []Segment) {
		raw, err := sg.getCollection([]byte("key1"), segments)
		require.NoError(t, err)
		got := newSetDecoder().Do(raw)
		require.ElementsMatch(t, [][]byte{[]byte("a1")}, got, "key1 on initial view")

		raw, err = sg.getCollection([]byte("key2"), segments)
		require.NoError(t, err)
		got = newSetDecoder().Do(raw)
		require.ElementsMatch(t, [][]byte{[]byte("b2")}, got, "key2 on initial view")
	}
	validateView(t, segments)

	// compacted segment containing both keys
	segAB := newFakeSetSegment(map[string][][]byte{
		"key1": {[]byte("a1")},
		"key2": {[]byte("b2")},
	})

	// perform in-memory switch
	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments, "segment list should now be the compacted one")

	// prove the old view still works (must not require segAB)
	validateView(t, segments)
	require.Equal(t, 0, segAB.getCounter, "new segment should not have received calls on old view")

	// new consistent view should hit segAB
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	validateView(t, segments)
	require.Greater(t, segAB.getCounter, 0, "compacted segment should have received calls on new view")
}

func TestSegmentGroup_Map_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()

	// initial segment
	segmentData := map[string][]MapPair{
		"key1": {{Key: []byte("k1"), Value: []byte("v1")}},
	}
	sg := &SegmentGroup{
		segments: []Segment{newFakeMapSegment(segmentData)},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	raw, err := sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got, err := newMapDecoder().Do(raw, false)
	require.NoError(t, err)
	expected := []MapPair{
		{Key: []byte("k1"), Value: []byte("v1")},
	}
	require.ElementsMatch(t, expected, got, "k==v on initial state")

	// append new segment (Map semantics: union/accumulation)
	segment2Data := map[string][]MapPair{
		"key1": {{Key: []byte("k2"), Value: []byte("v2")}},
	}
	sg.addInitializedSegment(newFakeMapSegment(segment2Data))

	// old view remains unchanged
	raw, err = sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got, err = newMapDecoder().Do(raw, false)
	require.NoError(t, err)

	expected = []MapPair{
		{Key: []byte("k1"), Value: []byte("v1")},
	}
	require.ElementsMatch(t, expected, got, "old view unchanged after segment addition")

	// new readers see union from both segments
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	raw, err = sg.getCollection([]byte("key1"), segments)
	require.NoError(t, err)
	got, err = newMapDecoder().Do(raw, false)
	require.NoError(t, err)
	require.NoError(t, err)

	expected = []MapPair{
		{Key: []byte("k1"), Value: []byte("v1")},
		{Key: []byte("k2"), Value: []byte("v2")},
	}
	require.ElementsMatch(t, expected, got, "new readers see both pairs")
}

func TestSegmentGroup_Map_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()

	// initial two segments
	segA := newFakeMapSegment(map[string][]MapPair{
		"key1": {{Key: []byte("ka1"), Value: []byte("va1")}},
	})
	segB := newFakeMapSegment(map[string][]MapPair{
		"key2": {{Key: []byte("kb1"), Value: []byte("vb1")}},
	})

	sg := &SegmentGroup{
		logger:   logger,
		segments: []Segment{segA, segB},
	}

	// take a consistent view before switch
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	validateView := func(t *testing.T, segments []Segment) {
		raw, err := sg.getCollection([]byte("key1"), segments)
		require.NoError(t, err)
		got, err := newMapDecoder().Do(raw, false)
		require.NoError(t, err)
		expected := []MapPair{{Key: []byte("ka1"), Value: []byte("va1")}}
		require.ElementsMatch(t, expected, got, "key1 on initial view")

		raw, err = sg.getCollection([]byte("key2"), segments)
		require.NoError(t, err)
		got, err = newMapDecoder().Do(raw, false)
		require.NoError(t, err)
		expected = []MapPair{{Key: []byte("kb1"), Value: []byte("vb1")}}
		require.ElementsMatch(t, expected, got, "key2 on initial view")
	}
	validateView(t, segments)

	// compacted segment containing both keys
	segAB := newFakeMapSegment(map[string][]MapPair{
		"key1": {{Key: []byte("ka1"), Value: []byte("va1")}},
		"key2": {{Key: []byte("kb1"), Value: []byte("vb1")}},
	})

	// perform in-memory switch
	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments, "segment list should now be the compacted one")

	// prove the old view still works (must not require segAB)
	validateView(t, segments)

	require.Equal(t, 0, segAB.getCounter, "new segment should not have received calls on old view")

	// new consistent view should hit segAB
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	validateView(t, segments)
	require.Greater(t, segAB.getCounter, 0, "compacted segment should have received calls on new view")
}

func TestSegmentGroup_Inverted_ConsistentViewAcrossSegmentAddition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// initial segment
	segmentData := map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(0, 2, 1, false)},
	}
	sg := &SegmentGroup{
		segments: []Segment{newFakeInvertedSegment(segmentData)},
	}

	// control before segment changes
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	require.NoError(t, validateMapPairListVsBlockMaxSearchFromSingleSegment(ctx, segments[0], []kv{
		{key: []byte("key1"), values: []MapPair{NewMapPairFromDocIdAndTf(0, 2, 1, false)}},
	}))

	// append new segment (Inverted semantics: union/accumulation)
	segment2Data := map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(1, 2, 1, false)},
	}
	sg.addInitializedSegment(newFakeInvertedSegment(segment2Data))

	// old view remains unchanged
	require.NoError(t, validateMapPairListVsBlockMaxSearchFromSingleSegment(ctx, segments[0], []kv{
		{key: []byte("key1"), values: []MapPair{NewMapPairFromDocIdAndTf(0, 2, 1, false)}},
	}))

	// new readers see union from both segments
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	require.NoError(t, validateMapPairListVsBlockMaxSearchFromSegments(ctx, segments, []kv{
		{key: []byte("key1"), values: []MapPair{
			NewMapPairFromDocIdAndTf(0, 2, 1, false),
			NewMapPairFromDocIdAndTf(1, 2, 1, false),
		}},
	}))
}

func TestSegmentGroup_Inverted_ConsistentViewAcrossSegmentSwitch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	logger, _ := test.NewNullLogger()

	// initial two segments
	segA := newFakeInvertedSegment(map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(0, 2, 1, false)},
	})
	segB := newFakeInvertedSegment(map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(1, 2, 1, false)},
	})

	sg := &SegmentGroup{
		logger:   logger,
		segments: []Segment{segA, segB},
	}

	// take a consistent view before switch
	segments, release := sg.getConsistentViewOfSegments()
	defer release()

	validateView := func(t *testing.T, segments []Segment) {
		require.NoError(t, validateMapPairListVsBlockMaxSearchFromSegments(ctx, segments, []kv{
			{key: []byte("key1"), values: []MapPair{
				NewMapPairFromDocIdAndTf(0, 2, 1, false),
				NewMapPairFromDocIdAndTf(1, 2, 1, false),
			}},
		}))
	}
	validateView(t, segments)

	// compacted segment containing both keys
	segAB := newFakeInvertedSegment(map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(0, 2, 1, false), NewMapPairFromDocIdAndTf(1, 2, 1, false)},
	})

	// perform in-memory switch
	newSegmentReplacer(sg, 0, 1, segAB).switchInMemory()
	require.Equal(t, []Segment{segAB}, sg.segments, "segment list should now be the compacted one")

	// prove the old view still works (must not require segAB)
	validateView(t, segments)

	require.Equal(t, 0, segAB.getCounter, "new segment should not have received calls on old view")

	// new consistent view should hit segAB
	segments, release = sg.getConsistentViewOfSegments()
	defer release()

	validateView(t, segments)
	require.Greater(t, segAB.getCounter, 0, "compacted segment should have received calls on new view")
}

func TestSegmentGroup_ExistsWithSegmentList(t *testing.T) {
	t.Run("key found in segment", func(t *testing.T) {
		segmentData := map[string][]byte{
			"key1": []byte("value1"),
		}
		sg := &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{newFakeReplaceSegment(segmentData)},
		}

		segments, release := sg.getConsistentViewOfSegments()
		defer release()

		err := sg.existsWithSegmentList([]byte("key1"), segments)
		require.NoError(t, err)
	})

	t.Run("key not found in any segment", func(t *testing.T) {
		segmentData := map[string][]byte{
			"key1": []byte("value1"),
		}
		sg := &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{newFakeReplaceSegment(segmentData)},
		}

		segments, release := sg.getConsistentViewOfSegments()
		defer release()

		err := sg.existsWithSegmentList([]byte("nonexistent"), segments)
		assert.ErrorIs(t, err, lsmkv.NotFound)
	})

	t.Run("key in older segment overridden by newer", func(t *testing.T) {
		// older segment has key1
		seg1 := newFakeReplaceSegment(map[string][]byte{
			"key1": []byte("old-value"),
		})
		// newer segment also has key1
		seg2 := newFakeReplaceSegment(map[string][]byte{
			"key1": []byte("new-value"),
		})
		sg := &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{seg1, seg2}, // seg2 is newer (higher index)
		}

		segments, release := sg.getConsistentViewOfSegments()
		defer release()

		err := sg.existsWithSegmentList([]byte("key1"), segments)
		require.NoError(t, err)
	})

	t.Run("exists and get return consistent results", func(t *testing.T) {
		segmentData := map[string][]byte{
			"key1": []byte("value1"),
		}
		sg := &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{newFakeReplaceSegment(segmentData)},
		}

		segments, release := sg.getConsistentViewOfSegments()
		defer release()

		// For existing key
		existsErr := sg.existsWithSegmentList([]byte("key1"), segments)
		_, getErr := sg.getWithSegmentList([]byte("key1"), segments)
		assert.NoError(t, existsErr)
		assert.NoError(t, getErr)

		// For non-existing key
		existsErr = sg.existsWithSegmentList([]byte("nonexistent"), segments)
		_, getErr = sg.getWithSegmentList([]byte("nonexistent"), segments)
		assert.ErrorIs(t, existsErr, lsmkv.NotFound)
		assert.ErrorIs(t, getErr, lsmkv.NotFound)
	})

	t.Run("multiple segments with different keys", func(t *testing.T) {
		seg1 := newFakeReplaceSegment(map[string][]byte{
			"key1": []byte("value1"),
		})
		seg2 := newFakeReplaceSegment(map[string][]byte{
			"key2": []byte("value2"),
		})
		sg := &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{seg1, seg2},
		}

		segments, release := sg.getConsistentViewOfSegments()
		defer release()

		// Both keys should exist
		err := sg.existsWithSegmentList([]byte("key1"), segments)
		require.NoError(t, err)

		err = sg.existsWithSegmentList([]byte("key2"), segments)
		require.NoError(t, err)

		// Non-existent key should return NotFound
		err = sg.existsWithSegmentList([]byte("key3"), segments)
		assert.ErrorIs(t, err, lsmkv.NotFound)
	})
}

func TestInterruptedCompactions(t *testing.T) {
	tests := []struct {
		name  string
		names []string
		want  map[string]bool
	}{
		{
			name:  "left segment marked, right present",
			names: []string{"segment-1.db.7.deleteme", "segment-2.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "both marked",
			names: []string{"segment-1.db.7.deleteme", "segment-2.db.8.deleteme", "segment-1_2.l1.s0.db.tmp"},
			want:  map[string]bool{"segment-1_2.l1.s0.db.tmp": true},
		},
		{
			name:  "left segment's sidecars only",
			names: []string{"segment-1.bloom", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "another segment's id starts with the left one's",
			names: []string{"segment-10.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{"segment-1_2.db.tmp": true},
		},
		{
			name:  "left segment present",
			names: []string{"segment-1.db", "segment-2.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "left segment present with level and strategy",
			names: []string{"segment-1.l0.s0.db", "segment-1_2.l1.s0.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "left segment present, right merged away",
			names: []string{"segment-1.db", "segment-3.db", "segment-1_2.db.tmp"},
			want:  map[string]bool{},
		},
		{
			name:  "not a merged segment",
			names: []string{"segment-3.db.tmp", "segment-2.bloom.tmp", "segment-1_2.l1.s0.metadata.tmp", "segment-1_2_3.db.tmp"},
			want:  map[string]bool{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range tt.names {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o644))
			}
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Equal(t, tt.want, InterruptedCompactions(entries))
		})
	}
}
