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

//go:build integrationTest

package lsmkv

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// TestCompactor_AbortOnShouldAbort exercises the abort contract for every
// strategy that SegmentGroup.compactOnce dispatches to. See
// weaviate/0-weaviate-issues#250.
func TestCompactor_AbortOnShouldAbort(t *testing.T) {
	cases := []struct {
		name     string
		strategy string
		seed     func(t *testing.T, bucket *Bucket, seg, n int)
	}{
		{
			name:     "replace",
			strategy: StrategyReplace,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				for i := 0; i < n; i++ {
					key := []byte(fmt.Sprintf("seg-%d-key-%08d", seg, i))
					val := []byte(fmt.Sprintf("value-%d", i))
					require.NoError(t, bucket.Put(key, val))
				}
			},
		},
		{
			name:     "set",
			strategy: StrategySetCollection,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				for i := 0; i < n; i++ {
					key := []byte(fmt.Sprintf("seg-%d-key-%08d", seg, i))
					vals := [][]byte{
						[]byte(fmt.Sprintf("val-a-%d", i)),
						[]byte(fmt.Sprintf("val-b-%d", i)),
					}
					require.NoError(t, bucket.SetAdd(key, vals))
				}
			},
		},
		{
			name:     "map",
			strategy: StrategyMapCollection,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				for i := 0; i < n; i++ {
					key := []byte(fmt.Sprintf("seg-%d-key-%08d", seg, i))
					pair := MapPair{
						Key:   []byte(fmt.Sprintf("mk-%d", i)),
						Value: []byte(fmt.Sprintf("mv-%d", i)),
					}
					require.NoError(t, bucket.MapSet(key, pair))
				}
			},
		},
		{
			name:     "inverted",
			strategy: StrategyInverted,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				for i := 0; i < n; i++ {
					key := []byte(fmt.Sprintf("seg-%d-row-%08d", seg, i))
					require.NoError(t, bucket.InvertedSet(key, uint64(seg*n+i), float32(i+1), float32(i+2)))
				}
			},
		},
		{
			name:     "roaringset",
			strategy: StrategyRoaringSet,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				for i := 0; i < n; i++ {
					key := []byte(fmt.Sprintf("seg-%d-key-%08d", seg, i))
					require.NoError(t, bucket.RoaringSetAddOne(key, uint64(seg*n+i)))
				}
			},
		},
		{
			name:     "roaringsetrange",
			strategy: StrategyRoaringSetRange,
			seed: func(t *testing.T, bucket *Bucket, seg, n int) {
				// roaringsetrange uses a single bitmap keyed by a value;
				// stamping `n` distinct ids per seg keeps both segments
				// non-empty so the merge has work to do.
				for i := 0; i < n; i++ {
					require.NoError(t, bucket.RoaringSetRangeAdd(uint64(seg*n+i), uint64(i)))
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dirName := t.TempDir()

			bucket, err := NewBucketCreator().NewBucket(ctx, dirName, dirName, nullLogger(), nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
				WithStrategy(tc.strategy),
			)
			require.NoError(t, err)
			defer bucket.Shutdown(ctx)
			bucket.SetMemtableThreshold(1e9)

			for seg := 0; seg < 2; seg++ {
				tc.seed(t, bucket, seg, 5000)
				require.NoError(t, bucket.FlushAndSwitch())
			}
			require.GreaterOrEqual(t, len(bucket.disk.segments), 2,
				"need at least two segments on disk to exercise compactOnce")

			// direct path: pre-cancelled ctx into the inner compactor
			t.Run("direct", func(t *testing.T) {
				abortCtx, cancel := context.WithCancel(ctx)
				cancel()
				start := time.Now()
				compacted, err := bucket.disk.compactOnce(abortCtx)
				elapsed := time.Since(start)
				require.NoError(t, err)
				assert.False(t, compacted)
				assert.Less(t, elapsed, 3*time.Second, "observed %s", elapsed)
				assertNoTempFiles(t, dirName)
			})

			// bridge path: shouldAbort=true exercised through compactOrCleanup;
			// the bridge inside compactOnceAbortable pre-cancels the ctx so the
			// compactor sees the abort on its first sample.
			t.Run("bridge", func(t *testing.T) {
				var polls atomic.Int64
				start := time.Now()
				didWork := bucket.disk.compactOrCleanup(func() bool {
					polls.Add(1)
					return true
				})
				elapsed := time.Since(start)
				assert.False(t, didWork)
				assert.NotZero(t, polls.Load(), "the bridge must read shouldAbort once there is a pair to merge")
				assert.Less(t, elapsed, 3*time.Second, "observed %s", elapsed)
				assertNoTempFiles(t, dirName)
			})

			// the aborts above must not have compromised the segments. Driven
			// through compactOrCleanup with a live poller, so the merge runs
			// alongside the watcher goroutine the bridge starts.
			t.Run("compaction still succeeds afterwards", func(t *testing.T) {
				require.True(t, bucket.disk.compactOrCleanup(func() bool { return false }))
				require.Len(t, bucket.disk.segments, 1)

				_, err = os.Stat(bucket.disk.segments[0].getPath())
				require.NoError(t, err, "compacted segment must survive on disk")
				assertNoTempFiles(t, dirName)
			})
		})
	}
}

// TestCompactor_FailedCompactionDiscardsNewSegment covers the non-abort failure
// exit: a compactor error must leave no .tmp behind either. The error is injected
// through shouldSkipKey, which only the set strategy consults.
func TestCompactor_FailedCompactionDiscardsNewSegment(t *testing.T) {
	ctx := context.Background()
	dirName := t.TempDir()

	bucket, err := NewBucketCreator().NewBucket(ctx, dirName, dirName, nullLogger(), nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategySetCollection),
	)
	require.NoError(t, err)
	defer bucket.Shutdown(ctx)
	bucket.SetMemtableThreshold(1e9)

	for seg := 0; seg < 2; seg++ {
		for i := 0; i < 100; i++ {
			key := []byte(fmt.Sprintf("seg-%d-key-%08d", seg, i))
			require.NoError(t, bucket.SetAdd(key, [][]byte{[]byte("val")}))
		}
		require.NoError(t, bucket.FlushAndSwitch())
	}
	require.Len(t, bucket.disk.segments, 2)

	// set after flushing so only the compaction sees the failure
	bucket.disk.shouldSkipKey = func(key []byte, ctx context.Context) (bool, error) {
		return false, fmt.Errorf("cannot decide on key %q", key)
	}

	compacted, err := bucket.disk.compactOnce(ctx)
	require.Error(t, err)
	assert.False(t, compacted)
	assert.Len(t, bucket.disk.segments, 2, "both sources must survive a failed compaction")
	assertNoTempFiles(t, dirName)
}

// TestCompactor_FailedSwitchKeepsNewSegment pins the other side of the discard
// flag. Once switchOnDisk has marked a source for deletion the new file is the
// only copy of the merged data, so a failure after that point must keep it.
//
// The switch is made to fail by planting a directory where stripTmpExtensions
// renames the new segment to. Segment info in the filename keeps that name
// distinct from the right segment's own file, which is marked for deletion first.
func TestCompactor_FailedSwitchKeepsNewSegment(t *testing.T) {
	ctx := context.Background()
	dirName := t.TempDir()

	bucket, err := NewBucketCreator().NewBucket(ctx, dirName, dirName, nullLogger(), nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyReplace),
		WithWriteSegmentInfoIntoFileName(true),
	)
	require.NoError(t, err)
	defer bucket.Shutdown(ctx)
	bucket.SetMemtableThreshold(1e9)

	for seg := 0; seg < 2; seg++ {
		for i := 0; i < 10; i++ {
			key := []byte(fmt.Sprintf("seg-%d-key-%02d", seg, i))
			require.NoError(t, bucket.Put(key, []byte("v")))
		}
		require.NoError(t, bucket.FlushAndSwitch())
	}
	require.Len(t, bucket.disk.segments, 2)

	left, right := bucket.disk.segments[0], bucket.disk.segments[1]
	leftID, rightID := segmentID(left.getPath()), segmentID(right.getPath())
	// two level-0 segments compact into level 1
	blocker := filepath.Join(dirName,
		"segment-"+rightID+segmentExtraInfo(1, left.getStrategy())+".db")
	require.NoError(t, os.Mkdir(blocker, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(blocker, "occupied"), []byte("x"), 0o644))

	compacted, err := bucket.disk.compactOnce(ctx)
	require.Error(t, err, "the planted directory must make the rename fail")
	assert.False(t, compacted)

	// both sources are marked by now, so the merged data lives only in the .tmp
	assert.NotEmpty(t, deleteMarkers(t, dirName),
		"the switch must have marked a source before failing")
	tmpName := "segment-" + leftID + "_" + rightID +
		segmentExtraInfo(1, left.getStrategy()) + ".db.tmp"
	_, err = os.Stat(filepath.Join(dirName, tmpName))
	require.NoError(t, err, "the new segment must survive a failed switch")
}

// TestSegmentGroup_StopsAfterFailedSwitch covers a switch that fails once it has
// started marking files. A compaction's .tmp can then be the only copy of a
// source segment, so no later compaction, cleanup or restart may lose a key.
func TestSegmentGroup_StopsAfterFailedSwitch(t *testing.T) {
	ctx := context.Background()

	// each plants a non-empty directory where the switch renames a file to, runs
	// the switch into it and returns the directory
	failures := []struct {
		name string
		fail func(t *testing.T, sg *SegmentGroup) string
	}{
		{
			name: "compaction, right segment mark fails",
			fail: func(t *testing.T, sg *SegmentGroup) string {
				right := sg.segments[1].(*segment)
				blocker := right.getPath() + right.deleteMarkerSuffix
				require.NoError(t, os.MkdirAll(filepath.Join(blocker, "occupied"), 0o755))
				_, err := sg.compactOnce(ctx)
				require.Error(t, err)
				return blocker
			},
		},
		{
			name: "compaction, new segment rename fails",
			fail: func(t *testing.T, sg *SegmentGroup) string {
				left, right := sg.segments[0], sg.segments[1]
				blocker := filepath.Join(sg.dir,
					"segment-"+segmentID(right.getPath())+segmentExtraInfo(1, left.getStrategy())+".db")
				require.NoError(t, os.MkdirAll(filepath.Join(blocker, "occupied"), 0o755))
				_, err := sg.compactOnce(ctx)
				require.Error(t, err)
				return blocker
			},
		},
		{
			name: "cleanup, sidecar mark fails",
			fail: func(t *testing.T, sg *SegmentGroup) string {
				candidate := sg.segments[0].(*segment)
				blocker := candidate.bloomFilterPath() + candidate.deleteMarkerSuffix
				require.NoError(t, os.MkdirAll(filepath.Join(blocker, "occupied"), 0o755))
				_, err := sg.segmentCleaner.cleanupOnce(func() bool { return false })
				require.Error(t, err)
				return blocker
			},
		},
	}

	retries := []struct {
		name  string
		retry func(sg *SegmentGroup) (bool, error)
	}{
		{name: "restart"},
		{name: "compaction aborts", retry: func(sg *SegmentGroup) (bool, error) {
			return sg.compactOnceAbortable(ctx, func() bool { return true })
		}},
		{name: "compaction completes", retry: func(sg *SegmentGroup) (bool, error) {
			return sg.compactOnce(ctx)
		}},
		{name: "cleanup aborts", retry: func(sg *SegmentGroup) (bool, error) {
			calls := 0
			return sg.segmentCleaner.cleanupOnce(func() bool { calls++; return calls > 1 })
		}},
		{name: "cleanup completes", retry: func(sg *SegmentGroup) (bool, error) {
			return sg.segmentCleaner.cleanupOnce(func() bool { return false })
		}},
	}

	open := func(t *testing.T, dir string) *Bucket {
		b, err := NewBucketCreator().NewBucket(ctx, dir, dir, nullLogger(), nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace),
			WithWriteSegmentInfoIntoFileName(true),
			WithSegmentsCleanupInterval(time.Second),
			WithCalcCountNetAdditions(true),
		)
		require.NoError(t, err)
		b.SetMemtableThreshold(1e9)
		return b
	}
	write := func(t *testing.T, b *Bucket, prefix string) {
		for i := 0; i < 200; i++ {
			require.NoError(t, b.Put([]byte(fmt.Sprintf("%s-%03d", prefix, i)), []byte(prefix)))
		}
		require.NoError(t, b.FlushAndSwitch())
	}
	requireAll := func(t *testing.T, b *Bucket) {
		for _, prefix := range []string{"left", "right", "new"} {
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("%s-%03d", prefix, i)
				v, err := b.Get([]byte(key))
				require.NoError(t, err)
				require.Equal(t, prefix, string(v), key)
			}
		}
	}

	for _, f := range failures {
		for _, r := range retries {
			t.Run(f.name+", then "+r.name, func(t *testing.T) {
				dir := t.TempDir()
				bucket := open(t, dir)
				write(t, bucket, "left")
				write(t, bucket, "right")
				require.Len(t, bucket.disk.segments, 2)

				blocker := f.fail(t, bucket.disk)
				if r.retry != nil {
					didWork, err := r.retry(bucket.disk)
					require.NoError(t, err)
					require.False(t, didWork, "the segments no longer match the disk until a reload")
				}
				write(t, bucket, "new")
				requireAll(t, bucket)
				require.NoError(t, bucket.Shutdown(ctx))

				require.NoError(t, os.RemoveAll(blocker))
				bucket = open(t, dir)
				defer bucket.Shutdown(ctx)
				requireAll(t, bucket)
			})
		}
	}
}

// TestSegmentGroup_CopyAfterFailedSwitch: after a switch failed midway the
// .tmp holds the left segment's only copy until a reload, so every copy of the
// live bucket must keep it for the restore's load to adopt.
func TestSegmentGroup_CopyAfterFailedSwitch(t *testing.T) {
	ctx := context.Background()
	open := func(dir string) *Bucket {
		b, err := NewBucketCreator().NewBucket(ctx, dir, dir, nullLogger(), nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace), WithWriteSegmentInfoIntoFileName(true))
		require.NoError(t, err)
		b.SetMemtableThreshold(1e9)
		return b
	}
	copiers := []struct {
		name string
		copy func(t *testing.T, b *Bucket) (restored *Bucket)
	}{
		{name: "backup file list", copy: func(t *testing.T, b *Bucket) *Bucket {
			require.NoError(t, b.pauseCompaction(ctx))
			defer b.resumeCompaction(ctx)
			files, err := b.ListFiles(ctx, "")
			require.NoError(t, err)
			restoreDir := t.TempDir()
			for _, name := range files {
				require.NotEqual(t, DeleteMarkerSuffix, filepath.Ext(name))
				data, err := os.ReadFile(filepath.Join(b.GetDir(), name))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(restoreDir, name), data, 0o644))
			}
			return open(restoreDir)
		}},
		{name: "snapshot", copy: func(t *testing.T, b *Bucket) *Bucket {
			dir, err := b.CreateSnapshot(ctx, t.TempDir(), "snapshot")
			require.NoError(t, err)
			snapshot, err := NewSnapshotBucket(ctx, dir, nullLogger(), WithStrategy(StrategyReplace), WithWriteSegmentInfoIntoFileName(true))
			require.NoError(t, err)
			return snapshot
		}},
	}
	// each plants a non-empty directory where the switch renames a file to
	blockers := []struct {
		name    string
		blocker func(sg *SegmentGroup) string
	}{
		{name: "right segment mark fails", blocker: func(sg *SegmentGroup) string {
			right := sg.segments[1].(*segment)
			return right.getPath() + right.deleteMarkerSuffix
		}},
		{name: "new segment rename fails", blocker: func(sg *SegmentGroup) string {
			left, right := sg.segments[0], sg.segments[1]
			return filepath.Join(sg.dir, "segment-"+segmentID(right.getPath())+segmentExtraInfo(1, left.getStrategy())+".db")
		}},
	}
	requireAllKeys := func(t *testing.T, b *Bucket) {
		t.Helper()
		for _, prefix := range []string{"left", "right"} {
			for i := 0; i < 10; i++ {
				key := fmt.Sprintf("%s-%02d", prefix, i)
				v, err := b.Get([]byte(key))
				require.NoError(t, err)
				require.Equal(t, prefix, string(v), key)
			}
		}
	}
	for _, bl := range blockers {
		for _, c := range copiers {
			t.Run(bl.name+", "+c.name, func(t *testing.T) {
				bucket := open(t.TempDir())
				defer bucket.Shutdown(ctx)
				for _, prefix := range []string{"left", "right"} {
					for i := 0; i < 10; i++ {
						require.NoError(t, bucket.Put([]byte(fmt.Sprintf("%s-%02d", prefix, i)), []byte(prefix)))
					}
					require.NoError(t, bucket.FlushAndSwitch())
				}
				require.NoError(t, os.MkdirAll(filepath.Join(bl.blocker(bucket.disk), "occupied"), 0o755))
				_, err := bucket.disk.compactOnce(ctx)
				require.Error(t, err)

				restored := c.copy(t, bucket)
				defer restored.Shutdown(ctx)
				requireAllKeys(t, restored)
				requireAllKeys(t, bucket)
			})
		}
	}
}

// deleteMarkers lists the files in dir that are marked for deletion.
func deleteMarkers(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)

	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), DeleteMarkerSuffix) {
			names = append(names, e.Name())
		}
	}
	return names
}
