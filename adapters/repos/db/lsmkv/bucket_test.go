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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/terms"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/bloomhash"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringsetrange"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/inverted"
	"github.com/weaviate/weaviate/entities/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/shutdownreport"
	"github.com/weaviate/weaviate/entities/shutdownreport/shutdownreporttest"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/config"
)

type bucketTest struct {
	name string
	f    func(context.Context, *testing.T, []BucketOption)
	opts []BucketOption
}

type bucketTests []bucketTest

func (tests bucketTests) run(ctx context.Context, t *testing.T) {
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Run("mmap", func(t *testing.T) {
				test.f(ctx, t, test.opts)
			})
			t.Run("pread", func(t *testing.T) {
				test.f(ctx, t, append([]BucketOption{WithPread(true)}, test.opts...))
			})
		})
	}
}

func TestBucket(t *testing.T) {
	ctx := context.Background()
	tests := bucketTests{
		{
			name: "bucket_WasDeleted_KeepTombstones",
			f:    bucket_WasDeleted_KeepTombstones,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
				WithKeepTombstones(true),
			},
		},
		{
			name: "bucket_WasDeleted_CleanupTombstones",
			f:    bucket_WasDeleted_CleanupTombstones,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
			},
		},
		{
			name: "bucketReadsIntoMemory",
			f:    bucketReadsIntoMemory,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
				WithSecondaryIndices(1),
			},
		},
		{
			name: "bucket_SecondaryPrimaryMismatch",
			f:    bucket_SecondaryPrimaryMismatch,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
				WithSecondaryIndices(1),
			},
		},
	}
	tests.run(ctx, t)
}

func bucket_WasDeleted_KeepTombstones(ctx context.Context, t *testing.T, opts []BucketOption) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, tmpDir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.Nil(t, err)
	t.Cleanup(func() {
		require.Nil(t, b.Shutdown(context.Background()))
	})

	var (
		key = []byte("key")
		val = []byte("value")
	)

	t.Run("insert object", func(t *testing.T) {
		err = b.Put(key, val)
		require.Nil(t, err)
	})

	t.Run("assert object was not deleted yet", func(t *testing.T) {
		deleted, _, err := b.WasDeleted(key)
		require.Nil(t, err)
		assert.False(t, deleted)
	})

	deletionTime := time.Now()

	time.Sleep(3 * time.Millisecond)

	t.Run("delete object", func(t *testing.T) {
		err = b.DeleteWith(key, deletionTime)
		require.Nil(t, err)
	})

	time.Sleep(1 * time.Millisecond)

	t.Run("assert object was deleted", func(t *testing.T) {
		deleted, ts, err := b.WasDeleted(key)
		require.Nil(t, err)
		assert.True(t, deleted)
		require.WithinDuration(t, deletionTime, ts, 1*time.Millisecond)
	})

	t.Run("assert a nonexistent object is not detected as deleted", func(t *testing.T) {
		deleted, _, err := b.WasDeleted([]byte("DNE"))
		require.Nil(t, err)
		assert.False(t, deleted)
	})
}

func bucket_WasDeleted_CleanupTombstones(ctx context.Context, t *testing.T, opts []BucketOption) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, tmpDir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, b.Shutdown(context.Background()))
	})

	var (
		key = []byte("key")
		val = []byte("value")
	)

	t.Run("insert object", func(t *testing.T) {
		err = b.Put(key, val)
		require.Nil(t, err)
	})

	t.Run("fails on WasDeleted without keepTombstones set (before delete)", func(t *testing.T) {
		deleted, _, err := b.WasDeleted(key)
		require.ErrorContains(t, err, "keepTombstones")
		require.False(t, deleted)
	})

	t.Run("delete object", func(t *testing.T) {
		err = b.Delete(key)
		require.Nil(t, err)
	})

	t.Run("fails on WasDeleted without keepTombstones set (after delete)", func(t *testing.T) {
		deleted, _, err := b.WasDeleted(key)
		require.ErrorContains(t, err, "keepTombstones")
		require.False(t, deleted)
	})

	t.Run("fails on WasDeleted without keepTombstones set (non-existent key)", func(t *testing.T) {
		deleted, _, err := b.WasDeleted([]byte("DNE"))
		require.ErrorContains(t, err, "keepTombstones")
		require.False(t, deleted)
	})
}

func bucketReadsIntoMemory(ctx context.Context, t *testing.T, opts []BucketOption) {
	dirName := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.Nil(t, err)

	require.Nil(t, b.Put([]byte("hello"), []byte("world"),
		WithSecondaryKey(0, []byte("bonjour"))))
	require.Nil(t, b.FlushMemtable())

	files, err := os.ReadDir(b.GetDir())
	require.Nil(t, err)

	_, ok := findFileWithExt(files, ".bloom")
	assert.True(t, ok)

	_, ok = findFileWithExt(files, "secondary.0.bloom")
	assert.True(t, ok)
	b.Shutdown(ctx)

	b2, err := NewBucketCreator().NewBucket(ctx, b.GetDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.Nil(t, err)
	defer b2.Shutdown(ctx)

	valuePrimary, err := b2.Get([]byte("hello"))
	require.Nil(t, err)
	valueSecondary := make([]byte, 5)
	valueSecondary, _, err = b2.GetBySecondaryWithBuffer(ctx, 0, []byte("bonjour"), valueSecondary)
	require.Nil(t, err)

	assert.Equal(t, []byte("world"), valuePrimary)
	assert.Equal(t, []byte("world"), valueSecondary)
}

func TestBucket_MemtableCountWithFlushing(t *testing.T) {
	b := Bucket{
		// by using an empty segment group for the disk portion, we can test the
		// memtable portion in isolation
		disk:   &SegmentGroup{strategy: StrategyReplace},
		logger: nullLogger(),
	}

	tests := []struct {
		name                string
		current             *countStats
		previous            *countStats
		expectedNetActive   int
		expectedNetPrevious int
		expectedNetTotal    int
	}{
		{
			name: "only active, only additions",
			current: &countStats{
				upsertKeys: [][]byte{[]byte("key-1")},
			},
			expectedNetActive: 1,
		},
		{
			name: "only active, both additions and deletions",
			current: &countStats{
				upsertKeys: [][]byte{[]byte("key-1")},
				// no key with key-2 ever existed, so this does not alter the net count
				tombstonedKeys: [][]byte{[]byte("key-2")},
			},
			expectedNetActive: 1,
		},
		{
			name: "an deletion that was previously added",
			current: &countStats{
				tombstonedKeys: [][]byte{[]byte("key-a")},
			},
			previous: &countStats{
				upsertKeys: [][]byte{[]byte("key-a")},
			},
			expectedNetActive:   -1,
			expectedNetPrevious: 1,
			expectedNetTotal:    0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actualActive, err := b.memtableNetCount(context.Background(), tt.current, tt.previous, []Segment{})
			require.NoError(t, err)
			assert.Equal(t, tt.expectedNetActive, actualActive)

			if tt.previous != nil {
				actualPrevious, err := b.memtableNetCount(context.Background(), tt.previous, nil, []Segment{})
				require.NoError(t, err)

				assert.Equal(t, tt.expectedNetPrevious, actualPrevious)

				assert.Equal(t, tt.expectedNetTotal, actualPrevious+actualActive)
			}
		})
	}
}

func TestBucketGetBySecondary(t *testing.T) {
	ctx := context.Background()
	dirName := t.TempDir()

	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyReplace), WithSecondaryIndices(1))
	require.Nil(t, err)

	err = b.Put([]byte("hello"), []byte("world"), WithSecondaryKey(0, []byte("bonjour")))
	require.Nil(t, err)

	value, err := b.Get([]byte("hello"))
	require.Nil(t, err)
	require.Equal(t, []byte("world"), value)

	_, err = b.GetBySecondary(ctx, 0, []byte("bonjour"))
	require.Nil(t, err)
	require.Equal(t, []byte("world"), value)

	_, err = b.GetBySecondary(ctx, 1, []byte("bonjour"))
	require.Error(t, err)

	require.Nil(t, b.FlushMemtable())

	value, err = b.Get([]byte("hello"))
	require.Nil(t, err)
	require.Equal(t, []byte("world"), value)

	_, err = b.GetBySecondary(ctx, 0, []byte("bonjour"))
	require.Nil(t, err)
	require.Equal(t, []byte("world"), value)

	_, err = b.GetBySecondary(ctx, 1, []byte("bonjour"))
	require.Error(t, err)
}

func TestBucketDelete(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	key := []byte("hello")
	value := []byte("world")
	secKey := []byte("bonjour")

	initBucket := func(t *testing.T, customOpts ...BucketOption) *Bucket {
		t.Helper()

		dirName := t.TempDir()

		opts := append([]BucketOption{
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(1),
		}, customOpts...)
		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, b.Shutdown(ctx))
		})
		return b
	}

	t.Run("delete without secondary key", func(t *testing.T) {
		t.Run("put and delete in memtable", func(t *testing.T) {
			bucket := initBucket(t, WithSkipSecondaryKeyCheck(true))

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.Delete(key)
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				// not found, as memtable's node was overwritten by one without secondary key
				assert.ErrorIs(t, err, lsmkv.NotFound)
				assert.Nil(t, val)
			})
		})

		t.Run("put in segment, delete in memtable", func(t *testing.T) {
			bucket := initBucket(t, WithSkipSecondaryKeyCheck(true))

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)
			err = bucket.Delete(key)
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})

		t.Run("put and delete in same segment", func(t *testing.T) {
			bucket := initBucket(t, WithSkipSecondaryKeyCheck(true))

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.Delete(key)
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				// not found, as memtable's node was overwritten by one without secondary key
				assert.ErrorIs(t, err, lsmkv.NotFound)
				assert.Nil(t, val)
			})
		})

		t.Run("put and delete in different segments", func(t *testing.T) {
			bucket := initBucket(t, WithSkipSecondaryKeyCheck(true))

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)
			err = bucket.Delete(key)
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})
	})

	t.Run("delete with secondary key", func(t *testing.T) {
		t.Run("put and delete in memtable", func(t *testing.T) {
			bucket := initBucket(t)

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.Delete(key, WithSecondaryKey(0, secKey))
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})

		t.Run("put in segment, delete in memtable", func(t *testing.T) {
			bucket := initBucket(t)

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)
			err = bucket.Delete(key, WithSecondaryKey(0, secKey))
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})

		t.Run("put and delete in same segment", func(t *testing.T) {
			bucket := initBucket(t)

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.Delete(key, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})

		t.Run("put and delete in different segments", func(t *testing.T) {
			bucket := initBucket(t)

			err := bucket.Put(key, value, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)
			err = bucket.Delete(key, WithSecondaryKey(0, secKey))
			require.NoError(t, err)
			err = bucket.FlushAndSwitch()
			require.NoError(t, err)

			t.Run("retrieve by primary key", func(t *testing.T) {
				val, err := bucket.get(key)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})

			t.Run("retrieve by secondary key", func(t *testing.T) {
				val, _, err := bucket.getBySecondary(ctx, 0, secKey, nil)
				assert.ErrorIs(t, err, lsmkv.Deleted)
				assert.Nil(t, val)
			})
		})
	})
}

func TestBucketInfoInFileName(t *testing.T) {
	ctx := context.Background()

	logger, _ := test.NewNullLogger()

	for _, segmentInfo := range []bool{true, false} {
		t.Run(fmt.Sprintf("%t", segmentInfo), func(t *testing.T) {
			dirName := t.TempDir()
			b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithWriteSegmentInfoIntoFileName(segmentInfo), WithStrategy(StrategyReplace),
			)
			require.NoError(t, err)
			require.NoError(t, b.Put([]byte("hello1"), []byte("world1"), WithSecondaryKey(0, []byte("bonjour1"))))
			require.NoError(t, b.FlushMemtable())
			dbFiles, _ := countDbAndWalFiles(t, dirName)
			require.Equal(t, dbFiles, 1)
		})
	}
}

func TestBucketCompactionFileName(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	tests := []struct {
		firstSegment  bool
		secondSegment bool
		compaction    bool
	}{
		{firstSegment: false, secondSegment: false, compaction: true},
		{firstSegment: false, secondSegment: true, compaction: true},
		{firstSegment: true, secondSegment: false, compaction: true},
		{firstSegment: true, secondSegment: true, compaction: true},
		{firstSegment: true, secondSegment: true, compaction: false},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("firstSegment: %t", tt.firstSegment), func(t *testing.T) {
			dirName := t.TempDir()
			b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithWriteSegmentInfoIntoFileName(tt.firstSegment), WithStrategy(StrategyReplace),
			)
			require.NoError(t, err)
			require.NoError(t, b.Put([]byte("hello1"), []byte("world1"), WithSecondaryKey(0, []byte("bonjour1"))))
			require.NoError(t, b.FlushMemtable())
			require.NoError(t, b.Shutdown(ctx))
			dbFiles, _ := countDbAndWalFiles(t, dirName)
			require.Equal(t, dbFiles, 1)
			oldNames := verifyFileInfo(t, dirName, nil, tt.firstSegment, 0)

			b, err = NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithWriteSegmentInfoIntoFileName(tt.secondSegment), WithStrategy(StrategyReplace),
			)
			require.NoError(t, err)
			require.NoError(t, b.Put([]byte("hello2"), []byte("world2"), WithSecondaryKey(0, []byte("bonjour2"))))
			require.NoError(t, b.FlushMemtable())
			require.NoError(t, b.Shutdown(ctx))

			dbFiles, _ = countDbAndWalFiles(t, dirName)
			require.Equal(t, dbFiles, 2)
			oldNames = verifyFileInfo(t, dirName, oldNames, tt.secondSegment, 0)

			b, err = NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithWriteSegmentInfoIntoFileName(tt.compaction), WithStrategy(StrategyReplace),
			)
			require.NoError(t, err)
			compact, err := b.disk.compactOnce(context.Background())
			require.NoError(t, err)
			require.True(t, compact)
			dbFiles, _ = countDbAndWalFiles(t, dirName)
			require.Equal(t, dbFiles, 1)
			verifyFileInfo(t, dirName, oldNames, tt.compaction, 1)
		})
	}
}

func countDbAndWalFiles(t *testing.T, path string) (int, int) {
	t.Helper()
	return len(filesWithExt(t, path, ".db")), len(filesWithExt(t, path, ".wal"))
}

func verifyFileInfo(t *testing.T, path string, oldEntries []string, segmentInfo bool, level int) []string {
	t.Helper()
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	fileNames := []string{}
	for _, entry := range entries {
		fileNames = append(fileNames, entry.Name())
		if oldEntries != nil && slices.Contains(oldEntries, entry.Name()) {
			continue
		}
		if filepath.Ext(entry.Name()) == ".db" {
			if segmentInfo {
				require.Contains(t, entry.Name(), fmt.Sprintf(".l%d.", level))
				require.Contains(t, entry.Name(), ".s0.")
			} else {
				require.NotRegexp(t, regexp.MustCompile(`\.l\d+\.`), entry.Name())
				require.NotContains(t, entry.Name(), ".s0.")
			}
		}
	}
	return fileNames
}

// A flush that cannot look up a key in the segments below must not save a
// count that takes an update as a new object: Count is exact or fails, also
// after a compaction, a cleanup or a reload. The cheaper counts keep working
// with an upper bound. Compaction leaves the segment out until it can count it,
// and cleanup waits.
func TestFlushedNetCountWithALookupError(t *testing.T) {
	logger, _ := test.NewNullLogger()
	ctx := context.Background()
	// key-a and key-b, which the flush that cannot count adds
	const want = 2

	compact := func(t *testing.T, b *Bucket) {
		compacted, err := b.disk.compactOnce(ctx)
		require.NoError(t, err)
		require.True(t, compacted)
		count, err := b.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, want, count)
	}
	cleanup := func(t *testing.T, b *Bucket) bool {
		cleaned, err := b.disk.segmentCleaner.cleanupOnce(func() bool { return false })
		require.NoError(t, err)
		return cleaned
	}
	compactWhileLookupsFail := func(t *testing.T, b *Bucket) {
		restore := failLookups(b)
		compacted, err := b.disk.compactOnce(ctx)
		restore()
		require.NoError(t, err)
		require.False(t, compacted)
	}
	healed := func(t *testing.T, b *Bucket) {
		b.disk.healCounts(nil)
		count, err := b.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, want, count)
		require.EqualValues(t, want, diskObjectCount(t, b.dir))
	}
	cleanupBelow := func(t *testing.T, b *Bucket) {
		// a level-1 bottom segment, so compaction pairs the two above it
		require.NoError(t, b.Put([]byte("key-a"), []byte("value-0")))
		require.NoError(t, b.FlushAndSwitch())
		compacted, err := b.disk.compactOnce(ctx)
		require.NoError(t, err)
		require.True(t, compacted)

		require.NoError(t, b.Put([]byte("key-a"), []byte("value-1")))
		require.NoError(t, b.FlushAndSwitch())
		require.True(t, cleanup(t, b))
	}

	journeys := []struct {
		name string
		opts []BucketOption
		// before runs ahead of the flush that cannot count, after runs past it
		before, after func(t *testing.T, b *Bucket)
	}{
		{name: "reload"},
		{
			// left out for a while, so the pair is not merged in vain
			name: "compaction while lookups fail",
			after: func(t *testing.T, b *Bucket) {
				compactWhileLookupsFail(t, b)
				compacted, err := b.disk.compactOnce(ctx)
				require.NoError(t, err)
				require.False(t, compacted)
			},
		},
		{
			name: "compaction once lookups work again",
			after: func(t *testing.T, b *Bucket) {
				compactWhileLookupsFail(t, b)
				b.disk.countRetryAt.Store(0) // as after countRetryInterval
				compact(t, b)
			},
		},
		{name: "compaction", after: compact},
		{
			name: "compaction of newer segments while lookups fail",
			after: func(t *testing.T, b *Bucket) {
				require.NoError(t, b.Put([]byte("key-a"), []byte("value-3")))
				require.NoError(t, b.FlushAndSwitch())
				require.NoError(t, b.Put([]byte("key-b"), []byte("value-2")))
				require.NoError(t, b.FlushAndSwitch())
				defer failLookups(b)()
				compacted, err := b.disk.compactOnce(ctx)
				require.NoError(t, err)
				require.True(t, compacted)
				// rather than kept at the level of the segment left out
				require.Equal(t, uint16(1), b.disk.segments[len(b.disk.segments)-1].getLevel())
			},
		},
		{name: "heal", after: healed},
		{
			name: "heal while lookups fail",
			after: func(t *testing.T, b *Bucket) {
				restore := failLookups(b)
				for _, delay := range []time.Duration{countRetryInterval, 2 * countRetryInterval} {
					b.disk.countRetryAt.Store(0)
					b.disk.healCounts(nil)
					require.Equal(t, delay, time.Duration(b.disk.countRetryDelay.Load()))
				}
				restore()
				b.disk.healCounts(nil) // not before the delay
				_, err := b.Count(ctx)
				require.ErrorIs(t, err, errCountUnknown)
				b.disk.countRetryAt.Store(0)
				b.disk.healCounts(func() bool { return true })
				_, err = b.Count(ctx)
				require.ErrorIs(t, err, errCountUnknown)
				b.disk.countRetryAt.Store(0)
				healed(t, b)
				require.Zero(t, b.disk.countRetryDelay.Load())
			},
		},
		{
			// as for a flush while a cleanup runs, which raises the reach past it
			name:   "heal within the cleanup reach",
			opts:   []BucketOption{WithSegmentsCleanupInterval(time.Second)},
			before: cleanupBelow,
			after: func(t *testing.T, b *Bucket) {
				require.NoError(t, b.disk.extendCleanupReach(b.disk.segments[len(b.disk.segments)-1].getPath()))
				healed(t, b)
			},
		},
		{
			name: "cleanup once the count healed",
			opts: []BucketOption{WithSegmentsCleanupInterval(time.Second)},
			after: func(t *testing.T, b *Bucket) {
				require.False(t, cleanup(t, b))
				b.disk.healCounts(nil)
				require.True(t, cleanup(t, b))
			},
		},
		{
			// a cleanup can drop the row below that the count looks for again
			name:  "cleanup",
			opts:  []BucketOption{WithSegmentsCleanupInterval(time.Second)},
			after: func(t *testing.T, b *Bucket) { require.False(t, cleanup(t, b)) },
		},
		{
			name: "cleanup once a compaction counted",
			opts: []BucketOption{WithSegmentsCleanupInterval(time.Second)},
			after: func(t *testing.T, b *Bucket) {
				compact(t, b)
				require.NoError(t, b.Put([]byte("key-a"), []byte("value-3")))
				require.NoError(t, b.FlushAndSwitch())
				require.True(t, cleanup(t, b))
			},
		},
		{
			// the unknown segment merges with one that superseded a row cleanup
			// dropped below them
			name:   "compaction after a cleanup",
			opts:   []BucketOption{WithSegmentsCleanupInterval(time.Second)},
			before: cleanupBelow,
			after:  compact,
		},
	}

	for _, j := range journeys {
		for _, writeMetadata := range []bool{false, true} {
			for _, lazy := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/metadata %v/lazy %v", j.name, writeMetadata, lazy), func(t *testing.T) {
					dir := t.TempDir()
					open := func() *Bucket {
						b, err := NewBucketCreator().NewBucket(ctx, dir, "", logger, nil,
							cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
							append([]BucketOption{
								WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace),
								WithWriteMetadata(writeMetadata), WithLazySegmentLoading(lazy),
							}, j.opts...)...)
						require.NoError(t, err)
						return b
					}
					requireExactOrFails := func(b *Bucket) {
						t.Helper()
						if count, err := b.Count(ctx); err == nil {
							require.Equal(t, want, count)
						}
						for _, upperBound := range []func() (int, error){b.CountAsync, b.CountApproximate, b.CountUpperBound} {
							count, err := upperBound()
							require.NoError(t, err)
							require.GreaterOrEqual(t, count, want)
						}
					}

					b := open()
					require.NoError(t, b.Put([]byte("key-a"), []byte("value")))
					require.NoError(t, b.FlushAndSwitch())
					if j.before != nil {
						j.before(t, b)
					}
					require.NoError(t, b.Put([]byte("key-a"), []byte("value-2")))
					require.NoError(t, b.Put([]byte("key-b"), []byte("value")))
					restore := failLookups(b)
					require.NoError(t, b.FlushAndSwitch())
					restore()
					requireExactOrFails(b)

					if j.after != nil {
						j.after(t, b)
					}
					requireExactOrFails(b)

					require.NoError(t, b.Shutdown(ctx))
					b = open()
					defer b.Shutdown(ctx)
					count, err := b.Count(ctx)
					require.NoError(t, err)
					require.Equal(t, want, count)
				})
			}
		}
	}
}

// TestCountOfSegmentsACleanupShifted: a cleanup drops rows of a segment that
// newer segments hold and keeps its count, so a count lost within the cleanup
// reach is computed with the other segments, not against the segments below it.
func TestCountOfSegmentsACleanupShifted(t *testing.T) {
	ctx := context.Background()
	put := func(t *testing.T, b *Bucket, key, value string) {
		require.NoError(t, b.Put([]byte(key), []byte(value)))
	}
	flush := func(t *testing.T, b *Bucket) {
		require.NoError(t, b.FlushAndSwitch())
	}
	clean := func(t *testing.T, b *Bucket) {
		for range 5 {
			cleaned, err := b.disk.segmentCleaner.cleanupOnce(func() bool { return false })
			require.NoError(t, err)
			if !cleaned {
				return
			}
		}
	}
	compact := func(t *testing.T, b *Bucket) {
		compacted, err := b.disk.compactOnce(ctx)
		require.NoError(t, err)
		require.True(t, compacted)
	}
	// cleanedBelow leaves key-a in a segment below the one a cleanup dropped it from
	cleanedBelow := func(t *testing.T, b *Bucket) {
		put(t, b, "key-a", "value")
		flush(t, b)
		put(t, b, "key-a", "value-2")
		flush(t, b)
		clean(t, b)
	}
	// cleanedBelowCompacted has a compacted segment with key-a and key-q, which a
	// cleanup drops key-a from
	cleanedBelowCompacted := func(t *testing.T, b *Bucket) {
		put(t, b, "key-a", "value")
		flush(t, b)
		put(t, b, "key-q", "value")
		flush(t, b)
		compact(t, b)
		put(t, b, "key-a", "value-2")
		flush(t, b)
	}
	reachPath := func(b *Bucket) string { return filepath.Join(b.dir, cleanupReachFileName) }
	// compactedBelow compacts key-a and key-b into the bottom segment, with
	// key-c above it, and keeps the compaction's left ID and new segment
	var leftID, merged string
	compactedBelow := func(t *testing.T, b *Bucket) {
		put(t, b, "key-a", "value")
		flush(t, b)
		put(t, b, "key-b", "value")
		flush(t, b)
		leftID = segmentID(b.disk.segments[0].getPath())
		compact(t, b)
		merged = strings.TrimSuffix(b.disk.segments[0].getPath(), ".db")
		put(t, b, "key-c", "value")
		flush(t, b)
	}
	// interruptSwitch gives the files of the compacted segment the names they
	// have while the switch of its compaction is under way
	interruptSwitch := func(exts ...string) func(t *testing.T, b *Bucket) {
		return func(t *testing.T, b *Bucket) {
			id := segmentID(merged)
			tmp := strings.Replace(merged, "segment-"+id, "segment-"+leftID+"_"+id, 1)
			for _, ext := range exts {
				if err := os.Rename(merged+ext, tmp+ext+".tmp"); err != nil {
					require.ErrorIs(t, err, os.ErrNotExist)
				}
			}
		}
	}

	tests := []struct {
		name  string
		write func(t *testing.T, b *Bucket)
		// lost is the position of the segment whose count is lost, -1 for none
		lost  int
		after func(t *testing.T, b *Bucket)
		// interrupt runs after the shutdown
		interrupt func(t *testing.T, b *Bucket)
		want      int
		opts      []BucketOption
	}{
		{name: "newest segment", write: cleanedBelow, lost: 1, want: 1},
		{name: "cleaned segment", write: cleanedBelow, lost: 0, want: 1},
		{
			name: "compacted within the reach",
			write: func(t *testing.T, b *Bucket) {
				cleanedBelowCompacted(t, b)
				put(t, b, "key-b", "value")
				flush(t, b)
				clean(t, b)
				compact(t, b)
			},
			lost: 1, want: 3,
		},
		{
			name: "compacted across the reach",
			write: func(t *testing.T, b *Bucket) {
				cleanedBelowCompacted(t, b)
				clean(t, b)
				put(t, b, "key-b", "value")
				flush(t, b)
				compact(t, b)
			},
			lost: 1, want: 3,
		},
		{
			name: "cleanup reach lost", write: cleanedBelow, lost: 0, want: 1,
			after: func(t *testing.T, b *Bucket) { require.NoError(t, os.Remove(reachPath(b))) },
		},
		{
			name: "cleanup reach and cleanup db lost", write: cleanedBelow, lost: 0, want: 1,
			after: func(t *testing.T, b *Bucket) {
				require.NoError(t, os.Remove(reachPath(b)))
				require.NoError(t, os.Remove(filepath.Join(b.dir, cleanupDbFileName)))
			},
		},
		{
			// as after an older version cleaned
			name: "cleanup reach stale", write: cleanedBelow, lost: 0, want: 1,
			after: func(t *testing.T, b *Bucket) { require.NoError(t, storeCleanupReach(b.dir, 1)) },
		},
		{
			name: "cleanup reach corrupt", write: cleanedBelow, lost: 0, want: 1,
			after: func(t *testing.T, b *Bucket) {
				require.NoError(t, os.WriteFile(reachPath(b), []byte("corrupt"), 0o600))
			},
		},
		{
			// a load adopts the compacted segment and the files computed with it
			name: "compaction switch interrupted before the segment rename", write: compactedBelow, lost: -1, want: 3,
			interrupt: interruptSwitch(".db", ".cna", ".metadata", ".bloom"),
		},
		{
			name: "compaction switch interrupted after the segment rename", write: compactedBelow, lost: -1, want: 3,
			interrupt: interruptSwitch(".cna", ".metadata", ".bloom"),
		},
		{
			// an attempt at another level left files, which are not the segment's
			name: "compaction switch interrupted with files of another attempt", write: compactedBelow, lost: -1, want: 3,
			opts: []BucketOption{WithWriteSegmentInfoIntoFileName(true)},
			interrupt: func(t *testing.T, b *Bucket) {
				interruptSwitch(".cna", ".metadata", ".bloom")(t, b)
				id := segmentID(merged)
				tmp := strings.Replace(merged, "segment-"+id, "segment-"+leftID+"_"+id, 1)
				stale := regexp.MustCompile(`\.l\d+\.`).ReplaceAllString(tmp, ".l9.")
				require.NotEqual(t, tmp, stale)
				for _, ext := range []string{".cna", ".metadata"} {
					if data, err := os.ReadFile(tmp + ext + ".tmp"); err == nil {
						require.NoError(t, os.WriteFile(stale+ext+".tmp", data, 0o600))
					}
				}
			},
		},
		{
			name: "segment above the reach counts alone",
			write: func(t *testing.T, b *Bucket) {
				cleanedBelow(t, b)
				put(t, b, "key-b", "value") // flushed by the shutdown, without a count
			},
			lost: -1, want: 2,
		},
	}
	for _, tt := range tests {
		for _, writeMetadata := range []bool{false, true} {
			for _, lazy := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/metadata=%t/lazy=%t", tt.name, writeMetadata, lazy), func(t *testing.T) {
					logger, hook := test.NewNullLogger()
					dir := t.TempDir()
					open := func() *Bucket {
						b, err := NewBucketCreator().NewBucket(ctx, dir, "", logger, nil,
							cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
							append([]BucketOption{
								WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace),
								WithWriteMetadata(writeMetadata), WithLazySegmentLoading(lazy),
								WithSegmentsCleanupInterval(time.Second), WithMinWalThreshold(0),
							}, tt.opts...)...)
						require.NoError(t, err)
						return b
					}

					b := open()
					tt.write(t, b)
					var lost string
					if tt.lost >= 0 {
						lost = strings.TrimSuffix(b.disk.segments[tt.lost].getPath(), ".db")
					}
					if tt.after != nil {
						tt.after(t, b)
					}
					require.NoError(t, b.Shutdown(ctx))
					if tt.interrupt != nil {
						tt.interrupt(t, b)
					}

					// a lost or corrupt sidecar sends the load to compute the count again
					for _, ext := range []string{".cna", ".metadata", ".bloom"} {
						if lost == "" {
							break
						}
						if err := os.Remove(lost + ext); err != nil {
							require.ErrorIs(t, err, os.ErrNotExist)
						}
					}
					hook.Reset()
					b = open()
					defer b.Shutdown(ctx)
					count, err := b.Count(ctx)
					require.NoError(t, err)
					require.Equal(t, tt.want, count)
					require.EqualValues(t, tt.want, diskObjectCount(t, dir))

					recounted := slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool {
						return e.Data["action"] == "lsm_recount_shifted"
					})
					require.Equal(t, lost != "", recounted)

					if lost != "" {
						// as a recount that could not look up a key leaves it
						pos := slices.IndexFunc(b.disk.segments, func(s Segment) bool { return s.getPath() == lost+".db" })
						require.NoError(t, b.disk.segments[pos].setCountNetAdditions(count+1,
							fmt.Errorf("%w: %w", errCountShifted, errCountUnknown)))
						_, err := b.Count(ctx)
						require.ErrorIs(t, err, errCountUnknown)
						b.disk.healCounts(nil)
						count, err := b.Count(ctx)
						require.NoError(t, err)
						require.Equal(t, tt.want, count)
					}
				})
			}
		}
	}
}

// A load whose context is done does not start a recount, as one that stops
// midway keeps nothing, see recountShiftedSegments.
func TestRecountOfShiftedSegmentsStartsOnlyOnALiveLoad(t *testing.T) {
	ctx := context.Background()
	logger, hook := test.NewNullLogger()
	dir := t.TempDir()
	open := func(ctx context.Context) (*Bucket, error) {
		return NewBucketCreator().NewBucket(ctx, dir, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace),
			WithSegmentsCleanupInterval(time.Second), WithMinWalThreshold(0))
	}
	recounted := func() bool {
		return slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool {
			return e.Data["action"] == "lsm_recount_shifted"
		})
	}

	b, err := open(ctx)
	require.NoError(t, err)
	for _, value := range []string{"value", "value-2"} {
		require.NoError(t, b.Put([]byte("key-a"), []byte(value)))
		require.NoError(t, b.FlushAndSwitch())
	}
	cleaned, err := b.disk.segmentCleaner.cleanupOnce(func() bool { return false })
	require.NoError(t, err)
	require.True(t, cleaned)
	newest := strings.TrimSuffix(b.disk.segments[1].getPath(), ".db")
	require.NoError(t, b.Shutdown(ctx))
	require.NoError(t, os.Remove(newest+".cna"))

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	hook.Reset()
	_, err = open(cancelled)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, recounted())

	b, err = open(ctx)
	require.NoError(t, err)
	defer b.Shutdown(ctx)
	count, err := b.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.True(t, recounted())
}

func TestCountWhileACountHeals(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace))
	require.NoError(t, err)
	defer b.Shutdown(ctx)
	require.NoError(t, b.Put([]byte("key-a"), []byte("value")))
	require.NoError(t, b.FlushAndSwitch())
	require.NoError(t, b.Put([]byte("key-b"), []byte("value")))
	restore := failLookups(b)
	require.NoError(t, b.FlushAndSwitch())
	restore()

	done := make(chan struct{})
	counted := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(counted)
		for {
			select {
			case <-done:
				return
			default:
				b.Count(ctx)
			}
		}
	}, logger)
	b.disk.healCounts(nil)
	close(done)
	<-counted

	count, err := b.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

// A lazy segment counts itself when it first loads, against the segments below
// it at load. A compaction below it moves those, so it must load before.
func TestLazyCountAfterACompactionBelow(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	dir := t.TempDir()
	open := func(lazy bool) *Bucket {
		b, err := NewBucketCreator().NewBucket(ctx, dir, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace), WithMinWalThreshold(0),
			WithLazySegmentLoading(lazy), WithWriteSegmentInfoIntoFileName(true))
		require.NoError(t, err)
		return b
	}
	b := open(false)
	for _, key := range []string{"key-a", "key-b", "key-c"} {
		require.NoError(t, b.Put([]byte(key), []byte("value")))
		require.NoError(t, b.FlushAndSwitch())
	}
	top := strings.TrimSuffix(b.disk.segments[2].getPath(), ".db")
	require.NoError(t, b.Shutdown(ctx))
	require.NoError(t, os.Remove(top+".cna"))

	b = open(true)
	compacted, err := b.disk.compactOnce(ctx)
	require.NoError(t, err)
	require.True(t, compacted)

	counted := make(chan error, 1)
	enterrors.GoWrapper(func() {
		count, err := b.Count(ctx)
		if err == nil && count != 3 {
			err = fmt.Errorf("count %d, want 3", count)
		}
		counted <- err
	}, logger)
	select {
	case err := <-counted:
		require.NoError(t, err)
		require.NoError(t, b.Shutdown(ctx))
	case <-time.After(5 * time.Second):
		// no Shutdown, which would wait for the refs of the stuck view
		t.Fatal("Count hangs: the lazy segment looks itself up while it loads")
	}
}

// diskObjectCount sums the count files as shardusage.CalculateUnloadedObjectsMetrics
// does for a shard that is not loaded.
func diskObjectCount(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var total int64
	for _, e := range entries {
		read := ReadObjectCountFromMetadataFile
		switch {
		case strings.HasSuffix(e.Name(), CountNetAdditionsFileSuffix):
			read = ReadCountNetAdditionsFile
		case !strings.HasSuffix(e.Name(), MetadataFileSuffix):
			continue
		}
		n, err := read(filepath.Join(dir, e.Name()))
		require.NoError(t, err)
		total += n
	}
	return total
}

// TestDiskCountOfASegmentWhoseCountIsUnknown pins a gap: a segment whose count
// stays unknown until the shard unloads has no count file, so the count of the
// unloaded shard leaves out its objects. Before, it kept the upper bound.
func TestDiskCountOfASegmentWhoseCountIsUnknown(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	dir := t.TempDir()
	b, err := NewBucketCreator().NewBucket(ctx, dir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace))
	require.NoError(t, err)
	require.NoError(t, b.Put([]byte("key-a"), []byte("value")))
	require.NoError(t, b.FlushAndSwitch())
	require.NoError(t, b.Put([]byte("key-b"), []byte("value")))
	failLookups(b)
	require.NoError(t, b.FlushAndSwitch())
	b.disk.healCounts(nil)
	require.NoError(t, b.Shutdown(ctx))

	require.GreaterOrEqual(t, diskObjectCount(t, dir), int64(2))
}

// failLookups makes every lookup in b's segments fail until the returned
// restore runs.
func failLookups(b *Bucket) (restore func()) {
	b.disk.maintenanceLock.Lock()
	defer b.disk.maintenanceLock.Unlock()
	for i, s := range b.disk.segments {
		b.disk.segments[i] = lookupFailingSegment{s}
	}
	return func() {
		b.disk.maintenanceLock.Lock()
		defer b.disk.maintenanceLock.Unlock()
		for i, s := range b.disk.segments {
			if f, ok := s.(lookupFailingSegment); ok {
				b.disk.segments[i] = f.Segment
			}
		}
	}
}

type lookupFailingSegment struct{ Segment }

func (lookupFailingSegment) exists([]byte) error { return errors.New("unreadable") }

func (lookupFailingSegment) get([]byte) ([]byte, error) { return nil, errors.New("unreadable") }

func TestNetCountComputationAtInit(t *testing.T) {
	logger, _ := test.NewNullLogger()

	ctx := context.Background()
	dirName := t.TempDir()
	b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace), WithMinWalThreshold(0),
	)
	require.NoError(t, err)

	// create separate segments for each entry
	require.NoError(t, b.Put([]byte("hello1"), []byte("world1")))
	require.NoError(t, b.FlushMemtable())
	require.NoError(t, b.Put([]byte("hello2"), []byte("world2")))
	require.NoError(t, b.FlushMemtable())
	require.NoError(t, b.Put([]byte("hello3"), []byte("world3")))
	require.NoError(t, b.FlushMemtable())
	require.NoError(t, b.Put([]byte("hello4"), []byte("world4")))
	require.NoError(t, b.FlushMemtable())

	count, err := b.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, count)

	fileTypes := getFileTypeCount(t, dirName)
	require.Equal(t, 4, fileTypes[".db"])
	require.Equal(t, 0, fileTypes[".wal"])
	require.Equal(t, 4, fileTypes[".cna"])

	// Create a single segment with all deletions - shutdown so the cna files are not written right away, but at startup
	require.NoError(t, b.Delete([]byte("hello1")))
	require.NoError(t, b.Delete([]byte("hello2")))
	require.NoError(t, b.Delete([]byte("hello3")))
	require.NoError(t, b.Delete([]byte("hello4")))
	require.NoError(t, b.Shutdown(ctx))

	fileTypes = getFileTypeCount(t, dirName)
	require.Equal(t, 5, fileTypes[".db"])
	require.Equal(t, 0, fileTypes[".wal"])
	require.Equal(t, 4, fileTypes[".cna"]) // cna file for new segment not yet computed

	b, err = NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace), WithMinWalThreshold(0),
	)
	require.NoError(t, err)

	fileTypes = getFileTypeCount(t, dirName)
	require.Equal(t, 5, fileTypes[".db"])
	require.Equal(t, 0, fileTypes[".wal"])
	require.Equal(t, 5, fileTypes[".cna"]) // now computed after startup

	count, err = b.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, count)
}

func TestCountApproximate(t *testing.T) {
	logger, _ := test.NewNullLogger()
	ctx := context.Background()

	newBucket := func(t *testing.T) *Bucket {
		b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace), WithMinWalThreshold(0),
		)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, b.Shutdown(ctx))
		})
		return b
	}

	requireApprox := func(t *testing.T, b *Bucket, want int) {
		t.Helper()
		count, err := b.CountApproximate()
		require.NoError(t, err)
		require.Equal(t, want, count)
	}

	requireExact := func(t *testing.T, b *Bucket, want int) {
		t.Helper()
		count, err := b.Count(ctx)
		require.NoError(t, err)
		require.Equal(t, want, count)
		bound, err := b.CountUpperBound()
		require.NoError(t, err)
		require.GreaterOrEqual(t, bound, want)
	}

	putKeys := func(t *testing.T, b *Bucket, n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			require.NoError(t, b.Put([]byte(fmt.Sprintf("key-%02d", i)), []byte("value")))
		}
	}

	t.Run("memtable-resident inserts and deletes", func(t *testing.T) {
		b := newBucket(t)
		putKeys(t, b, 3)
		require.NoError(t, b.Delete([]byte("key-00")))
		requireApprox(t, b, 2)
		requireExact(t, b, 2)
	})

	t.Run("over-counts an unflushed update of a flushed key until the next flush", func(t *testing.T) {
		b := newBucket(t)
		require.NoError(t, b.Put([]byte("key-a"), []byte("value")))
		require.NoError(t, b.FlushMemtable())

		require.NoError(t, b.Put([]byte("key-a"), []byte("value-2")))
		requireApprox(t, b, 2)
		requireExact(t, b, 1)

		require.NoError(t, b.FlushMemtable())
		requireApprox(t, b, 1)
	})

	t.Run("never negative", func(t *testing.T) {
		b := newBucket(t)
		require.NoError(t, b.Delete([]byte("never-existed")))
		requireApprox(t, b, 0)
	})

	t.Run("includes the flushing memtable while a flush is in flight", func(t *testing.T) {
		b := newBucket(t)
		putKeys(t, b, 5)

		switched, err := b.atomicallySwitchMemtable(b.createNewActiveMemtable)
		require.NoError(t, err)
		require.True(t, switched)
		// Registered above the assertions so a failure among them still lands the
		// flush: Shutdown waits on b.flushing with no bound.
		t.Cleanup(func() { completeParkedFlush(t, b) })

		require.NoError(t, b.Put([]byte("key-new"), []byte("value")))
		require.NoError(t, b.Put([]byte("key-new-2"), []byte("value")))
		require.NoError(t, b.Delete([]byte("key-00")))
		requireApprox(t, b, 6)
		requireExact(t, b, 6)

		completeParkedFlush(t, b)
		requireApprox(t, b, 6)
	})

	t.Run("counter is rebuilt from the WAL on reopen", func(t *testing.T) {
		dirName := t.TempDir()
		newFromDir := func() *Bucket {
			b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
				WithCalcCountNetAdditions(true), WithStrategy(StrategyReplace),
			)
			require.NoError(t, err)
			return b
		}

		b := newFromDir()
		putKeys(t, b, 3)
		require.NoError(t, b.Delete([]byte("key-00")))
		requireApprox(t, b, 2)
		require.NoError(t, b.Shutdown(ctx))
		require.Equal(t, 0, getFileTypeCount(t, dirName)[".db"], "data must survive as WAL, not a segment")

		b = newFromDir()
		defer func() { require.NoError(t, b.Shutdown(ctx)) }()
		// WAL replay dedups key-00's put+delete into a bare tombstone: the
		// documented delete-of-unseen-key under-count, corrected at flush
		requireApprox(t, b, 1)
		requireExact(t, b, 2)
		require.NoError(t, b.FlushMemtable())
		requireApprox(t, b, 2)
	})
}

func getFileTypeCount(t *testing.T, path string) map[string]int {
	t.Helper()
	fileTypes := map[string]int{}
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	for _, entry := range entries {
		fileTypes[filepath.Ext(entry.Name())] += 1
	}
	return fileTypes
}

// TestBucketReplaceStrategyConsistentView verifies that a Bucket using the
// "replace" strategy provides snapshot isolation via consistent views. The
// test follows this timeline:
//
//  1. Initial state: disk has key1, active memtable has key2. Reads return
//     both correctly.
//
//  2. First view: sees active=key2, flushing=nil, disk=key1.
//
//  3. Memtable switch: bucket switches to a new active with key3, moving key2
//     to flushing.
//     - Old view remains unchanged.
//     - New view sees active=key3, flushing=key2, disk=key1.
//
// 4. Flush: flushing (key2) is written to disk and removed.
//   - Old and second views remain stable.
//   - Writers progress without blocking readers.
//
// 5. Final view: sees active=key3, flushing=nil, disk containing key1 and key2.
//
// In summary, readers always see a consistent snapshot, while concurrent
// writes and flushes can proceed without disturbing existing views.
func TestBucketReplaceStrategyConsistentView(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	diskSegments := &SegmentGroup{
		logger:   nullLogger(),
		strategy: StrategyReplace,
		segments: []Segment{
			newFakeReplaceSegment(map[string][]byte{
				"key1": []byte("value1"),
			}),
		},
	}

	initialMemtable := newTestMemtableReplace(map[string][]byte{
		"key2": []byte("value2"),
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyReplace,
		logger:   nullLogger(),
	}

	// validate initial data before making any changes
	value, err := b.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)
	value, err = b.Get([]byte("key2"))
	require.NoError(t, err)
	require.Equal(t, []byte("value2"), value)
	n, err := b.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)

	// open a consistent view
	view := b.GetConsistentView()
	defer view.ReleaseView()

	// controls before making changes
	validateOriginalView := func(view BucketConsistentView) {
		// active
		v, err := view.Active.get([]byte("key2"))
		require.NoError(t, err)
		require.Equal(t, []byte("value2"), v)

		// flushing
		require.Nil(t, view.Flushing)

		// disk
		v, err = b.disk.getWithSegmentList([]byte("key1"), view.Disk)
		require.NoError(t, err)
		require.Equal(t, []byte("value1"), v)

		// count across all
		n, err := b.countFromCV(ctx, view)
		require.NoError(t, err)
		require.Equal(t, 2, n)
	}
	validateOriginalView(view)

	// prove that we can switch memtables despite having an open consistent view
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableReplace(map[string][]byte{
			"key3": []byte("value3"),
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// prove that the open view still sees the same data
	validateOriginalView(view)

	// prove that a new view sees the new state
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()
	validateSecondView := func(view BucketConsistentView) {
		require.NotNil(t, view.Active)
		v, err := view.Active.get([]byte("key3"))
		require.NoError(t, err)
		require.Equal(t, []byte("value3"), v)

		require.NotNil(t, view.Flushing)
		v, err = view.Flushing.get([]byte("key2"))
		require.NoError(t, err)
		require.Equal(t, []byte("value2"), v)

		v, err = b.disk.getWithSegmentList([]byte("key1"), view.Disk)
		require.NoError(t, err)
		require.Equal(t, []byte("value1"), v)

		// count across all
		n, err := b.countFromCV(ctx, view)
		require.NoError(t, err)
		require.Equal(t, 3, n)
	}
	validateSecondView(view2)

	// prove that we can flush the flushing mt into a disk segment without
	// affecting our two open views
	seg := flushReplaceTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateOriginalView(view)
	validateSecondView(view2)

	// finally, validate that a new view sees the final state
	view3 := b.GetConsistentView()
	defer view3.ReleaseView()

	require.NotNil(t, view3.Active)
	v, err := view3.Active.get([]byte("key3"))
	require.NoError(t, err)
	require.Equal(t, []byte("value3"), v)

	require.Nil(t, view3.Flushing)

	// both key1 and key2 are now on disk
	v, err = b.disk.getWithSegmentList([]byte("key1"), view3.Disk)
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), v)
	v, err = b.disk.getWithSegmentList([]byte("key2"), view3.Disk)
	require.NoError(t, err)
	require.Equal(t, []byte("value2"), v)

	// count across all
	n, err = b.countFromCV(ctx, view3)
	require.NoError(t, err)
	require.Equal(t, 3, n)
}

// TestBucketReplaceStrategyWriteVsFlush verifies that writes remain consistent
// when overlapping with a flush-and-switch cycle. The timeline:
//
// 1. Initial state: active memtable has key1.
// 2. First write: key2 is added to the active memtable.
// 3. Concurrent flush-and-switch:
//   - Active memtable is moved to flushing, new empty active is installed.
//   - Writer still holds a reference to the old active while flushing proceeds.
//
// 4. Second write: key3 is written through the still-held reference.
// 5. Flush completes: flushing memtable (with key1, key2, key3) is persisted to disk.
// 6. Validation: a consistent view confirms all keys (key1, key2, key3) are present.
//
// In summary, the test proves that writers holding references can continue writing
// safely during a flush, and all writes are eventually preserved on disk.
func TestBucketReplaceStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()

	b := Bucket{
		active: newTestMemtableReplace(map[string][]byte{
			"key1": []byte("value1"),
		}),
		disk: &SegmentGroup{
			logger:   nullLogger(),
			strategy: StrategyReplace,
			segments: []Segment{},
		},
		strategy: StrategyReplace,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount

	// perform first write in initial state
	active.put([]byte("key2"), []byte("value2"), nil)

	// simulate a FlushAndSwitch() in a separate goroutine
	switchComplete := make(chan struct{})
	flushComplete := make(chan struct{})
	go func() {
		// switch memtable into flushing and add new. This also proves that we can
		// switch memtables despite having an active writer.
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableReplace(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchComplete)

		b.waitForZeroWriters(b.flushing)
		seg := flushReplaceTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushComplete)
	}()

	<-switchComplete

	// perform another write post-switch
	active.put([]byte("key3"), []byte("value3"), nil)

	freeRefs() // this unblocks the actual flush
	<-flushComplete

	// validate that all writes are present on disk
	view := b.GetConsistentView()
	defer view.ReleaseView()

	expected := map[string][]byte{
		"key1": []byte("value1"),
		"key2": []byte("value2"),
		"key3": []byte("value3"),
	}

	for k, expectedV := range expected {
		v, err := b.disk.getWithSegmentList([]byte(k), view.Disk)
		require.NoError(t, err)
		require.Equal(t, expectedV, v)
	}

	n, err := b.countFromCV(context.Background(), view)
	require.NoError(t, err)
	require.Equal(t, 3, n)
}

// TestBucketRoaringSetStrategyConsistentView behaves like
// [TestBucketReplaceStrategyConsistentView], but for the "RoaringSet"
// strategy. See other test for detailed comments.
func TestBucketRoaringSetStrategyConsistentView(t *testing.T) {
	t.Parallel()

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeRoaringSetSegment(map[string]*sroar.Bitmap{
				"key1": bitmapFromSlice([]uint64{1}),
			}),
		},
	}

	initialMemtable := newTestMemtableRoaringSet(map[string][]uint64{
		"key1": {2},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyRoaringSet,
		logger:   nullLogger(),
	}

	// validate initial data before making any changes
	value, releaseBuffers, err := b.RoaringSetGet(context.Background(), []byte("key1"))
	require.NoError(t, err)
	require.Equal(t, bitmapFromSlice([]uint64{1, 2}).ToArray(), value.ToArray())
	releaseBuffers()

	// open a consistent view
	view := b.GetConsistentView()
	defer view.ReleaseView()

	// controls before making changes
	validateOriginalView := func(view BucketConsistentView) {
		expected := map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{1, 2}),
		}

		for k, expectedV := range expected {
			v, release, err := b.roaringSetGetFromConsistentView(view, []byte(k), concurrency.SROAR_MERGE)
			require.NoError(t, err)
			require.Equal(t, expectedV.ToArray(), v.ToArray())
			release()
		}
	}
	validateOriginalView(view)

	// prove that we can switch memtables despite having an open consistent view
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableRoaringSet(map[string][]uint64{
			"key1": {3},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// prove that the open view still sees the same data
	validateOriginalView(view)

	// prove that a new view sees the new state
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()
	validateSecondView := func(view BucketConsistentView) {
		expected := map[string]*sroar.Bitmap{
			"key1": bitmapFromSlice([]uint64{1, 2, 3}),
		}

		for k, expectedV := range expected {
			v, release, err := b.roaringSetGetFromConsistentView(view, []byte(k), concurrency.SROAR_MERGE)
			require.NoError(t, err)
			require.Equal(t, expectedV.ToArray(), v.ToArray())
			release()
		}
	}
	validateSecondView(view2)

	// prove that we can flush the flushing mt into a disk segment without
	// affecting our two open views
	seg := flushRoaringSetTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateOriginalView(view)
	validateSecondView(view2)

	// finally, validate that a new view sees the final state
	view3 := b.GetConsistentView()
	defer view3.ReleaseView()

	// the original memtable was flushed to disk
	v, release, err := b.disk.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), view3.Disk, concurrency.SROAR_MERGE)
	assert.Equal(t, []uint64{1, 2}, v.ToArray())
	require.NoError(t, err)
	release()
}

// An undercount mid-flush lets the Contains fold exceed its memory budget.
func TestNarrowedConsistentViewMemtableCount(t *testing.T) {
	written := func() memtable { return newTestMemtableRoaringSet(map[string][]uint64{"k": {1}}) }
	empty := func() memtable { return newTestMemtableRoaringSet(nil) }

	tests := []struct {
		name     string
		active   memtable
		flushing memtable
		want     int
	}{
		{name: "empty active", active: empty(), want: 0},
		{name: "written active", active: written(), want: 1},
		{name: "empty active and flushing", active: empty(), flushing: written(), want: 1},
		{name: "written active and flushing", active: written(), flushing: written(), want: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			view := BucketConsistentView{Active: tc.active, Flushing: tc.flushing}
			require.Equal(t, tc.want, view.WithoutEmptyActiveMemtable().MemtableCount())
		})
	}
}

// TestBucketRoaringSetStrategyWriteVsFlush verifies that writers can keep
// updating a RoaringSet while a flush-and-switch is in progress, and that all
// writes are preserved once the flush completes.
//
// Timeline:
//
//  1. Initial active has key1 -> {1}.
//  2. First write adds {2} to key1 via the active memtable reference.
//  3. Concurrent flush-and-switch moves the active to flushing and installs a
//     new empty active.
//  4. Second write adds {3} to key1 through the still-held active reference.
//  5. Flush persists key1 -> {1,2,3} to disk.
//  6. Validation: a consistent view observes {1,2,3} for key1 on disk.
func TestBucketRoaringSetStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()

	b := Bucket{
		active: newTestMemtableRoaringSet(map[string][]uint64{
			"key1": {1},
		}),
		disk: &SegmentGroup{
			segments: []Segment{},
		},
		strategy: StrategyRoaringSet,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	require.NoError(t, active.roaringSetAddBitmap([]byte("key1"), bitmapFromSlice([]uint64{2})))

	// Simulate a FlushAndSwitch() running concurrently
	switchComplete := make(chan struct{})
	flushComplete := make(chan struct{})
	go func() {
		// Switch active -> flushing, new empty active installed
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableRoaringSet(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchComplete)

		b.waitForZeroWriters(b.flushing)

		seg := flushRoaringSetTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushComplete)
	}()

	// Ensure the switch has happened (we still hold a writer ref to the old active)
	<-switchComplete

	// Second write after switch: still writing through the old active reference
	require.NoError(t, active.roaringSetAddBitmap([]byte("key1"), bitmapFromSlice([]uint64{3})))

	// Release writer refs to allow the flush to proceed
	freeRefs()
	<-flushComplete

	// Validate: key1 has {1,2,3} on disk
	view := b.GetConsistentView()
	defer view.ReleaseView()

	bm, release, err := b.disk.roaringSetGet([]byte("key1"), bloomhash.Sum([]byte("key1")), view.Disk, concurrency.SROAR_MERGE)
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2, 3}, bm.ToArray())
	release()
}

// TestBucketRoaringSetRangeStrategyConsistentViewUsingReader behaves similarly to
// [TestBucketReplaceStrategyConsistentView], but for the "RoaringSetRange"
// strategy and with usage of ReaderRoaringSetRange. See other test for detailed comments.
func TestBucketRoaringSetRangeStrategyConsistentViewUsingReader(t *testing.T) {
	t.Parallel()

	key1 := uint64(1)
	createValidateReader := func(reader ReaderRoaringSetRange, expected map[uint64][]uint64) func(*testing.T) {
		return func(t *testing.T) {
			t.Helper()
			for k, expectedV := range expected {
				v, release, err := reader.Read(context.Background(), k, filters.OperatorEqual)

				require.NoError(t, err)
				require.Equal(t, expectedV, v.ToArray())
				release()
			}
		}
	}

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeRoaringSetRangeSegment(map[uint64]*sroar.Bitmap{
				key1: roaringset.NewBitmap(1),
			}, sroar.NewBitmap()),
		},
	}

	initialMemtable := newTestMemtableRoaringSetRange(map[uint64][]uint64{
		key1: {2},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyRoaringSetRange,
		logger:   nullLogger(),
	}

	// validate initial data before making any changes
	reader1 := b.ReaderRoaringSetRange()
	defer reader1.Close()
	validateOriginalReader := createValidateReader(reader1, map[uint64][]uint64{key1: {1, 2}})
	validateOriginalReader(t)

	// prove that we can switch memtables despite having an open reader
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableRoaringSetRange(map[uint64][]uint64{
			key1: {3},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// prove that the open reader still sees the same data
	validateOriginalReader(t)

	// prove that a new reader sees the new state
	reader2 := b.ReaderRoaringSetRange()
	defer reader2.Close()
	validateSecondReader := createValidateReader(reader2, map[uint64][]uint64{key1: {1, 2, 3}})
	validateSecondReader(t)

	// prove that we can flush the flushing mt into a disk segment without
	// affecting our two open readers
	seg := flushRoaringSetRangeTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateOriginalReader(t)
	validateSecondReader(t)

	// validate that a new reader sees the current state
	reader3 := b.ReaderRoaringSetRange()
	defer reader3.Close()
	validateThirdReader := createValidateReader(reader3, map[uint64][]uint64{key1: {1, 2, 3}})
	validateThirdReader(t)

	require.NoError(t, b.active.roaringSetRangeAdd(key1, 4))

	// validate that last reader sees the final state
	reader4 := b.ReaderRoaringSetRange()
	defer reader4.Close()
	validateFourthReader := createValidateReader(reader4, map[uint64][]uint64{key1: {1, 2, 3, 4}})
	validateFourthReader(t)

	// prove that the open readers still see the same data
	validateOriginalReader(t)
	validateSecondReader(t)
	validateThirdReader(t)
}

// TestBucketRoaringSetRangeStrategyConsistentViewUsingReaderInMemo behaves similarly to
// [TestBucketReplaceStrategyConsistentView], but for the "RoaringSetRange"
// strategy and with usage of ReaderRoaringSetRange. See other test for detailed comments.
func TestBucketRoaringSetRangeStrategyConsistentViewUsingReaderInMemo(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()

	key1 := uint64(1)
	createValidateReader := func(reader ReaderRoaringSetRange, expected map[uint64][]uint64) func(*testing.T) {
		return func(t *testing.T) {
			t.Helper()
			for k, expectedV := range expected {
				v, release, err := reader.Read(context.Background(), k, filters.OperatorEqual)

				require.NoError(t, err)
				require.Equal(t, expectedV, v.ToArray())
				release()
			}
		}
	}

	initialMemtable := newTestMemtableRoaringSetRange(map[uint64][]uint64{
		key1: {2},
	})

	mt := roaringsetrange.NewMemtable(logger)
	mt.Insert(key1, []uint64{1})
	segInMemo := roaringsetrange.NewSegmentInMemory(logger, nil)
	segInMemo.MergeMemtableEventually(mt)

	b := Bucket{
		active: initialMemtable,
		disk: &SegmentGroup{
			segments:                       []Segment{},
			roaringSetRangeSegmentInMemory: segInMemo,
		},
		strategy:             StrategyRoaringSetRange,
		keepSegmentsInMemory: true,
		bitmapBufPool:        roaringset.NewBitmapBufPoolNoop(),
		logger:               nullLogger(),
	}

	// validate initial data before making any changes
	reader1 := b.ReaderRoaringSetRange()
	defer reader1.Close()
	validateOriginalReader := createValidateReader(reader1, map[uint64][]uint64{key1: {1, 2}})
	validateOriginalReader(t)

	// prove that we can switch memtables despite having an open reader
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableRoaringSetRange(map[uint64][]uint64{
			key1: {3},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// prove that the open reader still sees the same data
	validateOriginalReader(t)

	// prove that a new reader sees the new state
	reader2 := b.ReaderRoaringSetRange()
	defer reader2.Close()
	validateSecondReader := createValidateReader(reader2, map[uint64][]uint64{key1: {1, 2, 3}})
	validateSecondReader(t)

	// prove that we can flush the flushing mt into a disk segment without
	// affecting our two open readers
	b.atomicallyAddDiskSegmentAndRemoveFlushing(&fakeSegment{})
	validateOriginalReader(t)
	validateSecondReader(t)

	// validate that a new reader sees the current state
	reader3 := b.ReaderRoaringSetRange()
	defer reader3.Close()
	validateThirdReader := createValidateReader(reader3, map[uint64][]uint64{key1: {1, 2, 3}})
	validateThirdReader(t)

	require.NoError(t, b.active.roaringSetRangeAdd(key1, 4))

	// validate that last reader sees the final state
	reader4 := b.ReaderRoaringSetRange()
	defer reader4.Close()
	validateFourthReader := createValidateReader(reader4, map[uint64][]uint64{key1: {1, 2, 3, 4}})
	validateFourthReader(t)

	// prove that the open readers still see the same data
	validateOriginalReader(t)
	validateSecondReader(t)
	validateThirdReader(t)
}

// TestBucketRoaringSetRangeStrategyWriteVsFlush verifies that writers can keep
// updating a RoaringSetRange while a flush-and-switch is in progress, and that all
// writes are preserved once the flush completes.
//
// Timeline:
//
//  1. Initial active has key `1` -> {1}.
//  2. First write adds {2} to key `1` via the active memtable reference.
//  3. Concurrent flush-and-switch moves the active to flushing and installs a
//     new empty active.
//  4. Second write adds {3} to key `1` through the still-held active reference.
//  5. Flush persists key `1` -> {1,2,3} to disk.
//  6. Validation: a reader observes {1,2,3} for key `1` on disk.
func TestBucketRoaringSetRangeStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()

	key1 := uint64(1)
	b := Bucket{
		active: newTestMemtableRoaringSetRange(map[uint64][]uint64{
			key1: {1},
		}),
		disk: &SegmentGroup{
			segments: []Segment{},
		},
		strategy: StrategyRoaringSetRange,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	require.NoError(t, active.roaringSetRangeAdd(key1, 2))

	// Simulate a FlushAndSwitch() running concurrently
	switchComplete := make(chan struct{})
	flushComplete := make(chan struct{})
	go func() {
		// Switch active -> flushing, new empty active installed
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableRoaringSetRange(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchComplete)

		b.waitForZeroWriters(b.flushing)

		seg := flushRoaringSetRangeTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushComplete)
	}()

	// Ensure the switch has happened (we still hold a writer ref to the old active)
	<-switchComplete

	// Second write after switch: still writing through the old active reference
	require.NoError(t, active.roaringSetRangeAdd(key1, 3))

	// Release writer refs to allow the flush to proceed
	freeRefs()
	<-flushComplete

	// Validate: key1 has {1,2,3} on disk (active memtable is empty)
	reader := b.ReaderRoaringSetRange()
	defer reader.Close()

	v, release, err := reader.Read(context.Background(), key1, filters.OperatorEqual)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, v.ToArray())
	release()
}

// TestBucketRoaringSetRangeStrategyWriteVsFlushInMemo verifies that writers can keep
// updating a RoaringSetRange while a flush-and-switch is in progress, and that all
// writes are preserved once the flush completes.
//
// Timeline:
//
//  1. Initial active has key `1` -> {1}.
//  2. First write adds {2} to key `1` via the active memtable reference.
//  3. Concurrent flush-and-switch moves the active to flushing and installs a
//     new empty active.
//  4. Second write adds {3} to key `1` through the still-held active reference.
//  5. Flush persists key `1` -> {1,2,3} to disk.
//  6. Validation: a reader observes {1,2,3} for key `1` on disk.
func TestBucketRoaringSetRangeStrategyWriteVsFlushInMemo(t *testing.T) {
	t.Parallel()

	logger, _ := test.NewNullLogger()

	key1 := uint64(1)
	b := Bucket{
		active: newTestMemtableRoaringSetRange(map[uint64][]uint64{
			key1: {1},
		}),
		disk: &SegmentGroup{
			segments:                       []Segment{},
			roaringSetRangeSegmentInMemory: roaringsetrange.NewSegmentInMemory(logger, nil),
		},
		strategy:             StrategyRoaringSetRange,
		keepSegmentsInMemory: true,
		bitmapBufPool:        roaringset.NewBitmapBufPoolNoop(),
		logger:               nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	require.NoError(t, active.roaringSetRangeAdd(key1, 2))

	// Simulate a FlushAndSwitch() running concurrently
	switchComplete := make(chan struct{})
	flushComplete := make(chan struct{})
	go func() {
		// Switch active -> flushing, new empty active installed
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableRoaringSetRange(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchComplete)

		b.waitForZeroWriters(b.flushing)

		seg := flushRoaringSetRangeTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushComplete)
	}()

	// Ensure the switch has happened (we still hold a writer ref to the old active)
	<-switchComplete

	// Second write after switch: still writing through the old active reference
	require.NoError(t, active.roaringSetRangeAdd(key1, 3))

	// Release writer refs to allow the flush to proceed
	freeRefs()
	<-flushComplete

	// Validate: key1 has {1,2,3} on disk (active memtable is empty)
	reader := b.ReaderRoaringSetRange()
	defer reader.Close()

	v, release, err := reader.Read(context.Background(), key1, filters.OperatorEqual)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, v.ToArray())
	release()
}

func TestBucketSetStrategyConsistentView(t *testing.T) {
	t.Parallel()

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeSetSegment(map[string][][]byte{
				"key1": {[]byte("d1")},
			}),
		},
	}

	initialMemtable := newTestMemtableSet(map[string][][]byte{
		"key2": {[]byte("a2")},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategySetCollection,
		logger:   nullLogger(),
	}

	// Sanity via Bucket API
	got, err := b.SetList([]byte("key1"))
	require.NoError(t, err)
	require.ElementsMatch(t, [][]byte{[]byte("d1")}, got)

	got, err = b.SetList([]byte("key2"))
	require.NoError(t, err)
	require.ElementsMatch(t, [][]byte{[]byte("a2")}, got)

	// View #1 (pre-switch): active=key2, flushing=nil, disk=key1
	view1 := b.GetConsistentView()
	defer view1.ReleaseView()

	validateView1 := func(v BucketConsistentView) {
		expected := map[string][][]byte{
			"key1": {[]byte("d1")},
			"key2": {[]byte("a2")},
		}

		for k, expectedV := range expected {
			value, err := b.setListFromConsistentView(v, []byte(k))
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView1(view1)

	// Switch: move active->flushing (key2), new active with key3 -> {"a3"}
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableSet(map[string][][]byte{
			"key3": {[]byte("a3")},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// view1 remains unchanged
	validateView1(view1)

	// View #2 (post-switch): active=key3, flushing=key2, disk=key1
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()

	validateView2 := func(v BucketConsistentView) {
		expected := map[string][][]byte{
			"key1": {[]byte("d1")},
			"key2": {[]byte("a2")},
			"key3": {[]byte("a3")},
		}

		for k, expectedV := range expected {
			value, err := b.setListFromConsistentView(v, []byte(k))
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView2(view2)

	// Flush flushing (key2) -> disk; both views stay stable
	seg := flushSetTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateView1(view1)
	validateView2(view2)

	// Final view: active=key3, flushing=nil, disk has key1 & key2
	view3 := b.GetConsistentView()
	defer view3.ReleaseView()

	// active: key3 -> {"a3"}
	a3, err := b.setListFromConsistentView(view3, []byte("key3"))
	require.NoError(t, err)
	require.ElementsMatch(t, [][]byte{[]byte("a3")}, a3)

	require.Nil(t, view3.Flushing)

	// disk: key1 -> {"d1"}, key2 -> {"a2"}
	raw1, err := b.disk.getCollection([]byte("key1"), view3.Disk)
	require.NoError(t, err)
	v := newSetDecoder().Do(raw1)
	require.ElementsMatch(t, [][]byte{[]byte("d1")}, v)

	raw2, err := b.disk.getCollection([]byte("key2"), view3.Disk)
	require.NoError(t, err)
	v = newSetDecoder().Do(raw2)
	require.ElementsMatch(t, [][]byte{[]byte("a2")}, v)
}

func TestBucketSetStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()

	b := Bucket{
		active: newTestMemtableSet(map[string][][]byte{"key1": {[]byte("v1")}}),
		disk: &SegmentGroup{
			segments: []Segment{},
		},
		strategy: StrategySetCollection,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	err = active.append([]byte("key1"), newSetEncoder().Do([][]byte{[]byte("v2")}))
	require.NoError(t, err)

	switchDone := make(chan struct{})
	flushDone := make(chan struct{})

	go func() {
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableSet(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchDone)

		b.waitForZeroWriters(b.flushing)

		seg := flushSetTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushDone)
	}()

	<-switchDone

	// Second write (post-switch) through the old active reference
	err = active.append([]byte("key1"), newSetEncoder().Do([][]byte{[]byte("v3")}))
	require.NoError(t, err)

	// Release and let flush proceed
	freeRefs()
	<-flushDone

	// Validate disk now has {"v1","v2","v3"} for key1
	view := b.GetConsistentView()
	defer view.ReleaseView()

	raw, err := b.disk.getCollection([]byte("key1"), view.Disk)
	require.NoError(t, err)

	got := newSetDecoder().Do(raw)
	require.ElementsMatch(t, [][]byte{[]byte("v1"), []byte("v2"), []byte("v3")}, got)
}

func TestBucketMapStrategyConsistentView(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeMapSegment(map[string][]MapPair{
				"key1": {{Key: []byte("dk1"), Value: []byte("dv1")}},
			}),
		},
	}

	initialMemtable := newTestMemtableMap(map[string][]MapPair{
		"key2": {{Key: []byte("ak1"), Value: []byte("av1")}},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyMapCollection,
		logger:   nullLogger(),
	}

	// Sanity via Bucket API
	got, err := b.MapList(ctx, []byte("key1"))
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{{Key: []byte("dk1"), Value: []byte("dv1")}}, got)

	got, err = b.MapList(ctx, []byte("key2"))
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{{Key: []byte("ak1"), Value: []byte("av1")}}, got)

	// View #1 (pre-switch): active=key2, flushing=nil, disk=key1
	view1 := b.GetConsistentView()
	defer view1.ReleaseView()

	validateView1 := func(v BucketConsistentView) {
		expected := map[string][]MapPair{
			"key1": {{Key: []byte("dk1"), Value: []byte("dv1")}},
			"key2": {{Key: []byte("ak1"), Value: []byte("av1")}},
		}

		for k, expectedV := range expected {
			value, err := b.mapListFromConsistentView(ctx, v, []byte(k))
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView1(view1)

	// Switch: move active->flushing (key2), new active with key3 -> {"a3"}
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableMap(map[string][]MapPair{
			"key3": {{Key: []byte("ak2"), Value: []byte("av2")}},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// view1 remains unchanged
	validateView1(view1)

	// View #2 (post-switch): active=key3, flushing=key2, disk=key1
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()

	validateView2 := func(v BucketConsistentView) {
		expected := map[string][]MapPair{
			"key1": {{Key: []byte("dk1"), Value: []byte("dv1")}},
			"key2": {{Key: []byte("ak1"), Value: []byte("av1")}},
			"key3": {{Key: []byte("ak2"), Value: []byte("av2")}},
		}

		for k, expectedV := range expected {
			value, err := b.mapListFromConsistentView(ctx, v, []byte(k))
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView2(view2)

	// Flush flushing (key2) -> disk; both views stay stable
	seg := flushMapTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateView1(view1)
	validateView2(view2)

	// Final view: active=key3, flushing=nil, disk has key1 & key2
	view3 := b.GetConsistentView()
	defer view3.ReleaseView()

	// active: key3 -> {"a3"}
	a3, err := b.mapListFromConsistentView(ctx, view3, []byte("key3"))
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		{Key: []byte("ak2"), Value: []byte("av2")},
	}, a3)

	require.Nil(t, view3.Flushing)

	// disk: key1 -> {"d1"}, key2 -> {"a2"}
	raw1, err := b.disk.getCollection([]byte("key1"), view3.Disk)
	require.NoError(t, err)
	v, err := newMapDecoder().Do(raw1, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		{Key: []byte("dk1"), Value: []byte("dv1")},
	}, v)

	raw2, err := b.disk.getCollection([]byte("key2"), view3.Disk)
	require.NoError(t, err)
	v, err = newMapDecoder().Do(raw2, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		{Key: []byte("ak1"), Value: []byte("av1")},
	}, v)
}

func TestBucketMapStrategyDocPointersConsistentView(t *testing.T) {
	// DocPointers is a special accessor of a map bucket that uses tf-idf style
	// data
	t.Parallel()
	ctx := context.Background()

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeMapSegment(map[string][]MapPair{
				"key1": {mapFromDocPointers(0, 1.0, 3)},
			}),
		},
	}

	initialMemtable := newTestMemtableMap(map[string][]MapPair{
		"key2": {mapFromDocPointers(1, 0.8, 4)},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyMapCollection,
		logger:   nullLogger(),
	}

	// Sanity via Bucket API
	got, err := b.DocPointerWithScoreList(ctx, []byte("key1"), 1)
	require.NoError(t, err)
	require.ElementsMatch(t, []terms.DocPointerWithScore{docPointers(0, 1.0, 3)}, got)

	got, err = b.DocPointerWithScoreList(ctx, []byte("key2"), 1)
	require.NoError(t, err)
	require.ElementsMatch(t, []terms.DocPointerWithScore{docPointers(1, 0.8, 4)}, got)

	// View #1 (pre-switch): active=key2, flushing=nil, disk=key1
	view1 := b.GetConsistentView()
	defer view1.ReleaseView()

	validateView1 := func(v BucketConsistentView) {
		expected := map[string][]terms.DocPointerWithScore{
			"key1": {docPointers(0, 1.0, 3)},
			"key2": {docPointers(1, 0.8, 4)},
		}

		for k, expectedV := range expected {
			value, err := b.docPointerWithScoreListFromConsistentView(ctx, v, []byte(k), 1)
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView1(view1)

	// Switch: move active->flushing (key2), new active with key3 -> {"a3"}
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableMap(map[string][]MapPair{
			"key3": {mapFromDocPointers(2, 0.6, 2)},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// view1 remains unchanged
	validateView1(view1)

	// View #2 (post-switch): active=key3, flushing=key2, disk=key1
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()

	validateView2 := func(v BucketConsistentView) {
		expected := map[string][]terms.DocPointerWithScore{
			"key1": {docPointers(0, 1.0, 3)},
			"key2": {docPointers(1, 0.8, 4)},
			"key3": {docPointers(2, 0.6, 2)},
		}

		for k, expectedV := range expected {
			value, err := b.docPointerWithScoreListFromConsistentView(ctx, v, []byte(k), 1)
			require.NoError(t, err)
			require.ElementsMatch(t, expectedV, value)
		}
	}
	validateView2(view2)

	// Flush flushing (key2) -> disk; both views stay stable
	seg := flushMapTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateView1(view1)
	validateView2(view2)

	// Final view: active=key3, flushing=nil, disk has key1 & key2
	view3 := b.GetConsistentView()
	defer view3.ReleaseView()

	// active: key3 -> {"a3"}
	a3, err := b.docPointerWithScoreListFromConsistentView(ctx, view3, []byte("key3"), 1)
	require.NoError(t, err)
	require.ElementsMatch(t, []terms.DocPointerWithScore{
		docPointers(2, 0.6, 2),
	}, a3)

	require.Nil(t, view3.Flushing)

	// disk: key1 -> {"d1"}, key2 -> {"a2"}
	raw1, err := b.disk.getCollection([]byte("key1"), view3.Disk)
	require.NoError(t, err)
	v, err := newMapDecoder().Do(raw1, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		mapFromDocPointers(0, 1.0, 3),
	}, v)

	raw2, err := b.disk.getCollection([]byte("key2"), view3.Disk)
	require.NoError(t, err)
	v, err = newMapDecoder().Do(raw2, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		mapFromDocPointers(1, 0.8, 4),
	}, v)
}

func TestBucketMapStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()

	b := Bucket{
		active: newTestMemtableMap(map[string][]MapPair{"key1": {
			{Key: []byte("k1"), Value: []byte("v1")},
		}}),
		disk: &SegmentGroup{
			segments: []Segment{},
		},
		strategy: StrategyMapCollection,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	err = active.appendMapSorted([]byte("key1"), MapPair{
		Key: []byte("k2"), Value: []byte("v2"),
	})
	require.NoError(t, err)

	switchDone := make(chan struct{})
	flushDone := make(chan struct{})

	go func() {
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableMap(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchDone)

		b.waitForZeroWriters(b.flushing)

		seg := flushMapTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushDone)
	}()

	<-switchDone

	// Second write (post-switch) through the old active reference
	err = active.appendMapSorted([]byte("key1"), MapPair{
		Key: []byte("k3"), Value: []byte("v3"),
	})
	require.NoError(t, err)

	// Release and let flush proceed
	freeRefs()
	<-flushDone

	// Validate disk now has {"v1","v2","v3"} for key1
	view := b.GetConsistentView()
	defer view.ReleaseView()

	raw, err := b.disk.getCollection([]byte("key1"), view.Disk)
	require.NoError(t, err)

	got, err := newMapDecoder().Do(raw, false)
	require.NoError(t, err)
	require.ElementsMatch(t, []MapPair{
		{Key: []byte("k1"), Value: []byte("v1")},
		{Key: []byte("k2"), Value: []byte("v2")},
		{Key: []byte("k3"), Value: []byte("v3")},
	}, got)
}

func TestBucketInvertedStrategyConsistentView(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	diskSegments := &SegmentGroup{
		segments: []Segment{
			newFakeInvertedSegment(map[string][]MapPair{
				"key1": {NewMapPairFromDocIdAndTf(0, 2, 1, false), NewMapPairFromDocIdAndTf(10, 10, 1, false)},
			}),
		},
	}

	initialMemtable := newTestMemtableInverted(map[string][]MapPair{
		"key1": {NewMapPairFromDocIdAndTf(1, 3, 1, false)},
	})

	b := Bucket{
		active:   initialMemtable,
		disk:     diskSegments,
		strategy: StrategyInverted,
		logger:   logrus.New(),
	}

	err := validateMapPairListVsBlockMaxSearch(ctx, &b, []kv{
		{
			key: []byte("key1"),
			values: []MapPair{
				NewMapPairFromDocIdAndTf(0, 2, 1, false),
				NewMapPairFromDocIdAndTf(1, 3, 1, false),
			},
		},
	})
	require.NoError(t, err)

	// View #1 (pre-switch): active=doc_id(0), flushing=nil, disk=doc_id(1)
	view1 := b.GetConsistentView()
	defer view1.ReleaseView()

	validateView1 := func(v BucketConsistentView) {
		expected := []kv{
			{
				key: []byte("key1"),
				values: []MapPair{
					NewMapPairFromDocIdAndTf(0, 2, 1, false),
					NewMapPairFromDocIdAndTf(1, 3, 1, false),
				},
			},
		}

		require.NoError(t, validateMapPairListVsBlockMaxSearchFromView(ctx, &b, v, expected))
	}
	validateView1(view1)

	// Switch: move active->flushing (key2), new active with key3 -> {"a3"}
	switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
		return newTestMemtableInverted(map[string][]MapPair{
			"key1": {NewMapPairFromDocIdAndTf(2, 4, 1, false)},
		}), nil
	})
	require.NoError(t, err)
	require.True(t, switched)

	// view1 remains unchanged
	validateView1(view1)

	// View #2 (post-switch): active=doc_id(2), flushing=doc_id(1), disk=doc_id(0)
	view2 := b.GetConsistentView()
	defer view2.ReleaseView()

	validateView2 := func(v BucketConsistentView) {
		expected := []kv{
			{
				key: []byte("key1"),
				values: []MapPair{
					NewMapPairFromDocIdAndTf(0, 2, 1, false),
					NewMapPairFromDocIdAndTf(1, 3, 1, false),
					NewMapPairFromDocIdAndTf(2, 4, 1, false),
				},
			},
		}

		require.NoError(t, validateMapPairListVsBlockMaxSearchFromView(ctx, &b, v, expected))
	}
	validateView2(view2)

	// Flush flushing (key2) -> disk; both views stay stable
	seg := flushInvertedTestMemtableIntoTestSegment(b.flushing)
	b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
	validateView1(view1)
	validateView2(view2)

	// Final view: active=doc_id(2), flushing=nil, disk has doc_id(0) & doc_id(1)
	err = validateMapPairListVsBlockMaxSearch(ctx, &b, []kv{
		{
			key: []byte("key1"),
			values: []MapPair{
				NewMapPairFromDocIdAndTf(0, 2, 1, false),
				NewMapPairFromDocIdAndTf(1, 3, 1, false),
				NewMapPairFromDocIdAndTf(2, 4, 1, false),
			},
		},
	})
	require.NoError(t, err)
}

func TestBucketInvertedStrategyWriteVsFlush(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	b := Bucket{
		active: newTestMemtableInverted(map[string][]MapPair{
			"key1": {NewMapPairFromDocIdAndTf(0, 3, 1, false)},
		}),
		disk: &SegmentGroup{
			segments: []Segment{},
		},
		strategy: StrategyInverted,
		logger:   nullLogger(),
	}

	active, err := b.getActiveMemtableForWrite()
	require.NoError(t, err)
	freeRefs := active.decWriterCount
	err = active.appendInverted([]byte("key1"), newInvertedPair(1, 2, 1, false))
	require.NoError(t, err)

	switchDone := make(chan struct{})
	flushDone := make(chan struct{})

	go func() {
		switched, err := b.atomicallySwitchMemtable(func() (memtable, error) {
			return newTestMemtableInverted(nil), nil
		})
		require.NoError(t, err)
		require.True(t, switched)
		close(switchDone)

		b.waitForZeroWriters(b.flushing)

		seg := flushInvertedTestMemtableIntoTestSegment(b.flushing)
		b.atomicallyAddDiskSegmentAndRemoveFlushing(seg)
		close(flushDone)
	}()

	<-switchDone

	// Second write (post-switch) through the old active reference
	err = active.appendInverted([]byte("key1"), newInvertedPair(2, 2, 1, false))
	require.NoError(t, err)

	// Release and let flush proceed
	freeRefs()
	<-flushDone

	// Validate disk now has all 3 writes
	view := b.GetConsistentView()
	defer view.ReleaseView()

	require.Len(t, view.Disk, 1, "there should be exactly one disk segment")
	expected := []kv{
		{
			key: []byte("key1"),
			values: []MapPair{
				NewMapPairFromDocIdAndTf(0, 3, 1, false),
				NewMapPairFromDocIdAndTf(1, 2, 1, false),
				NewMapPairFromDocIdAndTf(2, 2, 1, false),
			},
		},
	}
	require.NoError(t, validateMapPairListVsBlockMaxSearchFromSingleSegment(ctx, view.Disk[0], expected))
}

// Every Bucket needs a logger: the Get path logs unconditionally once a read
// crosses 100ms, so a bucket without one panics under load.
func nullLogger() logrus.FieldLogger {
	log, _ := test.NewNullLogger()
	return log
}

type testMemtable struct {
	*Memtable
	totalWriteCountIncs int
	totalWriteCountDecs int
	// roaringSetGetErr, when set, makes roaringSetGet fail, simulating a
	// memtable read error mid-way through a consistent-view lookup.
	roaringSetGetErr error
	// roaringSetGetWindowErr is the same for the windowed read, which fails a
	// whole window rather than one key. No Memtable produces either error today:
	// its two argument guards are ones fillWindow satisfies by construction, and
	// the walk itself only errors from a cursor that returns none.
	// roaringSetGetWindowErrBytes is what a failing read reports having copied
	// already, which is what fillWindow's counting arm exists for.
	roaringSetGetWindowErr      error
	roaringSetGetWindowErrBytes int
	// Call counts for the two ways a memtable is read. Each is one acquisition
	// of its read lock, which is the cost the batch path exists to reduce, so
	// counting them is how a test states that reduction rather than inferring
	// it from a timing.
	roaringSetGetCalls       int
	roaringSetGetWindowCalls int
	// ranges is [from, To) per windowed read, for a test stating that no key is
	// read twice across a batch. Every read of this double lands here, a
	// fixture's own pricing probe included, and a read that failed records the
	// range it was asked for rather than what it filled.
	ranges [][2]int
}

func (t *testMemtable) incWriterCount() {
	t.totalWriteCountIncs++
	t.Memtable.incWriterCount()
}

func (t *testMemtable) roaringSetGetWindow(
	keys inverted.SortedKeys, from, to int, into []roaringset.BitmapLayer, budget int,
) (windowFill, error) {
	t.roaringSetGetWindowCalls++

	// To as the real walk reports it when a read fails part way: the range it
	// was asked for, since it cannot say how far it got. The caller drops To on
	// an error but does count Bytes, so the rows copied before the failure are
	// what a test sets roaringSetGetWindowErrBytes to describe.
	fill, err := windowFill{To: to, Bytes: t.roaringSetGetWindowErrBytes}, t.roaringSetGetWindowErr
	if err == nil {
		fill, err = t.Memtable.roaringSetGetWindow(keys, from, to, into, budget)
	} else {
		// The real walk clears dst before it reads anything, so an injected
		// failure has to leave the same zeroed slots behind it.
		clear(into)
	}

	t.ranges = append(t.ranges, [2]int{from, fill.To})
	return fill, err
}

func (t *testMemtable) roaringSetGet(key []byte) (roaringset.BitmapLayer, error) {
	t.roaringSetGetCalls++
	if t.roaringSetGetErr != nil {
		return roaringset.BitmapLayer{}, t.roaringSetGetErr
	}
	return t.Memtable.roaringSetGet(key)
}

func (t *testMemtable) decWriterCount() {
	t.totalWriteCountDecs++
	t.Memtable.decWriterCount()
}

func newTestMemtableReplace(initialData map[string][]byte) *testMemtable {
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableReplace: %w", err))
	}

	m := &Memtable{
		strategy:  StrategyReplace,
		key:       &binarySearchTree{},
		commitlog: newDummyCommitLogger(),
		metrics:   metrics,
	}

	for k, v := range initialData {
		m.key.insert([]byte(k), v, nil)
		m.size += uint64(len(k) + len(v))
	}

	return &testMemtable{Memtable: m}
}

func newTestMemtableRoaringSet(initialData map[string][]uint64) *testMemtable {
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableRoaringSet: %w", err))
	}

	m := &Memtable{
		strategy:   StrategyRoaringSet,
		roaringSet: &roaringset.BinarySearchTree{},
		commitlog:  newDummyCommitLogger(),
		metrics:    metrics,
	}

	for k, v := range initialData {
		m.roaringSet.Insert([]byte(k), roaringset.Insert{Additions: v})
		m.size += uint64(len(k) + len(v))
	}

	return &testMemtable{Memtable: m}
}

// docsOrNil is ToArray with one difference that matters to a differential test:
// a bitmap holding nothing reads as nil whether it is nil or merely empty.
// ToArray keeps those apart, as an empty slice and a nil one, and require.Equal
// calls them unequal — so a path returning one and a path returning the other
// would fail over a representation rather than over a document.
func docsOrNil(bm *sroar.Bitmap) []uint64 {
	out := bm.ToArray()
	if len(out) == 0 {
		return nil
	}
	return out
}

func newTestMemtableRoaringSetRange(initialData map[uint64][]uint64) *testMemtable {
	logger, _ := test.NewNullLogger()
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableRoaringSetRange: %w", err))
	}

	m := &Memtable{
		strategy:        StrategyRoaringSetRange,
		roaringSetRange: roaringsetrange.NewMemtable(logger),
		commitlog:       newDummyCommitLogger(),
		metrics:         metrics,
	}

	for k, v := range initialData {
		m.roaringSetRange.Insert(k, v)
		m.size += uint64(len(v))
	}

	return &testMemtable{Memtable: m}
}

func newTestMemtableSet(initialData map[string][][]byte) *testMemtable {
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableSet: %w", err))
	}

	m := &Memtable{
		strategy:  StrategySetCollection,
		keyMulti:  &binarySearchTreeMulti{},
		commitlog: newDummyCommitLogger(),
		metrics:   metrics,
	}

	for k, v := range initialData {
		m.append([]byte(k), newSetEncoder().Do(v))
	}

	return &testMemtable{Memtable: m}
}

func newTestMemtableMap(initialData map[string][]MapPair) *testMemtable {
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableMap: %w", err))
	}

	m := &Memtable{
		strategy:  StrategyMapCollection,
		keyMap:    &binarySearchTreeMap[MapPair]{},
		commitlog: newDummyCommitLogger(),
		metrics:   metrics,
	}

	for k, v := range initialData {
		for _, mp := range v {
			m.appendMapSorted([]byte(k), mp)
		}
	}

	return &testMemtable{Memtable: m}
}

func newTestMemtableInverted(initialData map[string][]MapPair) *testMemtable {
	metrics, err := newMemtableMetrics(nil, "", "")
	if err != nil {
		panic(fmt.Errorf("newTestMemtableInverted: %w", err))
	}

	m := &Memtable{
		strategy:         StrategyInverted,
		keyInverted:      &binarySearchTreeMap[invertedPair]{},
		commitlog:        newDummyCommitLogger(),
		metrics:          metrics,
		tombstones:       sroar.NewBitmap(),
		propLengthExists: sroar.NewBitmap(),
	}

	for k, v := range initialData {
		for _, mp := range v {
			pair := invertedPair{
				docID:     binary.BigEndian.Uint64(mp.Key),
				tombstone: mp.Tombstone,
			}
			if !mp.Tombstone {
				pair.tfBits = binary.LittleEndian.Uint32(mp.Value[0:4])
				pair.propLenBits = binary.LittleEndian.Uint32(mp.Value[4:8])
			}
			m.appendInverted([]byte(k), pair)
		}
	}

	return &testMemtable{Memtable: m}
}

func flushReplaceTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	allEntries := m.(*testMemtable).key.flattenInOrder()
	data := map[string][]byte{}
	for _, e := range allEntries {
		data[string(e.key)] = e.value
	}
	return newFakeReplaceSegment(data)
}

func flushRoaringSetTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	// NOTE: This fake pretends only additions exist, it ignores deletes
	allEntries := m.(*testMemtable).roaringSet.FlattenInOrder()
	data := map[string]*sroar.Bitmap{}
	for i := range allEntries {
		data[string(allEntries[i].Key)] = allEntries[i].Value.Additions.Clone()
	}
	return newFakeRoaringSetSegment(data)
}

func flushRoaringSetRangeTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	if m.getStrategy() != StrategyRoaringSetRange {
		panic("not a roaring set range memtable")
	}

	rsrMt := m.extractRoaringSetRange()
	return newFakeRoaringSetRangeSegment(rsrMt.Additions(), rsrMt.Deletions())
}

func flushSetTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	allEntries := m.(*testMemtable).keyMulti.flattenInOrder()
	data := map[string][][]byte{}
	for _, e := range allEntries {
		values := newSetDecoder().Do(e.values)
		data[string(e.key)] = values
	}
	return newFakeSetSegment(data)
}

func flushMapTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	allEntries := m.(*testMemtable).keyMap.flattenInOrder()
	data := map[string][]MapPair{}
	for _, e := range allEntries {
		valuesCopy := make([]MapPair, len(e.values))
		copy(valuesCopy, e.values)
		data[string(e.key)] = valuesCopy
	}
	return newFakeMapSegment(data)
}

func flushInvertedTestMemtableIntoTestSegment(m memtable) *fakeSegment {
	allEntries := m.(*testMemtable).keyInverted.flattenInOrder()
	data := map[string][]MapPair{}
	for _, e := range allEntries {
		data[string(e.key)] = invertedPairsToMapPairs(e.values)
	}
	return newFakeInvertedSegment(data)
}

func newDummyCommitLogger() memtableCommitLogger {
	return &dummyCommitLogger{}
}

type dummyCommitLogger struct{}

func (d *dummyCommitLogger) writeEntry(commitType CommitType, nodeBytes []byte) error {
	return nil
}

func (d *dummyCommitLogger) put(node segmentReplaceNode) error {
	return nil
}

func (d *dummyCommitLogger) append(node segmentCollectionNode) error {
	return nil
}

func (d *dummyCommitLogger) add(node *roaringset.SegmentNodeList) error {
	return nil
}

func (d *dummyCommitLogger) walPath() string {
	return "dummy"
}

func (d *dummyCommitLogger) size() int64 {
	return 0
}

func (d *dummyCommitLogger) flushBuffers() error {
	return nil
}

func (d *dummyCommitLogger) close() error {
	return nil
}

func (d *dummyCommitLogger) delete() error {
	return nil
}

func (d *dummyCommitLogger) sync() error {
	return nil
}

func mapFromDocPointers(id uint64, frequency, proplength float32) MapPair {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[0:8], id)
	binary.LittleEndian.PutUint32(buf[8:12], math.Float32bits(frequency))
	binary.LittleEndian.PutUint32(buf[12:16], math.Float32bits(proplength))

	return MapPair{Key: buf[0:8], Value: buf[8:16]}
}

func docPointers(id uint64, frequency, proplength float32) terms.DocPointerWithScore {
	return terms.DocPointerWithScore{Id: id, Frequency: frequency, PropLength: proplength}
}

func newInvertedPair(docID uint64, tf, propLength float32, isTombstone bool) invertedPair {
	return invertedPair{
		docID:       docID,
		tfBits:      math.Float32bits(tf),
		propLenBits: math.Float32bits(propLength),
		tombstone:   isTombstone,
	}
}

// moved from an intregation test, so we can use it both in unit and
// integration tests
func NewMapPairFromDocIdAndTf(docId uint64, tf float32, propLength float32, isTombstone bool) MapPair {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, docId)

	value := make([]byte, 8)
	binary.LittleEndian.PutUint32(value[0:4], math.Float32bits(tf))
	binary.LittleEndian.PutUint32(value[4:8], math.Float32bits(propLength))

	return MapPair{
		Key:       key,
		Value:     value,
		Tombstone: isTombstone,
	}
}

func (kv MapPair) UpdateTf(tf float32, propLength float32) {
	kv.Value = make([]byte, 8)
	binary.LittleEndian.PutUint32(kv.Value[0:4], math.Float32bits(tf))
	binary.LittleEndian.PutUint32(kv.Value[4:8], math.Float32bits(propLength))
}

type kv struct {
	key    []byte
	values []MapPair
}

func validateMapPairListVsBlockMaxSearch(ctx context.Context, bucket *Bucket, expectedMultiKey []kv) error {
	view := bucket.GetConsistentView()
	defer view.ReleaseView()
	return validateMapPairListVsBlockMaxSearchFromView(ctx, bucket, view, expectedMultiKey)
}

func validateMapPairListVsBlockMaxSearchFromView(ctx context.Context, bucket *Bucket, view BucketConsistentView, expectedMultiKey []kv) error {
	for _, termPair := range expectedMultiKey {
		expected := termPair.values
		mapKey := termPair.key
		// get more results, as there may be more results than expected on the result heap
		// during intermediate steps of insertions
		N := len(expected) * 10
		bm25config := schema.BM25Config{
			K1: 1.2,
			B:  0.75,
		}
		avgPropLen := 1.0
		queries := []string{string(mapKey)}
		duplicateTextBoosts := make([]int, 1)
		duplicateTextBoosts[0] = 1
		diskTerms, _, _, err := bucket.createDiskTermFromCV(ctx, view, float64(N), nil, queries, "", 1, duplicateTextBoosts, bm25config)
		if err != nil {
			return fmt.Errorf("failed to create disk term: %w", err)
		}

		expectedSet := make(map[uint64][]*terms.DocPointerWithScore, len(expected))
		for _, diskTerm := range diskTerms {
			topKHeap, err := DoBlockMaxWand(ctx, N, diskTerm, avgPropLen, true, 1, 1, bucket.logger)
			if err != nil {
				return fmt.Errorf("failed to execute DoBlockMaxWand for diskTerm %v: %w", diskTerm, err)
			}
			for topKHeap.Len() > 0 {
				item := topKHeap.Pop()
				expectedSet[item.ID] = item.Value
			}
		}

		for _, val := range expected {
			docId := binary.BigEndian.Uint64(val.Key)
			if val.Tombstone {
				continue
			}
			freq := math.Float32frombits(binary.LittleEndian.Uint32(val.Value[0:4]))
			if _, ok := expectedSet[docId]; !ok {
				return fmt.Errorf("expected docId %v not found in topKHeap: %v", docId, expectedSet)
			}
			if expectedSet[docId][0].Frequency != freq {
				return fmt.Errorf("expected frequency %v but got %v", freq, expectedSet[docId][0].Frequency)
			}

		}
	}

	return nil
}

func validateMapPairListVsBlockMaxSearchFromSingleSegment(ctx context.Context, segment Segment, expectedMultiKey []kv) error {
	return validateMapPairListVsBlockMaxSearchFromSegments(ctx, []Segment{segment}, expectedMultiKey)
}

func validateMapPairListVsBlockMaxSearchFromSegments(ctx context.Context, segments []Segment, expectedMultiKey []kv) error {
	for _, termPair := range expectedMultiKey {
		expected := termPair.values
		mapKey := termPair.key
		// get more results, as there may be more results than expected on the result heap
		// during intermediate steps of insertions
		N := len(expected) * 10
		bm25config := schema.BM25Config{
			K1: 1.2,
			B:  0.75,
		}
		avgPropLen := 1.0
		duplicateTextBoosts := make([]int, 1)
		duplicateTextBoosts[0] = 1
		diskTerms := make([][]*SegmentBlockMax, 0, len(segments))
		for _, segment := range segments {
			bmws := segment.newSegmentBlockMax(nil, mapKey, 0, 1, 1, nil, nil, nil, 3, bm25config)
			diskTerms = append(diskTerms, []*SegmentBlockMax{bmws})
		}

		expectedSet := make(map[uint64][]*terms.DocPointerWithScore, len(expected))
		for _, diskTerm := range diskTerms {
			topKHeap, err := DoBlockMaxWand(ctx, N, diskTerm, avgPropLen, true, 1, 1, nil)
			if err != nil {
				return fmt.Errorf("failed to execute DoBlockMaxWand for diskTerm %v: %w", diskTerm, err)
			}
			for topKHeap.Len() > 0 {
				item := topKHeap.Pop()
				expectedSet[item.ID] = item.Value
			}
		}

		for _, val := range expected {
			docId := binary.BigEndian.Uint64(val.Key)
			if val.Tombstone {
				continue
			}
			freq := math.Float32frombits(binary.LittleEndian.Uint32(val.Value[0:4]))
			if _, ok := expectedSet[docId]; !ok {
				return fmt.Errorf("expected docId %v not found in topKHeap: %v", docId, expectedSet)
			}
			if expectedSet[docId][0].Frequency != freq {
				return fmt.Errorf("expected frequency %v but got %v", freq, expectedSet[docId][0].Frequency)
			}

		}

	}
	return nil
}

func TestBucket_ExistsWithConsistentView(t *testing.T) {
	ctx := context.Background()
	tests := bucketTests{
		{
			name: "bucket_Exists_MemtableOnly",
			f:    bucket_Exists_MemtableOnly,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
			},
		},
		{
			name: "bucket_Exists_WithSegments",
			f:    bucket_Exists_WithSegments,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
			},
		},
		{
			name: "bucket_Exists_TombstoneInMemtable",
			f:    bucket_Exists_TombstoneInMemtable,
			opts: []BucketOption{
				WithStrategy(StrategyReplace),
				WithKeepTombstones(true),
			},
		},
	}
	tests.run(ctx, t)
}

func bucket_Exists_MemtableOnly(ctx context.Context, t *testing.T, opts []BucketOption) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, tmpDir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, b.Shutdown(context.Background()))
	})

	// Prevent automatic flushes
	b.SetMemtableThreshold(1e9)

	key := []byte("test-key")
	value := []byte("test-value")

	t.Run("key does not exist initially", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		err := b.existsWithConsistentView(key, view)
		assert.ErrorIs(t, err, lsmkv.NotFound)

		exists, err := b.Exists(key)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("key exists after put", func(t *testing.T) {
		err := b.Put(key, value)
		require.NoError(t, err)

		view := b.GetConsistentView()
		defer view.ReleaseView()

		err = b.existsWithConsistentView(key, view)
		require.NoError(t, err)

		exists, err := b.Exists(key)
		require.NoError(t, err)
		require.True(t, exists)
	})

	t.Run("exists returns same result as get", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		existsErr := b.existsWithConsistentView(key, view)
		_, getErr := b.getWithConsistentView(key, view)

		// Both should succeed for existing key
		assert.NoError(t, existsErr)
		assert.NoError(t, getErr)
	})
}

func bucket_Exists_WithSegments(ctx context.Context, t *testing.T, opts []BucketOption) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, tmpDir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, b.Shutdown(context.Background()))
	})

	b.SetMemtableThreshold(1e9)

	key := []byte("test-key")
	value := []byte("test-value")

	t.Run("put and flush to segment", func(t *testing.T) {
		err := b.Put(key, value)
		require.NoError(t, err)

		err = b.FlushAndSwitch()
		require.NoError(t, err)
	})

	t.Run("key exists in segment", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		err := b.existsWithConsistentView(key, view)
		require.NoError(t, err)

		exists, err := b.Exists(key)
		require.NoError(t, err)
		require.True(t, exists)
	})

	t.Run("nonexistent key returns NotFound", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		err := b.existsWithConsistentView([]byte("nonexistent"), view)
		assert.ErrorIs(t, err, lsmkv.NotFound)

		exists, err := b.Exists([]byte("nonexistent"))
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("exists returns same result as get for segment data", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		existsErr := b.existsWithConsistentView(key, view)
		_, getErr := b.getWithConsistentView(key, view)

		assert.NoError(t, existsErr)
		assert.NoError(t, getErr)

		existsErr = b.existsWithConsistentView([]byte("nonexistent"), view)
		_, getErr = b.getWithConsistentView([]byte("nonexistent"), view)

		assert.ErrorIs(t, existsErr, lsmkv.NotFound)
		assert.ErrorIs(t, getErr, lsmkv.NotFound)
	})
}

func bucket_Exists_TombstoneInMemtable(ctx context.Context, t *testing.T, opts []BucketOption) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, tmpDir, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, b.Shutdown(context.Background()))
	})

	b.SetMemtableThreshold(1e9)

	key := []byte("test-key")
	value := []byte("test-value")

	t.Run("put to segment, delete in memtable", func(t *testing.T) {
		err := b.Put(key, value)
		require.NoError(t, err)

		err = b.FlushAndSwitch()
		require.NoError(t, err)

		// Delete in memtable (creates tombstone)
		err = b.Delete(key)
		require.NoError(t, err)
	})

	t.Run("exists returns Deleted for tombstoned key", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		err := b.existsWithConsistentView(key, view)
		assert.True(t, errors.Is(err, lsmkv.Deleted))

		exists, err := b.Exists(key)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("exists and get return consistent Deleted error", func(t *testing.T) {
		view := b.GetConsistentView()
		defer view.ReleaseView()

		existsErr := b.existsWithConsistentView(key, view)
		_, getErr := b.getWithConsistentView(key, view)

		// Both should return Deleted
		assert.True(t, errors.Is(existsErr, lsmkv.Deleted))
		assert.True(t, errors.Is(getErr, lsmkv.Deleted))
	})
}

func bucket_SecondaryPrimaryMismatch(ctx context.Context, t *testing.T, opts []BucketOption) {
	dirName := t.TempDir()
	logger, _ := test.NewNullLogger()

	b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.Nil(t, err)

	require.Nil(t, b.Put([]byte("hello"), []byte("world"),
		WithSecondaryKey(0, []byte("bonjour"))))
	require.Nil(t, b.FlushMemtable())

	files, err := os.ReadDir(b.GetDir())
	require.Nil(t, err)

	_, ok := findFileWithExt(files, ".bloom")
	assert.True(t, ok)

	_, ok = findFileWithExt(files, "secondary.0.bloom")
	assert.True(t, ok)

	require.Nil(t, b.Put([]byte("hello"), []byte("world"),
		WithSecondaryKey(0, []byte("olá"))))
	require.Nil(t, b.FlushMemtable())

	b.Shutdown(ctx)

	b2, err := NewBucketCreator().NewBucket(ctx, b.GetDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
	require.Nil(t, err)
	defer b2.Shutdown(ctx)

	view := b2.GetConsistentView()
	defer view.ReleaseView()

	err = b2.existsWithConsistentView([]byte("hello"), view)
	require.Nil(t, err)

	// old secondary key should not be found in the new view, and the new secondary key should not be found in the old view, since they are in different segments
	seckey := []byte("bonjour")
	buffer := make([]byte, 100)
	_, _, _, _, err = b2.getBySecondaryCore(0, seckey, buffer, view, time.Duration(0))
	require.EqualError(t, err, lsmkv.NotFound.Error())

	// new secondary key should be found in the new view, and should be in the same segment as the primary key
	seckey = []byte("olá")
	_, _, _, _, err = b2.getBySecondaryCore(0, seckey, buffer, view, time.Duration(0))
	require.Nil(t, err)

	// a position outside the bucket's secondary indices is answered with an
	// error rather than used to index the segment's secondary slices
	for _, pos := range []int{-1, 1} {
		_, _, _, _, err = b2.getBySecondaryCore(pos, seckey, buffer, view, time.Duration(0))
		require.EqualError(t, err, fmt.Sprintf("no secondary index at pos %d", pos))
	}
}

func TestDeleteRequiresSecondaryKeys(t *testing.T) {
	ctx := context.Background()

	t.Run("Delete without secondary key is rejected", func(t *testing.T) {
		dirName := t.TempDir()
		logger, _ := test.NewNullLogger()

		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(1))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Shutdown(ctx)) })

		err = b.Put([]byte("key-00"), []byte("value-00"),
			WithSecondaryKey(0, []byte("sec-00")))
		require.NoError(t, err)

		err = b.Delete([]byte("key-00"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing secondary key at index 0")
	})

	t.Run("DeleteWith without secondary key is rejected", func(t *testing.T) {
		dirName := t.TempDir()
		logger, _ := test.NewNullLogger()

		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(1),
			WithKeepTombstones(true))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Shutdown(ctx)) })

		err = b.Put([]byte("key-00"), []byte("value-00"),
			WithSecondaryKey(0, []byte("sec-00")))
		require.NoError(t, err)

		err = b.DeleteWith([]byte("key-00"), time.Now())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing secondary key at index 0")
	})

	t.Run("Delete with secondary key succeeds", func(t *testing.T) {
		dirName := t.TempDir()
		logger, _ := test.NewNullLogger()

		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(1))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Shutdown(ctx)) })

		err = b.Put([]byte("key-00"), []byte("value-00"),
			WithSecondaryKey(0, []byte("sec-00")))
		require.NoError(t, err)

		err = b.Delete([]byte("key-00"), WithSecondaryKey(0, []byte("sec-00")))
		require.NoError(t, err)

		v, err := b.Get([]byte("key-00"))
		require.NoError(t, err)
		assert.Nil(t, v)
	})

	t.Run("Delete without secondary key is allowed with skipSecondaryKeyCheck", func(t *testing.T) {
		dirName := t.TempDir()
		logger, _ := test.NewNullLogger()

		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(1),
			WithSkipSecondaryKeyCheck(true))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Shutdown(ctx)) })

		err = b.Put([]byte("key-00"), []byte("value-00"),
			WithSecondaryKey(0, []byte("sec-00")))
		require.NoError(t, err)

		err = b.Delete([]byte("key-00"))
		require.NoError(t, err)
	})
}

func TestPutRequiresSecondaryKeys(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	initBucket := func(t *testing.T, customOpts ...BucketOption) *Bucket {
		t.Helper()

		dirName := t.TempDir()

		opts := append([]BucketOption{
			WithStrategy(StrategyReplace),
			WithSecondaryIndices(2),
		}, customOpts...)
		b, err := NewBucketCreator().NewBucket(ctx, dirName, "", logger, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), opts...)
		require.NoError(t, err)

		t.Cleanup(func() {
			require.NoError(t, b.Shutdown(ctx))
		})
		return b
	}

	t.Run("Put without secondary key is rejected", func(t *testing.T) {
		b := initBucket(t)

		err := b.Put([]byte("key-00"), []byte("value-00"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing secondary key at index 0")

		err = b.Put([]byte("key-01"), []byte("value-01"),
			WithSecondaryKey(0, []byte("seckey-01")))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing secondary key at index 1")
	})

	t.Run("Put with secondary key succeeds", func(t *testing.T) {
		b := initBucket(t)

		err := b.Put([]byte("key-02"), []byte("value-02"),
			WithSecondaryKey(0, []byte("seckey-02")),
			WithSecondaryKey(1, []byte("seckey-12")))
		require.NoError(t, err)
	})

	t.Run("Put without secondary key is allowed with skipSecondaryKeyCheck", func(t *testing.T) {
		b := initBucket(t, WithSkipSecondaryKeyCheck(true))

		err := b.Put([]byte("key-03"), []byte("value-03"))
		require.NoError(t, err)
	})
}

func TestApplyToObjectDigestsRejectsNonUUIDKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
	}{
		{name: "shorterThanUUID", key: "not-a-uuid"},
		{name: "longerThanUUID", key: "0123456789abcdef0"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			active := newTestMemtableReplace(map[string][]byte{test.key: []byte("value")})
			b := Bucket{active: active, disk: &SegmentGroup{}, strategy: StrategyReplace, logger: nullLogger()}

			folded := 0
			err := b.ApplyToObjectDigests(context.Background(), func() {}, func([]byte, int64) error {
				folded++
				return nil
			})
			require.ErrorContains(t, err, "invalid object uuid")
			require.Zero(t, folded)
		})
	}
}

func TestApplyToObjectDigestsWithFlushingMemtable(t *testing.T) {
	ctx := context.Background()
	logger, _ := test.NewNullLogger()

	const updateTime = int64(1700000000000)

	key := func(b byte) []byte { return bytes.Repeat([]byte{b}, 16) }
	keyA, keyB, keyC, keyD := key(0x0a), key(0x0b), key(0x0c), key(0x0d)

	objValue := func(t *testing.T, k []byte, docID uint64, updateTime int64) []byte {
		t.Helper()
		obj := storobj.FromObject(&models.Object{
			Class:              "Digest",
			ID:                 strfmt.UUID(uuid.UUID(k).String()),
			LastUpdateTimeUnix: updateTime,
		}, nil, nil, nil)
		obj.DocID = docID
		v, err := obj.MarshalBinary()
		require.NoError(t, err)
		return v
	}

	scan := func(t *testing.T, b *Bucket) map[string]int64 {
		t.Helper()
		folds := map[string]int64{}
		folded := 0
		require.NoError(t, b.ApplyToObjectDigests(ctx, func() {}, func(uuidBytes []byte, updateTime int64) error {
			folds[fmt.Sprintf("%x", uuidBytes)] = updateTime
			folded++
			return nil
		}))
		require.Len(t, folds, folded, "every live UUID must be folded exactly once")
		return folds
	}

	b, err := NewBucketCreator().NewBucket(ctx, t.TempDir(), "", logger, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(),
		WithStrategy(StrategyReplace))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Shutdown(ctx)) })

	require.NoError(t, b.Put(keyA, objValue(t, keyA, 1, updateTime)))
	require.NoError(t, b.Put(keyB, objValue(t, keyB, 2, updateTime)))
	require.NoError(t, b.FlushAndSwitch())

	require.NoError(t, b.Put(keyA, objValue(t, keyA, 3, updateTime+1)))
	require.NoError(t, b.Put(keyC, objValue(t, keyC, 4, updateTime)))

	switched, err := b.atomicallySwitchMemtable(b.createNewActiveMemtable)
	require.NoError(t, err)
	require.True(t, switched)
	require.NotNil(t, b.flushing, "the scan must run against a live flushing memtable")

	// Registered above the assertions so a failure among them still lands the
	// flush: Shutdown waits on b.flushing with no bound.
	t.Cleanup(func() { completeParkedFlush(t, b) })

	require.NoError(t, b.Delete(keyB))
	require.NoError(t, b.Put(keyD, objValue(t, keyD, 5, updateTime)))

	want := map[string]int64{
		fmt.Sprintf("%x", keyA): updateTime + 1,
		fmt.Sprintf("%x", keyC): updateTime,
		fmt.Sprintf("%x", keyD): updateTime,
	}
	require.Equal(t, want, scan(t, b))

	completeParkedFlush(t, b)

	require.Equal(t, want, scan(t, b), "root must not depend on whether the flushing memtable had landed")
}

func TestBucketShutdownReport(t *testing.T) {
	expired := func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	}
	live := func() (context.Context, context.CancelFunc) { return context.Background(), func() {} }
	tests := []struct {
		name      string
		ctx       func() (context.Context, context.CancelFunc)
		valueSize int
		wantErr   error
		wantKey   string
	}{
		{name: "WAL below the reuse threshold", ctx: live, valueSize: 10, wantKey: "buckets_wal_reused"},
		{
			name: "WAL above the reuse threshold", ctx: live,
			valueSize: config.DefaultPersistenceMaxReuseWalSize + 1, wantKey: "buckets_flushed",
		},
		{name: "expired ctx", ctx: expired, valueSize: 10, wantErr: context.DeadlineExceeded, wantKey: "buckets_ctx_expired"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			b, err := NewBucketCreator().NewBucket(context.Background(), t.TempDir(), "", logger, nil,
				cyclemanager.NewCallbackGroup("compaction", logger, 1), cyclemanager.NewCallbackGroup("flush", logger, 1),
				WithStrategy(StrategyReplace))
			require.NoError(t, err)
			require.NoError(t, b.Put([]byte("key"), make([]byte, tt.valueSize)))
			ctx, cancel := tt.ctx()
			defer cancel()
			report := shutdownreport.New("node-1")

			err = b.Shutdown(shutdownreport.With(ctx, report))

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			f := shutdownreporttest.Summary(t, report)
			for _, key := range []string{"buckets_flushed", "buckets_wal_reused", "buckets_ctx_expired", "buckets_failed"} {
				want := int64(0)
				if key == tt.wantKey {
					want = 1
				}
				assert.Equal(t, want, f[key], key)
			}
		})
	}
}

func TestBucketOutcome(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	errX := errors.New("disk full")
	tests := []struct {
		name      string
		err       error
		walReused bool
		ctx       context.Context
		want      shutdownreport.BucketOutcome
	}{
		{name: "success past the deadline", ctx: expired, want: shutdownreport.BucketFlushed},
		{
			name: "error wrapping the expired deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded),
			ctx: expired, want: shutdownreport.BucketCtxExpired,
		},
		{
			name: "WAL reused, then the deadline expired", err: context.DeadlineExceeded, walReused: true,
			ctx: expired, want: shutdownreport.BucketCtxExpired,
		},
		{name: "other error past the deadline", err: errX, ctx: expired, want: shutdownreport.BucketFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, bucketOutcome(tt.ctx, tt.err, tt.walReused))
		})
	}
}
