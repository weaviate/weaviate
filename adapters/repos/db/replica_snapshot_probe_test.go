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

package db

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	lsmtesting "github.com/weaviate/weaviate/adapters/repos/db/lsmkv/testinghelpers"
	"github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	esync "github.com/weaviate/weaviate/entities/sync"
)

func TestIncomingProbeShardDataColdShard(t *testing.T) {
	cases := []struct {
		name       string
		class      string
		prepare    func(t *testing.T, f *addPropertyLazyFixture, shard *LazyLoadShard)
		wantData   bool
		wantHosted bool
		wantDir    bool
	}{
		{
			name:  "no folder",
			class: "ProbeColdNoDir",
			prepare: func(t *testing.T, f *addPropertyLazyFixture, shard *LazyLoadShard) {
				require.NoError(t, os.RemoveAll(shardPath(f.index.path(), shard.Name())))
			},
		},
		{
			name:       "folder without counter",
			class:      "ProbeColdEmpty",
			prepare:    func(*testing.T, *addPropertyLazyFixture, *LazyLoadShard) {},
			wantHosted: true,
			wantDir:    true,
		},
		{
			name:  "counter above zero",
			class: "ProbeColdData",
			prepare: func(t *testing.T, f *addPropertyLazyFixture, shard *LazyLoadShard) {
				writeCountedObjects(t, shard, "ProbeColdData", 3)
			},
			wantData:   true,
			wantHosted: true,
			wantDir:    true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, tc.class, singleShardState())
			for name, shard := range f.coldShards(t) {
				tc.prepare(t, f, shard)

				hasData, hosted, err := f.index.IncomingProbeShardData(context.Background(), name)
				require.NoError(t, err)
				require.Equal(t, tc.wantData, hasData)
				require.Equal(t, tc.wantHosted, hosted)
				require.False(t, shard.isLoaded())
				if tc.wantDir {
					require.DirExists(t, shardPath(f.index.path(), name))
				} else {
					require.NoDirExists(t, shardPath(f.index.path(), name))
				}
			}
		})
	}
}

func TestIncomingProbeShardDataLoadedShard(t *testing.T) {
	cases := []struct {
		name     string
		class    string
		objects  int
		wantData bool
	}{
		{name: "empty", class: "ProbeLoadedEmpty"},
		{name: "with objects", class: "ProbeLoadedData", objects: 3, wantData: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, tc.class, singleShardState())
			for name, shard := range f.coldShards(t) {
				if tc.objects > 0 {
					writeCountedObjects(t, shard, tc.class, tc.objects)
				}
				_, _, err := shard.loadIfCold(context.Background())
				require.NoError(t, err)

				hasData, hosted, err := f.index.IncomingProbeShardData(context.Background(), name)
				require.NoError(t, err)
				require.Equal(t, tc.wantData, hasData)
				require.True(t, hosted)
			}
		})
	}
}

// The probe only asks whether the shard holds data, so objects on disk answer
// for an exact count the disk cannot give. No objects on disk prove nothing,
// as the disk count misses the memtable: the probe fails rather than answer
// empty, which would let self-recovery create an empty replica.
func TestIncomingProbeShardDataCountError(t *testing.T) {
	cases := []struct {
		name      string
		diskCount int64
		diskErr   error
		wantData  bool
		wantErr   string
	}{
		{name: "disk holds objects", diskCount: 3, wantData: true},
		{name: "disk holds none", wantErr: "segment cannot answer"},
		{name: "disk count below zero", diskCount: -1, wantErr: "segment cannot answer"},
		{name: "disk count fails too", diskErr: errors.New("disk count failed"), wantErr: "segment cannot answer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := newTestIndexForRecovery(t, &fakeSelfRecoveryOrch{})
			idx.closingCtx = context.Background()
			idx.shardCreateLocks = esync.NewKeyRWLocker()
			shard := NewMockShardLike(t)
			shard.EXPECT().preventShutdown().Return(func() {}, nil)
			shard.EXPECT().ObjectCount(mock.Anything).Return(0, errors.New("segment cannot answer"))
			shard.EXPECT().ObjectCountAsync(mock.Anything).Return(tc.diskCount, tc.diskErr)
			idx.shards.Store("S", shard)

			hasData, hosted, err := idx.IncomingProbeShardData(context.Background(), "S")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantData, hasData)
			require.Equal(t, tc.wantErr == "", hosted)
		})
	}
}

// liveObjectsOverUnreadableSegment leaves shard loaded with objects re-inserted
// over their own flushed tombstones, in the memtable only, above a segment the
// exact count cannot read: of several keys, all but the segment's root key make
// a lookup descend its damaged tree. It returns how many objects are live.
func liveObjectsOverUnreadableSegment(t *testing.T, f *addPropertyLazyFixture, name string, shard *LazyLoadShard, class string) int {
	t.Helper()
	ctx := testCtx()
	_, _, err := shard.loadIfCold(ctx)
	require.NoError(t, err)
	deleted := map[string][]byte{}
	for range 10 {
		obj := coldTestObject(class)
		require.NoError(t, shard.PutObject(ctx, obj))
		key, err := uuid.MustParse(obj.ID().String()).MarshalBinary()
		require.NoError(t, err)
		value, err := shard.Store().Bucket(helpers.ObjectsBucketLSM).Get(key)
		require.NoError(t, err)
		deleted[string(key)] = value
		require.NoError(t, shard.DeleteObject(ctx, obj.ID(), time.Now()))
	}
	require.NoError(t, shard.Store().FlushMemtables(ctx))
	require.NoError(t, shard.Shutdown(ctx))
	segments, err := filepath.Glob(filepath.Join(shardPathLSM(f.index.path(), name), helpers.ObjectsBucketLSM, "*.db"))
	require.NoError(t, err)
	require.Len(t, segments, 1)
	lsmtesting.CorruptSegmentRootChildPointers(t, segments[0])

	_, _, err = shard.loadIfCold(ctx)
	require.NoError(t, err)
	objects := shard.Store().Bucket(helpers.ObjectsBucketLSM)
	for key, value := range deleted {
		require.NoError(t, objects.Put([]byte(key), value, lsmkv.WithSecondaryKey(0, make([]byte, 8))))
	}
	_, err = shard.ObjectCount(ctx)
	require.Error(t, err, "the exact count meets the unreadable segment")
	disk, err := shard.ObjectCountAsync(ctx)
	require.NoError(t, err)
	require.Zero(t, disk, "the disk holds only the tombstones")
	return len(deleted)
}

// With objects in the memtable only, the disk count reads 0 while the shard
// holds data, so an exact count that fails must not make the probe answer empty.
func TestIncomingProbeShardDataLiveObjectOverUnreadableSegment(t *testing.T) {
	const class = "ProbeLiveOverUnreadable"
	f := newAddPropertyLazyFixture(t, class, singleShardState())
	for name, shard := range f.coldShards(t) {
		liveObjectsOverUnreadableSegment(t, f, name, shard, class)

		hasData, hosted, err := f.index.IncomingProbeShardData(testCtx(), name)
		require.Error(t, err)
		require.False(t, hasData)
		require.False(t, hosted)
	}
}

func TestIncomingProbeShardDataRecoveringShard(t *testing.T) {
	idx := newRecoveringIndex(t)

	hasData, hosted, err := idx.IncomingProbeShardData(context.Background(), "S")
	require.ErrorIs(t, err, enterrors.ErrShardRecovering)
	require.False(t, hasData)
	require.False(t, hosted)
	require.NoDirExists(t, shardPath(idx.path(), "S"))
}

func TestIncomingProbeShardDataAbsentShard(t *testing.T) {
	idx := newTestIndexForRecovery(t, &fakeSelfRecoveryOrch{})
	idx.closingCtx = context.Background()
	idx.shardCreateLocks = esync.NewKeyRWLocker()

	hasData, hosted, err := idx.IncomingProbeShardData(context.Background(), "S")
	require.ErrorContains(t, err, "shard is nil")
	require.False(t, hasData)
	require.False(t, hosted)
}

func TestIncomingProbeShardDataNamespaceNotActive(t *testing.T) {
	cases := []struct {
		name       string
		prepare    func(t *testing.T, idx *Index)
		wantData   bool
		wantHosted bool
		wantErr    string
	}{
		{
			name: "loaded shard answers its object count",
			prepare: func(t *testing.T, idx *Index) {
				shard := NewMockShardLike(t)
				shard.EXPECT().preventShutdown().Return(func() {}, nil)
				shard.EXPECT().ObjectCount(mock.Anything).Return(3, nil)
				idx.shards.Store("S", shard)
			},
			wantData:   true,
			wantHosted: true,
		},
		{
			name: "shard unloaded since the map read answers from its counter",
			prepare: func(t *testing.T, idx *Index) {
				idx.shards.Store("S", &stubLoadableShard{})
				seedShardObjectCounter(t, idx.Config.RootPath, idx.Config.ClassName.String(), "S")
			},
			wantData:   true,
			wantHosted: true,
		},
		{
			name: "folder stat failing other than not-exist is an error",
			prepare: func(t *testing.T, idx *Index) {
				// A regular file at the index path fails the shard folder's stat with ENOTDIR.
				require.NoError(t, os.WriteFile(idx.path(), nil, 0o644))
			},
			wantErr: "not a directory",
		},
		{
			name: "torn counter is an error, not a hosted copy",
			prepare: func(t *testing.T, idx *Index) {
				dir := shardPath(idx.path(), "S")
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "indexcount"), []byte{1, 2, 3}, 0o644))
			},
			wantErr: "read counter",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := newTestIndexForRecovery(t, &fakeSelfRecoveryOrch{})
			idx.closingCtx = context.Background()
			idx.shardCreateLocks = esync.NewKeyRWLocker()
			idx.namespace = "alpha"
			idx.namespacesExister = existerWithState(t, api.NamespaceStateSuspended)
			tc.prepare(t, idx)

			hasData, hosted, err := idx.IncomingProbeShardData(context.Background(), "S")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantData, hasData)
			require.Equal(t, tc.wantHosted, hosted)
		})
	}
}

func TestIncomingProbeShardDataDeactivatedTenantOnDisk(t *testing.T) {
	cases := []struct {
		name     string
		count    uint64
		counter  bool
		wantData bool
	}{
		{name: "folder with counter above zero", count: 300, counter: true, wantData: true},
		{name: "folder with zero counter", count: 0, counter: true},
		{name: "folder without counter"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := newTestIndexForRecovery(t, &fakeSelfRecoveryOrch{})
			idx.closingCtx = context.Background()
			idx.shardCreateLocks = esync.NewKeyRWLocker()
			dir := shardPath(idx.path(), "S")
			require.NoError(t, os.MkdirAll(dir, 0o755))
			if tc.counter {
				buf := make([]byte, 8)
				binary.LittleEndian.PutUint64(buf, tc.count)
				require.NoError(t, os.WriteFile(filepath.Join(dir, "indexcount"), buf, 0o644))
			}

			hasData, hosted, err := idx.IncomingProbeShardData(context.Background(), "S")
			require.NoError(t, err)
			require.Equal(t, tc.wantData, hasData)
			require.True(t, hosted)
			require.Nil(t, idx.shards.Load("S"))
		})
	}
}
