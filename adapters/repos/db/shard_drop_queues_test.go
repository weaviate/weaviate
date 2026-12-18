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
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

type dropQueuesShape struct {
	name   string
	queues int
	class  func(name string) *models.Class
	object func(class string) *storobj.Object
}

func hfreshVectorConfig() models.VectorConfig {
	return models.VectorConfig{
		VectorIndexType:   vectorindex.VectorIndexTypeHFresh,
		VectorIndexConfig: enthfresh.NewDefaultUserConfig(),
		Vectorizer:        map[string]any{"none": map[string]any{}},
	}
}

var dropQueuesShapes = []dropQueuesShape{
	{
		name:   "hfresh vector",
		queues: 5,
		class: func(name string) *models.Class {
			return &models.Class{
				Class:               name,
				VectorIndexType:     vectorindex.VectorIndexTypeHFresh,
				VectorIndexConfig:   enthfresh.NewDefaultUserConfig(),
				InvertedIndexConfig: invertedConfig(),
			}
		},
		object: func(class string) *storobj.Object {
			obj := testObject(class)
			obj.Vector = []float32{1, 2, 3, 4}
			return obj
		},
	},
	{
		name:   "two named hfresh vectors",
		queues: 10,
		class: func(name string) *models.Class {
			return &models.Class{
				Class:               name,
				InvertedIndexConfig: invertedConfig(),
				VectorConfig:        map[string]models.VectorConfig{"a": hfreshVectorConfig(), "b": hfreshVectorConfig()},
			}
		},
		object: func(class string) *storobj.Object {
			obj := testObject(class)
			obj.Vectors = map[string][]float32{"a": {1, 2, 3, 4}, "b": {4, 3, 2, 1}}
			return obj
		},
	},
	{
		name:   "hnsw vector and geo property",
		queues: 2,
		class: func(name string) *models.Class {
			return &models.Class{
				Class:               name,
				VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
				InvertedIndexConfig: invertedConfig(),
				Properties:          []*models.Property{{Name: "location", DataType: schema.DataTypeGeoCoordinates.PropString()}},
			}
		},
		object: func(class string) *storobj.Object {
			obj := testObject(class)
			obj.Vector = []float32{1, 2, 3, 4}
			lat, lon := float32(52.37), float32(4.89)
			obj.Object.Properties = map[string]any{"location": &models.GeoCoordinates{Latitude: &lat, Longitude: &lon}}
			return obj
		},
	},
}

func newDropQueuesFixture(t *testing.T, lazy bool, shape dropQueuesShape) shardFixture {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, singleShardState(), lazy, -1, func(c *Config) {
		c.AsyncIndexingEnabled = true
	})
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("repo shutdown: %v", err)
		}
	})
	f := shardFixture{migrator: migrator, class: shape.class("DropQueues")}
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{f.class}}}
	f = addDropQueuesClass(t, f)
	obj := shape.object(f.class.Class)
	f.shard = putDropQueuesObject(t, f, obj)
	f.id = obj.ID()
	return f
}

func addDropQueuesClass(t *testing.T, f shardFixture) shardFixture {
	t.Helper()
	require.NoError(t, f.migrator.AddClass(testCtx(), f.class))
	f.index = f.migrator.db.GetIndex(testCtx(), schema.ClassName(f.class.Class))
	require.NotNil(t, f.index)
	f.index.shards.Range(func(name string, s ShardLike) error {
		f.name, f.entry = name, s
		return nil
	})
	require.NotEmpty(t, f.name)
	return f
}

// putDropQueuesObject puts obj into the shard, which loads a lazy one, and returns the loaded shard.
func putDropQueuesObject(t *testing.T, f shardFixture, obj *storobj.Object) *Shard {
	t.Helper()
	shard, release, err := f.index.getOrInitShard(testCtx(), f.name)
	require.NoError(t, err)
	defer release()
	require.NoError(t, shard.PutObject(testCtx(), obj))
	return underlyingShard(t, shard)
}

// dropPanicVectorIndex panics once its shard drop has dropped it.
type dropPanicVectorIndex struct {
	VectorIndex
	fired *atomic.Bool
}

func (d dropPanicVectorIndex) Drop(ctx context.Context) error {
	err := d.VectorIndex.Drop(ctx)
	if d.fired.CompareAndSwap(false, true) {
		panic("injected vector index drop panic")
	}
	return err
}

var dropQueuesPanicPoints = []struct {
	name            string
	afterQueueDrops bool
	arm             func(t *testing.T, s *Shard)
}{
	{name: "no panic", arm: func(*testing.T, *Shard) {}},
	{name: "shut context cancel", arm: func(t *testing.T, s *Shard) {
		cancel, fired := s.shutCtxCancel, new(atomic.Bool)
		s.shutCtxCancel = func(cause error) {
			cancel(cause)
			if fired.CompareAndSwap(false, true) {
				panic("injected shut context cancel panic")
			}
		}
	}},
	{name: "async replication stop", arm: armTeardownAsyncReplicationPanic},
	{name: "vector index drop", afterQueueDrops: true, arm: func(t *testing.T, s *Shard) {
		fired := new(atomic.Bool)
		var names []string
		require.NoError(t, s.ForEachVectorIndex(func(name string, _ VectorIndex) error {
			names = append(names, name)
			return nil
		}))
		for _, name := range names {
			slot, ok := s.vectors.get(name)
			require.True(t, ok)
			require.True(t, s.vectors.Replace(name, dropPanicVectorIndex{VectorIndex: slot.index, fired: fired}))
		}
	}},
}

func TestShard_DropPanicUnregistersShardQueues(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, lazy := range []bool{true, false} {
		for _, shape := range dropQueuesShapes {
			for _, point := range dropQueuesPanicPoints {
				for _, dr := range shardDrops {
					t.Run(fmt.Sprintf("lazy=%t/%s/%s/%s", lazy, shape.name, point.name, dr.name), func(t *testing.T) {
						f := newDropQueuesFixture(t, lazy, shape)
						require.Equal(t, shape.queues, f.index.scheduler.QueueCount())
						point.arm(t, f.shard)

						t.Logf("drop: %v", dr.drop(f))
						require.Nil(t, f.index.shards.Load(f.name))
						require.Zero(t, f.index.scheduler.QueueCount())

						if dr.removesIndex {
							require.NoError(t, f.migrator.DropClass(testCtx(), f.class.Class, false))
							f = addDropQueuesClass(t, f)
						} else {
							requireRecreatedWithoutObject(t, f)
						}
						putDropQueuesObject(t, f, shape.object(f.class.Class))
						require.Equal(t, shape.queues, f.index.scheduler.QueueCount())
					})
				}
			}
		}
	}
}

// countingAddIndex counts the vectors its queue hands it.
type countingAddIndex struct {
	VectorIndex
	adds *atomic.Int64
}

func (c countingAddIndex) Add(ctx context.Context, id uint64, vector []float32) error {
	c.adds.Add(1)
	return c.VectorIndex.Add(ctx, id, vector)
}

func (c countingAddIndex) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	c.adds.Add(int64(len(ids)))
	return c.VectorIndex.AddBatch(ctx, ids, vectors)
}

// pausedQueueRegistered reports whether q, paused before the drop, is still on the scheduler.
func pausedQueueRegistered(s *queue.Scheduler, q *VectorIndexQueue) bool {
	return s.IsQueuePaused(q.ID())
}

func TestShard_DropPanicStopsDispatchingTheDroppedShardsBacklog(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "1ns")
	for _, lazy := range []bool{true, false} {
		for _, shape := range dropQueuesShapes {
			for _, point := range dropQueuesPanicPoints {
				if point.afterQueueDrops {
					continue
				}
				t.Run(fmt.Sprintf("lazy=%t/%s/%s", lazy, shape.name, point.name), func(t *testing.T) {
					f := newDropQueuesFixture(t, lazy, shape)
					var queues []*VectorIndexQueue
					collect := func(_ string, q *VectorIndexQueue) error {
						queues = append(queues, q)
						return nil
					}
					require.NoError(t, f.shard.ForEachVectorQueue(collect))
					require.NoError(t, f.shard.ForEachGeoQueue(collect))
					for _, q := range queues {
						require.NoError(t, q.Pause(testCtx()))
					}
					putDropQueuesObject(t, f, shape.object(f.class.Class))
					adds := new(atomic.Int64)
					for _, q := range queues {
						require.Positive(t, q.Size())
						q.ResetWith(countingAddIndex{VectorIndex: q.vectorIndex, adds: adds})
					}
					point.arm(t, f.shard)

					t.Logf("drop: %v", f.index.DropLocalShard(f.name))
					for _, q := range queues {
						require.False(t, pausedQueueRegistered(f.index.scheduler, q), q.ID())
						f.index.scheduler.ResumeQueue(q.ID())
					}
					f.index.scheduler.Schedule(testCtx())
					require.Zero(t, adds.Load())
				})
			}
		}
	}
}
