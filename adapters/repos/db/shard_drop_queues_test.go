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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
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
	name    string
	queues  int
	vectors int
	class   func(name string) *models.Class
	object  func(class string) *storobj.Object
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
		name:    "hfresh vector",
		queues:  5,
		vectors: 1,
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
		name:    "two named hfresh vectors",
		queues:  10,
		vectors: 2,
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
		name:    "three named hfresh vectors",
		queues:  15,
		vectors: 3,
		class: func(name string) *models.Class {
			return &models.Class{
				Class:               name,
				InvertedIndexConfig: invertedConfig(),
				VectorConfig:        map[string]models.VectorConfig{"a": hfreshVectorConfig(), "b": hfreshVectorConfig(), "c": hfreshVectorConfig()},
			}
		},
		object: func(class string) *storobj.Object {
			obj := testObject(class)
			obj.Vectors = map[string][]float32{"a": {1, 2, 3, 4}, "b": {4, 3, 2, 1}, "c": {1, 3, 2, 4}}
			return obj
		},
	},
	{
		name:    "hnsw vector and geo property",
		queues:  2,
		vectors: 1,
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

type dropOutcome int

const (
	dropSucceeds dropOutcome = iota
	dropPanics
	dropFails
)

var errInjectedIndexDrop = errors.New("injected vector index drop failure")

// dropOutcomeIndex gives the shard's n-th vector index drop, once done, the n-th outcome.
type dropOutcomeIndex struct {
	VectorIndex
	calls    *atomic.Int32
	outcomes []dropOutcome
}

func (d dropOutcomeIndex) Drop(ctx context.Context) error {
	err := d.VectorIndex.Drop(ctx)
	n := int(d.calls.Add(1)) - 1
	if n >= len(d.outcomes) {
		return err
	}
	switch d.outcomes[n] {
	case dropPanics:
		panic(fmt.Sprintf("injected vector index drop panic %d", n))
	case dropFails:
		return errors.Join(err, errInjectedIndexDrop)
	default:
		return err
	}
}

func armVectorIndexDrops(t *testing.T, s *Shard, outcomes ...dropOutcome) {
	t.Helper()
	calls := new(atomic.Int32)
	var names []string
	require.NoError(t, s.ForEachVectorIndex(func(name string, _ VectorIndex) error {
		names = append(names, name)
		return nil
	}))
	for _, name := range names {
		slot, ok := s.vectors.get(name)
		require.True(t, ok)
		require.True(t, s.vectors.Replace(name, dropOutcomeIndex{VectorIndex: slot.index, calls: calls, outcomes: outcomes}))
	}
}

func armShutContextCancelPanic(t *testing.T, s *Shard) {
	t.Helper()
	cancel, fired := s.shutCtxCancel, new(atomic.Bool)
	s.shutCtxCancel = func(cause error) {
		cancel(cause)
		if fired.CompareAndSwap(false, true) {
			panic("injected shut context cancel panic")
		}
	}
}

type dropQueuesPanicPoint struct {
	name          string
	prologuePanic func(t *testing.T, s *Shard)
	indexDrops    []dropOutcome
}

// reaches reports whether the drop of a shard with vectors indexes meets outcome.
func (p dropQueuesPanicPoint) reaches(vectors int, outcome dropOutcome) bool {
	return slices.Contains(p.indexDrops[:min(vectors, len(p.indexDrops))], outcome)
}

func (p dropQueuesPanicPoint) arm(t *testing.T, s *Shard) {
	t.Helper()
	if p.prologuePanic != nil {
		p.prologuePanic(t, s)
	}
	if len(p.indexDrops) > 0 {
		armVectorIndexDrops(t, s, p.indexDrops...)
	}
}

var dropQueuesPanicPoints = []dropQueuesPanicPoint{
	{name: "no panic"},
	{name: "shut context cancel", prologuePanic: armShutContextCancelPanic},
	{name: "async replication stop", prologuePanic: armTeardownAsyncReplicationPanic},
	{name: "vector index drop", indexDrops: []dropOutcome{dropPanics}},
	{name: "two vector index drops", indexDrops: []dropOutcome{dropPanics, dropPanics}},
	{name: "vector index drop failure then panic", indexDrops: []dropOutcome{dropFails, dropPanics}},
	{name: "shut context cancel and two vector index drops", prologuePanic: armShutContextCancelPanic, indexDrops: []dropOutcome{dropPanics, dropPanics}},
}

func requireIndexDropFailureReported(t *testing.T, logs *logrustest.Hook, dropErr error) {
	t.Helper()
	if errors.Is(dropErr, errInjectedIndexDrop) {
		return
	}
	for _, e := range logs.AllEntries() {
		if e.Level == logrus.ErrorLevel && strings.Contains(e.Message, errInjectedIndexDrop.Error()) {
			return
		}
	}
	require.Failf(t, "vector index drop failure lost", "neither returned (%v) nor logged", dropErr)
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
						logs := captureIndexLogs(t, f.index)

						err := dr.drop(f)
						if point.prologuePanic != nil || point.reaches(shape.vectors, dropPanics) {
							require.ErrorContains(t, err, "panic occurred")
						} else if !point.reaches(shape.vectors, dropFails) {
							require.NoError(t, err)
						}
						if point.reaches(shape.vectors, dropFails) {
							requireIndexDropFailureReported(t, logs, err)
						}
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
				if point.prologuePanic == nil && len(point.indexDrops) > 0 {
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

// unfinishedDropIndex panics in the shard's first vector index drop before that index dropped, as a panic early in an HFresh Drop would.
type unfinishedDropIndex struct {
	VectorIndex
	calls *atomic.Int32
}

func (u unfinishedDropIndex) Drop(ctx context.Context) error {
	if u.calls.Add(1) == 1 {
		panic("injected vector index drop panic before the index dropped")
	}
	return u.VectorIndex.Drop(ctx)
}

func armUnfinishedIndexDrop(t *testing.T, s *Shard) {
	t.Helper()
	calls := new(atomic.Int32)
	var names []string
	require.NoError(t, s.ForEachVectorIndex(func(name string, _ VectorIndex) error {
		names = append(names, name)
		return nil
	}))
	for _, name := range names {
		slot, ok := s.vectors.get(name)
		require.True(t, ok)
		require.True(t, s.vectors.Replace(name, unfinishedDropIndex{VectorIndex: slot.index, calls: calls}))
	}
}

func TestShard_DropPanicBeforeAnIndexDroppedUnregistersItsQueues(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, lazy := range []bool{true, false} {
		for _, shape := range dropQueuesShapes {
			for _, dr := range shardDrops {
				t.Run(fmt.Sprintf("lazy=%t/%s/%s", lazy, shape.name, dr.name), func(t *testing.T) {
					f := newDropQueuesFixture(t, lazy, shape)
					require.Equal(t, shape.queues, f.index.scheduler.QueueCount())
					armUnfinishedIndexDrop(t, f.shard)

					require.ErrorContains(t, dr.drop(f), "panic occurred")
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

func requirePanicReported(t *testing.T, logs *logrustest.Hook, dropErr error, msg string) {
	t.Helper()
	if dropErr != nil && strings.Contains(dropErr.Error(), msg) {
		return
	}
	for _, e := range logs.AllEntries() {
		if strings.Contains(e.Message, msg) {
			return
		}
	}
	require.Failf(t, "vector index drop panic lost", "%q neither returned (%v) nor logged", msg, dropErr)
}

func TestShard_DropReportsEveryVectorIndexDropPanic(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, lazy := range []bool{true, false} {
		for _, shape := range dropQueuesShapes {
			if shape.vectors < 2 {
				continue
			}
			for _, dr := range shardDrops {
				t.Run(fmt.Sprintf("lazy=%t/%s/%s", lazy, shape.name, dr.name), func(t *testing.T) {
					f := newDropQueuesFixture(t, lazy, shape)
					armVectorIndexDrops(t, f.shard, dropPanics, dropPanics)
					logs := captureIndexLogs(t, f.index)

					err := dr.drop(f)
					require.ErrorContains(t, err, "panic occurred")
					requirePanicReported(t, logs, err, "injected vector index drop panic 0")
					requirePanicReported(t, logs, err, "injected vector index drop panic 1")
				})
			}
		}
	}
}
