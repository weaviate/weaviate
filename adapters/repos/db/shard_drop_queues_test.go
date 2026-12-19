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

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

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

func newDropQueuesFixture(t *testing.T, shape dropQueuesShape) shardFixture {
	t.Helper()
	return newShardFixture(t, true, shape.class("DropQueues"), shape.object, func(c *Config) { c.AsyncIndexingEnabled = true })
}

type dropOutcome int

const (
	dropSucceeds dropOutcome = iota
	dropPanics
	dropPanicsUndropped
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
	n := int(d.calls.Add(1)) - 1
	if n < len(d.outcomes) && d.outcomes[n] == dropPanicsUndropped {
		panic(fmt.Sprintf("injected vector index drop panic %d before the index dropped", n))
	}
	err := d.VectorIndex.Drop(ctx)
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
	{name: "shut context cancel", prologuePanic: armShutContextCancelPanic},
	{name: "two vector index drops", indexDrops: []dropOutcome{dropPanics, dropPanics}},
	{name: "vector index drop panic before the index dropped", indexDrops: []dropOutcome{dropPanicsUndropped}},
	{name: "vector index drop failure then panic", indexDrops: []dropOutcome{dropFails, dropPanics}},
}

func requireReported(t *testing.T, logs *logrustest.Hook, dropErr error, msg string) {
	t.Helper()
	if dropErr != nil && strings.Contains(dropErr.Error(), msg) {
		return
	}
	for _, e := range logs.AllEntries() {
		if strings.Contains(e.Message, msg) {
			return
		}
	}
	require.Failf(t, "vector index drop outcome lost", "%q neither returned (%v) nor logged", msg, dropErr)
}

func TestShard_DropPanicUnregistersShardQueues(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	for _, shape := range dropQueuesShapes {
		for _, point := range dropQueuesPanicPoints {
			for _, dr := range shardDrops {
				t.Run(shape.name+"/"+point.name+"/"+dr.name, func(t *testing.T) {
					f := newDropQueuesFixture(t, shape)
					require.Equal(t, shape.queues, f.index.scheduler.QueueCount())
					point.arm(t, f.shard)
					logs := captureIndexLogs(t, f.index)

					err := dr.drop(f)
					if point.prologuePanic != nil || point.reaches(shape.vectors, dropPanics) || point.reaches(shape.vectors, dropPanicsUndropped) {
						require.ErrorContains(t, err, "panic occurred")
					}
					if point.reaches(shape.vectors, dropFails) {
						requireReported(t, logs, err, errInjectedIndexDrop.Error())
					}
					for i, outcome := range point.indexDrops[:min(shape.vectors, len(point.indexDrops))] {
						if outcome == dropPanics {
							requireReported(t, logs, err, fmt.Sprintf("injected vector index drop panic %d", i))
						}
					}
					require.Nil(t, f.index.shards.Load(f.name))
					require.Zero(t, f.index.scheduler.QueueCount())

					if dr.removesIndex {
						require.NoError(t, f.migrator.DropClass(testCtx(), f.class.Class, false))
						f = addFixtureClass(t, f)
					} else {
						requireRecreatedWithoutObject(t, f)
					}
					putFixtureObject(t, f, shape.object(f.class.Class))
					require.Equal(t, shape.queues, f.index.scheduler.QueueCount())
				})
			}
		}
	}
}
