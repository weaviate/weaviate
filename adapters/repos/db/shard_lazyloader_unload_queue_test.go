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
	"math/rand"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
)

// An idle unload must not strand records queued for async indexing until the next load.
func TestLazyLoadShard_TryUnloadRefusesWhileAnIndexQueueHoldsWork(t *testing.T) {
	tests := []struct {
		name  string
		queue func(t *testing.T, f *unloadFixture, s *Shard) *VectorIndexQueue
		fill  func(t *testing.T, f *unloadFixture, s *Shard)
	}{
		{
			name: "vector queue",
			queue: func(t *testing.T, f *unloadFixture, s *Shard) *VectorIndexQueue {
				var q *VectorIndexQueue
				require.NoError(t, s.ForEachVectorQueue(func(_ string, vq *VectorIndexQueue) error {
					q = vq
					return nil
				}))
				return q
			},
			fill: func(t *testing.T, f *unloadFixture, s *Shard) {
				for _, obj := range createRandomObjects(rand.New(rand.NewSource(1)), f.index.Config.ClassName.String(), 20, 8) {
					require.NoError(t, s.PutObject(testCtx(), obj))
				}
			},
		},
		{
			name: "geo queue",
			queue: func(t *testing.T, f *unloadFixture, s *Shard) *VectorIndexQueue {
				prop := &models.Property{Name: "where", DataType: schema.DataTypeGeoCoordinates.PropString()}
				f.schemaClass.Properties = append(f.schemaClass.Properties, prop)
				require.NoError(t, f.index.addProperty(testCtx(), prop))
				var q *VectorIndexQueue
				require.NoError(t, s.ForEachGeoQueue(func(_ string, gq *VectorIndexQueue) error {
					q = gq
					return nil
				}))
				return q
			},
			fill: func(t *testing.T, f *unloadFixture, s *Shard) {
				for i := range 20 {
					lat, lon := float32(i), float32(i)
					require.NoError(t, s.PutObject(testCtx(), &storobj.Object{
						MarshallerVersion: 1,
						Object: models.Object{
							ID:         strfmt.UUID(uuid.NewString()),
							Class:      f.index.Config.ClassName.String(),
							Properties: map[string]any{"where": &models.GeoCoordinates{Latitude: &lat, Longitude: &lon}},
						},
					}))
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUnloadFixture(t, func(c *Config) { c.AsyncIndexingEnabled = true })
			f.put(t)
			s := f.lazy.currentShard()
			require.NotNil(t, s)
			q := tt.queue(t, f, s)
			require.NotNil(t, q)
			require.NoError(t, q.Pause(testCtx()))
			t.Cleanup(q.Resume)

			tt.fill(t, f, s)
			require.Positive(t, q.Size())

			require.False(t, tryUnloadPromptly(t, f.lazy, UnloadRequest{}))
			require.Same(t, s, f.lazy.currentShard())
			require.False(t, s.shut.Load())
		})
	}
}
