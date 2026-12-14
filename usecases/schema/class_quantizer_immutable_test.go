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

package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/versioned"
)

const quantizerClassName = "QuantizerImmutable"

// quantizerIndexConfig is the raw vector index config that enables quantizer
// ("none" for no quantizer) on an hnsw index, or on the hnsw arm of a dynamic
// one. settings are added to the quantizer's block.
func quantizerIndexConfig(indexType, quantizer string, settings map[string]any) map[string]any {
	hnswConfig := map[string]any{}
	if quantizer != "none" {
		block := map[string]any{"enabled": true}
		for k, v := range settings {
			block[k] = v
		}
		hnswConfig[quantizer] = block
	}
	if indexType == "dynamic" {
		return map[string]any{"hnsw": hnswConfig}
	}
	return hnswConfig
}

var quantizerClassShapes = []struct {
	name      string
	indexType string
	class     func(indexConfig map[string]any) *models.Class
	// what the error of a refused update is prefixed with
	errPrefix string
}{
	{
		name: "class-level hnsw", indexType: "hnsw",
		class: func(c map[string]any) *models.Class { return legacyQuantizerClass("hnsw", c) },
	},
	{
		name: "class-level dynamic", indexType: "dynamic", errPrefix: "hnsw: ",
		class: func(c map[string]any) *models.Class { return legacyQuantizerClass("dynamic", c) },
	},
	{
		name: "named hnsw", indexType: "hnsw", errPrefix: `target vector "v": `,
		class: func(c map[string]any) *models.Class { return namedQuantizerClass("hnsw", c) },
	},
	{
		name: "named dynamic", indexType: "dynamic", errPrefix: `target vector "v": hnsw: `,
		class: func(c map[string]any) *models.Class { return namedQuantizerClass("dynamic", c) },
	},
}

func legacyQuantizerClass(indexType string, indexConfig map[string]any) *models.Class {
	return &models.Class{
		Class:             quantizerClassName,
		Vectorizer:        "none",
		VectorIndexType:   indexType,
		VectorIndexConfig: indexConfig,
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

func namedQuantizerClass(indexType string, indexConfig map[string]any) *models.Class {
	return &models.Class{
		Class: quantizerClassName,
		VectorConfig: map[string]models.VectorConfig{
			"v": {
				VectorIndexType:   indexType,
				Vectorizer:        map[string]any{"none": nil},
				VectorIndexConfig: indexConfig,
			},
		},
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

// asSentByLeader is class the way a read from the leader returns it: decoded
// from JSON, with the vector index configs as raw maps.
func asSentByLeader(t *testing.T, class *models.Class) *models.Class {
	t.Helper()
	raw, err := json.Marshal(class)
	require.NoError(t, err)
	var decoded models.Class
	require.NoError(t, json.Unmarshal(raw, &decoded))
	return &decoded
}

// quantizerUpdate is a handler with one stored class, and what the handler
// proposed for it.
type quantizerUpdate struct {
	handler  *Handler
	manager  *fakeSchemaManager
	proposed *models.Class
}

// newQuantizerUpdate creates class through the handler and stores what the
// handler proposed as this node's copy of it.
func newQuantizerUpdate(t *testing.T, class *models.Class) (*quantizerUpdate, *models.Class) {
	t.Helper()
	handler, manager := newTestHandlerAndManagerWithRealVectorConfigParser(t)
	handler.asyncIndexingEnabled = true // dynamic requires it
	u := &quantizerUpdate{handler: handler, manager: manager}

	var stored *models.Class
	manager.On("AddClass", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { stored = args.Get(0).(*models.Class) }).
		Return(nil)
	_, _, err := handler.AddClass(context.Background(), nil, class)
	require.NoError(t, err)
	require.NotNil(t, stored)

	manager.On("ReadOnlyClass", quantizerClassName).Return(stored)
	manager.On("ReplaceClass", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { u.proposed = args.Get(0).(*models.Class) }).
		Return(nil).Maybe()
	return u, stored
}

// leaderHolds sets what a read of the class from the leader returns.
func (u *quantizerUpdate) leaderHolds(class *models.Class, err error) {
	if err != nil {
		u.manager.On("ReadOnlyClassesFromLeader", []string{quantizerClassName}).Return(nil, err)
		return
	}
	classes := map[string]versioned.Class{}
	if class != nil {
		classes[quantizerClassName] = versioned.Class{Class: class}
	}
	u.manager.On("ReadOnlyClassesFromLeader", []string{quantizerClassName}).Return(classes, nil)
}

func (u *quantizerUpdate) update(class *models.Class) error {
	return u.handler.UpdateClass(context.Background(), nil, quantizerClassName, class)
}

// A class update that swaps the quantizer of an hnsw index for another one, or
// disables it, is refused before anything is proposed: the check is not
// repeated when the update is applied. Enabling a quantizer on an uncompressed
// index is the deferred upgrade path and stays allowed.
func TestUpdateClass_QuantizerIsImmutableOnceEnabled(t *testing.T) {
	quantizers := []string{"none", "pq", "sq", "rq", "bq"}
	for _, shape := range quantizerClassShapes {
		for _, from := range quantizers {
			for _, to := range quantizers {
				t.Run(shape.name+"/"+from+" to "+to, func(t *testing.T) {
					u, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, from, nil)))
					u.leaderHolds(asSentByLeader(t, stored), nil)

					err := u.update(shape.class(quantizerIndexConfig(shape.indexType, to, nil)))

					if from == "none" || from == to {
						require.NoError(t, err)
						require.NotNil(t, u.proposed, "the update must be proposed")
						return
					}
					require.EqualError(t, err, fmt.Sprintf(
						"%squantizer is immutable once enabled: attempted change from %q to %q", shape.errPrefix, from, to))
					require.Nil(t, u.proposed, "a refused update must not be proposed")
				})
			}
		}
	}
}

// Everything within the enabled quantizer stays as mutable as it was.
func TestUpdateClass_QuantizerSettingsStayMutable(t *testing.T) {
	for _, shape := range quantizerClassShapes {
		t.Run(shape.name, func(t *testing.T) {
			u, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, "pq", nil)))
			u.leaderHolds(asSentByLeader(t, stored), nil)

			require.NoError(t, u.update(shape.class(quantizerIndexConfig(shape.indexType, "pq", map[string]any{
				"segments": float64(16), "centroids": float64(128), "trainingLimit": float64(50_000),
			}))))
			require.NotNil(t, u.proposed)
		})
	}
}

// The check compares against the class as the leader holds it. This node can
// be behind and not have seen the update that enabled a quantizer; checked
// against its own copy, the swap would look like enabling one for the first
// time. Its own copy stands in only when the leader has nothing to compare.
func TestUpdateClass_QuantizerIsCheckedAgainstTheLeader(t *testing.T) {
	leaderDown := errors.New("leader not found")
	tests := []struct {
		name string
		// the quantizer in this node's copy of the class
		local string
		// the quantizer in the leader's copy; "" when the leader does not return the class
		leader    string
		leaderErr error
		update    string
		wantErr   string
	}{
		{
			name:  "leader has a quantizer this node has not seen, update swaps it",
			local: "none", leader: "pq", update: "bq",
			wantErr: `quantizer is immutable once enabled: attempted change from "pq" to "bq"`,
		},
		{
			name:  "leader has a quantizer this node has not seen, update disables it",
			local: "none", leader: "rq", update: "none",
			wantErr: `quantizer is immutable once enabled: attempted change from "rq" to "none"`,
		},
		{
			name:  "leader has a quantizer this node has not seen, update keeps it",
			local: "none", leader: "pq", update: "pq",
		},
		{
			name:  "leader cannot be read, own copy refuses the swap",
			local: "rq", leaderErr: leaderDown, update: "bq",
			wantErr: `quantizer is immutable once enabled: attempted change from "rq" to "bq"`,
		},
		{
			name:  "leader cannot be read, own copy allows enabling",
			local: "none", leaderErr: leaderDown, update: "bq",
		},
		{
			name:  "leader does not return the class, own copy refuses the swap",
			local: "pq", update: "sq",
			wantErr: `quantizer is immutable once enabled: attempted change from "pq" to "sq"`,
		},
		{
			name:  "leader does not return the class, own copy allows enabling",
			local: "none", update: "sq",
		},
	}
	for _, shape := range quantizerClassShapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				u, _ := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, tt.local, nil)))
				var onLeader *models.Class
				if tt.leader != "" {
					// what the leader stored when it applied the update this node has not seen
					_, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, tt.leader, nil)))
					onLeader = asSentByLeader(t, stored)
				}
				u.leaderHolds(onLeader, tt.leaderErr)

				err := u.update(shape.class(quantizerIndexConfig(shape.indexType, tt.update, nil)))

				if tt.wantErr == "" {
					require.NoError(t, err)
					require.NotNil(t, u.proposed, "the update must be proposed")
					return
				}
				require.EqualError(t, err, shape.errPrefix+tt.wantErr)
				require.Nil(t, u.proposed, "a refused update must not be proposed")
			})
		}
	}
}

// Each vector index of a class is held to its own quantizer.
func TestUpdateClass_QuantizerIsCheckedPerVector(t *testing.T) {
	vector := func(quantizer string) models.VectorConfig {
		return models.VectorConfig{
			VectorIndexType:   "hnsw",
			Vectorizer:        map[string]any{"none": nil},
			VectorIndexConfig: quantizerIndexConfig("hnsw", quantizer, nil),
		}
	}
	class := func(vectors map[string]string) *models.Class {
		c := &models.Class{
			Class:             quantizerClassName,
			VectorConfig:      map[string]models.VectorConfig{},
			ReplicationConfig: &models.ReplicationConfig{Factor: 1},
		}
		for name, quantizer := range vectors {
			c.VectorConfig[name] = vector(quantizer)
		}
		return c
	}

	tests := []struct {
		name    string
		update  map[string]string
		wantErr string
	}{
		{
			name:   "nothing changes",
			update: map[string]string{"compressed": "rq", "plain": "none"},
		},
		{
			name:   "the uncompressed vector gets another quantizer than its sibling",
			update: map[string]string{"compressed": "rq", "plain": "bq"},
		},
		{
			name:   "a vector is added with another quantizer",
			update: map[string]string{"compressed": "rq", "plain": "none", "added": "bq"},
		},
		{
			name:    "the compressed vector is swapped",
			update:  map[string]string{"compressed": "bq", "plain": "none"},
			wantErr: `target vector "compressed": quantizer is immutable once enabled: attempted change from "rq" to "bq"`,
		},
		{
			name:    "the compressed vector is disabled next to an allowed change",
			update:  map[string]string{"compressed": "none", "plain": "bq"},
			wantErr: `target vector "compressed": quantizer is immutable once enabled: attempted change from "rq" to "none"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, stored := newQuantizerUpdate(t, class(map[string]string{"compressed": "rq", "plain": "none"}))
			u.leaderHolds(asSentByLeader(t, stored), nil)

			err := u.update(class(tt.update))

			if tt.wantErr == "" {
				require.NoError(t, err)
				require.NotNil(t, u.proposed, "the update must be proposed")
				return
			}
			require.EqualError(t, err, tt.wantErr)
			require.Nil(t, u.proposed, "a refused update must not be proposed")
		})
	}
}
