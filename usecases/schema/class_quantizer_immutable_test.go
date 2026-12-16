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

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/vectorindex"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/fakes"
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

// newQuantizerTestHandler is a handler that parses vector index configs with
// the real parser, where newTestHandler uses a dummy.
func newQuantizerTestHandler(t *testing.T) (*Handler, *fakeSchemaManager) {
	t.Helper()
	schemaManager := &fakeSchemaManager{}
	logger, _ := test.NewNullLogger()
	cfg := config.Config{
		DefaultVectorizerModule:     config.VectorizerModuleNone,
		DefaultVectorDistanceMetric: "cosine",
	}
	fakeClusterState := fakes.NewFakeClusterState()
	fakeValidator := &fakeValidator{}
	schemaParser := NewParser(fakeClusterState, vectorindex.ParseAndValidateConfig, fakeValidator, fakeModulesProvider{}, nil, nil)
	handler, err := NewHandler(
		schemaManager, schemaManager, fakeValidator, logger, mocks.NewMockAuthorizer(),
		&cfg.SchemaHandlerConfig, cfg, vectorindex.ParseAndValidateConfig, &fakeVectorizerValidator{}, dummyValidateInvertedConfig,
		&fakeModuleConfig{}, fakeClusterState, nil, *schemaParser, nil, nil, nil)
	require.NoError(t, err)
	handler.schemaConfig.MaximumAllowedCollectionsCount = runtime.NewDynamicValue(-1)
	return &handler, schemaManager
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
	handler, manager := newQuantizerTestHandler(t)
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
	manager.On("ReplaceClass", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { u.proposed = args.Get(0).(*models.Class) }).
		Return(nil).Maybe()
	return u, stored
}

// leaderHolds sets what a read of the class from the leader returns.
func (u *quantizerUpdate) leaderHolds(class *models.Class, err error) {
	if err != nil {
		u.manager.On("QueryReadOnlyClasses", []string{quantizerClassName}).Return(nil, err)
		return
	}
	classes := map[string]versioned.Class{}
	if class != nil {
		classes[quantizerClassName] = versioned.Class{Class: class}
	}
	u.manager.On("QueryReadOnlyClasses", []string{quantizerClassName}).Return(classes, nil)
}

// update sends class as a user's update. Whatever comes of it, the class is
// read from the leader once.
func (u *quantizerUpdate) update(t *testing.T, class *models.Class) error {
	t.Helper()
	err := u.handler.UpdateClass(context.Background(), nil, quantizerClassName, class)
	u.manager.AssertNumberOfCalls(t, "QueryReadOnlyClasses", 1)
	return err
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

					err := u.update(t, shape.class(quantizerIndexConfig(shape.indexType, to, nil)))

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

// Everything within the enabled quantizer but the centroid count of pq stays as
// mutable as it was.
func TestUpdateClass_QuantizerSettingsStayMutable(t *testing.T) {
	for _, shape := range quantizerClassShapes {
		t.Run(shape.name, func(t *testing.T) {
			u, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, "pq", nil)))
			u.leaderHolds(asSentByLeader(t, stored), nil)

			require.NoError(t, u.update(t, shape.class(quantizerIndexConfig(shape.indexType, "pq", map[string]any{
				"segments": float64(16), "trainingLimit": float64(50_000),
			}))))
			require.NotNil(t, u.proposed)
		})
	}
}

// The check compares against the class as the leader holds it. This node can
// be behind and not have seen the update that enabled a quantizer; checked
// against its own copy, the swap would look like enabling one for the first
// time. Its own copy stands in only when the leader does not know the class.
func TestUpdateClass_QuantizerIsCheckedAgainstTheLeader(t *testing.T) {
	tests := []struct {
		name string
		// the quantizer in this node's copy of the class
		local string
		// the quantizer in the leader's copy; "" when the leader does not return the class
		leader  string
		update  string
		wantErr string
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
				u.leaderHolds(onLeader, nil)

				err := u.update(t, shape.class(quantizerIndexConfig(shape.indexType, tt.update, nil)))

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

// An update is refused when the leader cannot be read, a timeout for one. This
// node's own copy cannot stand in for the leader's: a node that is behind has
// not seen the update that enabled a quantizer, and would let a swap through as
// enabling one for the first time.
func TestUpdateClass_QuantizerIsNotCheckedAgainstOwnCopyWhenLeaderReadFails(t *testing.T) {
	leaderDown := errors.New("leader not found")
	tests := []struct {
		name string
		// the quantizer in this node's copy of the class
		local  string
		update string
	}{
		{name: "own copy would let it through as enabling", local: "none", update: "bq"},
		{name: "own copy would let it through as unchanged", local: "pq", update: "pq"},
		{name: "own copy would let it through without a quantizer", local: "none", update: "none"},
		{name: "own copy would refuse the swap", local: "rq", update: "bq"},
		{name: "own copy would refuse disabling", local: "sq", update: "none"},
	}
	for _, shape := range quantizerClassShapes {
		for _, tt := range tests {
			t.Run(shape.name+"/"+tt.name, func(t *testing.T) {
				u, _ := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, tt.local, nil)))
				u.leaderHolds(nil, leaderDown)

				err := u.update(t, shape.class(quantizerIndexConfig(shape.indexType, tt.update, nil)))

				require.ErrorIs(t, err, leaderDown)
				require.ErrorContains(t, err, "cannot verify against the schema leader that the update keeps the quantizer")
				require.Nil(t, u.proposed, "a refused update must not be proposed")
			})
		}
	}

	// the leader's copy is of no use either if this node cannot parse it
	t.Run("leader's copy cannot be parsed", func(t *testing.T) {
		u, stored := newQuantizerUpdate(t, legacyQuantizerClass("hnsw", quantizerIndexConfig("hnsw", "none", nil)))
		onLeader := asSentByLeader(t, stored)
		onLeader.VectorIndexType = "an index type this node does not know"
		u.leaderHolds(onLeader, nil)

		err := u.update(t, legacyQuantizerClass("hnsw", quantizerIndexConfig("hnsw", "bq", nil)))

		require.ErrorContains(t, err, "class on the schema leader: ")
		require.Nil(t, u.proposed, "a refused update must not be proposed")
	})

	// a class without an index that has a quantizer to keep needs no leader
	t.Run("flat index", func(t *testing.T) {
		u, _ := newQuantizerUpdate(t, legacyQuantizerClass("flat", map[string]any{}))
		u.leaderHolds(nil, leaderDown)

		err := u.update(t, legacyQuantizerClass("flat", map[string]any{}))

		require.NoError(t, err)
		require.NotNil(t, u.proposed, "the update must be proposed")
	})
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

			err := u.update(t, class(tt.update))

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

// An update the node sends itself is proposed without reading the class from
// the leader, whose deadline the read does not observe: it copies the stored
// vector index configs, so there is nothing to compare.
func TestUpdateClass_NodeSentUpdatesDoNotReadTheLeader(t *testing.T) {
	senders := []struct {
		name string
		send func(h *Handler, class *models.Class) error
	}{
		{
			name: "update of one field",
			send: func(h *Handler, class *models.Class) error {
				return UpdateClassInternal(h, context.Background(), quantizerClassName, class, command.ClassFieldUsingBlockMaxWAND)
			},
		},
		{
			name: "replace of the class",
			send: func(h *Handler, class *models.Class) error {
				return ReplaceClassInternal(h, context.Background(), quantizerClassName, class)
			},
		},
	}
	for _, shape := range quantizerClassShapes {
		for _, sender := range senders {
			t.Run(shape.name+"/"+sender.name, func(t *testing.T) {
				u, stored := newQuantizerUpdate(t, shape.class(quantizerIndexConfig(shape.indexType, "pq", nil)))
				u.manager.On("UpdateClass", mock.Anything, mock.Anything, mock.Anything).
					Run(func(args mock.Arguments) { u.proposed = args.Get(0).(*models.Class) }).
					Return(nil).Maybe()
				u.manager.On("QueryReadOnlyClasses", mock.Anything).
					Return(map[string]versioned.Class{quantizerClassName: {Class: asSentByLeader(t, stored)}}, nil).Maybe()

				err := sender.send(u.handler, shape.class(quantizerIndexConfig(shape.indexType, "pq", nil)))

				require.NoError(t, err)
				require.NotNil(t, u.proposed, "the update must be proposed")
				u.manager.AssertNotCalled(t, "QueryReadOnlyClasses", mock.Anything)
			})
		}
	}
}
