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
	"errors"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"

	"github.com/weaviate/weaviate/cluster/schema/leader"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/versioned"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

// laggingNode holds a committed class once it has applied the class's version.
type laggingNode struct {
	local.SchemaReader
	committed map[string]uint64
	applied   uint64
	waitErr   error
	waited    []uint64
}

func (n *laggingNode) ReadOnlyVersionedClass(name string) versioned.Class {
	if version, ok := n.committed[name]; ok && version <= n.applied {
		return versioned.Class{Class: &models.Class{Class: name}, Version: version}
	}
	return versioned.Class{}
}

func (n *laggingNode) ReadOnlyClass(name string) *models.Class {
	return n.ReadOnlyVersionedClass(name).Class
}

func (n *laggingNode) WaitForUpdate(_ context.Context, version uint64) error {
	if version == 0 {
		return nil
	}
	n.waited = append(n.waited, version)
	if n.waitErr != nil {
		return n.waitErr
	}
	n.applied = max(n.applied, version)
	return nil
}

// committedSchema answers class lookups as the leader does.
type committedSchema struct {
	leader.ClassReader
	committed map[string]uint64
	err       error
	asked     int
}

func (s *committedSchema) ReadOnlyClassesFromLeader(names ...string) (map[string]versioned.Class, error) {
	s.asked++
	res := map[string]versioned.Class{}
	for _, name := range names {
		if version, ok := s.committed[name]; ok {
			res[name] = versioned.Class{Class: &models.Class{Class: name, VectorIndexType: "hnsw", ShardingConfig: map[string]any{}}, Version: version}
		}
	}
	return res, s.err
}

func (s *committedSchema) ClassVersionsFromLeader(names ...string) (map[string]uint64, error) {
	s.asked++
	res := map[string]uint64{}
	for _, name := range names {
		if version, ok := s.committed[name]; ok {
			res[name] = version
		}
	}
	return res, s.err
}

// TestAwaitReadOnlyClass reads a class on a node that may not have applied it
// yet, e.g. right after a create through another node: only a local miss looks
// the class up, and the node waits for its version.
func TestAwaitReadOnlyClass(t *testing.T) {
	const applied, created = 5, 7
	tests := []struct {
		name       string
		class      string
		strategy   configRuntime.CollectionRetrievalStrategy
		committed  map[string]uint64
		lookupErr  error
		waitErr    error
		wantClass  bool
		wantAsked  bool
		wantWaited []uint64
	}{
		{name: "a class this node has", class: "Foo", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{"Foo": applied}, wantClass: true},
		{name: "a class created through another node", class: "Foo", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{"Foo": created}, wantClass: true, wantAsked: true, wantWaited: []uint64{created}},
		{name: "LeaderOnMismatch", class: "Foo", strategy: configRuntime.LeaderOnMismatch, committed: map[string]uint64{"Foo": created}, wantClass: true, wantAsked: true, wantWaited: []uint64{created}},
		{name: "LocalOnly reads only the local schema", class: "Foo", strategy: configRuntime.LocalOnly, committed: map[string]uint64{"Foo": created}},
		{name: "a class the schema does not have", class: "Foo", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{}, wantAsked: true},
		{name: "a lookup that fails", class: "Foo", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{"Foo": created}, lookupErr: errors.New("no leader"), wantAsked: true},
		{name: "a wait that times out", class: "Foo", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{"Foo": created}, waitErr: types.ErrDeadlineExceeded, wantAsked: true, wantWaited: []uint64{created}},
		{name: "no class", strategy: configRuntime.LeaderOnly, committed: map[string]uint64{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newTestHandler(t, &fakeDB{})
			logger, _ := test.NewNullLogger()
			node := &laggingNode{committed: tt.committed, applied: applied, waitErr: tt.waitErr}
			leaderSchema := &committedSchema{committed: tt.committed, err: tt.lookupErr}
			strategy := configRuntime.NewFeatureFlag("strategy", string(tt.strategy), nil, "", logger)
			m := &Manager{SchemaReader: node, logger: logger, Handler: Handler{
				classGetter: NewClassGetter(&handler.parser, leaderSchema, node, strategy, logger),
			}}

			class := m.AwaitReadOnlyClass(context.Background(), tt.class)

			assert.Equal(t, tt.wantClass, class != nil)
			assert.Equal(t, tt.wantAsked, leaderSchema.asked > 0)
			assert.Equal(t, tt.wantWaited, node.waited)
		})
	}

	t.Run("a Manager without a class getter reads only the local schema", func(t *testing.T) {
		m := &Manager{SchemaReader: &laggingNode{committed: map[string]uint64{"Foo": created}, applied: applied}}
		assert.Nil(t, m.AwaitReadOnlyClass(context.Background(), "Foo"))
	})
}
