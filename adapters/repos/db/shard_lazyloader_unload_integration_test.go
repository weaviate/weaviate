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

package db

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
)

type switchableNamespace struct{ suspended atomic.Bool }

func (e *switchableNamespace) GetNamespace(name string) (api.Namespace, bool) {
	state := api.NamespaceStateActive
	if e.suspended.Load() {
		state = api.NamespaceStateSuspended
	}
	return api.Namespace{Name: name, State: state}, true
}

func TestLazyLoadShard_TryUnloadAndSuspendUnloadInEitherOrder(t *testing.T) {
	for _, idleFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("idle unload first %v", idleFirst), func(t *testing.T) {
			f := newUnloadFixture(t)
			id := f.put(t)
			e := &switchableNamespace{}
			f.index.namespace, f.index.namespacesExister = "alpha", e
			e.suspended.Store(true)
			class := f.index.Config.ClassName.String()

			if idleFirst {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				f.requireUnloaded(t)
			}
			outcome, err := f.index.db.UnloadShard(testCtx(), class, f.name)
			require.NoError(t, err)
			require.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
			require.Nil(t, f.index.shards.Load(f.name))
			require.False(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.Zero(t, f.unloader.registry.Loaded())

			e.suspended.Store(false)
			require.NoError(t, f.index.db.ReopenShard(testCtx(), class, f.name))
			require.NotNil(t, f.index.shards.Load(f.name))
			require.True(t, f.exists(t, id))
		})
	}
}

func TestLazyLoadShard_DropDeregistersALoadedShard(t *testing.T) {
	f := newUnloadFixture(t)
	f.put(t)
	require.EqualValues(t, 1, f.unloader.registry.Loaded())
	require.NoError(t, f.index.dropShards([]string{f.name}))
	require.Nil(t, f.index.shards.Load(f.name))
	require.Zero(t, f.unloader.registry.Loaded())
}
