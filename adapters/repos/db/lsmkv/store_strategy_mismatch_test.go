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
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

func newStoreWithLogHook(t *testing.T, dir string) (*Store, *test.Hook) {
	t.Helper()
	logger, hook := test.NewNullLogger()
	store, err := New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroup("classCompactionObjects", logger, 1),
		cyclemanager.NewCallbackGroup("classCompactionNonObjects", logger, 1),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	return store, hook
}

func strategyMismatchLogged(hook *test.Hook) bool {
	for _, e := range hook.AllEntries() {
		if e.Level == logrus.ErrorLevel && e.Data["action"] == "lsm_create_or_load_bucket" {
			return true
		}
	}
	return false
}

func TestStore_CreateOrLoadBucketStrategyMismatch(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name         string
		loaded       string
		requested    string
		wantLogged   bool
		wantStrategy string
	}{
		{"roaringset loaded, inverted requested", StrategyRoaringSet, StrategyInverted, true, StrategyRoaringSet},
		{"replace loaded, roaringset requested", StrategyReplace, StrategyRoaringSet, true, StrategyReplace},
		{"same strategy twice", StrategyRoaringSet, StrategyRoaringSet, false, StrategyRoaringSet},
		{"inverted loaded, mapcollection requested", StrategyInverted, StrategyMapCollection, false, StrategyInverted},
		{"mapcollection loaded, inverted requested", StrategyMapCollection, StrategyInverted, false, StrategyMapCollection},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, hook := newStoreWithLogHook(t, t.TempDir())
			t.Cleanup(func() { _ = store.Shutdown(ctx) })

			require.NoError(t, store.CreateOrLoadBucket(ctx, "b", WithStrategy(tt.loaded)))
			require.False(t, strategyMismatchLogged(hook))

			require.NoError(t, store.CreateOrLoadBucket(ctx, "b", WithStrategy(tt.requested)))
			assert.Equal(t, tt.wantLogged, strategyMismatchLogged(hook))
			assert.Equal(t, tt.wantStrategy, store.Bucket("b").Strategy())
		})
	}
}

func TestStore_CreateOrLoadBucketLegacyFallbackNotLogged(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	store, _ := newStoreWithLogHook(t, dir)
	require.NoError(t, store.CreateOrLoadBucket(ctx, "b", WithStrategy(StrategyMapCollection)))
	require.NoError(t, store.Bucket("b").MapSet([]byte("k"), MapPair{Key: []byte("a"), Value: []byte("b")}))
	require.NoError(t, store.Bucket("b").FlushAndSwitch())
	require.NoError(t, store.Shutdown(ctx))

	store, hook := newStoreWithLogHook(t, dir)
	t.Cleanup(func() { _ = store.Shutdown(ctx) })
	require.NoError(t, store.CreateOrLoadBucket(ctx, "b", WithStrategy(StrategyInverted)))
	b := store.Bucket("b")
	require.Equal(t, StrategyMapCollection, b.Strategy())
	require.Equal(t, StrategyInverted, b.DesiredStrategy())

	require.NoError(t, store.CreateOrLoadBucket(ctx, "b", WithStrategy(StrategyInverted)))
	assert.False(t, strategyMismatchLogged(hook))
}
