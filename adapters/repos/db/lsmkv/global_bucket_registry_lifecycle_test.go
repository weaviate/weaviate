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

package lsmkv

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/storagestate"
)

// A bucket registers its on-disk path with the process-global
// GlobalBucketRegistry at NewBucket time. A later Store op can mutate the
// bucket's dir (RenameBucket, FinalizeBucketSwap). Bucket.Shutdown must
// deregister the path it originally REGISTERED — not its current GetDir() —
// otherwise the original path is stranded in the registry with no live bucket
// and a same-name restore's TryAdd fails with ErrBucketAlreadyRegistered.
func TestRegistryLifecycle_ShutdownDeregistersRegisteredPath(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		// mutate opens a bucket, performs a dir-mutating Store op, and returns
		// the on-disk path the bucket was originally registered at.
		mutate func(t *testing.T, store *Store, dir string) (registeredPath string)
	}{
		{
			name: "RenameBucket",
			mutate: func(t *testing.T, store *Store, dir string) string {
				const name = "property_name"
				require.NoError(t, store.CreateOrLoadBucket(ctx, name, WithStrategy(StrategyReplace)))
				registeredPath := filepath.Join(dir, name)
				// RenameBucket requires the bucket to be read-only.
				store.Bucket(name).UpdateStatus(storagestate.StatusReadOnly)
				require.NoError(t, store.RenameBucket(ctx, name, "property_name_renamed"))
				return registeredPath
			},
		},
		{
			name: "FinalizeBucketSwap",
			mutate: func(t *testing.T, store *Store, dir string) string {
				const name = "property_searchable_ingest"
				require.NoError(t, store.CreateOrLoadBucket(ctx, name, WithStrategy(StrategyReplace)))
				registeredPath := filepath.Join(dir, name)
				canonicalDir := filepath.Join(dir, "property_searchable")
				backupDir := filepath.Join(dir, "property_searchable_bak")
				require.NoError(t, store.FinalizeBucketSwap(ctx, name, canonicalDir, registeredPath, backupDir))
				return registeredPath
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			logger, _ := test.NewNullLogger()
			store, err := New(dir, dir, logger, nil, nil,
				cyclemanager.NewCallbackGroupNoop(),
				cyclemanager.NewCallbackGroupNoop(),
				cyclemanager.NewCallbackGroupNoop())
			require.NoError(t, err)

			registeredPath := tt.mutate(t, store, dir)

			// Balance the probe on every path — including the failed-assertion
			// path below, which Goexits. If the entry is stranded we still
			// remove it so a leaked probe can't contaminate sibling tests via
			// the process-global registry.
			t.Cleanup(func() { GlobalBucketRegistry.Remove(registeredPath) })

			require.NoError(t, store.Shutdown(ctx))

			require.NoError(t, GlobalBucketRegistry.TryAdd(registeredPath),
				"Bucket.Shutdown must deregister the path it registered at NewBucket, not its mutated GetDir()")
		})
	}
}

// The shutdown hook runs while the bucket still holds its directory, so no new
// instance can have written to it.
func TestRegistryLifecycle_ShutdownHookRunsBeforeRelease(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logger, _ := test.NewNullLogger()
	store, err := New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)

	bucketDir := filepath.Join(dir, "objects")
	ran, claimed := false, false
	var hookErr error
	require.NoError(t, store.CreateOrLoadBucket(ctx, "objects", WithStrategy(StrategyReplace),
		WithShutdownHook(func(err error) {
			ran, hookErr = true, err
			claimed = GlobalBucketRegistry.TryAdd(bucketDir) != nil
		})))
	require.NoError(t, store.Bucket("objects").Put([]byte("k"), []byte("v")))
	require.NoError(t, store.Shutdown(ctx))

	require.True(t, ran, "the hook ran")
	require.NoError(t, hookErr)
	require.True(t, claimed, "the hook ran before the directory was released")
	require.NoError(t, GlobalBucketRegistry.TryAdd(bucketDir), "the directory is released after the hook")
	GlobalBucketRegistry.Remove(bucketDir)
}

func TestRegistryLifecycle_ShutdownHookSeesAFailedShutdown(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	b := openReplaceBucket(t, dir)
	var hookErr error
	ran := false
	b.shutdownHook = func(err error) { ran, hookErr = true, err }
	failFlush(t, b)
	// the flush at shutdown cannot write its segment
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	err := b.Shutdown(context.Background())
	require.Error(t, err)
	require.True(t, ran, "the hook ran")
	require.ErrorIs(t, hookErr, err)
	require.ErrorIs(t, GlobalBucketRegistry.TryAdd(dir), ErrBucketAlreadyRegistered, "a failed shutdown keeps the directory")
}

// A teardown that panics did not complete: the bucket keeps its directory and
// runs no hook.
func TestRegistryLifecycle_PanickingShutdownKeepsTheClaim(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	logger, _ := test.NewNullLogger()
	store, err := New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)

	bucketDir := filepath.Join(dir, "objects")
	t.Cleanup(func() { GlobalBucketRegistry.Remove(bucketDir) })
	ran := false
	require.NoError(t, store.CreateOrLoadBucket(ctx, "objects", WithStrategy(StrategyReplace),
		WithShutdownHook(func(error) { ran = true })))
	bucket := store.Bucket("objects")
	require.NoError(t, bucket.Put([]byte("k"), []byte("v")))
	bucket.flushCallbackCtrl = panickingCallbackCtrl{bucket.flushCallbackCtrl}

	require.Panics(t, func() { _ = bucket.Shutdown(ctx) })
	require.False(t, ran, "the hook ran")
	require.ErrorIs(t, GlobalBucketRegistry.TryAdd(bucketDir), ErrBucketAlreadyRegistered,
		"the directory was released")
}

type panickingCallbackCtrl struct{ cyclemanager.CycleCallbackCtrl }

func (panickingCallbackCtrl) Unregister(context.Context) error { panic("unregister") }
