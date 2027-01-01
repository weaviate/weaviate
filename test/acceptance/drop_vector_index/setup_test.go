//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package drop_vector_index

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

func startClusterCompose(ctx context.Context, t *testing.T) *docker.DockerCompose {
	t.Helper()
	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "1").
		WithWeaviateEnv("DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS", "5").
		Start(ctx)
	require.NoError(t, err)
	return compose
}

func startAsyncCompose(ctx context.Context, t *testing.T) *docker.DockerCompose {
	t.Helper()
	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateExposeGRPCPort().
		WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "1").
		WithWeaviateEnv("ASYNC_INDEXING", "true").
		WithWeaviateEnv("ASYNC_INDEXING_STALE_TIMEOUT", "500ms").
		WithWeaviateEnv("DROP_VECTOR_INDEX_RECONCILE_INTERVAL_SECONDS", "5").
		Start(ctx)
	require.NoError(t, err)
	return compose
}

func TestDropVectorIndex_Cluster_Group1(t *testing.T) {
	ctx := context.Background()
	compose := startClusterCompose(ctx, t)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runParallel(t, compose, group1Cases(compose))
}

func TestDropVectorIndex_Cluster_Group2(t *testing.T) {
	ctx := context.Background()
	compose := startClusterCompose(ctx, t)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runParallel(t, compose, group2Cases(compose))
}

func TestDropVectorIndex_AsyncIndexing_Group1(t *testing.T) {
	ctx := context.Background()
	compose := startAsyncCompose(ctx, t)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runParallel(t, compose, group1Cases(compose))
}

func TestDropVectorIndex_AsyncIndexing_Group2(t *testing.T) {
	ctx := context.Background()
	compose := startAsyncCompose(ctx, t)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runParallel(t, compose, append(group2Cases(compose),
		suiteCase{"dynamic upgrade verdict cleared, shard cold at the drop", testDynamicUpgradeVerdictCleared(compose, "DropVectorIndexDynamicCold", true)},
		suiteCase{"dynamic upgrade verdict cleared, shard loaded at the drop", testDynamicUpgradeVerdictCleared(compose, "DropVectorIndexDynamicHot", false)},
	))
}

func TestDropVectorIndex_Restart_Cluster(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "1").
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runRestartSuite(t, compose)
}

func TestDropVectorIndex_RollingRestart_Cluster(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		WithWeaviateCluster(3).
		WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "1").
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		dumpLogsOnFailure(ctx, t, compose)
		require.NoError(t, compose.Terminate(ctx))
	}()

	runRollingRestartSuite(t, compose)
}

// dumpLogsOnFailure writes every node's log tail before the compose is torn
// down. These jobs upload no artifacts and go-swagger errors stringify their
// payload as a pointer, so a failure here otherwise carries no server-side
// evidence at all.
func dumpLogsOnFailure(ctx context.Context, t *testing.T, compose *docker.DockerCompose) {
	if !t.Failed() {
		return
	}
	compose.DumpWeaviateLogs(ctx, os.Stderr, 300)
}

type suiteCase struct {
	name string
	run  func(t *testing.T)
}

// runParallel runs the cases at the same time against one cluster, so that
// their waits for the drop task's 30s poll overlap. A case therefore uses its
// own collection, looks only at that collection's drop tasks, never calls
// helper.SetupClient or helper.ResetClient, and never restarts a node.
// dirsOwnedBy and dirsNamedAfter match directories of every collection, so no
// other case may use a vector name that equals or starts with one passed to them.
func runParallel(t *testing.T, compose *docker.DockerCompose, cases []suiteCase) {
	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	// The enclosing t.Run returns only once every parallel case has finished, so
	// the client reset and the caller's cluster teardown cannot run before that.
	t.Run("parallel", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				tc.run(t)
			})
		}
	})
}

func group1Cases(compose *docker.DockerCompose) []suiteCase {
	return []suiteCase{
		{"lifecycle", testLifecycle()},
		{"multi tenant", testMultiTenant()},
		{"tenant mutation during drop", testTenantMutationDuringDrop()},
		{"cold tenant deferred finalize", testColdTenantDeferredFinalize()},
		{"partially cold tenants", testPartiallyColdTenants()},
		{"multi vector", testMultiVector()},
		{"multi vector drop leaves no files on disk", testMultiVectorLeavesNoFilesOnDisk(compose)},
		{"replicated cold tenant", testReplicatedColdTenant(compose)},
	}
}

func group2Cases(compose *docker.DockerCompose) []suiteCase {
	return []suiteCase{
		{"write matrix", testWriteMatrix()},
		{"sustained load", testSustainedLoad(compose)},
		{"concurrent drops", testConcurrentDrops()},
		{"delete class mid-drop", testDeleteClassMidDrop()},
		{"drop rejections", testDropRejections()},
		{"zero tenant drop", testZeroTenantDrop()},
		{"all tenants deleted mid-drop", testAllTenantsDeletedMidDrop()},
		{"last vector drop to vectorless", testLastVectorDropToVectorless()},
		{"deleted cold tenant finalizes without re-clean", testDeletedColdTenantFinalizesWithoutReclean()},
		{"tenant delete recreate during drop", testTenantDeleteRecreateDuringDrop()},
		{"re-drop after re-create", testRedropAfterRecreate()},
		{"hfresh drop leaves no files on disk", testHFreshLeavesNoFilesOnDisk(compose)},
		{"flat drop leaves no files on disk", testFlatLeavesNoFilesOnDisk(compose)},
		{"replicated drop", testReplicatedDrop(compose)},
	}
}
