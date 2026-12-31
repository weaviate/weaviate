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

package reindex_multinode

import (
	"context"
	"testing"
)

// TestMultiNode_ReplicaMovementEnabled runs its steps on one cluster. Each step uses its own collection.
func TestMultiNode_ReplicaMovementEnabled(t *testing.T) {
	ctx := context.Background()
	// Boot on WAND so the steps that change the algorithm to blockmax have work to do.
	compose, cleanup := start3NodeReindexCluster(ctx, t,
		"USE_INVERTED_SEARCHABLE", "false",
		"REPLICA_MOVEMENT_ENABLED", "true")
	defer cleanup()
	defer dumpContainerLogs(ctx, t, compose)

	t.Run("ShardlessNodeBlockmaxFromRAFT", func(t *testing.T) {
		testShardlessNodeBlockmaxFromRAFT(t, compose)
	})
	t.Run("ReplicaMoveBeforeFinalizeKeepsMigratedIndex", func(t *testing.T) {
		testReplicaMoveBeforeFinalizeKeepsMigratedIndex(ctx, t, compose)
	})
	// This step runs last because it leaves a node stopped.
	t.Run("ReindexAndReplicaMovementExcludeEachOther", func(t *testing.T) {
		testReindexAndReplicaMovementExcludeEachOther(ctx, t, compose)
	})
}

// TestMultiNode_DefaultConfig runs its steps on one cluster. Each step uses its own collection.
func TestMultiNode_DefaultConfig(t *testing.T) {
	ctx := context.Background()
	compose, cleanup := start3NodeReindexCluster(ctx, t)
	defer cleanup()
	defer dumpContainerLogs(ctx, t, compose)

	t.Run("CrossReplicaPrepBarrier", func(t *testing.T) {
		testCrossReplicaPrepBarrier(ctx, t, compose)
	})
	t.Run("DeleteRecreateCleansReindexTasks", func(t *testing.T) {
		testDeleteRecreateCleansReindexTasks(ctx, t, compose)
	})
	t.Run("RestartInsideMergedBarrierCommitsAndServes", func(t *testing.T) {
		testRestartInsideMergedBarrierCommitsAndServes(ctx, t, compose)
	})
}
