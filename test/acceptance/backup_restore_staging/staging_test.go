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

package backup_restore_staging

import (
	"context"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/client/backups"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	moduleshelper "github.com/weaviate/weaviate/test/helper/modules"
)

// TestRestoreIntoExistingClassLeavesNoStaging asserts a restore refused because the class exists leaves no staging behind.
func TestRestoreIntoExistingClassLeavesNoStaging(t *testing.T) {
	ctx := context.Background()
	compose := newCluster(t)
	containers := nodeContainers(compose)
	const className, backupID = "Movies", "restore-into-existing-class"

	helper.CreateClass(t, newClass(className, nodeCount))
	insertObjects(t, className)
	owners := shardOwners(t, className)
	require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", className, owners)

	backupClass(t, s3Backend, className, backupID)
	startRestore(t, s3Backend, className, backupID)
	awaitRestoreStatus(t, s3Backend, backupID, "FAILED")

	logListing(ctx, t, containers, stagingRoot)
	requireStagingGoneEventually(ctx, t, containers, className)
	require.EqualValues(t, numObjects, moduleshelper.GetClassCount(t, className, ""))
}

// TestRestoreDoesNotAdoptRefusedAttemptStaging asserts a node owning no shards never adopts stale staging on restore.
func TestRestoreDoesNotAdoptRefusedAttemptStaging(t *testing.T) {
	ctx := context.Background()
	compose := newCluster(t)
	containers := nodeContainers(compose)
	const className, backupID = "Books", "restore-ignores-stale-staging"
	indexDir := strings.ToLower(className)
	staleDir := path.Join(stagingRoot, className, indexDir)

	helper.CreateClass(t, newClass(className, 1))
	ids := insertObjects(t, className)
	owners := shardOwners(t, className)
	require.Len(t, owners, 1, "%s must live on a single node, got %v", className, owners)

	backupClass(t, s3Backend, className, backupID)

	nonOwners := map[string]testcontainers.Container{}
	for name, c := range containers {
		if !owners[name] {
			nonOwners[name] = c
		}
	}
	require.Len(t, nonOwners, nodeCount-1)
	for _, c := range nonOwners {
		execShell(ctx, t, c, fmt.Sprintf("mkdir -p %s && echo stale > %s/%s", staleDir, staleDir, staleMarker))
	}
	logListing(ctx, t, nonOwners, stagingRoot)

	helper.DeleteClass(t, className)
	startRestore(t, s3Backend, className, backupID)
	awaitRestoreStatus(t, s3Backend, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)

	logListing(ctx, t, nonOwners, stagingRoot, path.Join(dataRoot, indexDir))
	for name, c := range nonOwners {
		assert.False(t, pathExists(ctx, t, c, path.Join(dataRoot, indexDir, staleMarker)),
			"node %s adopted stale staging into %s", name, path.Join(dataRoot, indexDir))
	}
	requireOnlyPlantedStagingEventually(ctx, t, containers, className, staleDir)
	require.EqualValues(t, numObjects, moduleshelper.GetClassCount(t, className, ""))
	for _, id := range ids {
		helper.AssertGetObject(t, className, id)
	}
}

// requireOnlyPlantedStagingEventually waits until no node holds marked staging of className; a planted dir may stay, but only untouched.
func requireOnlyPlantedStagingEventually(ctx context.Context, t *testing.T, containers map[string]testcontainers.Container, className, plantedDir string) {
	t.Helper()
	classStaging := path.Join(stagingRoot, className)
	ok := assert.EventuallyWithT(t, func(c *assert.CollectT) {
		for name, ctr := range containers {
			if !pathExists(ctx, c, ctr, classStaging) {
				continue
			}
			assert.False(c, pathExists(ctx, c, ctr, path.Join(classStaging, markerFile)), "node %s still holds the restore's own staging %s", name, classStaging)
			assert.Equal(c, path.Base(plantedDir)+"\n", execShell(ctx, t, ctr, fmt.Sprintf("ls -A %s", classStaging)), "node %s: %s holds more than the planted dir", name, classStaging)
			if pathExists(ctx, c, ctr, plantedDir) {
				assert.Equal(c, staleMarker+"\n", execShell(ctx, t, ctr, fmt.Sprintf("ls -A %s", plantedDir)), "node %s changed the planted dir %s", name, plantedDir)
			}
		}
	}, stagingReleaseDeadline, time.Second, "restore staging %s was left behind", classStaging)
	if !ok {
		logListing(ctx, t, containers, stagingRoot)
		t.FailNow()
	}
}

// TestRestorePartialParticipantFailureLeavesNoStaging asserts a restore failing on one participant leaves no staging on any node.
func TestRestorePartialParticipantFailureLeavesNoStaging(t *testing.T) {
	ctx := context.Background()
	compose := newCluster(t)
	containers := nodeContainers(compose)

	tests := []struct {
		name      string
		className string
		failing   string
	}{
		{name: "non-coordinator participant fails", className: "PartialPeer", failing: docker.Weaviate2},
		{name: "coordinator participant fails", className: "PartialCoordinator", failing: docker.Weaviate0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backupID := "restore-partial-" + strings.ToLower(tt.className)
			helper.CreateClass(t, newClass(tt.className, nodeCount))
			insertObjects(t, tt.className)
			owners := shardOwners(t, tt.className)
			require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", tt.className, owners)

			backupClass(t, s3Backend, tt.className, backupID)
			helper.DeleteClass(t, tt.className)
			deleteNodeChunks(ctx, t, compose, backupID, tt.failing)

			startRestore(t, s3Backend, tt.className, backupID)
			awaitRestoreStatus(t, s3Backend, backupID, "FAILED")

			logListing(ctx, t, containers, stagingRoot)
			requireStagingGoneEventually(ctx, t, containers, tt.className)
			requireClassAbsent(t, tt.className)
		})
	}
}

// TestRestoreCancelledOnNonCoordinatorLeavesNoStaging asserts a mid-download cancel on a non-coordinator leaves no staging and a same-id retry succeeds.
func TestRestoreCancelledOnNonCoordinatorLeavesNoStaging(t *testing.T) {
	ctx := context.Background()
	compose, gate := newGatedCluster(t)
	containers := nodeContainers(compose)
	const className, backupID = "Shows", "restore-cancel-non-coordinator"
	coordinator, stalled, canceller := compose.GetWeaviateNode(1), compose.GetWeaviateNode(2), compose.GetWeaviateNode(3)
	cancellerClient := nodeClient(canceller.URI())

	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjectsN(t, className, "show", 300, 1024)
	owners := shardOwners(t, className)
	require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", className, owners)
	backupClass(t, s3Backend, className, backupID)
	helper.DeleteClass(t, className)

	gate.hold(stalled.Name())
	startRestore(t, s3Backend, className, backupID)
	gate.awaitHeld(t)
	requireStagingEventually(ctx, t, containers, className)

	status, errMsg, err := restoreStatusVia(cancellerClient, s3Backend, backupID)
	require.NoError(t, err)
	require.Contains(t, []string{"STARTED", "TRANSFERRING"}, status, "restore left staging before the cancel: %q", errMsg)
	t.Logf("cancelling restore %q on %s (coordinator %s, stalled participant %s)", backupID, canceller.Name(), coordinator.Name(), stalled.Name())

	_, err = cancellerClient.Backups.BackupsRestoreCancel(
		backups.NewBackupsRestoreCancelParams().WithBackend(s3Backend).WithID(backupID), nil)
	require.NoError(t, err)
	gate.open()

	awaitRestoreStatus(t, s3Backend, backupID, "CANCELED")
	requireStagingGoneEventually(ctx, t, containers, className)
	requireClassAbsent(t, className)

	startRestore(t, s3Backend, className, backupID)
	awaitRestoreStatus(t, s3Backend, backupID, "SUCCESS")
	awaitClassOnEveryNode(t, compose, className)
	requireClassContent(t, helper.Client(t), className, want)
	requireStagingGoneEventually(ctx, t, containers, className)
}

// TestRestoreMixedVersion asserts a restore succeeds and leaves no staging on new nodes in a cluster mid rolling upgrade.
func TestRestoreMixedVersion(t *testing.T) {
	tests := []struct {
		name    string
		oldNode int
	}{
		{name: "old coordinator", oldNode: 0},
		{name: "old participant", oldNode: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			currentImage(t)
			compose := startCompose(t, docker.New().
				WithWeaviateCluster(nodeCount).
				WithBackendS3(s3Bucket, s3Region).
				WithWeaviateNodeImage(tt.oldNode, docker.PreviousReleaseImage()))
			containers := nodeContainers(compose)
			oldName := fmt.Sprintf("weaviate-%d", tt.oldNode)
			newNodes := map[string]testcontainers.Container{}
			for name, c := range containers {
				if name != oldName {
					newNodes[name] = c
				}
			}

			builds := nodeBuilds(t, nodeCount)
			for name := range newNodes {
				require.NotEqual(t, builds[oldName], builds[name], "%s must run another build than %s", oldName, name)
			}

			const className, backupID = "Tracks", "restore-mixed-version"
			helper.CreateClass(t, newClass(className, nodeCount))
			want := insertObjectsN(t, className, "track", 300, 512)
			owners := shardOwners(t, className)
			require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", className, owners)

			backupClass(t, s3Backend, className, backupID)
			helper.DeleteClass(t, className)
			startRestore(t, s3Backend, className, backupID)
			awaitRestoreStatus(t, s3Backend, backupID, "SUCCESS")
			awaitClassOnEveryNode(t, compose, className)

			requireClassContent(t, helper.Client(t), className, want)
			require.EqualValues(t, len(want), moduleshelper.GetClassCount(t, className, ""))
			logListing(ctx, t, containers, stagingRoot)
			requireStagingGoneEventually(ctx, t, newNodes, className)
		})
	}
}

// TestDowngradeWithMarkedStaging asserts a node holding marker-stamped staging boots and serves its classes on the previous release and back.
func TestDowngradeWithMarkedStaging(t *testing.T) {
	ctx := context.Background()
	image := currentImage(t)
	compose := startCompose(t, docker.New().
		WithWeaviateCluster(nodeCount).
		WithBackendS3(s3Bucket, s3Region).
		WithWeaviateDataVolumes())
	const target = 1
	targetNode := compose.GetWeaviateNode(target + 1)
	const className, stagedClass = "Kept", "Staged"

	helper.CreateClass(t, newClass(className, nodeCount))
	want := insertObjectsN(t, className, "kept", 300, 512)
	owners := shardOwners(t, className)
	require.Len(t, owners, nodeCount, "every node must hold a shard of %s, got %v", className, owners)

	stagedIndex := path.Join(stagingRoot, stagedClass, strings.ToLower(stagedClass), "shard0")
	execShell(ctx, t, targetNode.Container(), fmt.Sprintf("mkdir -p %s && echo stale > %s/%s && printf %s > %s",
		stagedIndex, stagedIndex, staleMarker, uuid.NewString(), path.Join(stagingRoot, stagedClass, markerFile)))
	builds := nodeBuilds(t, nodeCount)

	steps := []struct {
		name  string
		image string
	}{
		{name: "downgrade", image: docker.PreviousReleaseImage()},
		{name: "upgrade", image: image},
	}
	for _, step := range steps {
		require.NoError(t, compose.ReplaceNodeImage(ctx, target, step.image), step.name)
		targetNode = compose.GetWeaviateNode(target + 1)
		after := nodeBuilds(t, nodeCount)
		if step.image == image {
			require.Equal(t, builds[targetNode.Name()], after[targetNode.Name()], "%s: %s build", step.name, targetNode.Name())
		} else {
			require.NotEqual(t, builds[targetNode.Name()], after[targetNode.Name()], "%s: %s build", step.name, targetNode.Name())
		}
		logListing(ctx, t, map[string]testcontainers.Container{targetNode.Name(): targetNode.Container()}, stagingRoot)
		requireClassContent(t, nodeClient(targetNode.URI()), className, want)
		require.True(t, shardOwners(t, className)[targetNode.Name()], "%s: %s lost its shard of %s", step.name, targetNode.Name(), className)
	}
}
