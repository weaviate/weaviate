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

package namespace

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

// movementTimeout bounds each wait on a movement's state.
const movementTimeout = 2 * time.Minute

// movementPath orders the states a COPY or MOVE passes through. A COPY goes from
// INTEGRATING straight to READY.
var movementPath = []api.ShardReplicationState{
	api.REGISTERED, api.HYDRATING, api.FINALIZING, api.INTEGRATING, api.DEHYDRATING, api.READY,
}

// atOrPast reports whether got is want or a state after it on movementPath.
func atOrPast(got, want api.ShardReplicationState) bool {
	at := slices.Index(movementPath, got)
	return at >= 0 && at >= slices.Index(movementPath, want)
}

// newNamespaceOnNodes creates a namespace homed on homeNodes and a namespaced
// user in it, and returns the namespace and the user's key. A shard can land on
// any home node, so a movement test adds its target once the shard exists.
func newNamespaceOnNodes(t *testing.T, homeNodes ...string) (ns, userKey string) {
	t.Helper()

	ns = uniqueNS()
	helper.CreateNamespaceWithHomeNodes(t, ns, homeNodes, adminKey)
	t.Cleanup(func() { helper.DeleteNamespace(t, ns, adminKey) })
	userKey = createNamespacedUser(t, "u1", ns, adminKey)
	t.Cleanup(func() { helper.DeleteUser(t, ns+":u1", adminKey) })
	return ns, userKey
}

// newSingleShardClass creates a class in ns and returns its qualified name and
// its one shard.
func newSingleShardClass(t *testing.T, ns, class, userKey string) (qualifiedClass, shardName string) {
	t.Helper()

	setupClassInNs1(t, ns, class, userKey)
	qualifiedClass = ns + ":" + class
	return qualifiedClass, requireShardCountEventually(t, qualifiedClass, 1)[0]
}

// newPresentShard returns the shard of a class in a new active namespace homed on
// node, which node keeps listing while a test suspends another namespace.
func newPresentShard(t *testing.T, node string) presentShard {
	t.Helper()

	ns, userKey := newNamespaceOnNodes(t, node)
	qualifiedClass, shardName := newSingleShardClass(t, ns, "Anchor", userKey)
	return presentShard{qualifiedClass, shardName}
}

// shardReplicas returns the nodes the sharding state names as replicas of one
// shard.
func shardReplicas(t *testing.T, qualifiedClass, shardName string) ([]string, error) {
	t.Helper()

	resp, err := helper.Client(t).Replication.GetCollectionShardingState(
		replication.NewGetCollectionShardingStateParams().WithCollection(&qualifiedClass).WithShard(&shardName),
		helper.CreateAuth(adminKey),
	)
	if err != nil {
		return nil, err
	}
	shards := resp.Payload.ShardingState.Shards
	if len(shards) != 1 {
		return nil, fmt.Errorf("the sharding state lists %d shards for %q, want 1", len(shards), shardName)
	}
	return shards[0].Replicas, nil
}

// requireReplicasEventually waits until the sharding state names exactly nodes,
// in any order, as the shard's replicas.
func requireReplicasEventually(t *testing.T, qualifiedClass, shardName string, nodes ...string) {
	t.Helper()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		replicas, err := shardReplicas(t, qualifiedClass, shardName)
		if assert.NoError(c, err) {
			assert.ElementsMatch(c, nodes, replicas)
		}
	}, 30*time.Second, 250*time.Millisecond, "the sharding state never listed only %v", nodes)
}

// seedObjects writes n objects into class through userKey, so a movement of its
// shard has data to copy, and returns their ids.
func seedObjects(t *testing.T, class, userKey string, n int) []strfmt.UUID {
	t.Helper()

	const batchSize = 1000
	ids := make([]strfmt.UUID, 0, n)
	for start := 0; start < n; start += batchSize {
		batch := make([]*models.Object, 0, min(batchSize, n-start))
		for i := start; i < start+cap(batch); i++ {
			id := strfmt.UUID(uuid.NewString())
			ids = append(ids, id)
			batch = append(batch, &models.Object{
				ID: id, Class: class, Properties: map[string]any{"title": fmt.Sprintf("seeded %d", i)},
			})
		}
		helper.CreateObjectsBatchAuth(t, batch, userKey)
	}
	return ids
}

// currentMovementState returns the op's state. It fails the test on an op that is
// gone or CANCELLED, because a suspend must only pause a movement. Any other error
// comes back for the caller to retry, since a leader election can cause one.
func currentMovementState(t *testing.T, opID strfmt.UUID) (api.ShardReplicationState, error) {
	t.Helper()

	state, messages, err := helper.ReplicationOpState(t, opID, adminKey)
	var gone *replication.ReplicationDetailsNotFound
	require.False(t, errors.As(err, &gone), "op %s is gone", opID)
	if err != nil {
		return "", err
	}
	require.NotEqual(t, api.CANCELLED.String(), state, "op %s was cancelled; errors %v", opID, messages)
	return api.ShardReplicationState(state), nil
}

// waitMovementState polls the op until it reads want or a later state on
// movementPath, and returns the state it read. The op can move on before a
// suspend issued next applies.
func waitMovementState(t *testing.T, opID strfmt.UUID, want api.ShardReplicationState) api.ShardReplicationState {
	t.Helper()

	deadline := time.Now().Add(movementTimeout)
	for {
		got, err := currentMovementState(t, opID)
		if err == nil && atOrPast(got, want) {
			return got
		}
		require.True(t, time.Now().Before(deadline),
			"op %s never reached %s; last read %q, error %v", opID, want, got, err)
		time.Sleep(50 * time.Millisecond)
	}
}

// shardListedOnLiveNode reports whether node lists the shard. answered is false
// when node does not answer either read or does not list live, because a node
// that did not answer lists no shards either.
func shardListedOnLiveNode(t *testing.T, qualifiedClass, shardName, node string, live presentShard) (listed, answered bool, err error) {
	t.Helper()

	anchor, answered, err := shardOnNode(t, live.qualifiedClass, live.name, node)
	if err != nil || !answered || anchor == nil {
		return false, false, err
	}
	shard, answered, err := shardOnNode(t, qualifiedClass, shardName, node)
	if err != nil || !answered {
		return false, false, err
	}
	return shard != nil, true, nil
}

// requireShardListedThrough holds for d asserting node keeps listing the shard.
// Its failed and listed counters fail the test when a listing errors or none
// finishes, and it counts no tick on which node does not list live.
func requireShardListedThrough(t *testing.T, qualifiedClass, shardName, node string, d time.Duration, live presentShard) {
	t.Helper()

	var listed, failed atomic.Int64
	require.Never(t, func() bool {
		present, answered, err := shardListedOnLiveNode(t, qualifiedClass, shardName, node, live)
		switch {
		case err != nil:
			failed.Add(1)
			return false
		case !answered:
			return false
		}
		listed.Add(1)
		return !present
	}, d, 250*time.Millisecond, "%q stopped listing shard %q", node, shardName)

	require.Zero(t, failed.Load(), "listing shards on %q failed", node)
	require.Positive(t, listed.Load(), "no shard listing finished on %q", node)
}

// requireShardListedUntil reads the op, the shard on each node of live, then the
// op again, until the op reaches want or d passes, and returns the state it last
// read. It fails when a node stops listing the shard while the op is short of
// want, or when a node other than target never lists it. target must list it on
// every tick that began at or past INTEGRATING and ended short of want. It skips
// t when the op had reached want by the end of the first tick.
func requireShardListedUntil(t *testing.T, qualifiedClass, shardName string, opID strfmt.UUID,
	want api.ShardReplicationState, d time.Duration, live map[string]presentShard, target string,
) api.ShardReplicationState {
	t.Helper()

	var (
		got              api.ShardReplicationState
		finished, failed int
		listedTicks      = map[string]int{}
		targetHeldTicks  int
		wantAtFirstTick  bool
	)
	deadline := time.Now().Add(d)
	for tick := 0; ; tick++ {
		// The op never moves back, so the reads before and after the listings
		// bound the states they ran in.
		before, beforeErr := currentMovementState(t, opID)
		var dropped []string
		targetAnswered, targetListed := false, false
		for node, anchor := range live {
			listed, answered, err := shardListedOnLiveNode(t, qualifiedClass, shardName, node, anchor)
			if node == target {
				targetAnswered, targetListed = err == nil && answered, listed
			}
			switch {
			case err != nil:
				failed++
			case !answered:
			case listed:
				finished++
				listedTicks[node]++
			default:
				finished++
				if listedTicks[node] > 0 {
					dropped = append(dropped, node)
				}
			}
		}

		if state, err := currentMovementState(t, opID); err == nil {
			got = state
			if atOrPast(got, want) {
				wantAtFirstTick = tick == 0
				break
			}
			require.Empty(t, dropped, "these nodes stopped listing %q with the op in %s", shardName, got)
			// target loads the shard before the op leaves FINALIZING and holds it
			// until READY.
			if beforeErr == nil && atOrPast(before, api.INTEGRATING) && targetAnswered {
				require.True(t, targetListed, "%q did not list shard %q with the op between %s and %s",
					target, shardName, before, got)
				targetHeldTicks++
			}
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}

	require.Zero(t, failed, "listing shard %q failed", shardName)
	require.Positive(t, finished, "no listing of shard %q finished", shardName)
	if wantAtFirstTick {
		t.Skipf("the op was in %s at the end of the first tick, so no listing of shard %q is known to have run with it short of %s", got, shardName, want)
	}
	for node := range live {
		if node != target {
			require.Positive(t, listedTicks[node], "%q never listed shard %q", node, shardName)
		}
	}
	// A COPY with no writes to replay can pass through INTEGRATING between two
	// ticks. TestNamespaces_SuspendKeepsIntegratingMove holds a target there.
	if _, ok := live[target]; ok && targetHeldTicks == 0 {
		t.Logf("no tick began at or past INTEGRATING and ended short of %s, so %q's hold on shard %q went unchecked",
			want, target, shardName)
	}
	return got
}

// requireNoMovementErrorsInHistory fails on an error recorded in any state the op
// has been in. requireNoMovementErrors reads only the current state's errors, and
// each state starts with none.
func requireNoMovementErrorsInHistory(t *testing.T, opID strfmt.UUID) {
	t.Helper()

	includeHistory := true
	details, err := helper.Client(t).Replication.ReplicationDetails(
		replication.NewReplicationDetailsParams().WithID(opID).WithIncludeHistory(&includeHistory),
		helper.CreateAuth(adminKey),
	)
	require.NoError(t, err)
	require.NotNil(t, details.Payload.Status)

	for _, status := range append(details.Payload.StatusHistory, details.Payload.Status) {
		require.Empty(t, status.Errors, "the op recorded errors in %s", status.State)
	}
}

// requireSuspendedMovementFinishes skips t when suspendedIn is READY. Otherwise
// it asserts that live lists the shard until the op reaches READY, with no error
// in its history. An op still in HYDRATING at movementTimeout must show no error
// there, and the helper then resumes ns and waits for READY.
func requireSuspendedMovementFinishes(t *testing.T, ns string, opID strfmt.UUID, suspendedIn api.ShardReplicationState,
	qualifiedClass, shardName string, live map[string]presentShard, target string,
) {
	t.Helper()

	if suspendedIn == api.READY {
		t.Skip("the op was already READY when its namespace was suspended, so no state of it ran under the suspend")
	}
	t.Run("suspended in "+string(suspendedIn), func(t *testing.T) {
		got := requireShardListedUntil(t, qualifiedClass, shardName, opID, api.READY, movementTimeout, live, target)
		// A source refuses a new change capture while suspended, so an op it
		// refused waits in HYDRATING until the resume.
		if got == api.HYDRATING {
			t.Run("the op waits in HYDRATING without an error until the resume", func(t *testing.T) {
				requireNoMovementErrors(t, opID)
				helper.ResumeNamespace(t, ns, adminKey)
				waitMovementState(t, opID, api.READY)
			})
			return
		}
		require.Equal(t, api.READY, got, "the op stopped short of READY under the suspend")

		t.Run("no state of the op recorded an error", func(t *testing.T) {
			requireNoMovementErrorsInHistory(t, opID)
		})
	})
}

// A COPY suspended past REGISTERED keeps its source and, from FINALIZING, its
// target loaded until READY.
func TestNamespaces_SuspendKeepsCopyInFlight(t *testing.T) {
	t.Parallel()

	const (
		sourceNode = docker.Weaviate1
		targetNode = docker.Weaviate0
		class      = "InFlightCopy"
		// objectCount is sized so the file copy usually outlasts the suspend and a
		// sweep pass.
		objectCount = 50_000
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	qualified, shardName := newSingleShardClass(t, ns, class, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	seedObjects(t, class, userKey, objectCount)
	live := map[string]presentShard{
		sourceNode: newPresentShard(t, sourceNode),
		targetNode: newPresentShard(t, targetNode),
	}

	opID := startCopyMovement(t, qualified, shardName, sourceNode, targetNode)
	waitMovementState(t, opID, api.HYDRATING)
	helper.SuspendNamespace(t, ns, adminKey)
	t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })

	requireSuspendedMovementFinishes(t, ns, opID, waitMovementState(t, opID, api.HYDRATING),
		qualified, shardName, live, targetNode)
}

// A MOVE held in INTEGRATING under a suspend keeps its source and target loaded,
// then reaches READY on the target alone. Every object written before and
// during the move reads back after the resume. Not parallel, because it stops a
// third node to hold the op in INTEGRATING.
func TestNamespaces_SuspendKeepsIntegratingMove(t *testing.T) {
	const (
		sourceNode   = docker.Weaviate1
		targetNode   = docker.Weaviate0
		class        = "IntegratingMove"
		patchedTitle = "patched during the move"
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	qualified, shardName := newSingleShardClass(t, ns, class, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	seeded := seedObjects(t, class, userKey, 1000)
	patched, deleted := seeded[0], seeded[1]
	live := map[string]presentShard{
		sourceNode: newPresentShard(t, sourceNode),
		targetNode: newPresentShard(t, targetNode),
	}

	// The target's consumer leaves INTEGRATING only once every node has reported
	// it, so the op waits there while restartNodeName is down.
	var (
		opID  strfmt.UUID
		added []strfmt.UUID
	)
	withNodeStopped(t, restartNodeName, nil, func(t *testing.T) {
		var err error
		opID, err = registerMovement(t, qualified, shardName, sourceNode, targetNode, api.MOVE.String())
		require.NoError(t, err)
		require.Equal(t, api.INTEGRATING, waitMovementState(t, opID, api.INTEGRATING))

		// The source's change log captures these writes, and the target replays
		// them under the suspend once the op leaves INTEGRATING.
		t.Run("a batch insert, a PATCH and a DELETE land while the op waits in INTEGRATING", func(t *testing.T) {
			added = seedObjects(t, class, userKey, 100)
			_, err := helper.Client(t).Objects.ObjectsClassPatch(
				objects.NewObjectsClassPatchParams().WithClassName(class).WithID(patched).
					WithBody(&models.Object{Class: class, Properties: map[string]any{"title": patchedTitle}}),
				helper.CreateAuth(userKey),
			)
			require.NoError(t, err)
			_, err = helper.Client(t).Objects.ObjectsClassDelete(
				objects.NewObjectsClassDeleteParams().WithClassName(class).WithID(deleted),
				helper.CreateAuth(userKey),
			)
			require.NoError(t, err)
		})
		helper.SuspendNamespace(t, ns, adminKey)
		t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })

		t.Run("the source and target stay listed while the op waits in INTEGRATING", func(t *testing.T) {
			for node, anchor := range live {
				t.Run(node, func(t *testing.T) {
					t.Parallel()
					requireShardListedThrough(t, qualified, shardName, node, sweepWindow, anchor)
				})
			}
		})
		require.Equal(t, api.INTEGRATING, waitMovementState(t, opID, api.INTEGRATING),
			"the op left INTEGRATING while the listings ran")
	})

	t.Run("the op reaches READY with only the target holding the shard", func(t *testing.T) {
		waitMovementState(t, opID, api.READY)
		requireReplicasEventually(t, qualified, shardName, targetNode)
	})

	// The target can also take those writes directly as a write replica, so the
	// reads below cannot tell whether its replay applied them.
	t.Run("no state of the op recorded an error", func(t *testing.T) {
		requireNoMovementErrorsInHistory(t, opID)
	})

	t.Run("every write before and during the move reads back after the resume", func(t *testing.T) {
		helper.ResumeNamespace(t, ns, adminKey)
		for _, id := range slices.Concat(seeded[2:], added) {
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				obj, err := helper.GetObjectAuth(t, qualified, id, adminKey)
				if assert.NoError(c, err) {
					assert.NotNil(c, obj)
				}
			}, 30*time.Second, 250*time.Millisecond, "object %s never read back", id)
		}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			obj, err := helper.GetObjectAuth(t, qualified, patched, adminKey)
			if assert.NoError(c, err) {
				assert.Equal(c, patchedTitle, obj.Properties.(map[string]any)["title"])
			}
		}, 30*time.Second, 250*time.Millisecond, "the patched object never read back patched")
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, err := helper.GetObjectAuth(t, qualified, deleted, adminKey)
			var notFound *objects.ObjectsClassGetNotFound
			assert.ErrorAs(c, err, &notFound)
		}, 30*time.Second, 250*time.Millisecond, "the deleted object still reads back")
	})
}

// A movement waiting in REGISTERED under the suspend keeps its source loaded until
// it ends, whether force-deleted or cancelled. Not parallel, because it stops the
// target to hold both ops in REGISTERED.
func TestNamespaces_SuspendReleasesEndedMovement(t *testing.T) {
	const (
		sourceNode     = docker.Weaviate1
		targetNode     = restartNodeName
		forcedClass    = "ForceDeletedCopy"
		cancelledClass = "CancelledCopy"
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	forcedQualified, forcedShard := newSingleShardClass(t, ns, forcedClass, userKey)
	cancelledQualified, cancelledShard := newSingleShardClass(t, ns, cancelledClass, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	live := newPresentShard(t, sourceNode)

	var cancelledOp strfmt.UUID
	withNodeStopped(t, targetNode, nil, func(t *testing.T) {
		// Registration does not check that the target is running, so it accepts a
		// stopped one.
		forcedOp := startCopyMovement(t, forcedQualified, forcedShard, sourceNode, targetNode)
		cancelledOp = startCopyMovement(t, cancelledQualified, cancelledShard, sourceNode, targetNode)
		helper.SuspendNamespace(t, ns, adminKey)
		t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })

		t.Run("both sources stay listed", func(t *testing.T) {
			for class, shardName := range map[string]string{forcedClass: forcedShard, cancelledClass: cancelledShard} {
				t.Run(class, func(t *testing.T) {
					t.Parallel()
					requireShardListedThrough(t, ns+":"+class, shardName, sourceNode, sweepWindow, live)
				})
			}
		})

		t.Run("a force-deleted op releases its source and no other", func(t *testing.T) {
			_, err := helper.Client(t).Replication.ForceDeleteReplications(
				replication.NewForceDeleteReplicationsParams().WithBody(
					&models.ReplicationReplicateForceDeleteRequest{ID: forcedOp}),
				helper.CreateAuth(adminKey),
			)
			require.NoError(t, err)

			// requireShardReleasedOnNode restarts its window on a poll that does not
			// list live, so it passes only while the cancelled op's shard stays listed.
			requireShardReleasedOnNode(t, forcedQualified, forcedShard, sourceNode,
				presentShard{cancelledQualified, cancelledShard})
		})

		_, err := helper.Client(t).Replication.CancelReplication(
			replication.NewCancelReplicationParams().WithID(cancelledOp), helper.CreateAuth(adminKey))
		require.NoError(t, err)
	})

	// The cancel completes only once the target's consumer is back to run it.
	t.Run("a cancelled op releases its source once its target is back", func(t *testing.T) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			state, messages, err := helper.ReplicationOpState(t, cancelledOp, adminKey)
			if assert.NoError(c, err) {
				assert.Equal(c, api.CANCELLED.String(), state, "op still %q; errors %v", state, messages)
			}
		}, movementTimeout, 500*time.Millisecond, "the cancel never completed")

		requireShardReleasedOnNode(t, cancelledQualified, cancelledShard, sourceNode, live)
	})
}

// A COPY target restarted in FINALIZING or INTEGRATING under the suspend takes the
// op to READY. In FINALIZING its boot leaves out the namespace's shards, and its
// consumer's retry reloads the shard. Not parallel, because it stops the target.
func TestNamespaces_SuspendKeepsMovementTargetAcrossRestart(t *testing.T) {
	const (
		sourceNode = docker.Weaviate1
		targetNode = restartNodeName
		class      = "RestartedTarget"
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	qualified, shardName := newSingleShardClass(t, ns, class, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	seedObjects(t, class, userKey, 1000)
	live := map[string]presentShard{
		sourceNode: newPresentShard(t, sourceNode),
		targetNode: newPresentShard(t, targetNode),
	}

	opID := startCopyMovement(t, qualified, shardName, sourceNode, targetNode)
	waitMovementState(t, opID, api.FINALIZING)

	// The op cannot advance while the target's consumer is down, so the state
	// read with the target stopped is the one its restart meets. The test kills
	// the target, because the op leaves FINALIZING long before a graceful stop ends.
	kill := time.Duration(0)
	var stoppedIn api.ShardReplicationState
	withNodeStopped(t, targetNode, &kill, func(t *testing.T) {
		stoppedIn = waitMovementState(t, opID, api.FINALIZING)
		helper.SuspendNamespace(t, ns, adminKey)
		t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })
	})

	switch stoppedIn {
	case api.FINALIZING:
		t.Run("the target's consumer reloads the shard its boot left out", func(t *testing.T) {
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				shard, _, err := shardOnNode(t, qualified, shardName, targetNode)
				if assert.NoError(c, err) {
					assert.NotNil(c, shard)
				}
			}, movementTimeout, 250*time.Millisecond, "%q never listed shard %q again", targetNode, shardName)
		})
	case api.INTEGRATING:
		// The restarted target opens the shard only to apply a captured write, and
		// no write runs here.
		delete(live, targetNode)
	default:
		// READY, which requireSuspendedMovementFinishes skips.
	}
	requireSuspendedMovementFinishes(t, ns, opID, stoppedIn, qualified, shardName, live, targetNode)
}

// removeShardDirAndKill deletes one shard's directory on node and kills node, so
// its next boot finds the directory missing. It kills, because a graceful stop
// flushes into the directory and recreates it.
func removeShardDirAndKill(t *testing.T, node, class, shard string) {
	t.Helper()
	ctx := context.Background()
	// StopNode counts from 0, matching the container name, where GetWeaviateNode
	// counts from 1.
	index := nodeIndexFromName(t, node)
	suffix := index - 1
	t.Cleanup(func() { require.NoError(t, sharedCompose.EnsureRunning(ctx, suffix)) })

	dir := "/data/" + strings.ToLower(class) + "/" + shard
	code, _, err := sharedCompose.GetWeaviateNode(index).Container().
		Exec(ctx, []string{"sh", "-c", `test -d "$1" || exit 3; rm -rf "$1"`, "sh", dir})
	require.NoError(t, err, "exec rm %s on %q", dir, node)
	require.Zero(t, code, "rm %s on %q exited %d, where 3 means the directory is missing", dir, node, code)

	zero := time.Duration(0)
	require.NoError(t, sharedCompose.StopNode(ctx, suffix, &zero))
}

// waitSelfRecoveryOp polls the ops targeting node until one is a SELF_RECOVERY of
// the shard, and returns its id.
func waitSelfRecoveryOp(t *testing.T, qualifiedClass, shardName, node string) strfmt.UUID {
	t.Helper()

	var opID strfmt.UUID
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := helper.Client(t).Replication.ListReplication(
			replication.NewListReplicationParams().WithTargetNode(&node), helper.CreateAuth(adminKey))
		if !assert.NoError(c, err) {
			return
		}
		for _, op := range resp.Payload {
			if op.ID != nil && op.Type != nil && *op.Type == api.SELF_RECOVERY.String() &&
				op.Collection != nil && *op.Collection == qualifiedClass && op.Shard != nil && *op.Shard == shardName {
				opID = *op.ID
				return
			}
		}
		assert.Fail(c, "no SELF_RECOVERY op of the shard yet")
	}, movementTimeout, 250*time.Millisecond, "%q never registered a SELF_RECOVERY of shard %q", node, shardName)
	return opID
}

// A SELF_RECOVERY suspended past REGISTERED keeps its source and, from FINALIZING,
// its promoted shard loaded until READY. Not parallel, as it kills and restarts a
// node. That node keeps its RAFT state, so this covers an intact node's recovery.
func TestNamespaces_SuspendKeepsSelfRecovery(t *testing.T) {
	const (
		sourceNode = docker.Weaviate1
		targetNode = restartNodeName
		class      = "SelfRecovered"
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	qualified, shardName := newSingleShardClass(t, ns, class, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	// A probe that finds no objects on any peer sends the recovery to the empty
	// fallback, which registers no op.
	seedObjects(t, class, userKey, 1000)
	live := map[string]presentShard{
		sourceNode: newPresentShard(t, sourceNode),
		targetNode: newPresentShard(t, targetNode),
	}

	// The COPY gives targetNode the replica whose directory its boot then misses.
	waitMovementState(t, startCopyMovement(t, qualified, shardName, sourceNode, targetNode), api.READY)
	removeShardDirAndKill(t, targetNode, qualified, shardName)
	require.NoError(t, sharedCompose.StartNode(context.Background(), restartNodeIndex))

	opID := waitSelfRecoveryOp(t, qualified, shardName, targetNode)
	waitMovementState(t, opID, api.HYDRATING)
	helper.SuspendNamespace(t, ns, adminKey)
	t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })

	requireSuspendedMovementFinishes(t, ns, opID, waitMovementState(t, opID, api.HYDRATING),
		qualified, shardName, live, targetNode)
}

// A node that boots while its namespace is suspended and misses a shard's
// directory holds the shard RECOVERING, and recovers it from a peer once the
// namespace resumes. Not parallel, as it kills and restarts a node.
func TestNamespaces_SuspendedBootRecoversMissingShard(t *testing.T) {
	const (
		sourceNode = docker.Weaviate1
		targetNode = restartNodeName
		class      = "RecoveredAfterResume"
	)
	ns, userKey := newNamespaceOnNodes(t, sourceNode)
	qualified, shardName := newSingleShardClass(t, ns, class, userKey)
	helper.UpdateNamespace(t, ns, []string{sourceNode, targetNode}, adminKey)
	// A probe that finds no objects on any peer sends the recovery to the empty
	// fallback, which registers no op.
	seedObjects(t, class, userKey, 1000)

	// The COPY gives targetNode the replica whose directory its boot then misses.
	waitMovementState(t, startCopyMovement(t, qualified, shardName, sourceNode, targetNode), api.READY)
	helper.SuspendNamespace(t, ns, adminKey)
	t.Cleanup(func() { helper.ResumeNamespace(t, ns, adminKey) })
	removeShardDirAndKill(t, targetNode, qualified, shardName)
	require.NoError(t, sharedCompose.StartNode(context.Background(), restartNodeIndex))

	recovering := storagestate.StatusRecovering.String()
	t.Run("the booted node holds the shard RECOVERING while suspended", func(t *testing.T) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			shard, _, err := shardOnNode(t, qualified, shardName, targetNode)
			if assert.NoError(c, err) && assert.NotNil(c, shard, "%q lists no shard %q", targetNode, shardName) {
				assert.Equal(c, recovering, shard.VectorIndexingStatus)
			}
		}, movementTimeout, 250*time.Millisecond)
	})

	helper.ResumeNamespace(t, ns, adminKey)

	t.Run("the resume recovers the shard from its peer", func(t *testing.T) {
		waitMovementState(t, waitSelfRecoveryOp(t, qualified, shardName, targetNode), api.READY)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			shard, _, err := shardOnNode(t, qualified, shardName, targetNode)
			if assert.NoError(c, err) && assert.NotNil(c, shard, "%q lists no shard %q", targetNode, shardName) {
				assert.NotEqual(c, recovering, shard.VectorIndexingStatus)
			}
		}, movementTimeout, 250*time.Millisecond)
	})
}
