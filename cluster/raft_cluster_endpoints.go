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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// LeaderWithID is used to return the current leader address and ID of the cluster.
// It may return empty strings if there is no current leader or the leader is unknown.
func (s *Raft) LeaderWithID() (string, string) {
	addr, id := s.store.LeaderWithID()
	return string(addr), string(id)
}

// StorageCandidates return the nodes in the raft configuration or memberlist storage nodes
// based on the current configuration of the cluster if it does have  MetadataVoterOnly nodes.
func (s *Raft) StorageCandidates() []string {
	return s.store.storageCandidatesFrom(s.nodeSelector)
}

func (st *Store) storageCandidatesFrom(selector cluster.NodeSelector) []string {
	rn := st.raft.Load()
	if rn == nil {
		// get candidates from memberlist
		return selector.StorageCandidates()
	}

	var (
		existedRaftCandidates []string
		raftStorageCandidates []string
		memStorageCandidates  = selector.StorageCandidates()
		nonStorageCandidates  = selector.NonStorageNodes()
	)

	for _, server := range rn.GetConfiguration().Configuration().Servers {
		existedRaftCandidates = append(existedRaftCandidates, string(server.ID))
	}

	// filter non storage candidates
	for _, c := range existedRaftCandidates {
		if slices.Contains(nonStorageCandidates, c) {
			continue
		}
		raftStorageCandidates = append(raftStorageCandidates, c)
	}

	if len(memStorageCandidates) > len(raftStorageCandidates) {
		// if memberlist has more nodes then use it instead
		// this case could happen if we have MetaVoterOnly Nodes
		// in the RAFT config
		return memStorageCandidates
	}

	return selector.SortCandidates(raftStorageCandidates)
}

// storageCandidates reads the storage candidates through the store's own
// NodeSelector, which production also hands NewRaft.
func (st *Store) storageCandidates() []string {
	return st.storageCandidatesFrom(st.cfg.NodeSelector)
}

func (s *Raft) Join(ctx context.Context, id, addr string, voter bool) error {
	s.log.WithFields(logrus.Fields{
		"id":      id,
		"address": addr,
		"voter":   voter,
	}).Debug("membership.join")
	if s.store.IsLeader() {
		return s.store.Join(id, addr, voter)
	}
	leader := s.store.Leader()
	if leader == "" {
		return s.leaderErr()
	}
	req := &cmd.JoinPeerRequest{Id: id, Address: addr, Voter: voter}
	_, err := s.cl.Join(ctx, leader, req)
	return err
}

func (s *Raft) Remove(ctx context.Context, id string) error {
	s.log.WithField("id", id).Debug("membership.remove")

	var err error
	if s.store.IsLeader() {
		err = s.store.Remove(id)
	} else {
		leader := s.store.Leader()
		if leader == "" {
			return s.leaderErr()
		}
		req := &cmd.RemovePeerRequest{Id: id}
		_, err = s.cl.Remove(ctx, leader, req)
	}
	if err != nil {
		return err
	}

	// The Raft peer has been removed from the cluster configuration.
	// Now ensure that no shard replicas still reference this node and
	// that we keep satisfying the configured replication factor where possible.
	if err := s.rebalanceReplicasAfterNodeRemoval(ctx, id); err != nil {
		return fmt.Errorf("rebalance replicas after removing node %q: %w", id, err)
	}

	return nil
}

// rebalanceReplicasAfterNodeRemoval updates shard replica assignments after a node
// has been removed from the Raft cluster.
func (s *Raft) rebalanceReplicasAfterNodeRemoval(ctx context.Context, removedNode string) error {
	schemaReader := s.SchemaReader()
	states := schemaReader.States()

	// Collect class names first to avoid concurrent map iteration
	classNames := make([]string, 0, len(states))
	for className := range states {
		classNames = append(classNames, className)
	}

	for _, className := range classNames {
		// state is the live sharding state, read-locked only for the duration
		// of this callback — pick the shards out here, not afterwards.
		var shardsWithRemovedNode []string
		if err := schemaReader.Read(className, false, func(c *models.Class, state *sharding.State) error {
			for shardName, shard := range state.Physical {
				if slices.Contains(shard.BelongsToNodes, removedNode) {
					shardsWithRemovedNode = append(shardsWithRemovedNode, shardName)
				}
			}
			return nil
		}); err != nil {
			s.log.WithFields(logrus.Fields{
				"collection":   className,
				"removed_node": removedNode,
			}).Warnf("skipping replica rebalance after node departure: %v", err)
			continue
		}

		classInfo := schemaReader.ClassInfo(className)
		if !classInfo.Exists || classInfo.ReplicationFactor <= 0 {
			continue
		}

		desiredRF := int(classInfo.ReplicationFactor)

		// ns stays empty until a shard needs a replacement, so a failed leader
		// read cannot stop a collection that only needs deletes.
		var ns cmd.Namespace
		for _, shardName := range shardsWithRemovedNode {
			if err := s.processShardReplicaRemoval(ctx, schemaReader, &ns, className, shardName, removedNode, desiredRF); err != nil {
				return err
			}
		}
	}

	return nil
}

// processShardReplicaRemoval handles the removal of a node from a specific shard's replicas.
func (s *Raft) processShardReplicaRemoval(ctx context.Context, schemaReader schema.SchemaReader, ns *cmd.Namespace, className, shardName, removedNode string, desiredRF int) error {
	replicas, err := schemaReader.ShardReplicas(className, shardName)
	if err != nil {
		return fmt.Errorf("get replicas for shard %q in collection %q: %w", shardName, className, err)
	}
	if !slices.Contains(replicas, removedNode) {
		return nil
	}

	// If we're at or below the desired RF, add replacement replicas first
	if len(replicas) <= desiredRF {
		// The checks below use the returned list, because a follower's schema can
		// still miss a replica that the leader has just added.
		if replicas, err = s.addReplacementReplicas(ctx, ns, className, shardName, replicas, removedNode, desiredRF); err != nil {
			return err
		}
	}

	finalCount := len(replicas)
	logFields := logrus.Fields{
		"collection":         className,
		"shard":              shardName,
		"removed_node":       removedNode,
		"replication_factor": desiredRF,
		"current_replicas":   finalCount,
	}

	// Deleting the only replica would leave the shard without an owner.
	if finalCount <= 1 {
		s.log.WithFields(logFields).Warn("skipping replica removal after node departure: no other replica holds the shard")
		return nil
	}

	if finalCount < desiredRF {
		s.log.WithFields(logFields).Warn("skipping replica removal after node departure: insufficient nodes to maintain replication factor")
		return nil
	}

	if _, err := s.DeleteReplicaFromShard(ctx, className, shardName, removedNode); err != nil {
		return fmt.Errorf("delete replica %q from shard %q in collection %q: %w", removedNode, shardName, className, err)
	}

	s.log.WithFields(logFields).Info("deleted replica from shard")

	return nil
}

// maxReplacementAttempts bounds how often addReplacementReplicas picks nodes for
// one shard while home-node updates keep dropping the nodes it picks.
const maxReplacementAttempts = 3

// addReplacementReplicas tops the shard up towards desiredRF + 1 replicas, so the departing
// one can be deleted, and returns its replicas. The shard can stay below that, because a
// namespaced class may only use its home nodes. It fills an empty ns from the leader.
func (s *Raft) addReplacementReplicas(ctx context.Context, ns *cmd.Namespace, className, shardName string, replicas []string, removedNode string, desiredRF int) ([]string, error) {
	logger := s.log.WithFields(logrus.Fields{
		"collection":   className,
		"shard":        shardName,
		"removed_node": removedNode,
	})
	for attempt := 1; ; attempt++ {
		if ns.Name == "" {
			var err error
			if *ns, err = s.leaderNamespace(ctx, className); err != nil {
				return replicas, err
			}
		}
		candidates, err := s.replicaCandidates(*ns, className)
		if err != nil {
			logger.Warnf("skipping replacement replica after node departure: %v", err)
			return replicas, nil
		}

		replicas, err = s.addReplicasUpTo(ctx, desiredRF+1, candidates, className, shardName, replicas, removedNode)
		if !errors.Is(err, schema.ErrBadRequest) || attempt == maxReplacementAttempts {
			return replicas, err
		}
		// The leader refuses a node that it no longer lists as a home node, so
		// the next attempt reads the list again.
		logger.Warnf("retrying replacement replica after node departure: %v", err)
		*ns = cmd.Namespace{}
	}
}

// addReplicasUpTo adds the shard to candidates until it has targetCount replicas
// and returns its replicas. It stops at the first add that fails.
func (s *Raft) addReplicasUpTo(ctx context.Context, targetCount int, candidates []string, className, shardName string, replicas []string, removedNode string) ([]string, error) {
	replicas = slices.Clone(replicas)
	for _, newNode := range candidates {
		if len(replicas) >= targetCount {
			break
		}
		if newNode == removedNode || slices.Contains(replicas, newNode) {
			continue
		}
		if _, err := s.AddReplicaToShard(ctx, className, shardName, newNode); err != nil {
			return replicas, fmt.Errorf("add replica %q to shard %q in collection %q: %w", newNode, shardName, className, err)
		}
		replicas = append(replicas, newNode)
	}
	return replicas, nil
}

// leaderNamespace reads the namespace of className from the leader, because this
// node can lag a home-node update. It is empty for an unnamespaced class and for
// a namespace the leader does not have.
func (s *Raft) leaderNamespace(ctx context.Context, className string) (cmd.Namespace, error) {
	name := namespacing.NamespaceFromQualified(className)
	if name == "" {
		return cmd.Namespace{}, nil
	}
	found, err := s.GetNamespaces(ctx, name)
	if err != nil {
		return cmd.Namespace{}, fmt.Errorf("read home nodes of namespace %q: %w", name, err)
	}
	if len(found) != 1 {
		return cmd.Namespace{}, nil
	}
	return found[0], nil
}

// replicaCandidates returns the storage candidates that may hold a replica of
// className, most free disk first. For a namespaced class it keeps only the
// home nodes, and errors where none is left or the namespace is unknown.
func (s *Raft) replicaCandidates(ns cmd.Namespace, className string) ([]string, error) {
	storageCandidates := s.StorageCandidates()

	namespace := namespacing.NamespaceFromQualified(className)
	if namespace == "" {
		return storageCandidates, nil
	}

	if ns.Name == "" {
		return nil, fmt.Errorf("namespace %q not found", namespace)
	}
	placed := ns.PlacementNodes(storageCandidates)
	if len(placed) == 0 {
		return nil, fmt.Errorf("home node(s) %s of namespace %q are not storage candidates; "+
			"an administrator must replace them in the namespace's home_nodes",
			strings.Join(ns.MissingHomeNodes(storageCandidates), ", "), namespace)
	}
	return placed, nil
}

func (s *Raft) Stats() map[string]any {
	s.log.Debug("membership.stats")
	return s.store.Stats()
}
