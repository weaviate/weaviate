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

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"

	api "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/types"
)

// Join adds the given peer to the cluster.
// This operation must be executed on the leader, otherwise, it will fail with ErrNotLeader.
// If the cluster has not been opened yet, it will return ErrNotOpen.
func (st *Store) Join(id, addr string, voter bool) error {
	if !st.open.Load() {
		return types.ErrNotOpen
	}
	rn := st.raft.Load()
	if rn == nil || rn.State() != raft.Leader {
		return types.ErrNotLeader
	}

	rID, rAddr := raft.ServerID(id), raft.ServerAddress(addr)
	add := func() error {
		if !voter {
			return st.assertFuture(rn.AddNonvoter(rID, rAddr, 0, 0))
		}
		return st.assertFuture(rn.AddVoter(rID, rAddr, 0, 0))
	}
	if !st.authGuard.Enabled() {
		return add()
	}

	// This is the raft auth join gate. Waiting for the FSM to catch up stops
	// a new leader from judging the joiner on state it has not applied yet.
	if err := st.waitLeaderFSMCaughtUp(); err != nil {
		return err
	}
	agreed, reported, err := st.judgeJoiner(id, addr)
	if err != nil {
		return err
	}
	// The level proposer re-checks the configuration under authMu. So a join
	// that adds a server under authMu either stops a pending proposal, or
	// runs after it and sees the raised level.
	// The probe ran without authMu, so if the level rose meanwhile, judge
	// again. The level rises only once, so the second judgement is final.
	st.authMu.Lock()
	if st.authGuard.Agreed() != agreed {
		st.authMu.Unlock()
		agreed, reported, err = st.judgeJoiner(id, addr)
		if err != nil {
			return err
		}
		st.authMu.Lock()
	}
	defer st.authMu.Unlock()
	if err := add(); err != nil {
		return err
	}
	// Propose the agreed level again, so a joiner below it receives the level
	// in a new log entry. The other nodes apply the repeat as a no-op.
	if reported < agreed {
		if err := st.proposeAuthLevel(agreed); err != nil {
			return fmt.Errorf("propose raft auth level %d again after node %s joined: %w", agreed, id, err)
		}
	}
	return nil
}

// judgeJoiner reads the agreed raft auth level. If this leader enforces, it
// probes the joiner id at addr and returns the level the joiner reports; it
// returns an error if the probe fails. Otherwise the reported level is the
// agreed level. The caller must not hold authMu.
func (st *Store) judgeJoiner(id, addr string) (agreed, reported uint32, err error) {
	agreed = st.authGuard.Agreed()
	if st.authGuard.Working() == 0 {
		return agreed, agreed, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), raftAuthProbeTimeout)
	defer cancel()
	reported, err = st.probeAuth(ctx, id, addr)
	if err != nil {
		st.log.WithFields(logrus.Fields{
			"action":  "raft_auth_join",
			"id":      id,
			"address": addr,
		}).Warnf("refusing join: node %s at %s did not prove the raft auth secret: %v", id, addr, err)
		return 0, 0, fmt.Errorf("node %s at %s did not prove the raft auth secret: %w", id, addr, err)
	}
	return agreed, reported, nil
}

// Remove removes this peer from the cluster
func (st *Store) Remove(id string) error {
	if !st.open.Load() {
		return types.ErrNotOpen
	}
	rn := st.raft.Load()
	if rn == nil || rn.State() != raft.Leader {
		return types.ErrNotLeader
	}
	// Removing a home node can strand namespace shards on it, as node removal adds
	// replacements only on home nodes. Store.Remove refuses it, not Raft.Remove,
	// because only here does a forwarded request reach the configuration change.
	if pinned := st.namespacesWithHomeNode(id); len(pinned) > 0 {
		shown := pinned[:min(len(pinned), maxNamespacesInRemoveError)]
		names := strings.Join(shown, ", ")
		if len(pinned) > len(shown) {
			names += ", …"
		}
		st.log.WithFields(logrus.Fields{
			"id":              id,
			"namespace_count": len(pinned),
			"namespaces":      shown,
		}).Warn("refusing node removal: node is a namespace home node")
		return fmt.Errorf("cannot remove node %q: it is a home node of %d namespace(s) (%s); "+
			"remove or replace it in each namespace's home_nodes first", id, len(pinned), names)
	}
	return st.assertFuture(rn.RemoveServer(raft.ServerID(id), 0, 0))
}

// maxNamespacesInRemoveError caps how many namespace names Store.Remove lists
// when it refuses a home node. The error carries the full count.
const maxNamespacesInRemoveError = 10

// namespacesWithHomeNode returns the names of the namespaces whose home nodes
// include node, sorted. Namespaces being deleted are left out: their shards are
// on their way out, so blocking on one would outlive anything worth protecting.
func (st *Store) namespacesWithHomeNode(node string) []string {
	var pinned []string
	for _, ns := range st.namespaceManager.List() {
		if ns.State == api.NamespaceStateDeleting {
			continue
		}
		if slices.Contains(ns.HomeNodes, node) {
			pinned = append(pinned, ns.Name)
		}
	}
	slices.Sort(pinned)
	return pinned
}

// Notify signals this Store that a node is ready for bootstrapping at the specified address.
// Bootstrapping will be initiated once the number of known nodes reaches the expected level,
// which includes this node.
func (st *Store) Notify(id, addr string) (err error) {
	if !st.open.Load() {
		return types.ErrNotOpen
	}
	// peer is not voter or already bootstrapped or belong to an existing cluster
	if !st.cfg.Voter || st.cfg.BootstrapExpect == 0 || st.bootstrapped.Load() || st.Leader() != "" {
		return nil
	}

	// Concurrent NotifyPeer RPCs land here during bootstrap; the whole
	// candidates read-modify-drain below must be atomic.
	st.candidatesMu.Lock()
	defer st.candidatesMu.Unlock()

	// Re-evaluate under the lock: a competing notify may have bootstrapped while we waited.
	if st.bootstrapped.Load() || st.Leader() != "" {
		return nil
	}

	st.candidates[id] = addr
	if len(st.candidates) < st.cfg.BootstrapExpect {
		st.log.WithFields(logrus.Fields{
			"action": "bootstrap",
			"expect": st.cfg.BootstrapExpect,
			"got":    st.candidates,
		}).Debug("number of candidates lower than bootstrap expect param, stopping notify")
		return nil
	}
	candidates := make([]raft.Server, 0, len(st.candidates))
	for id, addr := range st.candidates {
		candidates = append(candidates, raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(id),
			Address:  raft.ServerAddress(addr),
		})
		delete(st.candidates, id)
	}

	st.log.WithFields(logrus.Fields{
		"action":     "bootstrap",
		"candidates": candidates,
	}).Info("starting cluster bootstrapping")

	fut := st.raft.Load().BootstrapCluster(raft.Configuration{Servers: candidates})
	if err := fut.Error(); err != nil {
		if !errors.Is(err, raft.ErrCantBootstrap) {
			st.log.WithField("action", "bootstrap").WithError(err).Error("could not bootstrapping cluster")
			return err
		}
		st.log.WithFields(logrus.Fields{
			"action": "bootstrap",
			"warn":   err,
		}).Warn("bootstrapping cluster")
	} else {
		st.electIfSoleVoter(st.raft.Load())
	}
	st.bootstrapped.Store(true)
	return nil
}

func (st *Store) candidatesLen() int {
	st.candidatesMu.Lock()
	defer st.candidatesMu.Unlock()
	return len(st.candidates)
}

// candidatesSnapshot returns a copy safe to hand to loggers and stats.
func (st *Store) candidatesSnapshot() map[string]string {
	st.candidatesMu.Lock()
	defer st.candidatesMu.Unlock()
	out := make(map[string]string, len(st.candidates))
	for id, addr := range st.candidates {
		out[id] = addr
	}
	return out
}
