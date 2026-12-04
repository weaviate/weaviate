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

package bootstrap

import (
	"context"
	"fmt"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/rpc"
	entSentry "github.com/weaviate/weaviate/entities/sentry"
)

type Joiner struct {
	localRaftAddr string
	localNodeID   string
	voter         bool
	peerJoiner    PeerJoiner
}

// NewJoiner returns a *Joiner configured with localNodeID, localRaftAddr and voter.
func NewJoiner(peerJoiner PeerJoiner, localNodeID string, localRaftAddr string, voter bool) *Joiner {
	return &Joiner{
		peerJoiner:    peerJoiner,
		localNodeID:   localNodeID,
		localRaftAddr: localRaftAddr,
		voter:         voter,
	}
}

// Do will attempt to send to any nodes in remoteNodes a JoinPeerRequest for j.localNodeID with the address j.localRaftAddr.
// Will join as voter if j.voter is true, non voter otherwise.
// Returns the leader address and its committed index at join (catch-up barrier; 0 when unavailable).
func (j *Joiner) Do(ctx context.Context, lg *logrus.Logger, remoteNodes map[string]string) (string, uint64, error) {
	if entSentry.Enabled() {
		span := sentry.StartSpan(ctx, "raft.bootstrap.join",
			sentry.WithOpName("join"),
			sentry.WithDescription("Attempt to join an existing cluster"),
		)
		ctx = span.Context()
		span.SetData("servers", remoteNodes)
		defer span.Finish()
	}

	var resp *cmd.JoinPeerResponse
	var err error
	req := &cmd.JoinPeerRequest{Id: j.localNodeID, Address: j.localRaftAddr, Voter: j.voter}

	// For each server, try to join.
	// If we have no error then we have a leader
	// If we have an error check for err == NotLeaderRPCCode and leader != "" -> we contacted a non-leader node part of the
	// cluster, let's join the leader.
	// If no server allows us to join a cluster, return an error
	for name, addr := range remoteNodes {
		lg.WithFields(logrus.Fields{
			"action":         "join",
			"node":           name,
			"local_address":  j.localRaftAddr,
			"remote_address": addr,
		}).Info("attempting to join")
		resp, err = j.peerJoiner.Join(ctx, name, addr, req)
		if err == nil {
			return addr, resp.GetLeaderCommitIndex(), nil
		}

		rpcStatusCode := status.Convert(err).Code()
		leaderAddr := resp.GetLeader()
		// handle cases joining a cluster with no leader
		// or election is in progress
		if leaderAddr == "" {
			continue
		}

		// avoid self multiple join attempts
		if rpcStatusCode == rpc.NotLeaderRPCCode && leaderAddr == j.localRaftAddr {
			// We are the leader; no barrier needed.
			return leaderAddr, 0, nil
		}

		lg.WithFields(logrus.Fields{
			"action":                  "join",
			"trying_remote_node_addr": addr,
			"leader_address":          leaderAddr,
			"rpc_status_code":         rpcStatusCode,
		}).Info("attempted to join and failed")

		// On NotLeader, try to join the leader the response names. The leader's node id is the remoteNodes key with
		// the leader's address. If no key has that address, try the next node instead.
		if rpcStatusCode == rpc.NotLeaderRPCCode {
			leaderID, ok := nodeAt(remoteNodes, leaderAddr)
			if !ok {
				continue
			}
			// join the actual leader
			var leaderResp *cmd.JoinPeerResponse
			leaderResp, err = j.peerJoiner.Join(ctx, leaderID, leaderAddr, req)
			if err == nil {
				return leaderAddr, leaderResp.GetLeaderCommitIndex(), nil
			}
			lg.WithFields(logrus.Fields{
				"action":          "join",
				"leader_address":  leaderAddr,
				"rpc_status_code": rpcStatusCode,
			}).Info("attempted to follow to leader and failed")
		}
	}
	return "", 0, fmt.Errorf("could not join a cluster from %v", remoteNodes)
}

func nodeAt(remoteNodes map[string]string, addr string) (string, bool) {
	for name, a := range remoteNodes {
		if a == addr {
			return name, true
		}
	}
	return "", false
}

// Rejoin calls Do until it succeeds or ctx ends. A failed attempt is retried
// after retryPeriod, or sooner if this node learns of a leader in the
// meantime, as a sole voter does milliseconds after starting.
func (j *Joiner) Rejoin(ctx context.Context, lg *logrus.Logger, resolveNodes func() map[string]string,
	hasLeader func() bool, retryPeriod, pollPeriod time.Duration,
) error {
	poll := time.NewTicker(pollPeriod)
	defer poll.Stop()
	var nextAttempt time.Time
	leaderKnown := false
	for {
		if !time.Now().Before(nextAttempt) || (!leaderKnown && hasLeader()) {
			leaderKnown = hasLeader()
			// Node has existing state, not a wiped joiner; barrier discarded.
			_, _, err := j.Do(ctx, lg, resolveNodes())
			if err == nil {
				return nil
			}
			nextAttempt = time.Now().Add(retryPeriod)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}
