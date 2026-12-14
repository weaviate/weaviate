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
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	googleproto "google.golang.org/protobuf/proto"

	api "github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

const (
	// maxRaftAuthLevel is the highest raft auth level. At this level, every
	// connection on both Raft ports must complete the handshake.
	maxRaftAuthLevel = 2
	// raftAuthProbeTimeout bounds one probe of a member's raft auth secret.
	raftAuthProbeTimeout = 5 * time.Second
	// raftAuthProposeInterval is how often the leader checks whether it can
	// raise the raft auth level.
	raftAuthProposeInterval = 10 * time.Second
)

var (
	// raftAuthLevelKey is the raft.db key holding the agreed raft auth level.
	raftAuthLevelKey = []byte("weaviate_raft_auth_level")
	// errAuthProbeNotConfigured is returned by probeAuth when no probe function is set.
	errAuthProbeNotConfigured = errors.New("raft auth probe is not configured")
)

// setAuthProbe sets the function the join gate and the proposer use to check
// that the member nodeID at raftAddr holds the raft auth secret.
func (st *Store) setAuthProbe(probe func(ctx context.Context, nodeID, raftAddr string) (uint32, error)) {
	st.authProbe = probe
}

// probeAuth runs the probe function against the member nodeID at raftAddr,
// or returns errAuthProbeNotConfigured when none is set.
func (st *Store) probeAuth(ctx context.Context, nodeID, raftAddr string) (uint32, error) {
	if st.authProbe == nil {
		return 0, errAuthProbeNotConfigured
	}
	return st.authProbe(ctx, nodeID, raftAddr)
}

// RaftAuth returns the agreed and working raft auth levels, the cap from
// RAFT_AUTH_MAX_LEVEL, and whether a secret is set.
func (st *Store) RaftAuth() (agreed, working, maxLevel uint32, enabled bool) {
	return st.authGuard.Agreed(), st.authGuard.Working(), st.cfg.RaftAuthMaxLevel, st.authGuard.Enabled()
}

// runAuthProposer calls maybeRaiseAuthLevel every interval until ctx ends.
func (st *Store) runAuthProposer(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			st.maybeRaiseAuthLevel(ctx)
		}
	}
}

// maybeRaiseAuthLevel proposes the agreed raft auth level plus one. It does so
// only when every other member of the latest configuration, non-voters
// included, proves the secret and reports a working level at or above the
// agreed level. It acts only on a leader that has a secret and a cap of 2,
// while the agreed level is below 2. A leader with a cap below 2 logs why it
// proposes nothing. It holds authMu across the probes and the proposal, so no
// server joins in between. It first waits for the leader's FSM to catch up, so
// a new leader does not judge on state it has not applied.
func (st *Store) maybeRaiseAuthLevel(ctx context.Context) {
	if !st.authGuard.Enabled() || st.authGuard.Agreed() >= maxRaftAuthLevel || !st.IsLeader() {
		return
	}

	st.authMu.Lock()
	defer st.authMu.Unlock()

	// Leadership can move while this call waits for authMu.
	if !st.IsLeader() {
		return
	}

	if maxLevel := st.cfg.RaftAuthMaxLevel; maxLevel < maxRaftAuthLevel {
		agreed := st.authGuard.Agreed()
		if agreed >= maxRaftAuthLevel {
			// The level reached 2 after the check above.
			return
		}
		reason := fmt.Sprintf("raft auth level stays at %d: this leader will not raise it, because RAFT_AUTH_MAX_LEVEL is %d", agreed, maxLevel)
		if reason != st.authHoldingBack {
			st.authHoldingBack = reason
			st.log.WithFields(logrus.Fields{
				"action":       "raft_auth_propose",
				"agreed_level": agreed,
			}).Info(reason)
		}
		return
	}

	if err := st.waitLeaderFSMCaughtUp(); err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("raft auth level proposer: %v", err)
		return
	}
	agreed := st.authGuard.Agreed()
	if agreed >= maxRaftAuthLevel {
		return
	}
	fut := st.raft.Load().GetConfiguration()
	if err := fut.Error(); err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("raft auth level proposer: read raft configuration: %v", err)
		return
	}

	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		holdouts []string
	)
	for _, srv := range fut.Configuration().Servers {
		if string(srv.ID) == st.cfg.NodeID {
			continue
		}
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			// The member counts as a holdout unless its probe returns a level
			// at or above agreed. reason is cleared only on that path, so the
			// deferred append also records a probe that panics.
			reason := fmt.Sprintf("%s (probe panicked)", srv.ID)
			defer func() {
				if reason == "" {
					return
				}
				mu.Lock()
				holdouts = append(holdouts, reason)
				mu.Unlock()
			}()
			pctx, cancel := context.WithTimeout(ctx, raftAuthProbeTimeout)
			defer cancel()
			// The address in the Raft configuration is refreshed only when a
			// node rejoins. A restarted node that is already leader skips the
			// rejoin. Raft dials the address it looks up by node id, so the
			// probe does the same.
			raftAddr, err := st.raftResolver.ServerAddr(srv.ID)
			if err != nil {
				raftAddr = srv.Address
			}
			level, err := st.probeAuth(pctx, string(srv.ID), string(raftAddr))
			switch {
			case err != nil:
				reason = fmt.Sprintf("%s (%v)", srv.ID, err)
			case level < agreed:
				reason = fmt.Sprintf("%s (at level %d)", srv.ID, level)
			default:
				reason = ""
			}
		}, st.log)
	}
	wg.Wait()

	if len(holdouts) > 0 {
		slices.Sort(holdouts)
		if joined := strings.Join(holdouts, ", "); joined != st.authHoldingBack {
			st.authHoldingBack = joined
			st.log.WithFields(logrus.Fields{
				"action":       "raft_auth_propose",
				"agreed_level": agreed,
			}).Infof("raft auth level stays at %d until every member proves the secret at that level: %s", agreed, joined)
		}
		return
	}
	st.authHoldingBack = ""
	if err := st.proposeAuthLevel(agreed + 1); err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("propose raft auth level %d: %v", agreed+1, err)
	}
}

// proposeAuthLevel commits level through Raft as a TYPE_RAFT_AUTH_LEVEL_SET
// entry. Every node applies it through raiseAuthLevel.
func (st *Store) proposeAuthLevel(level uint32) error {
	if st.beforeAuthPropose != nil {
		if err := st.beforeAuthPropose(level); err != nil {
			return err
		}
	}
	subCmd, err := googleproto.Marshal(&api.SetRaftAuthLevelRequest{Level: level})
	if err != nil {
		return fmt.Errorf("marshal raft auth level set subcommand: %w", err)
	}
	_, err = st.Execute(&api.ApplyRequest{
		Type:       api.ApplyRequest_TYPE_RAFT_AUTH_LEVEL_SET,
		SubCommand: subCmd,
	})
	return err
}
