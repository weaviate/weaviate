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

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"
	googleproto "google.golang.org/protobuf/proto"

	api "github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

const (
	// maxRaftAuthLevel is the highest raft auth level. At this level the
	// cluster enforces raft auth. Level 0 is before enforcement, and the
	// level rises only once.
	maxRaftAuthLevel = 1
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

// RaftAuth returns the agreed and working raft auth levels, the current value
// of RAFT_AUTH_DISABLE_ENFORCEMENT, and whether a secret is set.
func (st *Store) RaftAuth() (agreed, working uint32, enforcementDisabled, enabled bool) {
	return st.authGuard.Agreed(), st.authGuard.Working(), st.authGuard.EnforcementDisabled(), st.authGuard.Enabled()
}

// ApplyRaftAuthSetting applies a change of RAFT_AUTH_DISABLE_ENFORCEMENT to
// both Raft ports.
func (st *Store) ApplyRaftAuthSetting() {
	st.authGuard.ApplyEnforcementSetting()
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

// maybeRaiseAuthLevel proposes raft auth level 1, which makes the cluster
// enforce. It does so only when every other member of the latest
// configuration, non-voters included, proves the secret. It acts only on a
// leader that has a secret, while the agreed level is 0.
// RAFT_AUTH_DISABLE_ENFORCEMENT on this leader does not stop it.
//
// It first waits for the leader's FSM to catch up, so a new leader does not
// judge on state it has not applied. It probes without holding authMu. Under
// authMu it proposes only if this node still leads in the same term, the
// agreed level is unchanged, and the configuration's servers are the ones it
// probed. A join changes the configuration only under authMu, so a member
// that joined during the probes stops the proposal, and the next call probes
// it too.
func (st *Store) maybeRaiseAuthLevel(ctx context.Context) {
	if !st.authGuard.Enabled() || st.authGuard.Agreed() >= maxRaftAuthLevel || !st.IsLeader() {
		return
	}

	if err := st.waitLeaderFSMCaughtUp(); err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("raft auth level proposer: %v", err)
		return
	}
	rn := st.raft.Load()
	term := rn.CurrentTerm()
	agreed := st.authGuard.Agreed()
	if agreed >= maxRaftAuthLevel {
		return
	}
	// Configuration().Index() is not used: it is always 0. The server lists
	// are compared instead.
	servers, err := st.configurationServers(rn)
	if err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("raft auth level proposer: read raft configuration: %v", err)
		return
	}

	holdouts := st.probeMembers(ctx, servers)

	st.authMu.Lock()
	defer st.authMu.Unlock()

	if len(holdouts) > 0 {
		slices.Sort(holdouts)
		if joined := strings.Join(holdouts, ", "); joined != st.authHoldingBack {
			st.authHoldingBack = joined
			st.log.WithFields(logrus.Fields{
				"action":       "raft_auth_propose",
				"agreed_level": agreed,
			}).Infof("raft auth level stays at %d until every member proves the secret: %s", agreed, joined)
		}
		return
	}
	st.authHoldingBack = ""

	if !st.IsLeader() || rn.CurrentTerm() != term || st.authGuard.Agreed() != agreed {
		return
	}
	now, err := st.configurationServers(rn)
	if err != nil || !slices.Equal(now, servers) {
		return
	}
	if err := st.proposeAuthLevel(maxRaftAuthLevel); err != nil {
		st.log.WithField("action", "raft_auth_propose").Warnf("propose raft auth level %d: %v", maxRaftAuthLevel, err)
	}
}

// configurationServers returns the servers of rn's latest configuration,
// non-voters included.
func (st *Store) configurationServers(rn *raft.Raft) ([]raft.Server, error) {
	fut := rn.GetConfiguration()
	if err := fut.Error(); err != nil {
		return nil, err
	}
	return fut.Configuration().Servers, nil
}

// probeMembers probes every server other than this node concurrently, each
// under raftAuthProbeTimeout, and returns a description of each one that
// failed.
func (st *Store) probeMembers(ctx context.Context, servers []raft.Server) []string {
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		holdouts []string
	)
	for _, srv := range servers {
		if string(srv.ID) == st.cfg.NodeID {
			continue
		}
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			// The member counts as a holdout unless its probe succeeds.
			// reason is cleared only on that path, so the deferred append
			// also records a probe that panics.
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
			if _, err := st.probeAuth(pctx, string(srv.ID), string(raftAddr)); err != nil {
				reason = fmt.Sprintf("%s (%v)", srv.ID, err)
				return
			}
			reason = ""
		}, st.log)
	}
	wg.Wait()
	return holdouts
}

// proposeAuthLevel commits level through Raft as a TYPE_RAFT_AUTH_LEVEL_SET
// entry. Every node applies it through raiseAuthLevel.
func (st *Store) proposeAuthLevel(level uint32) error {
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
