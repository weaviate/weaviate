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
	"time"
)

// raftAuthProbeTimeout bounds one probe of a joiner's raft auth secret.
const raftAuthProbeTimeout = 5 * time.Second

var errAuthProbeNotConfigured = errors.New("raft auth probe is not configured")

// setAuthProbe sets the function the join gate uses to check that the joiner
// nodeID at raftAddr holds the raft auth secret.
func (st *Store) setAuthProbe(probe func(ctx context.Context, nodeID, raftAddr string) error) {
	st.authProbe = probe
}

func (st *Store) probeAuth(ctx context.Context, nodeID, raftAddr string) error {
	if st.authProbe == nil {
		return errAuthProbeNotConfigured
	}
	return st.authProbe(ctx, nodeID, raftAddr)
}

// ApplyRaftAuthSetting applies a change of RAFT_AUTH_ENFORCE to both Raft
// ports.
func (st *Store) ApplyRaftAuthSetting() {
	st.authGuard.ApplyEnforcementSetting()
}
