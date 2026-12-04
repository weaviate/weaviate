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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/utils"
	clustermocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
)

// Every recordingClient call returns errForwarded, so each forwarding method
// returns right after its call is recorded.
var errForwarded = errors.New("forwarded")

// recordingClient records the leader node id and address of every call.
type recordingClient struct {
	mu    sync.Mutex
	calls []string
}

func (c *recordingClient) record(method, leaderID, leaderAddr string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, fmt.Sprintf("%s %s %s", method, leaderID, leaderAddr))
	return errForwarded
}

func (c *recordingClient) Apply(_ context.Context, leaderID, leaderAddr string, _ *cmd.ApplyRequest) (*cmd.ApplyResponse, error) {
	return nil, c.record("Apply", leaderID, leaderAddr)
}

func (c *recordingClient) Query(_ context.Context, leaderID, leaderAddr string, _ *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	return nil, c.record("Query", leaderID, leaderAddr)
}

func (c *recordingClient) Remove(_ context.Context, leaderID, leaderAddr string, _ *cmd.RemovePeerRequest) (*cmd.RemovePeerResponse, error) {
	return nil, c.record("Remove", leaderID, leaderAddr)
}

func (c *recordingClient) Join(_ context.Context, leaderID, leaderAddr string, _ *cmd.JoinPeerRequest) (*cmd.JoinPeerResponse, error) {
	return nil, c.record("Join", leaderID, leaderAddr)
}

func TestRaftForwardingNamesLeader(t *testing.T) {
	leader := startRaftAuthLeader(t, "", 2)
	followerMS := NewMockStore(t, "Node-2", utils.MustGetFreeTCPPort(), func(c *Config) { c.TelemetryEnabled = false })
	follower := openRaftAuthStore(t, &followerMS)
	require.NoError(t, leader.raft.Load().AddNonvoter("Node-2", follower.raftTransport.LocalAddr(), 0, 0).Error())
	var leaderAddr string
	require.True(t, tryNTimesWithWait(100, 100*time.Millisecond, func() bool {
		addr, id := follower.LeaderWithID()
		leaderAddr = string(addr)
		return string(id) == leader.cfg.NodeID
	}), "the follower did not learn the leader")

	t.Run("Execute, Query, Join and Remove on a follower name the leader id from Store.LeaderWithID", func(t *testing.T) {
		cl := &recordingClient{}
		srv := NewRaft(clustermocks.NewMockNodeSelector(), follower, cl)
		ctx := context.Background()

		_, err := srv.Execute(ctx, &cmd.ApplyRequest{Type: cmd.ApplyRequest_TYPE_DELETE_CLASS, Class: "C"})
		require.ErrorIs(t, err, errForwarded)
		_, err = srv.Query(ctx, &cmd.QueryRequest{Type: cmd.QueryRequest_TYPE_GET_CLASSES})
		require.ErrorIs(t, err, errForwarded)
		require.ErrorIs(t, srv.Join(ctx, "n3", "127.0.0.1:3", false), errForwarded)
		require.ErrorIs(t, srv.Remove(ctx, "n3"), errForwarded)

		want := []string{}
		for _, method := range []string{"Apply", "Query", "Join", "Remove"} {
			want = append(want, fmt.Sprintf("%s %s %s", method, leader.cfg.NodeID, leaderAddr))
		}
		require.Equal(t, want, cl.calls)
	})
}
