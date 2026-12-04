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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
)

var errAny = errors.New("any error")

func TestBootstrapper(t *testing.T) {
	ctx := context.Background()
	anything := mock.Anything
	nodesSlice := []string{"S1", "S2"}
	nodes := map[string]int{"S1": 1, "S2": 2}

	tests := []struct {
		name     string
		voter    bool
		nodes    map[string]int
		doBefore func(*MockNodeClient)
		isReady  func() bool
		success  bool
	}{
		{
			name:     "empty server list",
			voter:    true,
			nodes:    nil,
			doBefore: func(m *MockNodeClient) {},
			isReady:  func() bool { return false },
			success:  false,
		},
		{
			name:  "leader exist",
			voter: true,
			nodes: nodes,
			doBefore: func(m *MockNodeClient) {
				m.On("Join", anything, anything, anything, anything).Return(&cmd.JoinPeerResponse{}, nil)
			},
			isReady: func() bool { return false },
			success: true,
		},
		{
			name:  "nodes not available",
			voter: true,
			nodes: nodes,
			doBefore: func(m *MockNodeClient) {
				m.On("Join", anything, "S1", "S1:1", anything).Return(&cmd.JoinPeerResponse{}, errAny)
				m.On("Join", anything, "S2", "S2:2", anything).Return(&cmd.JoinPeerResponse{}, errAny)

				m.On("Notify", anything, "S1", "S1:1", anything).Return(&cmd.NotifyPeerResponse{}, nil)
				m.On("Notify", anything, "S2", "S2:2", anything).Return(&cmd.NotifyPeerResponse{}, errAny)
			},
			isReady: func() bool { return false },
			success: false,
		},
		{
			name:  "follow the leader",
			voter: true,
			nodes: nodes,
			doBefore: func(m *MockNodeClient) {
				// This test performs a join request to the leader, but the leader is not
				// available. The bootstrapper should retry the join request until it is
				// successful.
				errLeaderElected := status.Error(rpc.NotLeaderRPCCode, "follow the leader")
				count := 0
				m.On("Join", anything, anything, anything, anything).
					Run(func(args mock.Arguments) {
						count++
						switch count {
						case 1:
							m.ExpectedCalls[len(m.ExpectedCalls)-1].ReturnArguments = mock.Arguments{&cmd.JoinPeerResponse{}, errAny}
						case 2:
							// The leader hint is a remoteNodes address, so the joiner can look up its node id.
							m.ExpectedCalls[len(m.ExpectedCalls)-1].ReturnArguments = mock.Arguments{&cmd.JoinPeerResponse{Leader: "S1:1"}, errLeaderElected}
						case 3:
							m.ExpectedCalls[len(m.ExpectedCalls)-1].ReturnArguments = mock.Arguments{&cmd.JoinPeerResponse{}, nil}
						}
					}).Times(3)
			},
			isReady: func() bool { return false },
			success: true,
		},
		{
			name:     "exit early on cluster ready",
			voter:    true,
			nodes:    nodes,
			doBefore: func(m *MockNodeClient) {},
			isReady:  func() bool { return true },
			success:  true,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			// Ensure the mocks are setup
			m := &MockNodeClient{}
			test.doBefore(m)

			// Configure the bootstrapper
			b := NewBootstrapper(m, "RID", "ADDR", test.voter, mocks.NewMockNodeSelector(nodesSlice...), test.isReady, nil, nil)
			b.retryPeriod = time.Millisecond
			b.jitter = time.Millisecond
			ctx, cancel := context.WithTimeout(ctx, time.Millisecond*100)
			logger, _ := logrustest.NewNullLogger()

			// Do the bootstrap
			err := b.Do(ctx, test.nodes, logger, make(chan struct{}))
			cancel()

			// Check all assertions
			if test.success && err != nil {
				t.Errorf("%s: %v", test.name, err)
			} else if !test.success && err == nil {
				t.Errorf("%s: test must fail", test.name)
			}
			m.AssertExpectations(t)
		})
	}
}

// Pins X2a: a wiped joiner reports ready pre-join; exiting early would lose the barrier.
func TestBootstrapperJoinsDespiteReadyWhenBarrierNeeded(t *testing.T) {
	m := &MockNodeClient{}
	m.On("Join", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&cmd.JoinPeerResponse{LeaderCommitIndex: 42}, nil)

	var gotBarrier uint64
	needs := true
	b := NewBootstrapper(m, "RID", "ADDR", true, mocks.NewMockNodeSelector("S1", "S2"),
		func() bool { return true },
		func(idx uint64) { gotBarrier = idx; needs = false },
		func() bool { return needs })
	b.retryPeriod = time.Millisecond
	b.jitter = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*100)
	defer cancel()
	logger, _ := logrustest.NewNullLogger()

	require.NoError(t, b.Do(ctx, map[string]int{"S1": 1, "S2": 2}, logger, make(chan struct{})))
	require.Equal(t, uint64(42), gotBarrier)
	m.AssertExpectations(t)
}

// TestBootstrapperDoesNotWaitForRetryPeriod pins that the first attempt runs at
// once and that a node that becomes ready between attempts exits without
// waiting for the next one.
func TestBootstrapperDoesNotWaitForRetryPeriod(t *testing.T) {
	tests := []struct {
		name     string
		doBefore func(m *MockNodeClient, ready *atomic.Bool)
	}{
		{
			name: "first attempt joins",
			doBefore: func(m *MockNodeClient, ready *atomic.Bool) {
				m.On("Join", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&cmd.JoinPeerResponse{}, nil)
			},
		},
		{
			name: "ready after notifying",
			doBefore: func(m *MockNodeClient, ready *atomic.Bool) {
				m.On("Join", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&cmd.JoinPeerResponse{}, errAny)
				m.On("Notify", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Run(func(mock.Arguments) { ready.Store(true) }).
					Return(&cmd.NotifyPeerResponse{}, nil)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &MockNodeClient{}
			var ready atomic.Bool
			tt.doBefore(m, &ready)

			b := NewBootstrapper(m, "RID", "ADDR", true, mocks.NewMockNodeSelector("S1"), ready.Load, nil, nil)
			b.retryPeriod = time.Hour
			b.jitter = time.Millisecond
			b.readyPollPeriod = time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			logger, _ := logrustest.NewNullLogger()

			start := time.Now()
			require.NoError(t, b.Do(ctx, map[string]int{"S1": 1}, logger, make(chan struct{})))
			require.Less(t, time.Since(start), time.Second)
			m.AssertExpectations(t)
		})
	}
}

func TestBootstrapperNotify(t *testing.T) {
	t.Run("Bootstrapper.notify names each node", func(t *testing.T) {
		remoteNodes := map[string]string{
			"weaviate-1": "127.0.0.2:8300",
			"weaviate-2": "127.0.0.3:8300",
		}
		m := &MockNodeClient{}
		for name, addr := range remoteNodes {
			m.On("Notify", mock.Anything, name, addr, mock.Anything).Return(&cmd.NotifyPeerResponse{}, nil).Once()
		}
		b := NewBootstrapper(m, "weaviate-0", "127.0.0.1:8300", true, nil, nil, nil, nil)
		require.NoError(t, b.notify(context.Background(), remoteNodes))
		m.AssertExpectations(t)
	})
}

type MockNodeClient struct {
	mock.Mock
}

func (m *MockNodeClient) Join(ctx context.Context, leaderID, leaderAddr string, req *cmd.JoinPeerRequest) (*cmd.JoinPeerResponse, error) {
	args := m.Called(ctx, leaderID, leaderAddr, req)
	return args.Get(0).(*cmd.JoinPeerResponse), args.Error(1)
}

func (m *MockNodeClient) Notify(ctx context.Context, leaderID, leaderAddr string, req *cmd.NotifyPeerRequest) (*cmd.NotifyPeerResponse, error) {
	args := m.Called(ctx, leaderID, leaderAddr, req)
	return args.Get(0).(*cmd.NotifyPeerResponse), args.Error(1)
}
