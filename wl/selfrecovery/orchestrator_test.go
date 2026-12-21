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

package selfrecovery

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication/copier"
	replicationtypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/usecases/cluster"
)

type stubSchema struct {
	replicas []string
	err      error
}

func (s stubSchema) ShardReplicas(class, shard string) ([]string, error) {
	return s.replicas, s.err
}

type stubSchemaFunc func(class, shard string) ([]string, error)

func (f stubSchemaFunc) ShardReplicas(class, shard string) ([]string, error) {
	return f(class, shard)
}

type stubPathResolver struct{ root string }

func (p stubPathResolver) ShardPath(collection, shard string) string {
	return p.root + "/" + collection + "/" + shard
}

type stubNodeSelector struct {
	addrs map[string]string
	ports map[string]int
}

func (s *stubNodeSelector) NodeAddress(id string) string        { return s.addrs[id] }
func (s *stubNodeSelector) NodeGRPCPort(id string) (int, error) { return s.ports[id], nil }

func (s *stubNodeSelector) NodeHostname(id string) (string, bool)             { return s.addrs[id], true }
func (s *stubNodeSelector) AllHostnames() []string                            { return nil }
func (s *stubNodeSelector) AllNames() []string                                { return nil }
func (s *stubNodeSelector) AllOtherClusterMembers(port int) map[string]string { return nil }
func (s *stubNodeSelector) NodeCount() int                                    { return len(s.addrs) }
func (s *stubNodeSelector) StorageCandidates() []string                       { return nil }
func (s *stubNodeSelector) NonStorageNodes() []string                         { return nil }
func (s *stubNodeSelector) SortCandidates(nodes []string) []string            { return nodes }
func (s *stubNodeSelector) ClusterHealthScore() int                           { return 0 }
func (s *stubNodeSelector) LocalName() string                                 { return "" }
func (s *stubNodeSelector) Leave() error                                      { return nil }
func (s *stubNodeSelector) Shutdown() error                                   { return nil }

var _ cluster.NodeSelector = (*stubNodeSelector)(nil)

// stubFileReplicationClient stubs only the probe path; other calls panic on the nil embedded interface.
type stubFileReplicationClient struct {
	protocol.FileReplicationServiceClient
	probeShardData func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error)
}

func (c *stubFileReplicationClient) ProbeShardData(ctx context.Context, in *protocol.ProbeShardDataRequest, _ ...grpc.CallOption) (*protocol.ProbeShardDataResponse, error) {
	return c.probeShardData(ctx, in)
}

type stubRaft struct {
	mu                  sync.Mutex
	registeredCalls     []registeredCall
	registerErr         error
	detailsByUUID       map[strfmt.UUID]api.ReplicationDetailsResponse
	registerHook        func(uuid strfmt.UUID, sourceNode, collection, shard, targetNode string)
	getDetailsCallCount atomic.Int32

	opsByCollShard map[string][]api.ReplicationDetailsResponse
	cancelled      []strfmt.UUID
	cancelErr      error
	listErr        error
}

type registeredCall struct {
	uuid                                      strfmt.UUID
	sourceNode, collection, shard, targetNode string
}

func (r *stubRaft) RegisterSelfRecovery(ctx context.Context, sourceNode, collection, shard, targetNode string) (strfmt.UUID, error) {
	if r.registerErr != nil {
		return "", r.registerErr
	}
	uuid := strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", len(r.registeredCalls)+1))
	r.mu.Lock()
	r.registeredCalls = append(r.registeredCalls, registeredCall{uuid, sourceNode, collection, shard, targetNode})
	r.mu.Unlock()
	if r.registerHook != nil {
		r.registerHook(uuid, sourceNode, collection, shard, targetNode)
	}
	return uuid, nil
}

func (r *stubRaft) GetReplicationDetailsByReplicationId(ctx context.Context, uuid strfmt.UUID) (api.ReplicationDetailsResponse, error) {
	r.getDetailsCallCount.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	resp, ok := r.detailsByUUID[uuid]
	if !ok {
		return api.ReplicationDetailsResponse{}, replicationtypes.ErrReplicationOperationNotFound
	}
	return resp, nil
}

func (r *stubRaft) GetReplicationDetailsByCollectionAndShard(ctx context.Context, collection, shard string) ([]api.ReplicationDetailsResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listErr != nil {
		return nil, r.listErr
	}
	if r.opsByCollShard == nil {
		return nil, fmt.Errorf("op for %s/%s: %w", collection, shard, replicationtypes.ErrReplicationOperationNotFound)
	}
	return r.opsByCollShard[collection+"/"+shard], nil
}

func (r *stubRaft) CancelReplication(ctx context.Context, uuid strfmt.UUID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancelErr != nil {
		return r.cancelErr
	}
	r.cancelled = append(r.cancelled, uuid)
	return nil
}

func newOrchestratorForTest(t *testing.T, raft RaftEntryPoint, schemaR SchemaReader, ns *stubNodeSelector,
	clientFactory copier.FileReplicationServiceClientFactory, paths PathResolver,
) *Orchestrator {
	t.Helper()
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	o := New(Config{
		Raft:          raft,
		Schema:        schemaR,
		PathResolver:  paths,
		ClientFactory: clientFactory,
		NodeSelector:  ns,
		NodeName:      "self",
		Logger:        logger,
		PollInterval:  10_000_000,
		ProbeTimeout:  100_000_000,
	})
	o.probeBackoffMin = 5_000_000
	o.probeBackoffMax = 20_000_000
	o.restartTimeout = 200 * time.Millisecond
	o.vanishedGracePeriod = 10 * time.Millisecond
	o.parkPollInterval = 20 * time.Millisecond
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := o.Close(ctx); err != nil {
			t.Errorf("closing orchestrator in cleanup: %v", err)
		}
	})
	return o
}

func TestProbeAndDecide_PeerHasData(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1", "peer2": "10.0.0.2"},
		ports: map[string]int{"peer1": 50051, "peer2": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return &protocol.ProbeShardDataResponse{HasData: true}, nil
			},
		}, nil
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1", "peer2"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionRegisterOp, dec.action)
	require.NotEmpty(t, dec.sourceNode)
	require.NotEqual(t, "self", dec.sourceNode)
}

func TestProbeAndDecide_AllEmpty(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1", "peer2": "10.0.0.2"},
		ports: map[string]int{"peer1": 50051, "peer2": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return &protocol.ProbeShardDataResponse{HasData: false}, nil
			},
		}, nil
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1", "peer2"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionEmptyFallback, dec.action)
	require.Len(t, dec.probedPeers, 2)
}

func TestProbeAndDecide_AllUnreachable(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1"},
		ports: map[string]int{"peer1": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return nil, errors.New("connection refused")
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionRetry, dec.action, "all peers unreachable must yield retry, never empty fallback")
}

func TestProbeAndDecide_MixedUnreachableAndEmpty(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1", "peer2": "10.0.0.2"},
		ports: map[string]int{"peer1": 50051, "peer2": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		if addr == "10.0.0.1:50051" {
			return &stubFileReplicationClient{
				probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
					return &protocol.ProbeShardDataResponse{HasData: false}, nil
				},
			}, nil
		}
		return nil, errors.New("connection refused")
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1", "peer2"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionRetry, dec.action, "any unreachable peer + no data anywhere must yield retry, not empty fallback")
}

func TestProbeAndDecide_AllRecovering(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1", "peer2": "10.0.0.2"},
		ports: map[string]int{"peer1": 50051, "peer2": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return nil, status.Errorf(codes.Unavailable,
					"shard %q on index %q is recovering: shard recovering from peer", in.ShardName, in.IndexName)
			},
		}, nil
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1", "peer2"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionEmptyFallback, dec.action,
		"every replica recovering the same shard must empty-fallback, not deadlock retrying each other")
}

func TestProbeAndDecide_AllIndexNotLoaded(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1", "peer2": "10.0.0.2"},
		ports: map[string]int{"peer1": 50051, "peer2": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return nil, status.Errorf(codes.Unavailable, "local index %q not loaded yet", in.IndexName)
			},
		}, nil
	}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1", "peer2"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionRetry, dec.action,
		"index-not-loaded is transient (peer may still hold data): retry, never empty-fallback")
}

func TestProbeAndDecide_NoOtherReplicas(t *testing.T) {
	ns := &stubNodeSelector{addrs: map[string]string{}, ports: map[string]int{}}
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self"}}, ns, nil, stubPathResolver{root: t.TempDir()})

	dec, err := o.probeAndDecide(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, actionEmptyFallback, dec.action)
}

func TestEmptyFallback_CreatesDir(t *testing.T) {
	tmp := t.TempDir()
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{}, &stubNodeSelector{}, nil, stubPathResolver{root: tmp})
	err := o.emptyFallback(ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	livePath := tmp + "/C/S"
	info, err := os.Stat(livePath)
	require.NoError(t, err)
	require.True(t, info.IsDir())
}

func TestRestart_CancelsInflightAndErasesRecoveryDir(t *testing.T) {
	tmp := t.TempDir()

	livePath := tmp + "/C/S"
	recoveryPath := livePath + ".recovering"
	require.NoError(t, os.MkdirAll(recoveryPath, 0o755))
	require.NoError(t, os.WriteFile(recoveryPath+"/partial.bin", []byte("partial"), 0o644))

	inflightUUID := strfmt.UUID("11111111-1111-1111-1111-111111111111")
	otherTargetUUID := strfmt.UUID("22222222-2222-2222-2222-222222222222")
	copyOpUUID := strfmt.UUID("33333333-3333-3333-3333-333333333333")
	terminalUUID := strfmt.UUID("44444444-4444-4444-4444-444444444444")

	raft := &stubRaft{
		opsByCollShard: map[string][]api.ReplicationDetailsResponse{
			"C/S": {
				{
					Uuid:         inflightUUID,
					Collection:   "C",
					ShardId:      "S",
					TargetNodeId: "self",
					TransferType: api.SELF_RECOVERY.String(),
					Status:       api.ReplicationDetailsState{State: string(api.HYDRATING)},
				},
				{
					Uuid:         otherTargetUUID,
					Collection:   "C",
					ShardId:      "S",
					TargetNodeId: "other-node",
					TransferType: api.SELF_RECOVERY.String(),
					Status:       api.ReplicationDetailsState{State: string(api.HYDRATING)},
				},
				{
					Uuid:         copyOpUUID,
					Collection:   "C",
					ShardId:      "S",
					TargetNodeId: "self",
					TransferType: api.COPY.String(),
					Status:       api.ReplicationDetailsState{State: string(api.HYDRATING)},
				},
				{
					Uuid:         terminalUUID,
					Collection:   "C",
					ShardId:      "S",
					TargetNodeId: "self",
					TransferType: api.SELF_RECOVERY.String(),
					Status:       api.ReplicationDetailsState{State: string(api.READY)},
				},
			},
		},
	}

	o := newOrchestratorForTest(t, raft, stubSchema{replicas: []string{"self", "peer1"}}, &stubNodeSelector{}, nil, stubPathResolver{root: tmp})

	require.NoError(t, o.Restart(context.Background(), ShardRef{Collection: "C", Shard: "S"}))

	require.Equal(t, []strfmt.UUID{inflightUUID}, raft.cancelled,
		"only the in-flight SELF_RECOVERY op for self should be cancelled, got %v", raft.cancelled)

	_, err := os.Stat(recoveryPath)
	require.True(t, errors.Is(err, fs.ErrNotExist), "recovery dir should be erased, got %v", err)
}

func TestRestart_NoInflightOpsAndNoRecoveryDir(t *testing.T) {
	raft := &stubRaft{}
	o := newOrchestratorForTest(t, raft, stubSchema{replicas: []string{"self"}}, &stubNodeSelector{}, nil, stubPathResolver{root: t.TempDir()})

	require.NoError(t, o.Restart(context.Background(), ShardRef{Collection: "C", Shard: "S"}))
	require.Empty(t, raft.cancelled)
}

func TestAcceptEmpty_RemovesRecoveryDir(t *testing.T) {
	tmp := t.TempDir()
	o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: []string{"self", "peer1"}}, &stubNodeSelector{}, nil, stubPathResolver{root: tmp})

	livePath := tmp + "/C/S"
	recoveryPath := livePath + ".recovering"
	require.NoError(t, os.MkdirAll(recoveryPath, 0o755))
	require.NoError(t, os.WriteFile(recoveryPath+"/leftover.bin", []byte("garbage"), 0o644))

	got, err := o.AcceptEmpty(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Equal(t, livePath, got)

	_, err = os.Stat(recoveryPath)
	require.True(t, errors.Is(err, fs.ErrNotExist), "recovery path should be gone, got %v", err)

	info, err := os.Stat(livePath)
	require.NoError(t, err)
	require.True(t, info.IsDir())
}

func TestRegisterAndPoll_ReturnsNotFoundWhenOpVanishes(t *testing.T) {
	raft := &stubRaft{
		detailsByUUID: nil,
	}
	o := newOrchestratorForTest(t, raft, stubSchema{replicas: []string{"self", "peer1"}}, &stubNodeSelector{}, nil, stubPathResolver{root: t.TempDir()})

	err := o.registerAndPoll(context.Background(), ShardRef{Collection: "C", Shard: "S"}, "peer1")
	require.Error(t, err)
	require.True(t, errors.Is(err, replicationtypes.ErrReplicationOperationNotFound),
		"expected ErrReplicationOperationNotFound after sustained not-found polls, got: %v", err)
}

func TestSubmit_NoOpInMaintenanceMode(t *testing.T) {
	raft := &stubRaft{}
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	o := New(Config{
		Raft:                   raft,
		Schema:                 stubSchema{replicas: []string{"self"}},
		PathResolver:           stubPathResolver{root: t.TempDir()},
		ClientFactory:          nil,
		NodeSelector:           &stubNodeSelector{},
		NodeName:               "self",
		MaintenanceModeEnabled: func() bool { return true },
		Logger:                 logger,
		PollInterval:           10_000_000,
		ProbeTimeout:           100_000_000,
	})

	o.Submit(context.Background(), ShardRef{Collection: "C", Shard: "S"}, false)

	entries, err := os.ReadDir(o.pathResolver.(stubPathResolver).root)
	require.NoError(t, err)
	require.Empty(t, entries, "Submit must be a no-op in maintenance mode (no shard dirs created)")
}

func TestSubmit_RaceWithClose(t *testing.T) {
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	for i := 0; i < 200; i++ {
		o := New(Config{
			Raft:         &stubRaft{},
			Schema:       stubSchema{replicas: []string{"self"}},
			PathResolver: stubPathResolver{root: t.TempDir()},
			NodeSelector: &stubNodeSelector{},
			NodeName:     "self",
			Concurrency:  2,
			Logger:       logger,
			PollInterval: 10 * time.Millisecond,
			ProbeTimeout: 100 * time.Millisecond,
		})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			o.Submit(context.Background(), ShardRef{Collection: "C", Shard: "S"}, false)
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = o.Close(ctx)
		}()
		wg.Wait()
	}
}

func TestRunOne_CancelledTerminal(t *testing.T) {
	ns := &stubNodeSelector{
		addrs: map[string]string{"peer1": "10.0.0.1"},
		ports: map[string]int{"peer1": 50051},
	}
	clientFactory := func(ctx context.Context, addr string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(ctx context.Context, in *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return &protocol.ProbeShardDataResponse{HasData: true}, nil
			},
		}, nil
	}
	raft := &stubRaft{detailsByUUID: map[strfmt.UUID]api.ReplicationDetailsResponse{}}
	raft.registerHook = func(uuid strfmt.UUID, _, _, _, _ string) {
		raft.mu.Lock()
		defer raft.mu.Unlock()
		raft.detailsByUUID[uuid] = api.ReplicationDetailsResponse{
			Status: api.ReplicationDetailsState{State: string(api.CANCELLED)},
		}
	}
	o := newOrchestratorForTest(t, raft, stubSchema{replicas: []string{"self", "peer1"}}, ns, clientFactory, stubPathResolver{root: t.TempDir()})

	done := make(chan struct{})
	enterrorsGo := func() {
		defer close(done)
		o.runOne(context.Background(), ShardRef{Collection: "C", Shard: "S"}, false)
	}
	go enterrorsGo()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runOne did not return after CANCELLED — orchestrator likely retrying")
	}

	raft.mu.Lock()
	calls := len(raft.registeredCalls)
	raft.mu.Unlock()
	require.Equal(t, 1, calls, "operator-cancelled op must not be re-registered; got %d RegisterSelfRecovery calls", calls)
}

// newOrchestratorWithDataPeer builds an orchestrator whose one peer, peer1, answers every probe with data.
func newOrchestratorWithDataPeer(t *testing.T, raft RaftEntryPoint) *Orchestrator {
	t.Helper()
	ns := &stubNodeSelector{addrs: map[string]string{"peer1": "10.0.0.1"}, ports: map[string]int{"peer1": 50051}}
	clientFactory := func(context.Context, string) (copier.FileReplicationServiceClient, error) {
		return &stubFileReplicationClient{
			probeShardData: func(context.Context, *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
				return answerHostedData()
			},
		}, nil
	}
	return newOrchestratorForTest(t, raft, stubSchema{replicas: []string{"self", "peer1"}}, ns, clientFactory,
		stubPathResolver{root: t.TempDir()})
}

func TestRunOne_RegisterOutcomeEndsRun(t *testing.T) {
	tests := []struct {
		name    string
		state   string // "" leaves the op unknown, so polls read it force-deleted
		outcome string
	}{
		{"op reaches READY", string(api.READY), "success"},
		{"op force-deleted", "", "cancelled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raft := &stubRaft{detailsByUUID: map[strfmt.UUID]api.ReplicationDetailsResponse{}}
			if tt.state != "" {
				raft.registerHook = func(uuid strfmt.UUID, _, _, _, _ string) {
					raft.mu.Lock()
					defer raft.mu.Unlock()
					raft.detailsByUUID[uuid] = api.ReplicationDetailsResponse{Status: api.ReplicationDetailsState{State: tt.state}}
				}
			}
			o := newOrchestratorWithDataPeer(t, raft)

			o.runOne(context.Background(), ShardRef{Collection: "C", Shard: "S"}, false)

			raft.mu.Lock()
			calls := len(raft.registeredCalls)
			raft.mu.Unlock()
			require.Equal(t, 1, calls)
			require.Equal(t, 1.0, testutil.ToFloat64(o.metrics.CompletedTotal.WithLabelValues(tt.outcome)))
			require.Equal(t, 0.0, testutil.ToFloat64(o.metrics.GiveupTotal))
		})
	}
}

func TestShufflePeers_NotDeterministic(t *testing.T) {
	const N = 20
	base := make([]string, 10)
	for i := range base {
		base[i] = fmt.Sprintf("node-%d", i)
	}
	first := append([]string(nil), base...)
	shufflePeers(first)

	differs := false
	for k := 0; k < N && !differs; k++ {
		cur := append([]string(nil), base...)
		shufflePeers(cur)
		for i := range cur {
			if cur[i] != first[i] {
				differs = true
				break
			}
		}
	}
	require.True(t, differs, "shufflePeers produced identical orderings across %d trials — entropy regression?", N+1)
}

func TestAcceptEmpty_PromotesInMemoryWrapper(t *testing.T) {
	tmp := t.TempDir()
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	var (
		promoteCalls atomic.Int32
		gotColl      atomic.Value
		gotShard     atomic.Value
	)
	o := New(Config{
		Raft:         &stubRaft{},
		Schema:       stubSchema{replicas: []string{"self", "peer1"}},
		PathResolver: stubPathResolver{root: tmp},
		NodeSelector: &stubNodeSelector{},
		NodeName:     "self",
		OnRecoveryComplete: func(_ context.Context, collection, shard string) error {
			promoteCalls.Add(1)
			gotColl.Store(collection)
			gotShard.Store(shard)
			return nil
		},
		Logger: logger,
	})

	_, err := o.AcceptEmpty(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.EqualValues(t, 1, promoteCalls.Load(), "OnRecoveryComplete must be called exactly once")
	require.Equal(t, "C", gotColl.Load())
	require.Equal(t, "S", gotShard.Load())
}

func TestAcceptEmpty_SchemaErrorIsTypedSentinel(t *testing.T) {
	tmp := t.TempDir()
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	o := New(Config{
		Raft:         &stubRaft{},
		Schema:       stubSchema{err: errors.New("class \"NoSuch\" not found in schema")},
		PathResolver: stubPathResolver{root: tmp},
		NodeSelector: &stubNodeSelector{},
		NodeName:     "self",
		Logger:       logger,
	})

	_, err := o.AcceptEmpty(context.Background(), ShardRef{Collection: "NoSuch", Shard: "S"})
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrSelfRecoveryShardNotInSchema),
		"error chain must contain ErrSelfRecoveryShardNotInSchema for handler 4xx mapping; got %v", err)
}

func TestCancelInflightSelfRecoveryOps_NoMetricDoubleCount(t *testing.T) {
	raft := &stubRaft{
		opsByCollShard: map[string][]api.ReplicationDetailsResponse{
			"C/S": {{
				Uuid:         strfmt.UUID("00000000-0000-0000-0000-000000000001"),
				TransferType: api.SELF_RECOVERY.String(),
				TargetNodeId: "self",
				Status:       api.ReplicationDetailsState{State: string(api.HYDRATING)},
			}},
		},
	}
	o := newOrchestratorForTest(t, raft, stubSchema{}, &stubNodeSelector{}, nil, stubPathResolver{root: t.TempDir()})

	before := testutil.ToFloat64(o.metrics.CompletedTotal.WithLabelValues("cancelled"))

	cancelled, err := o.cancelInflightSelfRecoveryOps(context.Background(), ShardRef{Collection: "C", Shard: "S"})
	require.NoError(t, err)
	require.Len(t, cancelled, 1, "the SELF_RECOVERY HYDRATING op should have been cancelled")

	after := testutil.ToFloat64(o.metrics.CompletedTotal.WithLabelValues("cancelled"))
	require.Equal(t, before, after,
		"cancelInflightSelfRecoveryOps must not increment CompletedTotal{cancelled} — runOne owns that metric")
}

type probeAnswer func() (*protocol.ProbeShardDataResponse, error)

var (
	answerHostedEmpty probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return &protocol.ProbeShardDataResponse{Hosted: true}, nil
	}
	answerHostedData probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return &protocol.ProbeShardDataResponse{HasData: true, Hosted: true}, nil
	}
	answerLegacyEmpty probeAnswer = func() (*protocol.ProbeShardDataResponse, error) { return &protocol.ProbeShardDataResponse{}, nil }
	answerNotFound    probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return nil, status.Error(codes.NotFound, "shard not found")
	}
	answerRecovering probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return nil, status.Error(codes.Unavailable, "shard \"S\" on index \"C\" is recovering")
	}
	answerUnreachable probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return nil, status.Error(codes.Unavailable, "connection refused")
	}
	// a peer whose exact count failed over objects it holds in its memtable only
	answerCountFailed probeAnswer = func() (*protocol.ProbeShardDataResponse, error) {
		return nil, status.Error(codes.Internal, `failed to probe shard data for index "C", shard "S": `+
			`incoming probe shard data object count S: Bucket::Count(): SegmentGroup::existsWithSegmentList() `+
			`"segment-1.db": corrupt segment index: node at 1485 out of range`)
	}
)

func TestRunOne_EmptyFallbackBucketByPeerAnswers(t *testing.T) {
	type bucket int
	const (
		bucketNone bucket = iota
		bucketCritical
		bucketConfirmedEmpty
		bucketBootstrap
	)
	cases := []struct {
		name       string
		answers    map[string]probeAnswer
		wantAction recoveryAction
		wantBucket bucket
	}{
		{name: "hosted empty", answers: map[string]probeAnswer{"peer1": answerHostedEmpty}, wantAction: actionEmptyFallback, wantBucket: bucketConfirmedEmpty},
		{name: "hosted empty and not found", answers: map[string]probeAnswer{"peer1": answerHostedEmpty, "peer2": answerNotFound}, wantAction: actionEmptyFallback, wantBucket: bucketConfirmedEmpty},
		{name: "hosted empty and recovering", answers: map[string]probeAnswer{"peer1": answerHostedEmpty, "peer2": answerRecovering}, wantAction: actionEmptyFallback, wantBucket: bucketConfirmedEmpty},
		{name: "not found only", answers: map[string]probeAnswer{"peer1": answerNotFound, "peer2": answerNotFound}, wantAction: actionEmptyFallback, wantBucket: bucketCritical},
		{name: "recovering only", answers: map[string]probeAnswer{"peer1": answerRecovering}, wantAction: actionEmptyFallback, wantBucket: bucketCritical},
		{name: "no peers", answers: map[string]probeAnswer{}, wantAction: actionEmptyFallback, wantBucket: bucketCritical},
		{name: "answer without hosted field", answers: map[string]probeAnswer{"peer1": answerLegacyEmpty}, wantAction: actionEmptyFallback, wantBucket: bucketCritical},
		{name: "hosted with data", answers: map[string]probeAnswer{"peer1": answerHostedData, "peer2": answerHostedEmpty}, wantAction: actionRegisterOp},
		{name: "hosted empty and unreachable", answers: map[string]probeAnswer{"peer1": answerHostedEmpty, "peer2": answerUnreachable}, wantAction: actionRetry},
		{name: "count failed", answers: map[string]probeAnswer{"peer1": answerCountFailed}, wantAction: actionRetry},
		{name: "hosted empty and count failed", answers: map[string]probeAnswer{"peer1": answerHostedEmpty, "peer2": answerCountFailed}, wantAction: actionRetry},
		{name: "not found and count failed", answers: map[string]probeAnswer{"peer1": answerNotFound, "peer2": answerCountFailed}, wantAction: actionRetry},
	}
	for _, tc := range cases {
		for _, wiped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/started_without_raft_state=%v", tc.name, wiped), func(t *testing.T) {
				ns := &stubNodeSelector{addrs: map[string]string{}, ports: map[string]int{}}
				replicas := []string{"self"}
				byAddr := map[string]probeAnswer{}
				port := 50051
				for peer, answer := range tc.answers {
					addr := "10.0.0." + peer[len(peer)-1:]
					ns.addrs[peer] = addr
					ns.ports[peer] = port
					replicas = append(replicas, peer)
					byAddr[fmt.Sprintf("%s:%d", addr, port)] = answer
				}
				clientFactory := func(_ context.Context, addr string) (copier.FileReplicationServiceClient, error) {
					answer := byAddr[addr]
					return &stubFileReplicationClient{
						probeShardData: func(context.Context, *protocol.ProbeShardDataRequest) (*protocol.ProbeShardDataResponse, error) {
							return answer()
						},
					}, nil
				}
				o := newOrchestratorForTest(t, &stubRaft{}, stubSchema{replicas: replicas}, ns, clientFactory, stubPathResolver{root: t.TempDir()})
				ref := ShardRef{Collection: "C", Shard: "S"}

				decision, err := o.probeAndDecide(context.Background(), ref)
				require.NoError(t, err)
				require.Equal(t, tc.wantAction, decision.action)
				if tc.wantAction != actionEmptyFallback {
					return
				}

				before := map[bucket]float64{
					bucketCritical:       testutil.ToFloat64(o.metrics.NoDataEmptyTotal),
					bucketConfirmedEmpty: testutil.ToFloat64(o.metrics.NoDataConfirmedEmptyTotal),
					bucketBootstrap:      testutil.ToFloat64(o.metrics.NoDataDuringBootstrapTotal),
				}
				want := tc.wantBucket
				if wiped {
					want = bucketBootstrap
				}

				o.runOne(context.Background(), ref, wiped)

				after := map[bucket]float64{
					bucketCritical:       testutil.ToFloat64(o.metrics.NoDataEmptyTotal),
					bucketConfirmedEmpty: testutil.ToFloat64(o.metrics.NoDataConfirmedEmptyTotal),
					bucketBootstrap:      testutil.ToFloat64(o.metrics.NoDataDuringBootstrapTotal),
				}
				for b, v := range before {
					delta := 0.0
					if b == want {
						delta = 1
					}
					require.InDelta(t, v+delta, after[b], 0.001, "bucket %d", b)
				}
			})
		}
	}
}
