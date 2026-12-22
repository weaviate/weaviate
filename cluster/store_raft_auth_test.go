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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	api "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/raftauth"
	"github.com/weaviate/weaviate/cluster/resolver"
	"github.com/weaviate/weaviate/cluster/rpc"
	"github.com/weaviate/weaviate/cluster/utils"
	clustermocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

const testRaftAuthSecret = "test-raft-auth-secret-0123456789abcdef"

func TestStoreInitRaftAuthTransport(t *testing.T) {
	t.Run("with RAFT_AUTH_ENFORCE true, init's transport refuses a stock-transport peer and serves a raft auth dialler", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, true)
		st := ms.store
		initTestStore(t, st) // raft.NewRaft is not called; the test answers RPCs itself
		grantPreVotes(t, st.raftTransport)

		require.Error(t, testPreVote(t, newStockTransport(t), st.raftTransport.LocalAddr()))

		// A dialler that sends the handshake is served, so the refusal above
		// comes from the setting, not from a dead transport.
		logger, _ := logrustest.NewNullLogger()
		g := raftauth.NewGuard(testRaftAuthSecret, configRuntime.NewDynamicValue(true), "dialler", prometheus.NewPedanticRegistry(), logger)
		trans, err := raftauth.NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
		require.NoError(t, err)
		defer trans.Close()
		require.NoError(t, testPreVote(t, trans, st.raftTransport.LocalAddr()))
	})

	t.Run("with a secret, init's transport resolves a server ID through the store's resolver", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		initTestStore(t, st)
		grantPreVotes(t, st.raftTransport)

		// The resolver maps this node's own ID to its Raft address. Nothing
		// listens on 127.0.0.1:1, so the call succeeds only if the transport
		// dials the resolved address.
		var resp raft.RequestPreVoteResponse
		require.NoError(t, st.raftTransport.RequestPreVote(raft.ServerID(ms.cfg.NodeID), "127.0.0.1:1", &raft.RequestPreVoteRequest{
			RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
			Term:      1,
		}, &resp))
	})
}

func TestRaftAuthProbe(t *testing.T) {
	t.Run("the probe New installs runs the handshake on the RPC port resolved from the Raft address", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		rpcPort := utils.MustGetFreeTCPPort()
		rpcServer := rpc.NewServer(ms.store, nil, fmt.Sprintf("127.0.0.1:%d", rpcPort), 1<<20, nil, ms.store.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)
		prober, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		// Nothing listens on the Raft port, so only a dial to the resolved RPC
		// address succeeds.
		raftAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		probe := raftAuthProbe(prober.store.authGuard, resolver.NewRpc(false, rpcPort))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, probe(ctx, ms.cfg.NodeID, raftAddr))

		cancelled, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		require.ErrorIs(t, probe(cancelled, ms.cfg.NodeID, raftAddr), context.Canceled, "the probe dials under the caller's context")
	})

	t.Run("a probe naming member a against a server holding the secret as member b fails", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		rpcPort := utils.MustGetFreeTCPPort()
		rpcServer := rpc.NewServer(ms.store, nil, fmt.Sprintf("127.0.0.1:%d", rpcPort), 1<<20, nil, ms.store.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)
		prober, _ := newRaftAuthStore(t, testRaftAuthSecret, false)
		probe := raftAuthProbe(prober.store.authGuard, resolver.NewRpc(false, rpcPort))
		raftAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NotEqual(t, "a", ms.cfg.NodeID)
		require.ErrorContains(t, probe(ctx, "a", raftAddr), "is not the node dialled")
	})
}

func TestApplyRaftAuthSetting(t *testing.T) {
	t.Run("turning the setting on closes a tracked plaintext connection and the enforcing gauge reads 1", func(t *testing.T) {
		ms, reg := newRaftAuthStore(t, testRaftAuthSecret, false)
		st := ms.store
		initTestStore(t, st)
		grantPreVotes(t, st.raftTransport)

		// A served pre-vote means the store accepted and tracked the old
		// peer's plaintext connection.
		peer := newDialRecorder(t)
		require.NoError(t, testPreVote(t, peer.transport(t), st.raftTransport.LocalAddr()))
		conn := <-peer.dialled
		requireEnforcingGauge(t, reg, 0)

		require.NoError(t, ms.cfg.RaftAuthEnforce.SetValue(true))
		NewRaft(clustermocks.NewMockNodeSelector(), st, nil).ApplyRaftAuthSetting()

		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		_, err := conn.Read(make([]byte, 1))
		require.Error(t, err)
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "the store closed the tracked connection: %v", err)
		requireEnforcingGauge(t, reg, 1)
	})
}

func TestNewFSMRaftAuthGuard(t *testing.T) {
	const (
		storeSecret = "store-raft-auth-secret-0123456789abcdef"
		unrelated   = "unrelated-raft-auth-secret-0123456789abcdef"
	)
	ms, _ := newRaftAuthStore(t, storeSecret, true)
	st := ms.store
	peerGuard := func(secret string) *raftauth.Guard {
		return raftauth.NewGuard(secret, configRuntime.NewDynamicValue(true), "peer", prometheus.NewPedanticRegistry(), ms.logger)
	}
	probe := func(g *raftauth.Guard, rpcAddr, nodeID string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.Probe(ctx, rpcAddr, nodeID)
	}

	t.Run("the store's RPC server accepts a peer holding the store's secret and refuses an unrelated one", func(t *testing.T) {
		rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
		rpcServer := rpc.NewServer(st, nil, rpcAddr, 1<<20, nil, st.authGuard, ms.logger)
		require.NoError(t, rpcServer.Open())
		t.Cleanup(rpcServer.Close)

		require.NoError(t, probe(peerGuard(storeSecret), rpcAddr, ms.cfg.NodeID))
		require.Error(t, probe(peerGuard(unrelated), rpcAddr, ms.cfg.NodeID))
	})

	t.Run("the store dials with its secret", func(t *testing.T) {
		for secret, want := range map[string]bool{storeSecret: true, unrelated: false} {
			rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
			rpcServer := rpc.NewServer(st, nil, rpcAddr, 1<<20, nil, peerGuard(secret), ms.logger)
			require.NoError(t, rpcServer.Open())
			t.Cleanup(rpcServer.Close)

			err := probe(st.authGuard, rpcAddr, "peer")
			require.Equal(t, want, err == nil, "peer secret matches: %t, probe error: %v", want, err)
		}
	})
}

func TestStoreJoinRaftAuth(t *testing.T) {
	errProbe := errors.New("probe failed")

	t.Run("a leader that does not enforce does not call the probe and adds the server", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, false)
		probe := newFakeProbe(st, errProbe)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.Zero(t, probe.callCount())
		requireServer(t, st, "n2", raft.Nonvoter)
	})

	t.Run("an enforcing leader refuses a voter and a non-voter when the probe fails", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		probe := newFakeProbe(st, errProbe)
		for _, voter := range []bool{true, false} {
			id := fmt.Sprintf("n-%t", voter)
			err := st.Join(id, "127.0.0.1:1", voter)
			require.ErrorIs(t, err, errProbe)
			require.ErrorContains(t, err, fmt.Sprintf("node %s at 127.0.0.1:1 did not prove the raft auth secret", id))
			requireNoServer(t, st, id)
		}
		require.Equal(t, []string{"127.0.0.1:1", "127.0.0.1:1"}, probe.addrs())
	})

	t.Run("a refused join logs and returns the joiner's id and address cut to 512 bytes", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, true)
		hook := logrustest.NewLocal(ms.logger)
		st := startRaftAuthLeaderFrom(t, ms).store
		newFakeProbe(st, errProbe)
		id, addr := strings.Repeat("i", 600), strings.Repeat("a", 600)
		shownID, shownAddr := id[:512], addr[:512]

		err := st.Join(id, addr, false)
		require.ErrorIs(t, err, errProbe)
		require.EqualError(t, err, fmt.Sprintf("node %s at %s did not prove the raft auth secret: probe failed", shownID, shownAddr))
		requireNoServer(t, st, id)

		refusals := joinRefusals(hook)
		require.Len(t, refusals, 1)
		require.Equal(t, logrus.WarnLevel, refusals[0].Level)
		require.Equal(t, fmt.Sprintf("refusing join: node %s at %s did not prove the raft auth secret: probe failed", shownID, shownAddr), refusals[0].Message)
		require.Equal(t, shownID, refusals[0].Data["id"])
		require.Equal(t, shownAddr, refusals[0].Data["address"])
	})

	t.Run("a refused join logs the probe error cut to 512 bytes and returns it in full", func(t *testing.T) {
		ms, _ := newRaftAuthStore(t, testRaftAuthSecret, true)
		hook := logrustest.NewLocal(ms.logger)
		st := startRaftAuthLeaderFrom(t, ms).store
		// The address is short and the error long, so a cut of the error that
		// used the address's length shows.
		detail := strings.Repeat("x", 600)
		st.setAuthProbe(func(context.Context, string, string) error {
			return fmt.Errorf("%w: %s", errProbe, detail)
		})
		const addr = "127.0.0.1:1"
		errText := "probe failed: " + detail

		err := st.Join("n2", addr, false)
		require.ErrorIs(t, err, errProbe)
		require.EqualError(t, err, fmt.Sprintf("node n2 at %s did not prove the raft auth secret: %s", addr, errText))

		refusals := joinRefusals(hook)
		require.Len(t, refusals, 1)
		require.Equal(t, fmt.Sprintf("refusing join: node n2 at %s did not prove the raft auth secret: %s", addr, errText[:512]), refusals[0].Message)
	})

	t.Run("with no probe function an enforcing leader's join fails and adds nothing", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)

		err := st.Join("n2", "127.0.0.1:1", false)
		require.ErrorIs(t, err, errAuthProbeNotConfigured)
		require.ErrorContains(t, err, "raft auth probe is not configured")
		requireNoServer(t, st, "n2")
	})

	t.Run("an enforcing leader adds the server after a successful probe", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		probe := newFakeProbe(st, nil)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.Equal(t, 1, probe.callCount())
		requireServer(t, st, "n2", raft.Nonvoter)
	})

	t.Run("the probe receives the joiner's id, and a probe that refuses that id refuses the join", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		errWrongNode := errors.New("peer is not the node dialled")
		probe := newFakeProbe(st, nil)
		st.setAuthProbe(func(ctx context.Context, nodeID, addr string) error {
			err := probe.probe(ctx, nodeID, addr)
			if nodeID == "intruder" {
				return errWrongNode
			}
			return err
		})

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		require.ErrorIs(t, st.Join("intruder", "127.0.0.1:2", false), errWrongNode)
		require.Equal(t, []string{"n2", "intruder"}, probe.ids())
		requireServer(t, st, "n2", raft.Nonvoter)
		requireNoServer(t, st, "intruder")
	})

	t.Run("the probe's context ends 5 seconds after the probe starts", func(t *testing.T) {
		st := startRaftAuthLeader(t, testRaftAuthSecret, true)
		probe := newDeadlineProbe(st)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		probe.requireDeadline(t, 5*time.Second)
	})
}

func TestRaftAuthDisabledIsInert(t *testing.T) {
	// The setting is true, which a node with no secret cannot act on.
	ms, reg := newRaftAuthStore(t, "", true)
	logHook := logrustest.NewLocal(ms.logger)
	srv := startRaftAuthLeaderFrom(t, ms)
	st := srv.store
	require.False(t, st.authGuard.Enabled())

	rpcAddr := fmt.Sprintf("127.0.0.1:%d", utils.MustGetFreeTCPPort())
	rpcServer := rpc.NewServer(st, srv, rpcAddr, 1<<20, nil, st.authGuard, ms.logger)
	require.NoError(t, rpcServer.Open())
	t.Cleanup(rpcServer.Close)

	t.Run("port 8300 runs raft's own transport: it serves a stock-transport RPC, closes on a TLS ClientHello, and logs no raft auth line", func(t *testing.T) {
		require.NoError(t, testPreVote(t, newStockTransport(t), st.raftTransport.LocalAddr()))

		// The guard and the transport log to ms.logger, which logHook records.
		ms.logger.SetLevel(logrus.DebugLevel)
		t.Cleanup(func() { ms.logger.SetLevel(logrus.InfoLevel) })
		logHook.Reset()

		// A close with unread bytes may arrive as a reset rather than EOF.
		err := sendClientHello(t, string(st.raftTransport.LocalAddr()))
		require.Error(t, err)
		var ne net.Error
		require.False(t, errors.As(err, &ne) && ne.Timeout(), "the server closed the connection: %v", err)
		// The raft auth acceptor logs its line before it closes, so a line
		// for this connection would be recorded by now.
		require.False(t, slices.ContainsFunc(logHook.AllEntries(), func(e *logrus.Entry) bool {
			action, _ := e.Data["action"].(string)
			return strings.HasPrefix(action, "raft_auth_")
		}), "a raft auth line was logged")
	})

	t.Run("a dialler holding the secret that does not enforce reaches port 8300 by falling back to plaintext", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		g := raftauth.NewGuard(testRaftAuthSecret, configRuntime.NewDynamicValue(false), "dialler", prometheus.NewPedanticRegistry(), logger)
		trans, err := raftauth.NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
		require.NoError(t, err)
		defer trans.Close()
		require.NoError(t, testPreVote(t, trans, st.raftTransport.LocalAddr()))
	})

	t.Run("port 8301 answers a TLS ClientHello with an HTTP/2 SETTINGS frame and serves an insecure client", func(t *testing.T) {
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, sendClientHello(t, rpcAddr), &notTLS)
		// The record header holds the first 5 bytes of the HTTP/2 frame header.
		require.Equal(t, byte(0x4), notTLS.RecordHeader[3], "the frame type is SETTINGS")

		client, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer client.Close()
		callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = api.NewClusterServiceClient(client).NotifyPeer(callCtx, &api.NotifyPeerRequest{Id: "n9", Address: "127.0.0.1:1"})
		require.NoError(t, err)
	})

	t.Run("the client dials a TLS-only test listener in plaintext, so it never sends a ClientHello", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		client := rpc.NewClient(fixedRPCAddr(lis.Addr().String()), 1<<20, st.authGuard, ms.logger)
		defer client.Close()

		// Notify dials its own connection; Apply dials the cached leader
		// connection.
		for name, call := range map[string]func(context.Context) error{
			"Notify": func(ctx context.Context) error {
				_, err := client.Notify(ctx, "leader:8300", &api.NotifyPeerRequest{})
				return err
			},
			"Apply": func(ctx context.Context) error {
				_, err := client.Apply(ctx, "leader:8300", &api.ApplyRequest{})
				return err
			},
		} {
			callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			go call(callCtx)
			conn, err := lis.Accept()
			require.NoError(t, err, name)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			head := make([]byte, 4)
			_, err = io.ReadFull(conn, head)
			require.NoError(t, err, name)
			require.Equal(t, "PRI ", string(head), "%s sent the HTTP/2 preface first", name)
			conn.Close()
			cancel()
		}
	})

	t.Run("Store.Join makes no probe call and adds the server", func(t *testing.T) {
		probe := newFakeProbe(st, nil)

		require.NoError(t, st.Join("n2", "127.0.0.1:1", false))
		requireServer(t, st, "n2", raft.Nonvoter)
		require.Zero(t, probe.callCount())
	})

	t.Run("no weaviate_raft_auth_ metric is registered", func(t *testing.T) {
		families, err := reg.Gather()
		require.NoError(t, err)
		require.NotEmpty(t, families, "the store registered its own metrics on reg")
		for _, f := range families {
			require.False(t, strings.HasPrefix(f.GetName(), "weaviate_raft_auth_"), f.GetName())
		}
	})
}

// newRaftAuthStore returns a store built by NewFSM with the raft auth secret
// (none when empty) and the RAFT_AUTH_ENFORCE setting, and the registry NewFSM
// registered its metrics on. ms.cfg.RaftAuthEnforce is the setting the store's
// guard reads.
func newRaftAuthStore(t *testing.T, secret string, enforce bool, tweaks ...func(*Config)) (*MockStore, *prometheus.Registry) {
	t.Helper()
	tweaks = append([]func(*Config){func(c *Config) {
		c.RaftAuthSecret = secret
		c.RaftAuthEnforce = configRuntime.NewDynamicValue(enforce)
		c.TelemetryEnabled = false
	}}, tweaks...)
	ms := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), tweaks...)
	reg := prometheus.NewPedanticRegistry()
	s := NewFSM(ms.cfg, reg)
	s.schemaManager.SetReplicationFSM(ms.replicationFSM)
	ms.store = &s
	return &ms, reg
}

// initTestStore runs init, which opens raft.db and the Raft transport, and
// closes both at the end of the test.
func initTestStore(t *testing.T, st *Store) {
	t.Helper()
	require.NoError(t, st.init())
	t.Cleanup(func() {
		st.raftTransport.Close()
		st.logStore.Close()
	})
}

// openRaftAuthStore opens a real raft node on ms, without bootstrapping it.
func openRaftAuthStore(t *testing.T, ms *MockStore) *Store {
	t.Helper()
	ms.indexer.On("Open", mock.Anything).Return(nil)
	ms.indexer.On("Close", mock.Anything).Return(nil)
	ms.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	srv := NewRaft(clustermocks.NewMockNodeSelector(), ms.store, nil)
	require.NoError(t, srv.Open(context.Background(), ms.indexer))
	t.Cleanup(func() { srv.Close(context.Background()) })
	return ms.store
}

// startRaftAuthLeader returns the store of a single-node raft leader with the
// raft auth secret (none when empty) and the RAFT_AUTH_ENFORCE setting.
func startRaftAuthLeader(t *testing.T, secret string, enforce bool) *Store {
	t.Helper()
	ms, _ := newRaftAuthStore(t, secret, enforce)
	return startRaftAuthLeaderFrom(t, ms).store
}

func startRaftAuthLeaderFrom(t *testing.T, ms *MockStore) *Raft {
	t.Helper()
	st := openRaftAuthStore(t, ms)
	require.NoError(t, st.Notify(ms.cfg.NodeID, fmt.Sprintf("%s:%d", ms.cfg.Host, ms.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(100, 100*time.Millisecond, st.IsLeader), "node did not become raft leader")
	return NewRaft(clustermocks.NewMockNodeSelector(), st, nil)
}

func requireServer(t *testing.T, st *Store, id string, suffrage raft.ServerSuffrage) {
	t.Helper()
	for _, s := range raftServers(t, st) {
		if string(s.ID) == id {
			require.Equal(t, suffrage, s.Suffrage)
			return
		}
	}
	t.Fatalf("server %s is not in the raft configuration", id)
}

func requireNoServer(t *testing.T, st *Store, id string) {
	t.Helper()
	for _, s := range raftServers(t, st) {
		require.NotEqual(t, raft.ServerID(id), s.ID, "server %s is in the raft configuration", id)
	}
}

func raftServers(t *testing.T, st *Store) []raft.Server {
	t.Helper()
	fut := st.raft.Load().GetConfiguration()
	require.NoError(t, fut.Error())
	return fut.Configuration().Servers
}

func joinRefusals(hook *logrustest.Hook) []*logrus.Entry {
	var refusals []*logrus.Entry
	for _, e := range hook.AllEntries() {
		if e.Data["action"] == "raft_auth_join" {
			refusals = append(refusals, e)
		}
	}
	return refusals
}

// fakeProbe answers raft auth probes with one error.
type fakeProbe struct {
	mu sync.Mutex
	// calls and nodeIDs hold the address and the node id of each probe.
	calls   []string
	nodeIDs []string
	err     error
}

// newFakeProbe installs on st a fakeProbe that answers err.
func newFakeProbe(st *Store, err error) *fakeProbe {
	p := &fakeProbe{err: err}
	st.setAuthProbe(p.probe)
	return p
}

func (p *fakeProbe) probe(_ context.Context, nodeID, addr string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, addr)
	p.nodeIDs = append(p.nodeIDs, nodeID)
	return p.err
}

func (p *fakeProbe) addrs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

func (p *fakeProbe) ids() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.nodeIDs...)
}

func (p *fakeProbe) callCount() int {
	return len(p.addrs())
}

// deadlineProbe records how much time each probe's context had left when the
// probe started. Every probe passes.
type deadlineProbe struct {
	mu   sync.Mutex
	left []time.Duration
}

func newDeadlineProbe(st *Store) *deadlineProbe {
	p := &deadlineProbe{}
	st.setAuthProbe(func(ctx context.Context, _, _ string) error {
		deadline, ok := ctx.Deadline()
		p.mu.Lock()
		defer p.mu.Unlock()
		if !ok {
			p.left = append(p.left, -1)
		} else {
			p.left = append(p.left, time.Until(deadline))
		}
		return nil
	})
	return p
}

// requireDeadline checks that the probe ran once, and that its context's
// deadline was about want after the probe started.
func (p *deadlineProbe) requireDeadline(t *testing.T, want time.Duration) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	require.Len(t, p.left, 1)
	require.Positive(t, p.left[0], "the probe's context has a deadline")
	require.InDelta(t, want, p.left[0], float64(time.Second))
}

func requireEnforcingGauge(t *testing.T, reg prometheus.Gatherer, want int) {
	t.Helper()
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(fmt.Sprintf(`
# HELP weaviate_raft_auth_enforcing 1 while this node enforces raft auth, 0 otherwise
# TYPE weaviate_raft_auth_enforcing gauge
weaviate_raft_auth_enforcing %d
`, want)), "weaviate_raft_auth_enforcing"))
}

// grantPreVotes answers every pre-vote trans receives until the test ends.
func grantPreVotes(t *testing.T, trans *raft.NetworkTransport) {
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case rpc := <-trans.Consumer():
				rpc.Respond(&raft.RequestPreVoteResponse{Granted: true}, nil)
			case <-done:
				return
			}
		}
	}()
}

// newStockTransport returns an old peer: hashicorp/raft's own TCP transport.
func newStockTransport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 2, time.Second, io.Discard)
	require.NoError(t, err)
	t.Cleanup(func() { trans.Close() })
	return trans
}

// dialRecorder is an old peer's stream layer, like the one raft's TCP
// transport uses. It sends each connection it dials to dialled for the test
// to read. dialled holds one connection, so a test that dials twice must
// read dialled in between.
type dialRecorder struct {
	net.Listener
	dialled chan net.Conn
}

func newDialRecorder(t *testing.T) *dialRecorder {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return &dialRecorder{Listener: lis, dialled: make(chan net.Conn, 1)}
}

func (r *dialRecorder) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", string(addr), timeout)
	if err == nil {
		r.dialled <- conn
	}
	return conn, err
}

// transport returns a stock raft transport over r.
func (r *dialRecorder) transport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans := raft.NewNetworkTransport(r, 2, time.Second, io.Discard)
	t.Cleanup(func() { trans.Close() })
	return trans
}

func testPreVote(t *testing.T, trans *raft.NetworkTransport, target raft.ServerAddress) error {
	t.Helper()
	var resp raft.RequestPreVoteResponse
	return trans.RequestPreVote("Node-1", target, &raft.RequestPreVoteRequest{
		RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
		Term:      1,
	}, &resp)
}

// sendClientHello opens a TLS client handshake to addr, as a node with a
// secret would, and returns the handshake's error. It accepts any server
// certificate, so an error means the server did not speak TLS.
func sendClientHello(t *testing.T, addr string) error {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	return tls.Client(conn, &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true}).Handshake()
}

// fixedRPCAddr resolves every Raft address to one RPC address.
type fixedRPCAddr string

func (a fixedRPCAddr) Address(string) (string, error) { return string(a), nil }
