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

package raftauth

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func TestStreamLayer(t *testing.T) {
	t.Run("level 0 accepts a stock-transport RPC and a handshake RPC", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := newTestTransport(t, server).LocalAddr()

		require.NoError(t, preVote(newStockTransport(t), addr))
		require.Equal(t, 1, tracked(server))

		client := newTestGuard(t, 2, 1, s1)
		require.NoError(t, preVote(newTestTransport(t, client), addr))
		require.Equal(t, 1, tracked(server), "the handshake connection is not tracked")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a level-0 dialler sends plaintext and a level-1 dialler sends the handshake", func(t *testing.T) {
		for _, level := range []uint32{0, 1} {
			lis, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			require.NoError(t, lis.SetDeadline(time.Now().Add(5*time.Second)))
			client := newTestGuard(t, 2, level, s1)
			trans := newTestTransport(t, client)
			go preVote(trans, raft.ServerAddress(lis.Addr().String()))

			conn, err := lis.Accept()
			require.NoError(t, err)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			head := make([]byte, magicLen)
			_, err = io.ReadFull(conn, head)
			require.NoError(t, err)
			if level == 0 {
				require.Equal(t, byte(4), head[0], "raft's rpcRequestPreVote type byte")
				require.Equal(t, 1, tracked(client))
			} else {
				require.Equal(t, magicM1, head)
				require.Equal(t, 0, tracked(client))
			}
			conn.Close()
			lis.Close()
		}
	})

	t.Run("level 2 refuses the stock transport and accepts the handshake", func(t *testing.T) {
		server := newTestGuard(t, 2, 2, s1)
		addr := newTestTransport(t, server).LocalAddr()

		require.Error(t, preVote(newStockTransport(t), addr))
		require.Equal(t, 1.0, failures(server, portTCP, reasonLegacy))

		require.NoError(t, preVote(newTestTransport(t, newTestGuard(t, 2, 2, s1)), addr))
		require.Equal(t, 0, tracked(server))
	})

	t.Run("Raise(2) closes an open stock-transport connection", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := newTestTransport(t, server).LocalAddr()
		stock := newStockTransport(t)

		require.NoError(t, preVote(stock, addr))
		require.Equal(t, 1, tracked(server))

		server.Raise(2)
		require.Equal(t, 0, tracked(server))
		// The stock transport reuses its pooled connection, which the server closed.
		require.Error(t, preVote(stock, addr))
		require.Equal(t, 0.0, failures(server, portTCP, reasonLegacy), "no new connection was refused")
	})

	t.Run("a closed stock-transport connection is untracked", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := newTestTransport(t, server).LocalAddr()
		stock := newStockTransport(t)

		require.NoError(t, preVote(stock, addr))
		require.Equal(t, 1, tracked(server))

		// The server's raft handler closes its end when the client hangs up.
		stock.CloseStreams()
		require.Eventually(t, func() bool { return tracked(server) == 0 }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("a connection whose level check read level 1 is refused by track after Raise(2) and closed", func(t *testing.T) {
		server := newTestGuard(t, 2, 1, s1)
		levelAtCheck := make(chan uint32, 1)
		server.beforeTrack = func() {
			levelAtCheck <- server.Working()
			server.Raise(2)
		}
		addr := newTestTransport(t, server).LocalAddr()

		require.Error(t, preVote(newStockTransport(t), addr))
		require.Equal(t, uint32(1), receive(t, levelAtCheck))
		require.Equal(t, 1.0, failures(server, portTCP, reasonLegacy))
		require.Equal(t, 0, tracked(server))
	})

	t.Run("a peer that connects and sends nothing does not block another peer's accept", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := newTestTransport(t, server).LocalAddr()

		silent, err := net.Dial("tcp", string(addr))
		require.NoError(t, err)
		defer silent.Close()

		// The stock transport times out after 1 s, sooner than the silent
		// peer's 3 s handshake deadline.
		require.NoError(t, preVote(newStockTransport(t), addr))
	})

	t.Run("Accept returns no error for a refused connection", func(t *testing.T) {
		server := newTestGuard(t, 2, 2, s1)
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(server, "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer l.Close()
		type result struct {
			conn net.Conn
			err  error
		}
		accepted := make(chan result, 1)
		go func() {
			conn, err := l.Accept()
			accepted <- result{conn, err}
		}()

		legacy, err := net.Dial("tcp", l.Addr().String())
		require.NoError(t, err)
		defer legacy.Close()
		_, err = legacy.Write([]byte{0})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return failures(server, portTCP, reasonLegacy) == 1
		}, 5*time.Second, 10*time.Millisecond)

		dialer, err := newStreamLayer(newTestGuard(t, 2, 1, s1), "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer dialer.Close()
		// With no provider, testNode does not resolve, so the dial accepts it.
		dialer.ServerAddr(testNode)
		conn, err := dialer.Dial(raft.ServerAddress(l.Addr().String()), time.Second)
		require.NoError(t, err)
		defer conn.Close()

		r := receive(t, accepted)
		require.NoError(t, r.err, "Accept returned the handshake connection, not the refusal")
		r.conn.Close()
	})

	t.Run("NewTransport applies the address provider, pool size, timeout and logger", func(t *testing.T) {
		// The server holds each pre-vote until a second one arrives. So the
		// two concurrent RPCs below are in flight at once, each on its own
		// connection.
		serverLogger, _ := logrustest.NewNullLogger()
		server, err := NewTransport(newTestGuard(t, 2, 0, s1), "127.0.0.1:0", nil, nil, 2, time.Second, serverLogger)
		require.NoError(t, err)
		stop := make(chan struct{})
		t.Cleanup(func() {
			close(stop)
			server.Close()
		})
		go func() {
			for {
				var held []raft.RPC
				for len(held) < 2 {
					select {
					case rpc := <-server.Consumer():
						held = append(held, rpc)
					case <-stop:
						return
					}
				}
				for _, rpc := range held {
					rpc.Respond(&raft.RequestPreVoteResponse{Granted: true}, nil)
				}
			}
		}()

		silent, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer silent.Close()
		go func() {
			for {
				c, err := silent.Accept()
				if err != nil {
					return
				}
				go func() {
					io.Copy(io.Discard, c)
					c.Close()
				}()
			}
		}()

		logger, hook := logrustest.NewNullLogger()
		client := newTestGuard(t, 2, 0, s1)
		trans, err := NewTransport(client, "127.0.0.1:0", nil, addrProvider{"peer": server.LocalAddr()}, 1, 1500*time.Millisecond, logger)
		require.NoError(t, err)
		serveRPCs(t, trans)

		// preVote sends to server ID "peer". The provider maps that ID to the
		// server's address. With a pool of 1, the second connection is closed
		// and untracked when its RPC returns.
		votes := make(chan error, 2)
		for range 2 {
			go func() { votes <- preVote(trans, "127.0.0.1:1") }()
		}
		require.NoError(t, receive(t, votes))
		require.NoError(t, receive(t, votes))
		require.Equal(t, 1, tracked(client), "one of two connections was pooled")

		done := make(chan error, 1)
		start := time.Now()
		go func() {
			var resp raft.RequestPreVoteResponse
			done <- trans.RequestPreVote("silent", raft.ServerAddress(silent.Addr().String()), &raft.RequestPreVoteRequest{
				RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
			}, &resp)
		}()
		require.Error(t, receive(t, done))
		require.WithinRange(t, time.Now(), start.Add(1500*time.Millisecond), start.Add(4*time.Second),
			"the RPC to a silent peer ended at the 1500 ms timeout")

		// An unknown RPC type makes raft log an error on the transport's logger.
		raw, err := net.Dial("tcp", string(trans.LocalAddr()))
		require.NoError(t, err)
		defer raw.Close()
		_, err = raw.Write([]byte{0x63})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			for _, e := range hook.AllEntries() {
				if strings.Contains(e.Message, "failed to decode incoming command") {
					return true
				}
			}
			return false
		}, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("NewTransport on an unspecified bind address needs an advertise address", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		g := newTestGuard(t, 2, 0, s1)

		_, err := NewTransport(g, "0.0.0.0:0", nil, nil, 2, time.Second, logger)
		require.ErrorIs(t, err, errNotAdvertisable)

		trans, err := NewTransport(g, "0.0.0.0:0", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8300}, nil, 2, time.Second, logger)
		require.NoError(t, err)
		require.Equal(t, raft.ServerAddress("127.0.0.1:8300"), trans.LocalAddr())
		trans.Close()
	})

	t.Run("Dial works after Close", func(t *testing.T) {
		addr := newTestTransport(t, newTestGuard(t, 2, 0, s1)).LocalAddr()
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(newTestGuard(t, 2, 1, s1), "127.0.0.1:0", nil, logger)
		require.NoError(t, err)

		require.NoError(t, l.Close())
		acceptErr := make(chan error, 1)
		go func() {
			_, err := l.Accept()
			acceptErr <- err
		}()
		require.ErrorIs(t, receive(t, acceptErr), net.ErrClosed)

		l.ServerAddr(testNode)
		conn, err := l.Dial(addr, time.Second)
		require.NoError(t, err)
		conn.Close()
	})

	t.Run("a dial to node a through a relay to node b fails and b rejects it", func(t *testing.T) {
		server := newNodeGuard(t, "b", 2, 1, s1)
		relay := startRelay(t, string(newTestTransport(t, server).LocalAddr()))
		logger, _ := logrustest.NewNullLogger()
		trans, err := NewTransport(newTestGuard(t, 2, 1, s1), "127.0.0.1:0", nil,
			addrProvider{"a": raft.ServerAddress(relay)}, 2, time.Second, logger)
		require.NoError(t, err)
		serveRPCs(t, trans)

		// raft asks the stream layer, as its address provider, for a's
		// address just before it dials.
		err = preVoteTo(trans, "a", "127.0.0.1:1")
		require.ErrorIs(t, err, errWrongNode)
		require.Eventually(t, func() bool {
			return failures(server, portTCP, reasonAborted) == 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, tracked(server))
	})

	t.Run("a dial names the node whose latest address it is", func(t *testing.T) {
		// Node b moves from address old to address b. A node b holding the
		// secret listens on both.
		old := newTestTransport(t, newNodeGuard(t, "b", 2, 1, s1)).LocalAddr()
		b := newTestTransport(t, newNodeGuard(t, "b", 2, 1, s1)).LocalAddr()
		provider := addrProvider{"b": old}
		l := newTestStreamLayer(t, newTestGuard(t, 2, 1, s1), provider)

		_, err := l.ServerAddr("b")
		require.NoError(t, err)
		requireDial(t, l, old, nil)

		provider["b"] = b
		_, err = l.ServerAddr("b")
		require.NoError(t, err)
		requireDial(t, l, b, nil)
		requireDial(t, l, old, errWrongNode)
	})

	t.Run("a fallback dial names the nodes that do not resolve", func(t *testing.T) {
		b := newTestTransport(t, newNodeGuard(t, "b", 2, 1, s1)).LocalAddr()
		c := newTestTransport(t, newNodeGuard(t, "c", 2, 1, s1)).LocalAddr()
		// b does not resolve and c resolves to another address. No id
		// resolves to either listen address, so a dial to either accepts only b.
		l := newTestStreamLayer(t, newTestGuard(t, 2, 1, s1), addrProvider{"c": "127.0.0.1:1"})

		_, err := l.ServerAddr("b")
		require.Error(t, err)
		_, err = l.ServerAddr("c")
		require.NoError(t, err)
		requireDial(t, l, b, nil)
		requireDial(t, l, c, errWrongNode)
	})

	t.Run("a stale record at an address does not hide the ids that do not resolve", func(t *testing.T) {
		// C was removed from the configuration, so raft never resolves it
		// again and its record stays at X. D took X, then stopped resolving
		// while its Raft port still answers.
		x := newTestTransport(t, newNodeGuard(t, "D", 2, 1, s1)).LocalAddr()
		provider := addrProvider{"C": x}
		l := newTestStreamLayer(t, newTestGuard(t, 2, 1, s1), provider)
		_, err := l.ServerAddr("C")
		require.NoError(t, err)

		provider["D"] = x
		_, err = l.ServerAddr("D")
		require.NoError(t, err)
		delete(provider, "D")
		_, err = l.ServerAddr("D")
		require.Error(t, err)

		requireDial(t, l, x, nil)
	})

	t.Run("no resolution removes another id's record at the same address", func(t *testing.T) {
		// C resolves to X first, then D. A dial to X accepts either.
		for _, node := range []string{"C", "D"} {
			x := newTestTransport(t, newNodeGuard(t, node, 2, 1, s1)).LocalAddr()
			l := newTestStreamLayer(t, newTestGuard(t, 2, 1, s1), addrProvider{"C": x, "D": x})
			_, err := l.ServerAddr("C")
			require.NoError(t, err)
			_, err = l.ServerAddr("D")
			require.NoError(t, err)

			requireDial(t, l, x, nil)
		}
	})

	t.Run("the record lock is held across the provider call", func(t *testing.T) {
		l := newTestStreamLayer(t, newTestGuard(t, 2, 1, s1), nil)
		var lockedDuringCall bool
		l.provider = providerFunc(func(raft.ServerID) (raft.ServerAddress, error) {
			lockedDuringCall = !l.mu.TryLock()
			if !lockedDuringCall {
				l.mu.Unlock()
			}
			return "127.0.0.1:1", nil
		})

		_, err := l.ServerAddr("b")
		require.NoError(t, err)
		require.True(t, lockedDuringCall)
	})
}

type providerFunc func(raft.ServerID) (raft.ServerAddress, error)

func (f providerFunc) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	return f(id)
}

func newTestStreamLayer(t *testing.T, g *Guard, provider raft.ServerAddressProvider) *streamLayer {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	l, err := newStreamLayer(g, "127.0.0.1:0", nil, logger)
	require.NoError(t, err)
	l.provider = provider
	t.Cleanup(func() { l.Close() })
	return l
}

func requireDial(t *testing.T, l *streamLayer, address raft.ServerAddress, want error) {
	t.Helper()
	conn, err := l.Dial(address, time.Second)
	if want == nil {
		require.NoError(t, err, address)
		conn.Close()
		return
	}
	require.ErrorIs(t, err, want, address)
}

func newTestTransport(t *testing.T, g *Guard) *raft.NetworkTransport {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	trans, err := NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
	require.NoError(t, err)
	serveRPCs(t, trans)
	return trans
}

// newStockTransport returns an old peer: hashicorp/raft's own TCP transport.
func newStockTransport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 2, time.Second, io.Discard)
	require.NoError(t, err)
	serveRPCs(t, trans)
	return trans
}

// serveRPCs grants every pre-vote trans receives until the test ends, then
// closes trans.
func serveRPCs(t *testing.T, trans *raft.NetworkTransport) {
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		trans.Close()
	})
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

// addrProvider maps server IDs to addresses.
type addrProvider map[raft.ServerID]raft.ServerAddress

func (p addrProvider) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	if addr, ok := p[id]; ok {
		return addr, nil
	}
	return "", errors.New("unknown server")
}

// preVote sends a pre-vote to the server id testNode at target.
func preVote(trans *raft.NetworkTransport, target raft.ServerAddress) error {
	return preVoteTo(trans, testNode, target)
}

func preVoteTo(trans *raft.NetworkTransport, id raft.ServerID, target raft.ServerAddress) error {
	var resp raft.RequestPreVoteResponse
	err := trans.RequestPreVote(id, target, &raft.RequestPreVoteRequest{
		RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax},
		Term:      1,
	}, &resp)
	if err == nil && !resp.Granted {
		return io.ErrUnexpectedEOF
	}
	return err
}
