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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestStreamLayer(t *testing.T) {
	t.Run("a layer that does not enforce accepts a stock-transport RPC and a TLS RPC", func(t *testing.T) {
		trans, server, hook := newHookedTransport(t, testNode, s1)
		addr := trans.LocalAddr()

		require.NoError(t, preVote(newStockTransport(t), addr))
		require.Equal(t, 1, tracked(server))
		require.Equal(t, 1.0, plaintext(server, portTCP))
		require.Equal(t, 0.0, plaintext(server, portRPC))
		require.Empty(t, entriesAbove(hook, logrus.DebugLevel), "accepting the stock transport logs nothing above Debug")

		client := newTestGuard(t, false, s1)
		require.NoError(t, preVote(newTestTransport(t, client), addr))
		require.Equal(t, 1, tracked(server), "the TLS connection is not tracked")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a layer with the secret starts TLS whether or not it enforces", func(t *testing.T) {
		for _, enforce := range []bool{true, false} {
			require.Equal(t, byte(recordTypeHandshake), firstByteDialled(t, newTestGuard(t, enforce, s1)), "enforce %t", enforce)
		}
	})

	t.Run("a layer with the secret that does not enforce reaches a stock-transport peer by redialling in plaintext after the peer closes", func(t *testing.T) {
		stock, stockLog := newLoggedStockTransport(t)
		client, hook := newLoggedGuard(t, false, s1)

		require.NoError(t, preVote(newTestTransport(t, client), stock.LocalAddr()))
		require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
		require.Equal(t, 1.0, plaintext(client, portTCP))
		require.Equal(t, 0.0, plaintext(client, portRPC))
		require.Contains(t, stockLog.String(), "unknown rpc type 22", "the stock peer rejected the ClientHello")
		requireOneDebugFallback(t, hook)
	})

	t.Run("a layer with the secret that does not enforce redials in plaintext after the peer resets the connection", func(t *testing.T) {
		lis, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		defer lis.Close()
		redials := make(chan string, 1)
		go func() {
			first, err := lis.AcceptTCP()
			if err != nil {
				return
			}
			// Reading one byte shows the dialler's ClientHello write has
			// completed. A zero linger makes Close send RST, not FIN.
			first.Read(make([]byte, 1))
			first.SetLinger(0)
			first.Close()
			redial, err := lis.Accept()
			if err != nil {
				return
			}
			defer redial.Close()
			redials <- redial.RemoteAddr().String()
		}()
		client, hook := newLoggedGuard(t, false, s1)
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(client, "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer l.Close()

		conn, err := l.Dial(raft.ServerAddress(lis.Addr().String()), 5*time.Second)
		require.NoError(t, err)
		defer conn.Close()
		require.Equal(t, conn.LocalAddr().String(), receive(t, redials), "the returned connection is the plaintext redial")
		require.Equal(t, 1, tracked(client))
		line := requireOneDebugFallback(t, hook)
		require.Contains(t, line.Message, syscall.ECONNRESET.Error(), "the dialler's handshake read saw the reset")
	})

	t.Run("layers that do not enforce and hold different secrets reach each other in plaintext both ways, and each dialler logs one Warn", func(t *testing.T) {
		a, aGuard, aLog := newHookedTransport(t, "a", s1)
		b, bGuard, bLog := newHookedTransport(t, "b", s2)

		require.NoError(t, preVote(a, b.LocalAddr()))
		require.NoError(t, preVote(b, a.LocalAddr()))
		require.Equal(t, 2, tracked(aGuard), "a's redial and b's redial to a are tracked")
		require.Equal(t, 2, tracked(bGuard))

		for name, hook := range map[string]*logrustest.Hook{"a": aLog, "b": bLog} {
			var fallbacks []*logrus.Entry
			for _, e := range hook.AllEntries() {
				if e.Data["action"] == "raft_auth_fallback" && e.Level == logrus.WarnLevel {
					fallbacks = append(fallbacks, e)
				}
			}
			require.Len(t, fallbacks, 1, name)
			require.Equal(t, portTCP.label, fallbacks[0].Data["port"], name)
			require.Contains(t, fallbacks[0].Message, "certificate signed by unknown authority", name)
		}
	})

	t.Run("a layer with the secret that does not enforce, whose peer answers the ClientHello with bytes that are not TLS returns an error and does not redial", func(t *testing.T) {
		addr, accepted := startReplyServer(t, []byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
		client := newTestGuard(t, false, s1)
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(client, "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer l.Close()

		_, err = l.Dial(raft.ServerAddress(addr), 5*time.Second)
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, err, &notTLS)
		require.Equal(t, 0, tracked(client))
		// A redial would connect before Dial returns. So if one happened, the
		// listener would accept it ahead of this later connection.
		later, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer later.Close()
		receive(t, accepted)
		require.Equal(t, later.LocalAddr().String(), receive(t, accepted), "the listener accepted no redial")
	})

	t.Run("a layer with the secret that does not enforce, whose peer starts a TLS reply and then closes returns an error and does not redial", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		accepted := make(chan string, 3)
		go func() {
			for {
				c, err := lis.Accept()
				if err != nil {
					return
				}
				accepted <- c.RemoteAddr().String()
				// Read the whole ClientHello record first, so the close
				// that follows the partial reply is not a reset.
				hdr := make([]byte, 5)
				if _, err := io.ReadFull(c, hdr); err == nil {
					io.CopyN(io.Discard, c, int64(hdr[3])<<8|int64(hdr[4]))
					c.Write([]byte{0x16, 0x03})
				}
				c.Close()
			}
		}()
		client := newTestGuard(t, false, s1)
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(client, "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer l.Close()

		_, err = l.Dial(raft.ServerAddress(lis.Addr().String()), 5*time.Second)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 0, tracked(client))
		later, err := net.Dial("tcp", lis.Addr().String())
		require.NoError(t, err)
		defer later.Close()
		receive(t, accepted)
		require.Equal(t, later.LocalAddr().String(), receive(t, accepted), "the listener accepted no redial")
	})

	t.Run("under enforcement, the layer refuses the stock transport and accepts TLS", func(t *testing.T) {
		server := newTestGuard(t, true, s1)
		addr := newTestTransport(t, server).LocalAddr()

		require.Error(t, preVote(newStockTransport(t), addr))
		require.Equal(t, 1.0, failures(server, portTCP, reasonLegacy))

		require.NoError(t, preVote(newTestTransport(t, newTestGuard(t, true, s1)), addr))
		require.Equal(t, 0, tracked(server))
	})

	t.Run("under enforcement, dials to a stock-transport peer and to a peer holding another secret fail with no plaintext redial", func(t *testing.T) {
		client := newTestGuard(t, true, s1)
		trans := newTestTransport(t, client)
		stock := newStockTransport(t)
		other := newTestTransport(t, newTestGuard(t, false, s2))

		require.Error(t, preVote(trans, stock.LocalAddr()))
		require.Error(t, preVote(trans, other.LocalAddr()), "the peer accepts plaintext, so only a redial would succeed")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("turning enforcement on closes an open stock-transport connection", func(t *testing.T) {
		server, enforce := newSwitchGuard(t, false, s1)
		addr := newTestTransport(t, server).LocalAddr()
		stock := newStockTransport(t)

		require.NoError(t, preVote(stock, addr))
		require.Equal(t, 1, tracked(server))

		require.NoError(t, enforce.SetValue(true))
		server.ApplyEnforcementSetting()
		require.Equal(t, 0, tracked(server))
		// The stock transport reuses its pooled connection, which the server closed.
		require.Error(t, preVote(stock, addr))
		require.Equal(t, 0.0, failures(server, portTCP, reasonLegacy), "no new connection was refused")
	})

	t.Run("a closed stock-transport connection is untracked", func(t *testing.T) {
		server := newTestGuard(t, false, s1)
		addr := newTestTransport(t, server).LocalAddr()
		stock := newStockTransport(t)

		require.NoError(t, preVote(stock, addr))
		require.Equal(t, 1, tracked(server))

		// The server's raft handler closes its end when the client hangs up.
		stock.CloseStreams()
		require.Eventually(t, func() bool { return tracked(server) == 0 }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("a peer that connects and sends nothing does not block another peer's accept", func(t *testing.T) {
		server := newTestGuard(t, false, s1)
		addr := newTestTransport(t, server).LocalAddr()

		silent, err := net.Dial("tcp", string(addr))
		require.NoError(t, err)
		defer silent.Close()

		// The stock transport times out after 1 s, sooner than the silent
		// peer's 3 s deadline.
		require.NoError(t, preVote(newStockTransport(t), addr))
	})

	t.Run("Accept returns no error for a refused connection", func(t *testing.T) {
		server := newTestGuard(t, true, s1)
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

		dialer, err := newStreamLayer(newTestGuard(t, false, s1), "127.0.0.1:0", nil, logger)
		require.NoError(t, err)
		defer dialer.Close()
		conn, err := dialer.Dial(raft.ServerAddress(l.Addr().String()), time.Second)
		require.NoError(t, err)
		defer conn.Close()

		r := receive(t, accepted)
		require.NoError(t, r.err, "Accept returned the TLS connection, not the refusal")
		r.conn.Close()
	})

	t.Run("the acceptor closes a connection whose TLS handshake failed", func(t *testing.T) {
		// The stream layer does not close a connection the guard refused.
		// So any close the dialler sees comes from the guard.
		server := newTestGuard(t, true, s1)
		addr := newTestTransport(t, server).LocalAddr()

		raw, err := net.Dial("tcp", string(addr))
		require.NoError(t, err)
		defer raw.Close()
		err = handshakeTLS(context.Background(), tls.Client(raw, clientConfig(t, newTestGuard(t, true, s2))))
		require.ErrorAs(t, err, &x509.UnknownAuthorityError{})

		require.NoError(t, raw.SetReadDeadline(time.Now().Add(2*time.Second)))
		_, err = io.Copy(io.Discard, raw)
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the acceptor left the connection open")
		require.Equal(t, 1.0, failures(server, portTCP, reasonTLS))
	})

	t.Run("NewTransport applies the address provider, pool size, timeout and logger", func(t *testing.T) {
		// The server holds each pre-vote until a second one arrives. So the
		// two concurrent RPCs below are in flight at once, each on its own
		// connection.
		server, err := raft.NewTCPTransport("127.0.0.1:0", nil, 2, time.Second, io.Discard)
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

		// The client falls back to plaintext against raft's own transport, so
		// the guard tracks each connection it holds.
		logger, hook := logrustest.NewNullLogger()
		client := newTestGuard(t, false, s1)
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
		// The TLS handshake to the silent peer ends at HandshakeTimeout unless
		// the transport's timeout ends it first. The 1.5 s gap between the two
		// leaves room for a loaded machine under -race. Load can cause a false
		// failure here, never a false pass.
		require.WithinRange(t, time.Now(), start.Add(1500*time.Millisecond), start.Add(HandshakeTimeout),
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
		g := newTestGuard(t, false, s1)

		_, err := NewTransport(g, "0.0.0.0:0", nil, nil, 2, time.Second, logger)
		require.ErrorIs(t, err, errNotAdvertisable)

		trans, err := NewTransport(g, "0.0.0.0:0", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8300}, nil, 2, time.Second, logger)
		require.NoError(t, err)
		require.Equal(t, raft.ServerAddress("127.0.0.1:8300"), trans.LocalAddr())
		trans.Close()
	})

	t.Run("NewTransport refuses a guard with no secret before it binds", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		g := newTestGuard(t, false, "")
		// A bind to a port in use fails. So errNoSecret for that address shows
		// the refusal comes before the bind.
		busy := listenLocal(t)
		defer busy.Close()

		for _, bindAddr := range []string{"127.0.0.1:0", busy.Addr().String()} {
			trans, err := NewTransport(g, bindAddr, nil, nil, 2, time.Second, logger)
			require.ErrorIs(t, err, errNoSecret, bindAddr)
			require.Nil(t, trans, bindAddr)
		}
	})

	t.Run("Dial works after Close", func(t *testing.T) {
		addr := newTestTransport(t, newTestGuard(t, false, s1)).LocalAddr()
		logger, _ := logrustest.NewNullLogger()
		l, err := newStreamLayer(newTestGuard(t, false, s1), "127.0.0.1:0", nil, logger)
		require.NoError(t, err)

		require.NoError(t, l.Close())
		acceptErr := make(chan error, 1)
		go func() {
			_, err := l.Accept()
			acceptErr <- err
		}()
		require.ErrorIs(t, receive(t, acceptErr), net.ErrClosed)

		conn, err := l.Dial(addr, time.Second)
		require.NoError(t, err)
		require.IsType(t, &tls.Conn{}, conn)
		conn.Close()
	})

	t.Run("a layer with the secret dials through a TCP relay to a layer holding the secret under another node id", func(t *testing.T) {
		logger, _ := logrustest.NewNullLogger()
		server, err := NewTransport(newNodeGuard(t, "b", false, s1), "127.0.0.1:0", nil, nil, 2, time.Second, logger)
		require.NoError(t, err)
		heard := serveRPCs(t, server)
		target := string(server.LocalAddr())

		// The server does not enforce, so it accepts plaintext. A dial from
		// raft's own transport shows that the relay sees the marker on a
		// plaintext connection.
		plain := startRelay(t, target, false)
		require.NoError(t, preVoteWithID(newStockTransport(t), raft.ServerAddress(plain.addr), marker))
		require.True(t, plain.saw(t, marker))

		relayed := startRelay(t, target, false)
		require.NoError(t, preVoteWithID(newTestTransport(t, newNodeGuard(t, "a", false, s1)), raft.ServerAddress(relayed.addr), marker))
		require.False(t, relayed.saw(t, marker))
		require.Equal(t, []string{marker, marker}, heard.ids(), "the server read the marker of both RPCs")

		tampering := startRelay(t, target, true)
		require.Error(t, preVoteWithID(newTestTransport(t, newNodeGuard(t, "a", false, s1)), raft.ServerAddress(tampering.addr), marker))
		require.Len(t, heard.ids(), 2, "no RPC crossed the tampering relay")
	})
}

func newTestTransport(t *testing.T, g *Guard) *raft.NetworkTransport {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	trans, err := NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
	require.NoError(t, err)
	serveRPCs(t, trans)
	return trans
}

// newHookedTransport returns a transport for node nodeID and its guard. The
// guard holds secret and does not enforce. The guard and the transport log to
// one logger at Debug, which the returned hook records.
func newHookedTransport(t *testing.T, nodeID, secret string) (*raft.NetworkTransport, *Guard, *logrustest.Hook) {
	t.Helper()
	logger, hook := logrustest.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	g := NewGuard(secret, runtime.NewDynamicValue(false), nodeID, prometheus.NewPedanticRegistry(), logger)
	trans, err := NewTransport(g, "127.0.0.1:0", nil, nil, 2, time.Second, logger)
	require.NoError(t, err)
	serveRPCs(t, trans)
	return trans, g, hook
}

// newStockTransport returns an old peer: hashicorp/raft's own TCP transport.
func newStockTransport(t *testing.T) *raft.NetworkTransport {
	t.Helper()
	trans, _ := newLoggedStockTransport(t)
	return trans
}

// newLoggedStockTransport works like newStockTransport, and also returns the
// buffer the transport logs to.
func newLoggedStockTransport(t *testing.T) (*raft.NetworkTransport, *syncBuffer) {
	t.Helper()
	out := &syncBuffer{}
	trans, err := raft.NewTCPTransport("127.0.0.1:0", nil, 2, time.Second, out)
	require.NoError(t, err)
	serveRPCs(t, trans)
	return trans, out
}

// syncBuffer is a bytes.Buffer that is safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// firstByteDialled has a transport on g send a pre-vote to a local listener
// and returns the first byte the listener reads.
func firstByteDialled(t *testing.T, g *Guard) byte {
	t.Helper()
	lis, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer lis.Close()
	require.NoError(t, lis.SetDeadline(time.Now().Add(5*time.Second)))
	trans := newTestTransport(t, g)
	go preVote(trans, raft.ServerAddress(lis.Addr().String()))

	conn, err := lis.Accept()
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	head := make([]byte, 1)
	_, err = io.ReadFull(conn, head)
	require.NoError(t, err)
	return head[0]
}

// requireOneDebugFallback checks that h recorded exactly one
// raft_auth_fallback line, at Debug and for port raft-tcp, and nothing above
// Debug. It returns the line.
func requireOneDebugFallback(t *testing.T, h *logrustest.Hook) *logrus.Entry {
	t.Helper()
	require.Empty(t, entriesAbove(h, logrus.DebugLevel), "nothing above Debug")
	lines := fallbacks(h)
	require.Len(t, lines, 1)
	require.Equal(t, logrus.DebugLevel, lines[0].Level)
	require.Equal(t, portTCP.label, lines[0].Data["port"])
	return lines[0]
}

// entriesAbove returns the entries h recorded above level, that is, at a
// more severe level.
func entriesAbove(h *logrustest.Hook, level logrus.Level) []*logrus.Entry {
	var out []*logrus.Entry
	for _, e := range h.AllEntries() {
		if e.Level < level {
			out = append(out, e)
		}
	}
	return out
}

func hasAction(h *logrustest.Hook, level logrus.Level, action string) bool {
	for _, e := range h.AllEntries() {
		if e.Level == level && e.Data["action"] == action {
			return true
		}
	}
	return false
}

// rpcIDs records the RPC header ID of every pre-vote a transport received.
type rpcIDs struct {
	mu   sync.Mutex
	seen []string
}

func (r *rpcIDs) ids() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.seen...)
}

// serveRPCs grants every pre-vote trans receives until the test ends, then
// closes trans. It records the header ID of each pre-vote.
func serveRPCs(t *testing.T, trans *raft.NetworkTransport) *rpcIDs {
	heard := &rpcIDs{}
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		trans.Close()
	})
	go func() {
		for {
			select {
			case rpc := <-trans.Consumer():
				if req, ok := rpc.Command.(*raft.RequestPreVoteRequest); ok && len(req.ID) > 0 {
					heard.mu.Lock()
					heard.seen = append(heard.seen, string(req.ID))
					heard.mu.Unlock()
				}
				rpc.Respond(&raft.RequestPreVoteResponse{Granted: true}, nil)
			case <-done:
				return
			}
		}
	}()
	return heard
}

type addrProvider map[raft.ServerID]raft.ServerAddress

func (p addrProvider) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	if addr, ok := p[id]; ok {
		return addr, nil
	}
	return "", errors.New("unknown server")
}

// preVote sends a pre-vote to the server id testNode at target.
func preVote(trans *raft.NetworkTransport, target raft.ServerAddress) error {
	return preVoteWithID(trans, target, "")
}

// preVoteWithID sends a pre-vote whose RPC header carries id.
func preVoteWithID(trans *raft.NetworkTransport, target raft.ServerAddress, id string) error {
	var resp raft.RequestPreVoteResponse
	err := trans.RequestPreVote(testNode, target, &raft.RequestPreVoteRequest{
		RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte(id)},
		Term:      1,
	}, &resp)
	if err == nil && !resp.Granted {
		return io.ErrUnexpectedEOF
	}
	return err
}
