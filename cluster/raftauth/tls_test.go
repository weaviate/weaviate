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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

const (
	s1 = "first-raft-auth-secret-0123456789abcdef"
	s2 = "second-raft-auth-secret-0123456789abcdef"
)

func TestTLS(t *testing.T) {
	// Each port's client offers protos and negotiates want.
	ports := []struct {
		port   port
		protos []string
		want   string
	}{
		{portTCP, nil, ""},
		{portRPC, []string{alpnH2}, alpnH2},
	}

	t.Run("two guards with the same secret connect over TLS with each port's configs", func(t *testing.T) {
		for _, p := range ports {
			server := newNodeGuard(t, "a", 0, s1)
			var cs, ss tls.ConnectionState
			dialErr, accErr := pipe(exchangeTLS(clientConfig(t, newNodeGuard(t, "b", 0, s1), p.protos...), &cs),
				acceptAndAck(server, p.port, &ss))
			require.NoError(t, dialErr, p.port.label)
			require.NoError(t, accErr, p.port.label)
			require.Equal(t, uint16(tls.VersionTLS13), cs.Version, p.port.label)
			require.Equal(t, p.want, cs.NegotiatedProtocol, p.port.label)
			require.Equal(t, p.want, ss.NegotiatedProtocol, p.port.label)
			require.Equal(t, 0, tracked(server), p.port.label)
		}
	})

	t.Run("a wrong secret fails on both ends", func(t *testing.T) {
		for _, p := range ports {
			server := newTestGuard(t, 0, s1)
			dialErr, accErr := pipe(exchangeTLS(clientConfig(t, newTestGuard(t, 0, s2), p.protos...), nil),
				acceptAndAck(server, p.port, nil))
			require.ErrorAs(t, dialErr, &x509.UnknownAuthorityError{}, p.port.label)
			require.Error(t, accErr, p.port.label)
			require.Equal(t, 1.0, failures(server, p.port, reasonTLS), p.port.label)
		}
	})

	t.Run("a server refuses a client that accepts any server certificate and holds none under the authority", func(t *testing.T) {
		other := newTestGuard(t, 0, s2)
		for name, certs := range map[string][]tls.Certificate{
			"no certificate":                     nil,
			"a certificate of another authority": {*other.cert},
		} {
			for _, p := range ports {
				server := newTestGuard(t, 0, s1)
				trustsAny := &tls.Config{
					MinVersion:         tls.VersionTLS13,
					InsecureSkipVerify: true,
					Certificates:       certs,
					NextProtos:         p.protos,
				}
				dialErr, accErr := pipe(exchangeTLS(trustsAny, nil), acceptAndAck(server, p.port, nil))
				require.Error(t, dialErr, "%s on %s: the client never reads the ack", name, p.port.label)
				require.Error(t, accErr, "%s on %s", name, p.port.label)
				require.Equal(t, 1.0, failures(server, p.port, reasonTLS), "%s on %s", name, p.port.label)
			}
		}
	})

	t.Run("a server's rejection line cuts the handshake error at maxFallbackErrLen bytes when the client offers many long protocol names", func(t *testing.T) {
		server, hook := newLoggedGuard(t, 0, s1)
		var protos []string
		for i := range 40 {
			protos = append(protos, strings.Repeat("x", 200+i))
		}
		manyProtos := &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, NextProtos: protos}
		_, accErr := pipe(exchangeTLS(manyProtos, nil), acceptAndAck(server, portRPC, nil))
		require.Greater(t, len(accErr.Error()), maxFallbackErrLen, "the handshake error lists the names")
		lines := entriesAt(hook, logrus.WarnLevel)
		require.Len(t, lines, 1)
		const prefix = "raft auth: rejected connection: "
		require.Len(t, lines[0].Message, len(prefix)+maxFallbackErrLen+len("..."))
	})

	t.Run("a client refuses a server whose certificate is issued under another authority", func(t *testing.T) {
		// The server accepts any client and asks for no certificate, so only
		// the client's check can fail the handshake.
		other := newTestGuard(t, 0, s2)
		anyClient := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{*other.cert}}
		dialErr, accErr := pipe(handshakeWith(clientConfig(t, newTestGuard(t, 0, s1)), nil), func(c net.Conn) error {
			return tls.Server(c, anyClient).Handshake()
		})
		require.ErrorAs(t, dialErr, &x509.UnknownAuthorityError{})
		require.Error(t, accErr, "the client aborted the handshake")
	})

	t.Run("every certificate is valid from 2000-01-01 to 9999-12-31 UTC, and the server config turns session tickets off", func(t *testing.T) {
		for _, p := range ports {
			// The client asks for tickets and stores any it gets. It reads the
			// server's ack, so it has processed every message the server sent
			// before the ack.
			tickets := &ticketCache{}
			cfg := clientConfig(t, newNodeGuard(t, "b", 0, s1), p.protos...)
			cfg.SessionTicketsDisabled = false
			cfg.ClientSessionCache = tickets

			var cs, ss tls.ConnectionState
			dialErr, accErr := pipe(exchangeTLS(cfg, &cs), acceptAndAck(newNodeGuard(t, "a", 0, s1), p.port, &ss))
			require.NoError(t, dialErr, p.port.label)
			require.NoError(t, accErr, p.port.label)
			require.Zero(t, tickets.stored, "%s: the server issued a session ticket", p.port.label)

			// The chain holds the server's certificate and the authority.
			require.NotEmpty(t, cs.VerifiedChains, p.port.label)
			require.NotEmpty(t, ss.PeerCertificates, p.port.label)
			certs := append(cs.VerifiedChains[0], ss.PeerCertificates[0])
			require.Len(t, certs, 3)
			for _, c := range certs {
				require.Equal(t, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), c.NotBefore, c.Subject)
				require.Equal(t, time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC), c.NotAfter, c.Subject)
			}
		}
	})

	t.Run("the node certificate names the node id and DNS name weaviate-raft for server and client auth, and the authority is a certificate-signing CA with serial 1", func(t *testing.T) {
		var cs, ss tls.ConnectionState
		dialErr, accErr := pipe(exchangeTLS(clientConfig(t, newNodeGuard(t, "b", 0, s1)), &cs),
			acceptAndAck(newNodeGuard(t, "a", 0, s1), portTCP, &ss))
		require.NoError(t, dialErr)
		require.NoError(t, accErr)
		require.NotEmpty(t, cs.PeerCertificates)
		require.NotEmpty(t, ss.PeerCertificates)
		require.NotEmpty(t, cs.VerifiedChains)
		require.Len(t, cs.VerifiedChains[0], 2)

		for want, c := range map[string]*x509.Certificate{"a": cs.PeerCertificates[0], "b": ss.PeerCertificates[0]} {
			require.Equal(t, want, c.Subject.CommonName)
			require.Equal(t, []string{"weaviate-raft"}, c.DNSNames)
			require.ElementsMatch(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, c.ExtKeyUsage)
		}
		ca := cs.VerifiedChains[0][1]
		require.True(t, ca.IsCA)
		require.Equal(t, int64(1), ca.SerialNumber.Int64())
		require.Equal(t, x509.KeyUsageCertSign, ca.KeyUsage)
	})

	t.Run("a non-TLS reply, such as an HTTP/2 SETTINGS frame, surfaces as a tls.RecordHeaderError with Conn set", func(t *testing.T) {
		dialErr, _ := pipe(handshakeWith(clientConfig(t, newTestGuard(t, 0, s1), alpnH2), nil), replySettings)
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, dialErr, &notTLS)
		require.NotNil(t, notTLS.Conn)
	})

	t.Run("handshakeTLS bounds the handshake by a 3-second deadline and clears it afterwards", func(t *testing.T) {
		var dc, ac deadlineConn
		start := time.Now()
		dialErr, accErr := pipe(withDeadlines(&dc, handshakeWith(clientConfig(t, newTestGuard(t, 0, s1)), nil)),
			withDeadlines(&ac, acceptWith(newTestGuard(t, 0, s1), portTCP)))
		end := time.Now()
		require.NoError(t, dialErr)
		require.NoError(t, accErr)
		for name, d := range map[string]*deadlineConn{"client": &dc, "server": &ac} {
			require.GreaterOrEqual(t, len(d.deadlines), 2, name)
			for _, at := range d.deadlines[:len(d.deadlines)-1] {
				require.WithinRange(t, at, start.Add(handshakeTimeout), end.Add(handshakeTimeout), name)
			}
			require.True(t, d.deadlines[len(d.deadlines)-1].IsZero(), "%s: the last deadline is cleared", name)
		}
	})

	t.Run("no error text contains unexpected command", func(t *testing.T) {
		cfg := clientConfig(t, newTestGuard(t, 0, s1))
		client := handshakeWith(cfg, nil)
		for _, tc := range []struct {
			name string
			dial func(net.Conn) error
			acc  func(net.Conn) error
			// fromAcceptor selects which end's error the row checks.
			fromAcceptor bool
		}{
			{name: "dialler holds no secret", dial: dialWithGuard(newTestGuard(t, 0, "")), acc: discard},
			{name: "acceptor closes before its reply", dial: client, acc: func(net.Conn) error { return nil }},
			{name: "acceptor does not speak TLS", dial: client, acc: replySettings},
			{name: "acceptor holds another secret", dial: client, acc: acceptWith(newTestGuard(t, 0, s2), portTCP)},
			{
				name: "acceptor sends nothing",
				dial: func(c net.Conn) error {
					ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
					defer cancel()
					return handshakeTLS(ctx, tls.Client(c, cfg))
				},
				acc: discard,
			},
			{name: "acceptor holds no secret", dial: client, acc: acceptWith(newTestGuard(t, 0, ""), portTCP), fromAcceptor: true},
			{name: "dialler holds another secret", dial: dialWithGuard(newTestGuard(t, 0, s2)), acc: acceptWith(newTestGuard(t, 0, s1), portRPC), fromAcceptor: true},
			{name: "dialler closes before its first byte", dial: func(net.Conn) error { return nil }, acc: acceptWith(newTestGuard(t, 0, s1), portTCP), fromAcceptor: true},
			{
				name:         "dialler closes inside its ClientHello",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte{recordTypeHandshake, 3, 1}); return err },
				acc:          acceptWith(newTestGuard(t, 0, s1), portTCP),
				fromAcceptor: true,
			},
			{name: "dialler sends nothing", dial: discard, acc: acceptWith(newTestGuard(t, 0, s1), portTCP), fromAcceptor: true},
			{
				name:         "dialler skips TLS under enforcement",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
				acc:          acceptWith(newTestGuard(t, 1, s1), portTCP),
				fromAcceptor: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dialErr, accErr := pipe(tc.dial, tc.acc)
				err := dialErr
				if tc.fromAcceptor {
					err = accErr
				}
				require.Error(t, err)
				require.NotContains(t, err.Error(), "unexpected command")
			})
		}
	})
}

// testNode is the node id of every guard from newTestGuard.
const testNode = "peer"

// marker is a string a test sends inside a request, to look for it in the
// bytes a relay forwards.
const marker = "raft-auth-relay-marker-5d2e9c"

// newTestGuard returns a guard for node testNode holding secret, with its
// agreed level seeded to level and enforcement not disabled.
func newTestGuard(t *testing.T, level uint32, secret string) *Guard {
	t.Helper()
	return newNodeGuard(t, testNode, level, secret)
}

func newNodeGuard(t *testing.T, nodeID string, level uint32, secret string) *Guard {
	t.Helper()
	g, _ := newSettingGuard(t, nodeID, nil, level, secret)
	return g
}

// newLoggedGuard works like newTestGuard, and also returns a hook that records
// the guard's log entries at Debug and above.
func newLoggedGuard(t *testing.T, level uint32, secret string) (*Guard, *logrustest.Hook) {
	t.Helper()
	return newSettingGuard(t, testNode, nil, level, secret)
}

// newSettingGuard returns a guard for node nodeID holding secret, with its
// agreed level seeded to level. The guard reads disableEnforcement as its
// setting. It also returns a hook that records the guard's log entries at
// Debug and above.
func newSettingGuard(t *testing.T, nodeID string, disableEnforcement *runtime.DynamicValue[bool], level uint32, secret string) (*Guard, *logrustest.Hook) {
	t.Helper()
	logger, hook := logrustest.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	g := NewGuard(secret, disableEnforcement, nodeID, prometheus.NewPedanticRegistry(), logger)
	g.Seed(level)
	return g, hook
}

// notEnforcing lists the two states in which a node holding the secret does
// not enforce.
var notEnforcing = []nodeState{
	{name: "before enforcement"},
	{name: "with enforcement disabled at agreed level 1", level: 1, disable: true},
}

type nodeState struct {
	name    string
	level   uint32
	disable bool
}

// guard returns a guard for node testNode in state s, holding secret, and a
// hook that records its log entries at Debug and above.
func (s nodeState) guard(t *testing.T, secret string) (*Guard, *logrustest.Hook) {
	t.Helper()
	return newSettingGuard(t, testNode, runtime.NewDynamicValue(s.disable), s.level, secret)
}

// newDisabledGuard returns a guard for node testNode holding secret, with its
// agreed level seeded to level and enforcement disabled. It also returns the
// setting the guard reads.
func newDisabledGuard(t *testing.T, level uint32, secret string) (*Guard, *runtime.DynamicValue[bool]) {
	t.Helper()
	disable := runtime.NewDynamicValue(true)
	g, _ := newSettingGuard(t, testNode, disable, level, secret)
	return g, disable
}

func failures(g *Guard, p port, reason string) float64 {
	return testutil.ToFloat64(g.failures.WithLabelValues(p.label, reason))
}

func tracked(g *Guard) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.conns)
}

// clientConfig returns g's TLS client config offering nextProtos.
func clientConfig(t *testing.T, g *Guard, nextProtos ...string) *tls.Config {
	t.Helper()
	cfg, err := g.clientConfig(nextProtos...)
	require.NoError(t, err)
	return cfg
}

var errPipeStalled = errors.New("pipe: dial and acc did not both return within 10 s")

// pipe runs dial and acc on the two ends of a local TCP connection and closes
// each end when its function returns. If either is still running after 10 s,
// it closes both ends and returns errPipeStalled for both.
func pipe(dial, acc func(net.Conn) error) (dialErr, accErr error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err, err
	}
	defer lis.Close()
	dc, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		return err, err
	}
	ac, err := lis.Accept()
	if err != nil {
		dc.Close()
		return err, err
	}
	var stalled atomic.Bool
	watchdog := time.AfterFunc(10*time.Second, func() {
		stalled.Store(true)
		dc.Close()
		ac.Close()
	})
	defer watchdog.Stop()
	done := make(chan error, 1)
	go func() {
		err := acc(ac)
		ac.Close()
		done <- err
	}()
	dialErr = dial(dc)
	dc.Close()
	accErr = <-done
	if stalled.Load() {
		return errPipeStalled, errPipeStalled
	}
	return dialErr, accErr
}

// receive returns the next value on ch. It fails t if none arrives within 5 s.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("no value received within 5 s")
		panic("unreachable")
	}
}

// handshakeWith runs the TLS client handshake with cfg. If state is not nil,
// it stores the connection state there.
func handshakeWith(cfg *tls.Config, state *tls.ConnectionState) func(net.Conn) error {
	return func(c net.Conn) error {
		tc := tls.Client(c, cfg)
		if err := handshakeTLS(context.Background(), tc); err != nil {
			return err
		}
		if state != nil {
			*state = tc.ConnectionState()
		}
		return nil
	}
}

// exchangeTLS does what handshakeWith does, then reads the ack acceptAndAck
// writes. A TLS 1.3 client's handshake returns before the server has checked
// the client's certificate, so only the read shows the server accepted it.
func exchangeTLS(cfg *tls.Config, state *tls.ConnectionState) func(net.Conn) error {
	return func(c net.Conn) error {
		tc := tls.Client(c, cfg)
		if err := handshakeTLS(context.Background(), tc); err != nil {
			return err
		}
		got := make([]byte, len(ack))
		if _, err := io.ReadFull(tc, got); err != nil {
			return err
		}
		if state != nil {
			*state = tc.ConnectionState()
		}
		return nil
	}
}

// dialWithGuard runs the TLS client handshake with g's client config.
func dialWithGuard(g *Guard) func(net.Conn) error {
	return func(c net.Conn) error {
		cfg, err := g.clientConfig()
		if err != nil {
			return err
		}
		return handshakeWith(cfg, nil)(c)
	}
}

const ack = "ack"

func acceptWith(g *Guard, p port) func(net.Conn) error {
	return func(c net.Conn) error {
		_, err := g.accept(c, p)
		return err
	}
}

// acceptAndAck runs g's acceptor for port p and writes ack on the connection
// it hands on. If state is not nil and the connection is TLS, it stores the
// connection state there.
func acceptAndAck(g *Guard, p port, state *tls.ConnectionState) func(net.Conn) error {
	return func(c net.Conn) error {
		conn, err := g.accept(c, p)
		if err != nil {
			return err
		}
		if tc, ok := conn.(*tls.Conn); ok && state != nil {
			*state = tc.ConnectionState()
		}
		_, err = conn.Write([]byte(ack))
		return err
	}
}

// deadlineConn records every deadline set on it.
type deadlineConn struct {
	net.Conn
	deadlines []time.Time
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.deadlines = append(c.deadlines, t)
	return c.Conn.SetDeadline(t)
}

// withDeadlines runs f on the connection wrapped in d.
func withDeadlines(d *deadlineConn, f func(net.Conn) error) func(net.Conn) error {
	return func(c net.Conn) error {
		d.Conn = c
		return f(d)
	}
}

func discard(c net.Conn) error {
	io.Copy(io.Discard, c)
	return nil
}

// replySettings acts as an old grpc server: it sends an HTTP/2 SETTINGS
// frame before it reads anything.
func replySettings(c net.Conn) error {
	_, err := c.Write([]byte{0, 0, 0, 4, 0, 0, 0, 0, 0})
	return err
}

// relay listens on addr. It forwards each connection it accepts to a new
// connection to a target, byte for byte in both directions, and records
// every byte it forwards.
type relay struct {
	addr string
	// flip makes the relay invert one byte on each connection: the last byte
	// of the first chunk the client sends after the server has spoken.
	flip bool

	mu   sync.Mutex
	seen []byte
}

func startRelay(t *testing.T, target string, flip bool) *relay {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	r := &relay{addr: lis.Addr().String(), flip: flip}
	go func() {
		for {
			in, err := lis.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			var serverSpoke atomic.Bool
			flipped := !flip
			go r.copy(in, out, func([]byte) { serverSpoke.Store(true) })
			go r.copy(out, in, func(b []byte) {
				if !flipped && serverSpoke.Load() {
					b[len(b)-1] ^= 0xff
					flipped = true
				}
			})
		}
	}()
	return r
}

// startLazyRelay works like startRelay with flip false, except that it
// connects to target only after it reads the client's first byte. So a client
// that waits for the server to send first gets no reply.
func startLazyRelay(t *testing.T, target string) *relay {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	r := &relay{addr: lis.Addr().String()}
	go func() {
		for {
			in, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				first := make([]byte, 1)
				if _, err := io.ReadFull(in, first); err != nil {
					in.Close()
					return
				}
				out, err := net.Dial("tcp", target)
				if err != nil {
					in.Close()
					return
				}
				r.mu.Lock()
				r.seen = append(r.seen, first...)
				r.mu.Unlock()
				if _, err := out.Write(first); err != nil {
					in.Close()
					out.Close()
					return
				}
				go r.copy(in, out, func([]byte) {})
				go r.copy(out, in, func([]byte) {})
			}()
		}
	}()
	return r
}

// copy forwards src to dst, passing each chunk to onChunk before it records
// and writes it.
func (r *relay) copy(dst, src net.Conn, onChunk func([]byte)) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			onChunk(buf[:n])
			r.mu.Lock()
			r.seen = append(r.seen, buf[:n]...)
			r.mu.Unlock()
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// saw reports whether the relay forwarded s, and fails t if it forwarded
// nothing.
func (r *relay) saw(t *testing.T, s string) bool {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.seen, "the relay forwarded no byte")
	return bytes.Contains(r.seen, []byte(s))
}

// ticketCache is a tls.ClientSessionCache that counts the sessions a client
// stores, one per session ticket the server issued, and returns none.
type ticketCache struct {
	stored int
}

func (*ticketCache) Get(string) (*tls.ClientSessionState, bool) {
	return nil, false
}

func (c *ticketCache) Put(_ string, cs *tls.ClientSessionState) {
	if cs != nil {
		c.stored++
	}
}
