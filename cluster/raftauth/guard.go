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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

// Reason label values of weaviate_raft_auth_handshake_failures_total.
const (
	reasonLegacy  = "legacy"
	reasonTLS     = "tls"
	reasonTimeout = "timeout"
	reasonClosed  = "closed"
	reasonAborted = "aborted"
)

var errLegacyRefused = errors.New("raft auth: connection without TLS refused while raft auth is enforced")

// port describes one Raft port for the acceptor and dialler rules.
type port struct {
	// label is the port label of weaviate_raft_auth_handshake_failures_total.
	label string
	// peerNotTLS reports whether a TLS client handshake error means the peer
	// cannot answer with TLS on this port. A dialler that does not enforce
	// then redials in plaintext. notTLSReply describes that case in the
	// dialler's Debug log line.
	peerNotTLS  func(err error) bool
	notTLSReply string
}

var (
	portTCP = port{label: "raft-tcp", peerNotTLS: peerClosed, notTLSReply: "peer closed the connection before any TLS reply"}
	portRPC = port{label: "raft-rpc", peerNotTLS: peerAnsweredPlain, notTLSReply: "peer answered without TLS"}
)

// Guard holds the raft auth certificates and this node's RAFT_AUTH_ENFORCE
// setting, and enforces raft auth on every connection of both Raft ports.
type Guard struct {
	// pool holds only the authority derived from the secret. pool, cert and
	// server are nil when no secret is set.
	pool *x509.CertPool
	// cert is this node's certificate, issued under the authority.
	cert *tls.Certificate
	// server is the TLS server config of both ports.
	server *tls.Config

	// enforce is this node's RAFT_AUTH_ENFORCE setting. Enforcing reads it on
	// every call.
	enforce *runtime.DynamicValue[bool]
	logger  logrus.FieldLogger

	failures *prometheus.CounterVec

	// mu guards conns. Every ApplyEnforcementSetting call and every track call
	// holds it, so none of them interleave.
	mu sync.Mutex
	// conns holds every connection the guard handed out that skipped TLS.
	conns map[*trackedConn]struct{}
}

// NewGuard returns a Guard for node nodeID. An empty secret means no secret is
// set: the guard then never enforces and registers no metric on reg, and every
// method stays safe to call. A nil enforce reads as false. The gauges are
// computed at scrape time. So the enforcing gauge follows a change of the
// setting even when no ApplyEnforcementSetting call follows it.
func NewGuard(secret string, enforce *runtime.DynamicValue[bool], nodeID string, reg prometheus.Registerer, logger logrus.FieldLogger) *Guard {
	g := &Guard{
		enforce: enforce,
		logger:  logger,
		conns:   map[*trackedConn]struct{}{},
	}
	if secret != "" {
		pool, cert, err := newIdentity(secret, nodeID)
		if err != nil {
			// The templates are fixed, so this is a bug, not a bad input.
			panic(fmt.Sprintf("raft auth: build certificates: %v", err))
		}
		g.pool, g.cert = pool, cert
		g.server = g.newServerConfig()
	}
	if !g.Enabled() {
		reg = nil
	}
	r := promauto.With(reg)
	g.failures = r.NewCounterVec(prometheus.CounterOpts{
		Name: "weaviate_raft_auth_handshake_failures_total",
		Help: "Raft connections rejected by raft auth, by port and reason",
	}, []string{"port", "reason"})
	r.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "weaviate_raft_auth_enforcing",
		Help: "1 while this node enforces raft auth, 0 otherwise",
	}, func() float64 {
		if g.Enforcing() {
			return 1
		}
		return 0
	})
	for _, p := range []port{portTCP, portRPC} {
		r.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "weaviate_raft_auth_plaintext_connections",
			Help:        "Open Raft connections on this node that skipped TLS, inbound and outbound, by port",
			ConstLabels: prometheus.Labels{"port": p.label},
		}, func() float64 { return g.plaintextConns(p.label) })
	}
	g.logMissingSecret()
	return g
}

// Enabled reports whether a secret is set.
func (g *Guard) Enabled() bool {
	return g.cert != nil
}

// Enforcing reports whether this node enforces raft auth: it holds a secret
// and its RAFT_AUTH_ENFORCE setting is true. A node that enforces refuses
// connections that skip TLS, and its dials do not fall back to plaintext. It
// reads the setting on every call, so a change applies from the next
// connection.
func (g *Guard) Enforcing() bool {
	return g.Enabled() && g.enforce.Get()
}

// ApplyEnforcementSetting applies a change of RAFT_AUTH_ENFORCE. If the node
// now enforces, it closes every tracked connection, on both ports and in both
// directions. track reads the setting under mu too, so a legacy connection
// either registered first and is closed here, or comes later and is refused.
func (g *Guard) ApplyEnforcementSetting() {
	g.mu.Lock()
	enforce := g.enforce.Get()
	enforcing := g.Enabled() && enforce
	if enforcing {
		g.closeTracked()
	}
	g.mu.Unlock()

	g.logger.WithFields(logrus.Fields{
		"action":    "raft_auth_setting",
		"enforce":   enforce,
		"enforcing": enforcing,
	}).Infof("raft auth: RAFT_AUTH_ENFORCE is now %t", enforce)
	g.logMissingSecret()
}

// logMissingSecret logs an Error when RAFT_AUTH_ENFORCE is true on a node
// that holds no secret. Such a node cannot enforce, so it keeps accepting
// plaintext.
func (g *Guard) logMissingSecret() {
	if g.Enabled() || !g.enforce.Get() {
		return
	}
	g.logger.WithField("action", "raft_auth_no_secret").
		Error("RAFT_AUTH_ENFORCE is true, but RAFT_AUTH_SECRET is not set on this node: " +
			"set RAFT_AUTH_SECRET to the cluster's raft auth secret; until then this node accepts Raft connections without TLS")
}

// closeTracked closes and forgets every tracked connection. The caller holds
// mu.
func (g *Guard) closeTracked() {
	for c := range g.conns {
		c.Conn.Close()
		delete(g.conns, c)
	}
}

// track registers conn, which skipped TLS on port p, so that
// ApplyEnforcementSetting can close it. It re-reads the setting under mu and
// returns false while the node enforces. The caller then closes conn.
func (g *Guard) track(conn net.Conn, p port) (net.Conn, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.Enforcing() {
		return nil, false
	}
	tc := &trackedConn{Conn: conn, guard: g, port: p.label}
	g.conns[tc] = struct{}{}
	return tc, true
}

// plaintextConns returns the number of tracked connections on the port with
// label label.
func (g *Guard) plaintextConns(label string) float64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	n := 0
	for c := range g.conns {
		if c.port == label {
			n++
		}
	}
	return float64(n)
}

// reject counts a rejected connection and logs it: at Debug for a connection
// closed before its first byte, and at Warn otherwise. The Warn line carries
// at most maxFallbackErrLen bytes of err.
func (g *Guard) reject(port, reason string, remote net.Addr, err error) {
	g.failures.WithLabelValues(port, reason).Inc()
	l := g.logger.WithFields(logrus.Fields{
		"action": "raft_auth_reject",
		"port":   port,
		"reason": reason,
		"remote": remote.String(),
	})
	if reason == reasonClosed {
		l.Debugf("raft auth: connection closed before its first byte: %v", err)
		return
	}
	l.Warnf("raft auth: rejected connection: %s", truncate(err.Error(), maxFallbackErrLen))
}

// accept applies the acceptor rule of the package doc to a raw connection on
// port p. It returns a *tls.Conn, or a tracked legacy connection with the
// peeked byte put back. On any error it closes conn. A guard with no secret
// closes conn unread and returns errNoSecret, and counts and logs nothing. A
// guard with the secret counts every rejection.
func (g *Guard) accept(conn net.Conn, p port) (net.Conn, error) {
	if !g.Enabled() {
		conn.Close()
		return nil, errNoSecret
	}
	conn.SetDeadline(time.Now().Add(HandshakeTimeout))

	head := make([]byte, 1)
	if _, err := io.ReadFull(conn, head); err != nil {
		reason := reasonOf(err, reasonAborted)
		if errors.Is(err, io.EOF) {
			reason = reasonClosed
		}
		g.reject(p.label, reason, conn.RemoteAddr(), err)
		conn.Close()
		return nil, err
	}
	replay := &prefixConn{Conn: conn, prefix: head}

	if head[0] == recordTypeHandshake {
		tc, err := g.serverTLS(replay)
		if err != nil {
			g.reject(p.label, reasonOf(err, reasonTLS), conn.RemoteAddr(), err)
			conn.Close()
			return nil, err
		}
		return tc, nil
	}

	if !g.Enforcing() {
		if tc, ok := g.track(replay, p); ok {
			conn.SetDeadline(time.Time{})
			return tc, nil
		}
	}
	g.reject(p.label, reasonLegacy, conn.RemoteAddr(), errLegacyRefused)
	conn.Close()
	return nil, errLegacyRefused
}

func (g *Guard) serverTLS(conn net.Conn) (*tls.Conn, error) {
	cfg, err := g.serverConfig()
	if err != nil {
		return nil, err
	}
	tc := tls.Server(conn, cfg)
	if err := handshakeTLS(context.Background(), tc); err != nil {
		return nil, err
	}
	return tc, nil
}

// reasonOf returns reasonTimeout for a timeout, and reason otherwise.
func reasonOf(err error, reason string) string {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return reasonTimeout
	}
	return reason
}

// trackedConn is a connection that skipped TLS and is registered in a Guard.
type trackedConn struct {
	net.Conn
	guard *Guard
	// port is the port label of weaviate_raft_auth_plaintext_connections.
	port string
}

func (c *trackedConn) Close() error {
	c.guard.mu.Lock()
	delete(c.guard.conns, c)
	c.guard.mu.Unlock()
	return c.Conn.Close()
}

// prefixConn replays the bytes the acceptor peeked before reading from Conn.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(b []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(b, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(b)
}
