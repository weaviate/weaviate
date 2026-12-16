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

// port describes one Raft port for the acceptor rule.
type port struct {
	// label is the port label of weaviate_raft_auth_handshake_failures_total.
	label string
	// h2 makes the TLS server offer h2 through ALPN, as port 8301 does for
	// grpc.
	h2 bool
}

var (
	portTCP = port{label: "raft-tcp"}
	portRPC = port{label: "raft-rpc", h2: true}
)

// Guard holds the raft auth certificates and this node's RAFT_AUTH_ENFORCE
// setting, and enforces raft auth on every connection of both Raft ports.
type Guard struct {
	// pool holds only the authority derived from the secret. pool, cert and
	// the server configs are nil when no secret is set.
	pool *x509.CertPool
	// cert is this node's certificate, issued under the authority.
	cert *tls.Certificate
	// tcpServer and rpcServer are the TLS server configs of ports 8300 and
	// 8301.
	tcpServer, rpcServer *tls.Config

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
// method stays safe to call. A nil enforce reads as false. The enforcing gauge
// is computed at scrape time. So it follows a change of the setting even when
// no ApplyEnforcementSetting call follows it.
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
		g.tcpServer, g.rpcServer = g.newServerConfig(false), g.newServerConfig(true)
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

// track registers conn, which skipped TLS, so that ApplyEnforcementSetting can
// close it. It re-reads the setting under mu and returns false while the node
// enforces. The caller then closes conn.
func (g *Guard) track(conn net.Conn) (net.Conn, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.Enforcing() {
		return nil, false
	}
	tc := &trackedConn{Conn: conn, guard: g}
	g.conns[tc] = struct{}{}
	return tc, true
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
// peeked byte put back. On any error it closes conn. Every rejection is
// counted, except a TLS connection that a guard with no secret declines.
func (g *Guard) accept(conn net.Conn, p port) (net.Conn, error) {
	c, _, err := g.acceptHandshake(conn, p)
	return c, err
}

// acceptHandshake does what accept does, and also reports whether the returned
// connection is TLS rather than legacy.
func (g *Guard) acceptHandshake(conn net.Conn, p port) (net.Conn, bool, error) {
	conn.SetDeadline(time.Now().Add(handshakeTimeout))

	head := make([]byte, 1)
	if _, err := io.ReadFull(conn, head); err != nil {
		reason := reasonOf(err, reasonAborted)
		if errors.Is(err, io.EOF) {
			reason = reasonClosed
		}
		g.reject(p.label, reason, conn.RemoteAddr(), err)
		conn.Close()
		return nil, false, err
	}
	replay := &prefixConn{Conn: conn, prefix: head}

	if head[0] == recordTypeHandshake {
		if !g.Enabled() {
			// A dialler holding the secret redials in plaintext when this
			// node closes, so the close is all the answer it needs.
			g.logger.WithFields(logrus.Fields{
				"action": "raft_auth_decline",
				"port":   p.label,
				"remote": conn.RemoteAddr().String(),
			}).Debug("raft auth: declined a TLS connection, since this node holds no raft auth secret")
			conn.Close()
			return nil, false, errNoSecret
		}
		tc, err := g.serverTLS(replay, p)
		if err != nil {
			g.reject(p.label, reasonOf(err, reasonTLS), conn.RemoteAddr(), err)
			conn.Close()
			return nil, false, err
		}
		return tc, true, nil
	}

	if !g.Enforcing() {
		if tc, ok := g.track(replay); ok {
			conn.SetDeadline(time.Time{})
			return tc, false, nil
		}
	}
	g.reject(p.label, reasonLegacy, conn.RemoteAddr(), errLegacyRefused)
	conn.Close()
	return nil, false, errLegacyRefused
}

func (g *Guard) serverTLS(conn net.Conn, p port) (*tls.Conn, error) {
	cfg, err := g.serverConfig(p)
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
