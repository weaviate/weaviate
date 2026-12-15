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
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

// These are the values of the reason label of
// weaviate_raft_auth_handshake_failures_total.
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
	// levelProto makes the TLS server name its agreed level through ALPN,
	// as port 8301 does for the probe.
	levelProto bool
}

var (
	portTCP = port{label: "raft-tcp"}
	portRPC = port{label: "raft-rpc", levelProto: true}
)

// Guard holds the raft auth certificates and levels, and enforces raft auth on
// every connection of both Raft ports. The agreed level is 0 before
// enforcement and 1 once the cluster enforces. A node enforces while its
// working level is 1.
type Guard struct {
	// pool holds only the authority derived from the secret. pool, cert and
	// the server configs are nil when no secret is set.
	pool *x509.CertPool
	// cert is this node's certificate, issued under the authority.
	cert *tls.Certificate
	// tcpServer and rpcServer are the TLS server configs of ports 8300 and
	// 8301.
	tcpServer, rpcServer *tls.Config

	// disableEnforcement is this node's RAFT_AUTH_DISABLE_ENFORCEMENT
	// setting. Working reads it on every call.
	disableEnforcement *runtime.DynamicValue[bool]
	agreed             atomic.Uint32
	logger             logrus.FieldLogger

	failures *prometheus.CounterVec
	levels   *prometheus.GaugeVec

	// mu guards conns. Every level change, every ApplyEnforcementSetting call
	// and every track call holds it, so none of them interleave.
	mu sync.Mutex
	// conns holds every connection the guard handed out that skipped TLS.
	conns map[*trackedConn]struct{}
}

// NewGuard returns a Guard for the node nodeID, holding secret. While
// disableEnforcement is true the node does not enforce; a nil value reads as
// false. When a secret is set, NewGuard derives the authority from it and
// issues this node a certificate naming nodeID, both in memory only. An empty
// secret means no secret is set. It registers its metrics on reg only when a
// secret is set, so a node with no secret exposes no raft auth metric.
// Every method is safe to call on a guard with no secret.
func NewGuard(secret string, disableEnforcement *runtime.DynamicValue[bool], nodeID string, reg prometheus.Registerer, logger logrus.FieldLogger) *Guard {
	g := &Guard{
		disableEnforcement: disableEnforcement,
		logger:             logger,
		conns:              map[*trackedConn]struct{}{},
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
	g.levels = r.NewGaugeVec(prometheus.GaugeOpts{
		Name: "weaviate_raft_auth_level",
		Help: "Raft auth level of this node: agreed by Raft, or working, which stays 0 while RAFT_AUTH_DISABLE_ENFORCEMENT is set",
	}, []string{"kind"})
	g.setLevelGauges()
	return g
}

// Seed sets the agreed level read from raft.db. Call it before either Raft
// port accepts a connection. It never lowers the level.
func (g *Guard) Seed(level uint32) {
	g.raise(level)
	if agreed := g.Agreed(); agreed >= 1 && g.EnforcementDisabled() {
		g.logger.WithFields(logrus.Fields{
			"action":        "raft_auth_seed",
			"agreed_level":  agreed,
			"working_level": g.Working(),
		}).Warnf("raft auth is not enforced on this node at agreed level %d, because RAFT_AUTH_DISABLE_ENFORCEMENT is set", agreed)
	}
}

// Enabled reports whether a secret is set.
func (g *Guard) Enabled() bool {
	return g.cert != nil
}

// EnforcementDisabled returns the current value of this node's
// RAFT_AUTH_DISABLE_ENFORCEMENT setting.
func (g *Guard) EnforcementDisabled() bool {
	return g.disableEnforcement.Get()
}

// Agreed returns the level the cluster agreed on through Raft. It only rises.
func (g *Guard) Agreed() uint32 {
	return g.agreed.Load()
}

// Working returns the level this node enforces. It is 0 when no secret is set
// or enforcement is disabled, and the agreed level otherwise. It reads the
// setting on every call, so a change applies from the next connection.
func (g *Guard) Working() uint32 {
	if !g.Enabled() || g.EnforcementDisabled() {
		return 0
	}
	return g.Agreed()
}

// enforcing reports whether this node enforces raft auth: it refuses
// connections that skip TLS, and its dials do not fall back to plaintext.
func (g *Guard) enforcing() bool {
	return g.Working() >= 1
}

// Raise moves the agreed level up to n. When the node then enforces, it
// closes every connection that skipped TLS, on both ports and in both
// directions. A lower or equal n is a no-op.
func (g *Guard) Raise(n uint32) {
	if !g.raise(n) {
		return
	}
	g.logger.WithFields(logrus.Fields{
		"action":        "raft_auth_raise",
		"agreed_level":  n,
		"working_level": g.Working(),
	}).Infof("raft auth level raised to %d", n)
	g.logMissingSecret()
}

// ApplyEnforcementSetting applies a change of RAFT_AUTH_DISABLE_ENFORCEMENT.
// It sets the level gauges. If the node now enforces, it closes every
// connection that skipped TLS, on both ports and in both directions, as Raise
// does. track also holds mu when it reads the setting. So when this call
// turns enforcement on, a legacy connection either registered first and this
// call closes it, or it comes later and track refuses it.
func (g *Guard) ApplyEnforcementSetting() {
	g.mu.Lock()
	g.setLevelGauges()
	if g.enforcing() {
		g.closeTracked()
	}
	disabled, agreed, working := g.EnforcementDisabled(), g.Agreed(), g.Working()
	g.mu.Unlock()

	g.logger.WithFields(logrus.Fields{
		"action":               "raft_auth_setting",
		"enforcement_disabled": disabled,
		"agreed_level":         agreed,
		"working_level":        working,
	}).Infof("raft auth: RAFT_AUTH_DISABLE_ENFORCEMENT is now %t", disabled)
	g.logMissingSecret()
}

// logMissingSecret logs an Error when this node holds no secret while the
// cluster enforces raft auth and enforcement is not disabled on this node. A
// node with no secret cannot enforce, so it keeps accepting plaintext.
func (g *Guard) logMissingSecret() {
	if g.Enabled() || g.EnforcementDisabled() || g.Agreed() < 1 {
		return
	}
	g.logger.WithFields(logrus.Fields{
		"action":       "raft_auth_no_secret",
		"agreed_level": g.Agreed(),
	}).Errorf("raft auth is enforced in this cluster at level %d, but RAFT_AUTH_SECRET is not set on this node: "+
		"set RAFT_AUTH_SECRET to the cluster's raft auth secret; until then this node accepts Raft connections without TLS", g.Agreed())
}

func (g *Guard) raise(n uint32) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if n <= g.agreed.Load() {
		return false
	}
	g.agreed.Store(n)
	g.setLevelGauges()
	if g.enforcing() {
		g.closeTracked()
	}
	return true
}

// closeTracked closes and forgets every tracked connection. The caller holds
// mu.
func (g *Guard) closeTracked() {
	for c := range g.conns {
		c.Conn.Close()
		delete(g.conns, c)
	}
}

func (g *Guard) setLevelGauges() {
	g.levels.WithLabelValues("agreed").Set(float64(g.Agreed()))
	g.levels.WithLabelValues("working").Set(float64(g.Working()))
}

// track registers conn, which skipped TLS, so that Raise and
// ApplyEnforcementSetting can close it. It re-reads the working level under
// mu and returns false while the node enforces. The caller then closes conn.
func (g *Guard) track(conn net.Conn) (net.Conn, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.enforcing() {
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

// accept applies the acceptor rule to a raw connection on port p. If the
// first byte opens a TLS record, it runs the TLS server handshake and returns
// the *tls.Conn. A guard with no secret declines such a connection instead:
// it closes it and logs it at Debug only. Any other connection is legacy.
// Before enforcement, accept tracks a legacy connection and hands it on with
// the peeked byte put back. While the node enforces, it refuses the
// connection. On any other error, accept closes conn and counts the
// rejection.
func (g *Guard) accept(conn net.Conn, p port) (net.Conn, error) {
	c, _, err := g.acceptHandshake(conn, p)
	return c, err
}

// acceptHandshake does what accept does. It also reports whether the
// returned connection is a TLS connection: false means a legacy connection.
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

	if !g.enforcing() {
		if tc, ok := g.track(replay); ok {
			conn.SetDeadline(time.Time{})
			return tc, false, nil
		}
	}
	g.reject(p.label, reasonLegacy, conn.RemoteAddr(), errLegacyRefused)
	conn.Close()
	return nil, false, errLegacyRefused
}

// serverTLS runs the TLS server handshake for port p on conn.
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
