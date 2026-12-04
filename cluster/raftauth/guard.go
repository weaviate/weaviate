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
	"crypto/rand"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"
)

// These are the values of the reason label of
// weaviate_raft_auth_handshake_failures_total.
const (
	reasonLegacy         = "legacy"
	reasonUnknownVersion = "unknown_version"
	reasonBadProof       = "bad_proof"
	reasonTimeout        = "timeout"
	reasonClosed         = "closed"
	reasonAborted        = "aborted"
)

// port describes one Raft port for the acceptor rule. Its channel is also the
// port label of weaviate_raft_auth_handshake_failures_total.
type port struct {
	channel string
	// peek is the number of leading bytes read to classify a connection.
	peek int
}

var (
	portTCP = port{channel: channelTCP, peek: 1}
	portRPC = port{channel: channelRPC, peek: magicLen}
)

// Guard holds the raft auth key and levels and enforces the working level on
// every connection of both Raft ports.
type Guard struct {
	// key is nil when no secret is set.
	key *key
	// node is the SHA-256 of this node's id, which M2 carries.
	node     [nodeLen]byte
	maxLevel uint32
	agreed   atomic.Uint32
	rand     io.Reader
	logger   logrus.FieldLogger

	failures *prometheus.CounterVec
	levels   *prometheus.GaugeVec

	// mu guards conns. Every level change and every track call holds it, so
	// the two never interleave.
	mu sync.Mutex
	// conns holds every connection the guard handed out that skipped the
	// handshake.
	conns map[*trackedConn]struct{}

	// beforeTrack runs at the start of track. Only tests set it.
	beforeTrack func()
}

// NewGuard returns a Guard for the node nodeID, holding secret, with maxLevel
// capping the working level. Its handshakes prove to the dialler that this
// node is nodeID. An empty secret means no secret is set. It registers its
// metrics on reg only when a secret is set, so a node with no secret exposes
// no raft auth metric.
// Every method is safe to call on a guard with no secret.
func NewGuard(secret string, maxLevel uint32, nodeID string, reg prometheus.Registerer, logger logrus.FieldLogger) *Guard {
	g := &Guard{
		node:     nodeDigest(nodeID),
		maxLevel: maxLevel,
		rand:     rand.Reader,
		logger:   logger,
		conns:    map[*trackedConn]struct{}{},
	}
	if secret != "" {
		k := newKey(secret)
		g.key = &k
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
		Help: "Raft auth level of this node: agreed by Raft, or working after the RAFT_AUTH_MAX_LEVEL cap",
	}, []string{"kind"})
	g.setLevelGauges()
	return g
}

// Seed sets the agreed level read from raft.db. Call it before either Raft
// port accepts a connection. It never lowers the level.
func (g *Guard) Seed(level uint32) {
	g.raise(level)
	if agreed := g.Agreed(); g.maxLevel < agreed {
		g.logger.WithFields(logrus.Fields{
			"action":        "raft_auth_seed",
			"agreed_level":  agreed,
			"working_level": g.Working(),
			"max_level":     g.maxLevel,
		}).Warnf("raft auth max level %d is below the agreed level %d", g.maxLevel, agreed)
	}
}

// Enabled reports whether a secret is set.
func (g *Guard) Enabled() bool {
	return g.key != nil
}

// Agreed returns the level the cluster agreed on through Raft. It only rises.
func (g *Guard) Agreed() uint32 {
	return g.agreed.Load()
}

// Working returns the level this node enforces: Agreed capped at the max level.
func (g *Guard) Working() uint32 {
	return min(g.Agreed(), g.maxLevel)
}

// Raise moves the agreed level up to n. When the working level reaches 2 it
// closes every connection that did no handshake, on both ports and in both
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
}

func (g *Guard) raise(n uint32) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	if n <= g.agreed.Load() {
		return false
	}
	g.agreed.Store(n)
	g.setLevelGauges()
	if g.Working() >= 2 {
		for c := range g.conns {
			c.Conn.Close()
			delete(g.conns, c)
		}
	}
	return true
}

func (g *Guard) setLevelGauges() {
	g.levels.WithLabelValues("agreed").Set(float64(g.Agreed()))
	g.levels.WithLabelValues("working").Set(float64(g.Working()))
}

// track registers conn, which skipped the handshake, so that Raise can close
// it. It re-reads the working level under mu and returns false at level 2.
// The caller then closes conn.
func (g *Guard) track(conn net.Conn) (net.Conn, bool) {
	if g.beforeTrack != nil {
		g.beforeTrack()
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.Working() >= 2 {
		return nil, false
	}
	tc := &trackedConn{Conn: conn, guard: g}
	g.conns[tc] = struct{}{}
	return tc, true
}

// reject counts a rejected connection and logs it: at Debug for a connection
// closed before its first byte, at Warn otherwise.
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
	l.Warnf("raft auth: rejected connection: %v", err)
}

// accept applies the acceptor rule to a raw connection on port p. If the
// first bytes match the start of the handshake magic, it runs the handshake.
// Any other connection is legacy. Below working level 2, accept tracks a
// legacy connection and hands it on with the peeked bytes put back. At level
// 2 it refuses the connection. On error, accept closes conn and counts the
// rejection.
func (g *Guard) accept(conn net.Conn, p port) (net.Conn, error) {
	c, _, err := g.acceptHandshake(conn, p)
	return c, err
}

// acceptHandshake does what accept does. It also reports whether the
// returned connection completed the handshake: false means a legacy
// connection.
func (g *Guard) acceptHandshake(conn net.Conn, p port) (net.Conn, bool, error) {
	conn.SetDeadline(time.Now().Add(handshakeTimeout))

	head := make([]byte, p.peek)
	if n, err := io.ReadFull(conn, head); err != nil {
		reason := reasonOf(err)
		if n == 0 && errors.Is(err, io.EOF) {
			reason = reasonClosed
			err = io.EOF
		}
		g.reject(p.channel, reason, conn.RemoteAddr(), err)
		conn.Close()
		return nil, false, err
	}

	// Port 8300 selects the handshake by its first byte, port 8301 by the
	// three-byte prefix.
	if bytes.HasPrefix(head, magicPrefix[:min(len(head), len(magicPrefix))]) {
		if err := g.respond(conn, p.channel, head); err != nil {
			g.reject(p.channel, reasonOf(err), conn.RemoteAddr(), err)
			conn.Close()
			return nil, false, err
		}
		conn.SetDeadline(time.Time{})
		return conn, true, nil
	}

	if g.Working() < 2 {
		if tc, ok := g.track(&prefixConn{Conn: conn, prefix: head}); ok {
			conn.SetDeadline(time.Time{})
			return tc, false, nil
		}
	}
	g.reject(p.channel, reasonLegacy, conn.RemoteAddr(), errLegacyRefused)
	conn.Close()
	return nil, false, errLegacyRefused
}

func reasonOf(err error) string {
	var ne net.Error
	switch {
	case errors.Is(err, errUnknownVersion):
		return reasonUnknownVersion
	case errors.Is(err, errBadProof), errors.Is(err, errReflectedNonce):
		return reasonBadProof
	case errors.As(err, &ne) && ne.Timeout():
		return reasonTimeout
	default:
		return reasonAborted
	}
}

// trackedConn is a connection that did no handshake and is registered in a
// Guard.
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
