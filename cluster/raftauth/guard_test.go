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
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestGuard(t *testing.T) {
	t.Run("the enforcing gauge follows the setting with no call to ApplyEnforcementSetting", func(t *testing.T) {
		g, enforce, reg := newMetricGuard()
		require.Equal(t, 0.0, gauge(t, reg, "weaviate_raft_auth_enforcing"))

		require.NoError(t, enforce.SetValue(true))
		require.True(t, g.Enforcing())
		require.Equal(t, 1.0, gauge(t, reg, "weaviate_raft_auth_enforcing"))

		require.NoError(t, enforce.SetValue(false))
		require.Equal(t, 0.0, gauge(t, reg, "weaviate_raft_auth_enforcing"))
	})

	t.Run("the plaintext gauge counts tracked connections by port, drops when one closes, and reads 0 once the node enforces", func(t *testing.T) {
		g, enforce, reg := newMetricGuard()
		require.Equal(t, map[string]float64{"raft-tcp": 0, "raft-rpc": 0}, plaintextGauge(t, reg))

		first, _ := trackPipe(t, g)
		trackPipe(t, g)
		c, p := net.Pipe()
		t.Cleanup(func() {
			c.Close()
			p.Close()
		})
		_, ok := g.track(c, portRPC)
		require.True(t, ok)
		require.Equal(t, map[string]float64{"raft-tcp": 2, "raft-rpc": 1}, plaintextGauge(t, reg))

		require.NoError(t, first.Close())
		require.Equal(t, map[string]float64{"raft-tcp": 1, "raft-rpc": 1}, plaintextGauge(t, reg))

		require.NoError(t, enforce.SetValue(true))
		g.ApplyEnforcementSetting()
		require.Equal(t, map[string]float64{"raft-tcp": 0, "raft-rpc": 0}, plaintextGauge(t, reg))
	})

	t.Run("track after turning enforcement on refuses, and a connection tracked before is closed by it", func(t *testing.T) {
		// track and ApplyEnforcementSetting both hold g.mu, so only these two
		// orders can happen. In both, no legacy connection survives
		// enforcement.
		g, enforce := newSwitchGuard(t, false, s1)
		before, peer := trackPipe(t, g)
		require.NoError(t, enforce.SetValue(true))
		g.ApplyEnforcementSetting()
		require.Equal(t, 0, tracked(g))
		requireClosed(t, before, peer)

		c, p := net.Pipe()
		defer p.Close()
		_, ok := g.track(c, portTCP)
		require.False(t, ok, "track refuses once the node enforces")
		require.Equal(t, 0, tracked(g))
	})

	t.Run("closing a tracked connection untracks it and closes the connection under it", func(t *testing.T) {
		g := newTestGuard(t, false, s1)
		conn, peer := trackPipe(t, g)
		require.NoError(t, conn.Close())
		require.Equal(t, 0, tracked(g))
		requireClosed(t, conn, peer)
	})

	t.Run("no connection stays tracked when track runs concurrently with turning enforcement on", func(t *testing.T) {
		// This subtest is for the race detector: it checks access to the
		// guard's conns map.
		g, enforce := newSwitchGuard(t, false, s1)
		var wg sync.WaitGroup
		for range 50 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, p := net.Pipe()
				defer p.Close()
				if _, ok := g.track(c, portTCP); !ok {
					c.Close()
				}
			}()
		}
		require.NoError(t, enforce.SetValue(true))
		g.ApplyEnforcementSetting()
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		receive(t, done)
		require.Equal(t, 0, tracked(g))
	})

	t.Run("turning the setting on enforces at once, and turning it off stops enforcing", func(t *testing.T) {
		g, enforce := newSwitchGuard(t, false, s1)
		conn, peer := trackPipe(t, g)
		g.ApplyEnforcementSetting()
		require.Equal(t, 1, tracked(g), "applying an unchanged false setting closes nothing")

		require.NoError(t, enforce.SetValue(true))
		g.ApplyEnforcementSetting()
		require.Equal(t, 0, tracked(g))
		requireClosed(t, conn, peer)
		c, p := net.Pipe()
		defer p.Close()
		_, ok := g.track(c, portTCP)
		require.False(t, ok, "track refuses the next connection")

		require.NoError(t, enforce.SetValue(false))
		g.ApplyEnforcementSetting()
		again, againPeer := trackPipe(t, g)
		require.Equal(t, 1, tracked(g), "track accepts again")
		requireOpen(t, again, againPeer)
	})

	for _, tc := range []struct {
		name  string
		start bool
		reach func(*Guard, *runtime.DynamicValue[bool])
	}{
		{
			name:  "a guard with no secret built with the setting true",
			start: true,
			reach: func(*Guard, *runtime.DynamicValue[bool]) {},
		},
		{
			name: "a guard with no secret whose setting turns true",
			reach: func(g *Guard, enforce *runtime.DynamicValue[bool]) {
				enforce.SetValue(true)
				g.ApplyEnforcementSetting()
			},
		},
	} {
		t.Run(tc.name+" logs one Error naming RAFT_AUTH_SECRET", func(t *testing.T) {
			logger, hook := logrustest.NewNullLogger()
			enforce := runtime.NewDynamicValue(tc.start)
			g := NewGuard("", enforce, testNode, prometheus.NewPedanticRegistry(), logger)

			tc.reach(g, enforce)
			require.False(t, g.Enforcing())

			errs := entriesAt(hook, logrus.ErrorLevel)
			require.Len(t, errs, 1)
			require.Contains(t, errs[0].Message, "set RAFT_AUTH_SECRET")
		})
	}

	t.Run("a legacy connection handed on by a guard that does not enforce has its deadline cleared", func(t *testing.T) {
		var ac deadlineConn
		start := time.Now()
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
			withDeadlines(&ac, acceptWith(newTestGuard(t, false, s1), portTCP)))
		end := time.Now()
		require.NoError(t, accErr)
		require.NotEmpty(t, ac.deadlines)
		require.WithinRange(t, ac.deadlines[0], start.Add(HandshakeTimeout), end.Add(HandshakeTimeout),
			"the acceptor bounds the first byte by HandshakeTimeout")
		require.True(t, ac.deadlines[len(ac.deadlines)-1].IsZero(), "the last deadline is cleared")
	})

	for _, tc := range []struct {
		name    string
		enforce bool
		dial    func(net.Conn) error
		wrap    func(net.Conn) net.Conn
		reason  string
		want    logrus.Level
	}{
		{
			name:    "a legacy connection under enforcement is counted and logged at Warn",
			enforce: true,
			dial:    func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
			reason:  reasonLegacy,
			want:    logrus.WarnLevel,
		},
		{
			name:   "a handshake timeout is counted and logged at Warn",
			dial:   discard,
			wrap:   func(c net.Conn) net.Conn { return timedOutConn{c} },
			reason: reasonTimeout,
			want:   logrus.WarnLevel,
		},
		{
			name:   "a connection closed before its first byte is counted and logged at Debug",
			dial:   func(net.Conn) error { return nil },
			reason: reasonClosed,
			want:   logrus.DebugLevel,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, hook := newLoggedGuard(t, tc.enforce, s1)

			_, accErr := pipe(tc.dial, func(c net.Conn) error {
				if tc.wrap != nil {
					c = tc.wrap(c)
				}
				_, err := g.accept(c, portTCP)
				return err
			})
			require.Error(t, accErr)
			require.Equal(t, 1.0, failures(g, portTCP, tc.reason))
			require.Len(t, hook.AllEntries(), 1)
			e := hook.LastEntry()
			require.Equal(t, tc.want, e.Level)
			require.Equal(t, "raft-tcp", e.Data["port"])
			require.Equal(t, tc.reason, e.Data["reason"])
		})
	}

	t.Run("the failure counter and both gauges have their exported names, labels and help text", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard(s1, runtime.NewDynamicValue(true), testNode, reg, logger)
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err }, acceptWith(g, portTCP))
		require.ErrorIs(t, accErr, errLegacyRefused)

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP weaviate_raft_auth_enforcing 1 while this node enforces raft auth, 0 otherwise
# TYPE weaviate_raft_auth_enforcing gauge
weaviate_raft_auth_enforcing 1
# HELP weaviate_raft_auth_handshake_failures_total Raft connections rejected by raft auth, by port and reason
# TYPE weaviate_raft_auth_handshake_failures_total counter
weaviate_raft_auth_handshake_failures_total{port="raft-tcp",reason="legacy"} 1
# HELP weaviate_raft_auth_plaintext_connections Open Raft connections on this node that skipped TLS, inbound and outbound, by port
# TYPE weaviate_raft_auth_plaintext_connections gauge
weaviate_raft_auth_plaintext_connections{port="raft-rpc"} 0
weaviate_raft_auth_plaintext_connections{port="raft-tcp"} 0
`)))
	})

	t.Run("a guard with no secret registers no metric, and its methods do not panic", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard("", nil, testNode, reg, logger)

		require.False(t, g.Enabled())
		require.False(t, g.Enforcing())
		g.ApplyEnforcementSetting()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		err = g.Probe(context.Background(), lis.Addr().String(), testNode)
		require.ErrorIs(t, err, errNoSecret)

		families, err := reg.Gather()
		require.NoError(t, err)
		require.Empty(t, families)
	})

	for _, tc := range []struct {
		name string
		dial func(net.Conn) error
	}{
		{name: "a TLS first byte", dial: func(c net.Conn) error { _, err := c.Write([]byte{recordTypeHandshake}); return err }},
		{name: "a plaintext first byte", dial: func(c net.Conn) error { _, err := c.Write([]byte{0}); return err }},
		{name: "a peer that sends nothing", dial: discard},
		{name: "a peer that closes before its first byte", dial: func(net.Conn) error { return nil }},
	} {
		t.Run("accept on a guard with no secret closes the connection without reading it and returns errNoSecret, for "+tc.name, func(t *testing.T) {
			for _, p := range []port{portTCP, portRPC} {
				g, hook := newLoggedGuard(t, false, "")
				var rec ioRecorder
				var elapsed time.Duration
				var readErr error
				_, accErr := pipe(tc.dial, func(c net.Conn) error {
					rec.Conn = c
					start := time.Now()
					_, err := g.accept(&rec, p)
					elapsed = time.Since(start)
					_, readErr = c.Read(make([]byte, 1))
					return err
				})

				require.ErrorIs(t, accErr, errNoSecret, p.label)
				// accept does not wait for the peer. The 1.5 s bound leaves room
				// for a loaded machine under -race. Load can cause a false
				// failure here, never a false pass.
				require.Less(t, elapsed, HandshakeTimeout/2, p.label)
				require.ErrorIs(t, readErr, net.ErrClosed, "%s: accept closed the connection", p.label)
				require.Zero(t, rec.deadlines, "%s: accept set no deadline", p.label)
				require.Zero(t, rec.reads, "%s: accept read nothing", p.label)
				require.Equal(t, 0, tracked(g), p.label)
				for _, fp := range []port{portTCP, portRPC} {
					for _, reason := range []string{reasonLegacy, reasonTLS, reasonTimeout, reasonClosed, reasonAborted} {
						require.Equal(t, 0.0, failures(g, fp, reason), "%s: %s %s", p.label, fp.label, reason)
					}
				}
				require.Empty(t, hook.AllEntries(), p.label)
			}
		})
	}
}

// ioRecorder counts the reads made through it and every deadline set on it:
// read, write or both.
type ioRecorder struct {
	net.Conn
	reads     int
	deadlines int
}

func (c *ioRecorder) Read(b []byte) (int, error) {
	c.reads++
	return c.Conn.Read(b)
}

func (c *ioRecorder) SetDeadline(t time.Time) error {
	c.deadlines++
	return c.Conn.SetDeadline(t)
}

func (c *ioRecorder) SetReadDeadline(t time.Time) error {
	c.deadlines++
	return c.Conn.SetReadDeadline(t)
}

func (c *ioRecorder) SetWriteDeadline(t time.Time) error {
	c.deadlines++
	return c.Conn.SetWriteDeadline(t)
}

// trackPipe tracks one end of a new in-memory pipe in g, and returns the
// tracked connection and the other end.
func trackPipe(t *testing.T, g *Guard) (net.Conn, net.Conn) {
	t.Helper()
	c, p := net.Pipe()
	t.Cleanup(func() {
		c.Close()
		p.Close()
	})
	conn, ok := g.track(c, portTCP)
	require.True(t, ok, "track accepted the connection")
	return conn, p
}

// requireOpen checks that a byte written on conn reaches peer.
func requireOpen(t *testing.T, conn, peer net.Conn) {
	t.Helper()
	errc := make(chan error, 1)
	go func() {
		_, err := conn.Write([]byte{1})
		errc <- err
	}()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err := peer.Read(make([]byte, 1))
	require.NoError(t, err, "the connection is open")
	require.NoError(t, receive(t, errc))
}

// requireClosed checks that conn was closed: peer reads EOF from it.
func requireClosed(t *testing.T, conn, peer net.Conn) {
	t.Helper()
	// On a closed pipe this returns an error and sets nothing; on an open one
	// it keeps the Read below from blocking.
	peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err := peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF, "the connection was closed")
	_, err = conn.Write([]byte{1})
	require.Error(t, err)
}

func entriesAt(h *logrustest.Hook, level logrus.Level) []*logrus.Entry {
	var out []*logrus.Entry
	for _, e := range h.AllEntries() {
		if e.Level == level {
			out = append(out, e)
		}
	}
	return out
}

// timedOutConn fails every Read with a deadline error.
type timedOutConn struct {
	net.Conn
}

func (timedOutConn) Read([]byte) (int, error) {
	return 0, os.ErrDeadlineExceeded
}

func newMetricGuard() (*Guard, *runtime.DynamicValue[bool], *prometheus.Registry) {
	logger, _ := logrustest.NewNullLogger()
	setting := runtime.NewDynamicValue(false)
	reg := prometheus.NewPedanticRegistry()
	return NewGuard(s1, setting, testNode, reg, logger), setting, reg
}

func gauge(t *testing.T, reg prometheus.Gatherer, name string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == name {
			require.Len(t, f.GetMetric(), 1)
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("gauge %s is not registered", name)
	return 0
}

// plaintextGauge returns weaviate_raft_auth_plaintext_connections from reg,
// keyed by port label.
func plaintextGauge(t *testing.T, reg prometheus.Gatherer) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "weaviate_raft_auth_plaintext_connections" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "port" {
					got[l.GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
	}
	return got
}
