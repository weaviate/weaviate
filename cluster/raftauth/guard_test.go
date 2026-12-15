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
	for _, tc := range []struct {
		name    string
		disable bool
		set     func(*Guard)
		want    [2]float64 // agreed, working
	}{
		{name: "Seed(1) sets the gauges to agreed 1 and working 1", set: func(g *Guard) { g.Seed(1) }, want: [2]float64{1, 1}},
		{name: "Raise(1) sets the gauges to agreed 1 and working 1", set: func(g *Guard) { g.Raise(1) }, want: [2]float64{1, 1}},
		{name: "Seed(1) with enforcement disabled sets the gauges to agreed 1 and working 0", disable: true, set: func(g *Guard) { g.Seed(1) }, want: [2]float64{1, 0}},
		{name: "Raise(1) with enforcement disabled sets the gauges to agreed 1 and working 0", disable: true, set: func(g *Guard) { g.Raise(1) }, want: [2]float64{1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			g := NewGuard(s1, runtime.NewDynamicValue(tc.disable), testNode, prometheus.NewPedanticRegistry(), logger)
			require.Equal(t, [2]float64{0, 0}, levelGauges(g), "after NewGuard")
			tc.set(g)
			require.Equal(t, tc.want, levelGauges(g))
		})
	}

	t.Run("Seed with enforcement disabled at agreed level 1 logs one Warn naming the setting", func(t *testing.T) {
		g, hook := newSettingGuard(t, testNode, runtime.NewDynamicValue(true), 0, s1)
		hook.Reset()
		g.Seed(1)
		warns := entriesAt(hook, logrus.WarnLevel)
		require.Len(t, warns, 1)
		require.Contains(t, warns[0].Message, "RAFT_AUTH_DISABLE_ENFORCEMENT")
	})

	t.Run("Raise and Seed with a lower level change nothing", func(t *testing.T) {
		for name, lower := range map[string]func(*Guard, uint32){"Raise": (*Guard).Raise, "Seed": (*Guard).Seed} {
			g := newTestGuard(t, 1, s1)
			lower(g, 0)
			require.Equal(t, uint32(1), g.Agreed(), name)
			require.Equal(t, [2]float64{1, 1}, levelGauges(g), name)
		}
	})

	t.Run("Raise(1) with enforcement disabled leaves tracked connections open", func(t *testing.T) {
		g, _ := newDisabledGuard(t, 0, s1)
		conn, peer := trackPipe(t, g)
		g.Raise(1)
		require.Equal(t, 1, tracked(g))
		requireOpen(t, conn, peer)
	})

	t.Run("track after Raise(1) refuses, and a connection tracked before Raise(1) is closed by it", func(t *testing.T) {
		// track and Raise both hold g.mu, so only these two orders can happen.
		// In both, no legacy connection survives enforcement.
		g := newTestGuard(t, 0, s1)
		before, peer := trackPipe(t, g)
		g.Raise(1)
		require.Equal(t, 0, tracked(g))
		requireClosed(t, before, peer)

		c, p := net.Pipe()
		defer p.Close()
		_, ok := g.track(c)
		require.False(t, ok, "track refuses once the node enforces")
		require.Equal(t, 0, tracked(g))
	})

	t.Run("no connection stays tracked when track runs concurrently with Raise(1)", func(t *testing.T) {
		// This subtest is for the race detector: it checks access to the
		// guard's conns map.
		g := newTestGuard(t, 0, s1)
		var wg sync.WaitGroup
		for range 50 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, p := net.Pipe()
				defer p.Close()
				if _, ok := g.track(c); !ok {
					c.Close()
				}
			}()
		}
		g.Raise(1)
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		receive(t, done)
		require.Equal(t, 0, tracked(g))
	})

	t.Run("at agreed level 1, clearing the setting enforces at once, and setting it again stops enforcing", func(t *testing.T) {
		g, disable := newDisabledGuard(t, 1, s1)
		conn, peer := trackPipe(t, g)
		require.Equal(t, [2]float64{1, 0}, levelGauges(g))

		require.NoError(t, disable.SetValue(false))
		g.ApplyEnforcementSetting()
		require.Equal(t, 0, tracked(g))
		requireClosed(t, conn, peer)
		c, p := net.Pipe()
		defer p.Close()
		_, ok := g.track(c)
		require.False(t, ok, "track refuses the next connection")
		require.Equal(t, [2]float64{1, 1}, levelGauges(g))

		require.NoError(t, disable.SetValue(true))
		g.ApplyEnforcementSetting()
		again, againPeer := trackPipe(t, g)
		require.Equal(t, 1, tracked(g), "track accepts again")
		require.Equal(t, [2]float64{1, 0}, levelGauges(g))
		requireOpen(t, again, againPeer)
	})

	t.Run("at agreed level 0, a change of the setting closes nothing", func(t *testing.T) {
		g, disable := newDisabledGuard(t, 0, s1)
		conn, peer := trackPipe(t, g)
		for _, value := range []bool{false, true} {
			require.NoError(t, disable.SetValue(value))
			g.ApplyEnforcementSetting()
			require.Equal(t, 1, tracked(g), "setting %t", value)
			require.Equal(t, [2]float64{0, 0}, levelGauges(g), "setting %t", value)
		}
		requireOpen(t, conn, peer)
	})

	for _, tc := range []struct {
		name  string
		reach func(*Guard, *runtime.DynamicValue[bool])
	}{
		{
			name: "a guard with no secret at agreed level 1 stays at working level 0 when the setting turns false",
			reach: func(g *Guard, disable *runtime.DynamicValue[bool]) {
				g.Seed(1)
				disable.SetValue(false)
				g.ApplyEnforcementSetting()
			},
		},
		{
			name: "a guard with no secret stays at working level 0 when Raise(1) runs with the setting false",
			reach: func(g *Guard, disable *runtime.DynamicValue[bool]) {
				disable.SetValue(false)
				g.Raise(1)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disable := runtime.NewDynamicValue(true)
			g, hook := newSettingGuard(t, testNode, disable, 0, "")
			conn, peer := trackPipe(t, g)
			hook.Reset()

			tc.reach(g, disable)
			require.Equal(t, uint32(1), g.Agreed())
			require.Equal(t, uint32(0), g.Working())
			requireOpen(t, conn, peer)
			trackPipe(t, g) // track keeps accepting
			require.Equal(t, 2, tracked(g))

			errs := entriesAt(hook, logrus.ErrorLevel)
			require.Len(t, errs, 1)
			require.Contains(t, errs[0].Message, "set RAFT_AUTH_SECRET")
		})
	}

	t.Run("a legacy connection handed on before enforcement has its deadline cleared", func(t *testing.T) {
		disabled, _ := newDisabledGuard(t, 1, s1)
		for name, g := range map[string]*Guard{"agreed level 0": newTestGuard(t, 0, s1), "enforcement disabled at agreed level 1": disabled} {
			var ac deadlineConn
			start := time.Now()
			_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
				withDeadlines(&ac, acceptWith(g, portTCP)))
			end := time.Now()
			require.NoError(t, accErr, name)
			require.NotEmpty(t, ac.deadlines, name)
			require.WithinRange(t, ac.deadlines[0], start.Add(handshakeTimeout), end.Add(handshakeTimeout),
				"%s: the acceptor bounds the first byte by handshakeTimeout", name)
			require.True(t, ac.deadlines[len(ac.deadlines)-1].IsZero(), "%s: the last deadline is cleared", name)
		}
	})

	for _, tc := range []struct {
		name   string
		level  uint32
		dial   func(net.Conn) error
		wrap   func(net.Conn) net.Conn
		reason string
		want   logrus.Level
	}{
		{
			name:   "a legacy connection under enforcement is counted and logged at Warn",
			level:  1,
			dial:   func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
			reason: reasonLegacy,
			want:   logrus.WarnLevel,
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
			g, hook := newLoggedGuard(t, tc.level, s1)
			hook.Reset()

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

	t.Run("the failure counter and level gauge have their exported names, labels and help text", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard(s1, nil, testNode, reg, logger)
		g.Seed(1)
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err }, acceptWith(g, portTCP))
		require.ErrorIs(t, accErr, errLegacyRefused)

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP weaviate_raft_auth_handshake_failures_total Raft connections rejected by raft auth, by port and reason
# TYPE weaviate_raft_auth_handshake_failures_total counter
weaviate_raft_auth_handshake_failures_total{port="raft-tcp",reason="legacy"} 1
# HELP weaviate_raft_auth_level Raft auth level of this node: agreed by Raft, or working, which stays 0 while RAFT_AUTH_DISABLE_ENFORCEMENT is set
# TYPE weaviate_raft_auth_level gauge
weaviate_raft_auth_level{kind="agreed"} 1
weaviate_raft_auth_level{kind="working"} 1
`)))
	})

	t.Run("a guard with no secret registers no metric and every method is safe to call", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard("", nil, testNode, reg, logger)

		require.False(t, g.Enabled())
		g.Seed(1)
		g.Raise(1)
		g.ApplyEnforcementSetting()
		require.Equal(t, uint32(1), g.Agreed())
		require.Equal(t, uint32(0), g.Working())
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		_, err = g.Probe(context.Background(), lis.Addr().String(), testNode)
		require.ErrorIs(t, err, errNoSecret)
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{recordTypeHandshake}); return err }, acceptWith(g, portRPC))
		require.ErrorIs(t, accErr, errNoSecret, "a TLS first message is declined")
		_, accErr = pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err }, acceptWith(g, portTCP))
		require.NoError(t, accErr, "a legacy connection is accepted")

		families, err := reg.Gather()
		require.NoError(t, err)
		require.Empty(t, families)
	})
}

// trackPipe tracks one end of a new in-memory pipe in g, failing t if g
// refuses it. It returns the tracked connection and the other end, and
// closes both when the test ends.
func trackPipe(t *testing.T, g *Guard) (net.Conn, net.Conn) {
	t.Helper()
	c, p := net.Pipe()
	t.Cleanup(func() {
		c.Close()
		p.Close()
	})
	conn, ok := g.track(c)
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

// requireHooked checks that h records what g logs. It calls
// ApplyEnforcementSetting and looks for the Info line that call writes. On a
// guard that does not enforce, with the setting unchanged, the call closes
// nothing.
func requireHooked(t *testing.T, g *Guard, h *logrustest.Hook) {
	t.Helper()
	g.ApplyEnforcementSetting()
	e := h.LastEntry()
	require.NotNil(t, e, "the hook records the guard's log lines")
	require.Equal(t, "raft_auth_setting", e.Data["action"], "the hook records the guard's log lines")
}

// entriesAt returns the entries h recorded at level.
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

// levelGauges returns the agreed and working values of weaviate_raft_auth_level.
func levelGauges(g *Guard) [2]float64 {
	return [2]float64{
		testutil.ToFloat64(g.levels.WithLabelValues("agreed")),
		testutil.ToFloat64(g.levels.WithLabelValues("working")),
	}
}
