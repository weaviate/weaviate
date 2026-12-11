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
)

func TestGuard(t *testing.T) {
	for _, tc := range []struct {
		name          string
		maxLevel      uint32
		seed, raise   uint32
		seeded, final [2]float64 // agreed, working
	}{
		{name: "Seed and Raise set the level gauges", maxLevel: 2, seed: 1, raise: 2, seeded: [2]float64{1, 1}, final: [2]float64{2, 2}},
		{name: "the working gauge stays at the cap below the agreed level", maxLevel: 1, seed: 1, raise: 2, seeded: [2]float64{1, 1}, final: [2]float64{2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			g := NewGuard(s1, tc.maxLevel, testNode, prometheus.NewPedanticRegistry(), logger)
			require.Equal(t, [2]float64{0, 0}, levelGauges(g), "after NewGuard")
			g.Seed(tc.seed)
			require.Equal(t, tc.seeded, levelGauges(g), "after Seed")
			g.Raise(tc.raise)
			require.Equal(t, tc.final, levelGauges(g), "after Raise")
		})
	}

	t.Run("Raise and Seed with a lower level change nothing", func(t *testing.T) {
		for name, lower := range map[string]func(*Guard, uint32){"Raise": (*Guard).Raise, "Seed": (*Guard).Seed} {
			g := newTestGuard(t, 2, 2, s1)
			lower(g, 1)
			require.Equal(t, uint32(2), g.Agreed(), name)
			require.Equal(t, [2]float64{2, 2}, levelGauges(g), name)
		}
	})

	t.Run("Raise below working level 2 leaves tracked connections open", func(t *testing.T) {
		for _, tc := range []struct{ maxLevel, raise uint32 }{{2, 1}, {1, 2}} {
			g := newTestGuard(t, tc.maxLevel, 0, s1)
			c, p := net.Pipe()
			conn, ok := g.track(c)
			require.True(t, ok)
			g.Raise(tc.raise)
			require.Equal(t, 1, tracked(g), "cap %d, Raise(%d)", tc.maxLevel, tc.raise)
			conn.Close()
			p.Close()
		}
	})

	t.Run("no connection stays tracked when track runs concurrently with Raise(2)", func(t *testing.T) {
		// This subtest is for the race detector: it checks access to the
		// registry map. The TestStreamLayer subtest that sets beforeTrack
		// tests the exact interleaving.
		g := newTestGuard(t, 2, 1, s1)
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
		g.Raise(2)
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		receive(t, done)
		require.Equal(t, 0, tracked(g))
	})

	t.Run("a legacy connection handed on below level 2 has its deadline cleared", func(t *testing.T) {
		for _, level := range []uint32{0, 1} {
			var ac deadlineConn
			start := time.Now()
			_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
				withDeadlines(&ac, acceptWith(newTestGuard(t, 2, level, s1), portTCP)))
			end := time.Now()
			require.NoError(t, accErr, "level %d", level)
			require.NotEmpty(t, ac.deadlines, "level %d", level)
			require.WithinRange(t, ac.deadlines[0], start.Add(handshakeTimeout), end.Add(handshakeTimeout),
				"level %d: the acceptor bounds the first byte by handshakeTimeout", level)
			require.True(t, ac.deadlines[len(ac.deadlines)-1].IsZero(), "level %d: the last deadline is cleared", level)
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
			name:   "a legacy connection at level 2 is counted and logged at Warn",
			level:  2,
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
			logger, hook := logrustest.NewNullLogger()
			logger.SetLevel(logrus.DebugLevel)
			g := NewGuard(s1, 2, testNode, prometheus.NewPedanticRegistry(), logger)
			g.Seed(tc.level)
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

	t.Run("the failure counter and level gauge have their exported names and labels", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard(s1, 2, testNode, reg, logger)
		g.Seed(2)
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err }, acceptWith(g, portTCP))
		require.ErrorIs(t, accErr, errLegacyRefused)

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP weaviate_raft_auth_handshake_failures_total Raft connections rejected by raft auth, by port and reason
# TYPE weaviate_raft_auth_handshake_failures_total counter
weaviate_raft_auth_handshake_failures_total{port="raft-tcp",reason="legacy"} 1
# HELP weaviate_raft_auth_level Raft auth level of this node: agreed by Raft, or working after the RAFT_AUTH_MAX_LEVEL cap
# TYPE weaviate_raft_auth_level gauge
weaviate_raft_auth_level{kind="agreed"} 2
weaviate_raft_auth_level{kind="working"} 2
`)))
	})

	t.Run("a guard with no secret registers no metric and every method is safe to call", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		logger, _ := logrustest.NewNullLogger()
		g := NewGuard("", 2, testNode, reg, logger)

		require.False(t, g.Enabled())
		g.Seed(1)
		g.Raise(2)
		require.Equal(t, uint32(2), g.Agreed())
		require.Equal(t, uint32(2), g.Working())
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer lis.Close()
		_, err = g.Probe(context.Background(), lis.Addr().String(), testNode)
		require.ErrorIs(t, err, errNoSecret)
		_, accErr := pipe(func(c net.Conn) error { _, err := c.Write([]byte{recordTypeHandshake}); return err }, acceptWith(g, portRPC))
		require.ErrorIs(t, accErr, errNoSecret)
		c, p := net.Pipe()
		defer p.Close()
		_, ok := g.track(c)
		require.False(t, ok, "track refuses at working level 2")
		c.Close()

		families, err := reg.Gather()
		require.NoError(t, err)
		require.Empty(t, families)
	})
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
