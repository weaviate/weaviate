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
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestProbe(t *testing.T) {
	probe := func(g *Guard, addr, nodeID string) (uint32, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.Probe(ctx, addr, nodeID)
	}

	t.Run("a server with no credentials fails it", func(t *testing.T) {
		_, err := probe(newTestGuard(t, 0, s1), startGRPC(t, nil), testNode)
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, err, &notTLS)
	})

	t.Run("a wrong secret fails it", func(t *testing.T) {
		server := newTestGuard(t, 0, s1)
		addr := startGRPC(t, ServerCredentials(server))
		_, err := probe(newTestGuard(t, 0, s2), addr, testNode)
		require.ErrorAs(t, err, &x509.UnknownAuthorityError{})
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonTLS) == 1
		}, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("a matching server named by its own node id returns its agreed level, at levels 0 and 1", func(t *testing.T) {
		// The same server is raised between probes, so each probe reads the
		// level at the time it connects.
		server := newNodeGuard(t, "b", 0, s1)
		addr := startGRPC(t, ServerCredentials(server))
		prober := newNodeGuard(t, "a", 0, s1)
		for _, level := range []uint32{0, 1} {
			server.Raise(level)
			got, err := probe(prober, addr, "b")
			require.NoError(t, err, "level %d", level)
			require.Equal(t, level, got)
		}
	})

	t.Run("a server with enforcement disabled at agreed level 1 passes and names level 1", func(t *testing.T) {
		server, _ := newSettingGuard(t, "b", runtime.NewDynamicValue(true), 1, s1)
		require.Equal(t, uint32(0), server.Working())
		addr := startGRPC(t, ServerCredentials(server))

		got, err := probe(newNodeGuard(t, "a", 0, s1), addr, "b")
		require.NoError(t, err)
		require.Equal(t, uint32(1), got)
	})

	t.Run("a server holding the secret as node b fails a probe naming a, both directly and through a TCP relay", func(t *testing.T) {
		server := newNodeGuard(t, "b", 1, s1)
		addr := startGRPC(t, ServerCredentials(server))
		prober := newNodeGuard(t, "c", 0, s1)

		for i, target := range []string{addr, startRelay(t, addr, false).addr} {
			_, err := probe(prober, target, "a")
			require.ErrorIs(t, err, errWrongNode, target)
			require.ErrorContains(t, err, `node "b", not "a"`, target)
			require.NotContains(t, err.Error(), "unexpected command")
			// The probe's refusal aborts the handshake on the server too.
			require.Eventually(t, func() bool {
				return failures(server, portRPC, reasonTLS) == float64(i+1)
			}, 5*time.Second, 10*time.Millisecond, target)
		}
	})

	t.Run("the probe closes its connection after it reads the level", func(t *testing.T) {
		addr, serverErr := acceptOnce(t, newTestGuard(t, 1, s1))
		level, err := probe(newTestGuard(t, 0, s1), addr, testNode)
		require.NoError(t, err)
		require.Equal(t, uint32(1), level)
		require.ErrorIs(t, receive(t, serverErr), io.EOF, "the server saw the probe's connection close")
	})
}

// acceptOnce listens on a local port and runs g's port-8301 acceptor on the
// first connection. If the acceptor passes the connection on, acceptOnce
// reads from it for up to 5 s. It sends the first error, from the acceptor
// or the read, on the returned channel.
func acceptOnce(t *testing.T, g *Guard) (string, <-chan error) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	errc := make(chan error, 1)
	go func() {
		raw, err := lis.Accept()
		if err != nil {
			errc <- err
			return
		}
		conn, err := g.accept(raw, portRPC)
		if err != nil {
			errc <- err
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = conn.Read(make([]byte, 1))
		errc <- err
	}()
	return lis.Addr().String(), errc
}
