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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProbe(t *testing.T) {
	probe := func(g *Guard, addr string) (uint32, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return g.Probe(ctx, addr, testNode)
	}

	t.Run("a server with no credentials fails it", func(t *testing.T) {
		_, err := probe(newTestGuard(t, 2, 0, s1), startGRPC(t, nil))
		require.ErrorIs(t, err, errLegacy)
	})

	t.Run("a wrong secret fails it", func(t *testing.T) {
		addr := startGRPC(t, ServerCredentials(newTestGuard(t, 2, 0, s1)))
		_, err := probe(newTestGuard(t, 2, 0, s2), addr)
		require.ErrorIs(t, err, errBadProof)
	})

	t.Run("a server holding the secret as node b fails a probe naming a", func(t *testing.T) {
		addr := startGRPC(t, ServerCredentials(newNodeGuard(t, "b", 2, 1, s1)))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := newTestGuard(t, 2, 0, s1).Probe(ctx, addr, "a")
		require.ErrorIs(t, err, errWrongNode)
	})

	t.Run("a matching server named by its own node id returns its level", func(t *testing.T) {
		// The agreed level is 2 and the cap is 1. The probe reports the working
		// level.
		addr := startGRPC(t, ServerCredentials(newTestGuard(t, 1, 2, s1)))
		level, err := probe(newTestGuard(t, 2, 0, s1), addr)
		require.NoError(t, err)
		require.Equal(t, uint32(1), level)
	})

	t.Run("the probe closes its connection whether it succeeds or fails", func(t *testing.T) {
		for _, tc := range []struct {
			secret string
			want   error
		}{{s1, nil}, {s2, errBadProof}} {
			addr, serverErr := acceptOnce(t, newTestGuard(t, 2, 1, s1))
			_, err := probe(newTestGuard(t, 2, 0, tc.secret), addr)
			require.ErrorIs(t, err, tc.want)
			require.ErrorIs(t, receive(t, serverErr), io.EOF, "the server saw the probe's connection close")
		}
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
