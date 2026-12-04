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
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestTransportCredentials(t *testing.T) {
	t.Run("a level-0 server accepts an insecure client and a handshake client", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := startGRPC(t, ServerCredentials(server))

		require.NoError(t, check(newGRPCClient(t, addr, insecure.NewCredentials())))
		require.Equal(t, 1, tracked(server))

		client := newTestGuard(t, 2, 0, s1)
		require.NoError(t, check(newGRPCClient(t, addr, ClientCredentials(client, testNode))))
		require.Equal(t, 0, tracked(client), "the client did not fall back")
		require.Equal(t, 1, tracked(server), "the handshake connection is not tracked")
	})

	t.Run("a level-2 server refuses an insecure client", func(t *testing.T) {
		server := newTestGuard(t, 2, 2, s1)
		addr := startGRPC(t, ServerCredentials(server))

		err := check(newGRPCClient(t, addr, insecure.NewCredentials()))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.GreaterOrEqual(t, failures(server, portRPC, reasonLegacy), 1.0)
		require.Equal(t, 0, tracked(server))
	})

	t.Run("Raise(2) closes a legacy server-side connection", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		conn := newGRPCClient(t, startGRPC(t, ServerCredentials(server)), insecure.NewCredentials())
		require.NoError(t, check(conn))
		require.Equal(t, connectivity.Ready, conn.GetState())

		server.Raise(2)
		require.Equal(t, 0, tracked(server))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.True(t, conn.WaitForStateChange(ctx, connectivity.Ready), "the client connection left READY")
	})

	for _, level := range []uint32{0, 1} {
		t.Run(fmt.Sprintf("a level-%d client falls back against a server with no credentials", level), func(t *testing.T) {
			addr := startGRPC(t, nil)
			client := newTestGuard(t, 2, level, s1)

			require.NoError(t, check(newGRPCClient(t, addr, ClientCredentials(client, testNode))))
			require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
		})
	}

	t.Run("a level-2 client does not fall back", func(t *testing.T) {
		addr := startGRPC(t, nil)
		client := newTestGuard(t, 2, 2, s1)

		_, err := clientHandshake(t, client, addr, 5*time.Second)
		require.ErrorIs(t, err, errLegacy)
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a server that sends nothing for 3 seconds is an error, not a fallback", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { lis.Close() })
		go func() {
			for {
				c, err := lis.Accept()
				if err != nil {
					return
				}
				go func() {
					io.Copy(io.Discard, c)
					c.Close()
				}()
			}
		}()
		client := newTestGuard(t, 2, 0, s1)

		start := time.Now()
		_, err = clientHandshake(t, client, lis.Addr().String(), 10*time.Second)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.GreaterOrEqual(t, elapsed, handshakeTimeout)
		require.Less(t, elapsed, handshakeTimeout+2*time.Second, "the handshake deadline, not the 10 s context, ended it")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a fallback redial whose server sends nothing for 3 seconds is an error", func(t *testing.T) {
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		// The redialled server stays silent, then closes after twice the
		// handshake timeout. A read with no deadline would wait for that close
		// and return EOF.
		addr := startFallbackServer(t, func(net.Conn) {
			select {
			case <-done:
			case <-time.After(2 * handshakeTimeout):
			}
		})
		client := newTestGuard(t, 2, 0, s1)

		start := time.Now()
		_, err := clientHandshake(t, client, addr, 10*time.Second)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.GreaterOrEqual(t, elapsed, handshakeTimeout)
		require.Less(t, elapsed, handshakeTimeout+2*time.Second, "the handshake deadline, not the 10 s context, ended it")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a fallback redial replays the server's first byte and clears its deadline", func(t *testing.T) {
		addr := startFallbackServer(t, func(c net.Conn) {
			c.Write([]byte("X"))
			// The second byte arrives after the handshake deadline would
			// have passed.
			time.Sleep(handshakeTimeout + time.Second)
			c.Write([]byte("Y"))
			io.Copy(io.Discard, c)
		})
		client := newTestGuard(t, 2, 0, s1)

		conn, err := clientHandshake(t, client, addr, 10*time.Second)
		require.NoError(t, err)
		require.Equal(t, 1, tracked(client))
		got := make([]byte, 2)
		_, err = io.ReadFull(conn, got)
		require.NoError(t, err, "the read after the handshake deadline succeeds")
		require.Equal(t, "XY", string(got))
	})

	for name, dial := range map[string]func(net.Conn) error{
		"a handshake client": dialWith(newTestGuard(t, 2, 0, s1), channelRPC, nil),
		"a legacy client":    func(c net.Conn) error { _, err := c.Write([]byte("PRI ")); return err },
	} {
		t.Run("ServerHandshake leaves a deadline handshakeTimeout from now for the HTTP/2 setup of "+name, func(t *testing.T) {
			var dc deadlineConn
			var start, end time.Time
			dialErr, accErr := pipe(dial, withDeadlines(&dc, func(c net.Conn) error {
				start = time.Now()
				conn, _, err := ServerCredentials(newTestGuard(t, 2, 0, s1)).ServerHandshake(c)
				end = time.Now()
				if conn != nil {
					conn.Close()
				}
				return err
			}))
			require.NoError(t, dialErr)
			require.NoError(t, accErr)
			require.WithinRange(t, dc.deadline.at, start.Add(handshakeTimeout), end.Add(handshakeTimeout))
		})
	}

	t.Run("a wrong-secret client is refused", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := startGRPC(t, ServerCredentials(server))

		err := check(newGRPCClient(t, addr, ClientCredentials(newTestGuard(t, 2, 0, s2), testNode)))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Contains(t, status.Convert(err).Message(), errBadProof.Error())
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonAborted) >= 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, tracked(server))
	})

	t.Run("a level-1 client naming node a through a relay to node b fails with no fallback and b rejects it", func(t *testing.T) {
		server := newNodeGuard(t, "b", 2, 1, s1)
		relay := startRelay(t, startGRPC(t, ServerCredentials(server)))
		client := newTestGuard(t, 2, 1, s1)

		err := check(newGRPCClient(t, relay, ClientCredentials(client, "a")))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Contains(t, status.Convert(err).Message(), errWrongNode.Error())
		require.Equal(t, 0, tracked(client), "the client did not fall back to plaintext")
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonAborted) >= 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, tracked(server))
	})
}

// startRelay listens on a local address and copies each connection, byte for
// byte, to a new connection to target. It returns the listen address.
func startRelay(t *testing.T, target string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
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
			for _, pair := range [][2]net.Conn{{in, out}, {out, in}} {
				go func() {
					io.Copy(pair[0], pair[1])
					pair[0].Close()
					pair[1].Close()
				}()
			}
		}
	}()
	return lis.Addr().String()
}

// startGRPC serves the grpc health service on a local port, with creds when
// they are not nil, and returns its address.
func startGRPC(t *testing.T, creds credentials.TransportCredentials) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var opts []grpc.ServerOption
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	srv := grpc.NewServer(opts...)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// startFallbackServer acts as an old grpc server. It answers the first
// connection (the client's M1) with a SETTINGS frame. It hands the second
// connection (the client's plaintext redial) to redial. It returns the
// listen address.
func startFallbackServer(t *testing.T, redial func(net.Conn)) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	go func() {
		first, err := lis.Accept()
		if err != nil {
			return
		}
		defer first.Close()
		if err := replySettings(first); err != nil {
			return
		}
		second, err := lis.Accept()
		if err != nil {
			return
		}
		defer second.Close()
		redial(second)
	}()
	return lis.Addr().String()
}

func newGRPCClient(t *testing.T, addr string, creds credentials.TransportCredentials) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func check(conn *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

// clientHandshake runs ClientHandshake on a fresh connection to addr, the way
// grpc does, under a context of the given timeout.
func clientHandshake(t *testing.T, g *Guard, addr string, timeout time.Duration) (net.Conn, error) {
	t.Helper()
	raw, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { raw.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, _, err := ClientCredentials(g, testNode).ClientHandshake(ctx, addr, raw)
	if conn != nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, err
}
