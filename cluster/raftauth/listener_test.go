//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package raftauth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestRPCListener(t *testing.T) {
	t.Run("a server that does not enforce serves an insecure client and a TLS client, and tracks only the insecure connection", func(t *testing.T) {
		server := newTestGuard(t, false, s1)
		addr := startGRPC(t, server)

		require.NoError(t, check(newGRPCClient(t, addr, nil)))
		require.Equal(t, 1, tracked(server))

		client := newTestGuard(t, false, s1)
		require.NoError(t, check(newGRPCClient(t, addr, client)))
		require.Equal(t, 0, tracked(client), "the client did not fall back")
		require.Equal(t, 1, tracked(server), "the TLS connection is not tracked")
	})

	t.Run("an enforcing server refuses an insecure client before grpc writes a byte to it", func(t *testing.T) {
		server := newTestGuard(t, true, s1)
		addr := startGRPC(t, server)

		err := check(newGRPCClient(t, addr, nil))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.GreaterOrEqual(t, failures(server, portRPC, reasonLegacy), 1.0)
		require.Equal(t, 0, tracked(server))

		raw, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer raw.Close()
		_, err = raw.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"))
		require.NoError(t, err)
		require.NoError(t, raw.SetReadDeadline(time.Now().Add(5*time.Second)))
		got, err := io.ReadAll(raw)
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the server closed the connection")
		require.Empty(t, got)
	})

	t.Run("turning enforcement on closes an open insecure connection", func(t *testing.T) {
		server, enforce := newSwitchGuard(t, false, s1)
		conn := newGRPCClient(t, startGRPC(t, server), nil)
		require.NoError(t, check(conn))
		// grpc publishes the ready picker before the READY state
		require.Eventually(t, func() bool { return conn.GetState() == connectivity.Ready }, 5*time.Second, time.Millisecond)

		require.NoError(t, enforce.SetValue(true))
		server.ApplyEnforcementSetting()
		require.Equal(t, 0, tracked(server))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.True(t, conn.WaitForStateChange(ctx, connectivity.Ready), "the client connection left READY")
	})

	t.Run("Accept returns no error for a refused connection, so the grpc server keeps serving", func(t *testing.T) {
		server := newTestGuard(t, true, s1)
		addr := startGRPC(t, server)

		legacy, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer legacy.Close()
		_, err = legacy.Write([]byte{0})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonLegacy) == 1
		}, 5*time.Second, 10*time.Millisecond)

		require.NoError(t, check(newGRPCClient(t, addr, newTestGuard(t, true, s1))))
	})

	t.Run("a peer that connects and sends nothing does not delay another peer's accept", func(t *testing.T) {
		addr := startGRPC(t, newTestGuard(t, false, s1))
		silent, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer silent.Close()

		// The call's deadline is half of HandshakeTimeout, so the call fails
		// if the accept loop waits for the silent peer.
		ctx, cancel := context.WithTimeout(context.Background(), HandshakeTimeout/2)
		defer cancel()
		_, err = healthpb.NewHealthClient(newGRPCClient(t, addr, nil)).Check(ctx, &healthpb.HealthCheckRequest{})
		require.NoError(t, err)
	})

	t.Run("a listener on a guard with no secret closes every connection without logging, and Accept returns only after Close", func(t *testing.T) {
		g, hook := newLoggedGuard(t, false, "")
		lis := listenLocal(t)
		l := NewRPCListener(g, lis)
		type result struct {
			conn net.Conn
			err  error
		}
		accepted := make(chan result, 1)
		go func() {
			conn, err := l.Accept()
			accepted <- result{conn, err}
		}()

		for name, first := range map[string][]byte{
			"a TLS first byte":   {recordTypeHandshake},
			"a raft first byte":  {0},
			"the HTTP/2 preface": []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
		} {
			raw, err := net.Dial("tcp", lis.Addr().String())
			require.NoError(t, err, name)
			_, err = raw.Write(first)
			require.NoError(t, err, name)
			require.NoError(t, raw.SetReadDeadline(time.Now().Add(5*time.Second)), name)
			_, err = io.ReadAll(raw)
			raw.Close()
			// The listener closes the connection unread, so the peer reads EOF
			// or a reset.
			if err != nil {
				require.ErrorIs(t, err, syscall.ECONNRESET, name)
			}
		}

		select {
		case r := <-accepted:
			t.Fatalf("Accept returned before Close: %v, %v", r.conn, r.err)
		default:
		}
		require.NoError(t, l.Close())
		r := receive(t, accepted)
		require.ErrorIs(t, r.err, net.ErrClosed)
		require.Nil(t, r.conn)
		require.Empty(t, hook.AllEntries())
		require.Equal(t, 0, tracked(g))
	})

	for _, tc := range []struct {
		name   string
		port   port
		listen func(t *testing.T, g *Guard) string
	}{
		{name: "port 8300", port: portTCP, listen: func(t *testing.T, g *Guard) string { return string(newTestTransport(t, g).LocalAddr()) }},
		{name: "port 8301", port: portRPC, listen: startGRPC},
	} {
		t.Run("the acceptor closes a peer that sends nothing once HandshakeTimeout has passed, on "+tc.name, func(t *testing.T) {
			t.Parallel()
			g := newTestGuard(t, false, s1)
			addr := tc.listen(t, g)

			start := time.Now()
			raw, err := net.Dial("tcp", addr)
			require.NoError(t, err)
			defer raw.Close()
			// The acceptor closes at HandshakeTimeout. The read's own deadline
			// is 3 s later, so a read that ends on it shows the acceptor left
			// the connection open.
			require.NoError(t, raw.SetReadDeadline(start.Add(2*HandshakeTimeout)))
			_, err = raw.Read(make([]byte, 1))
			elapsed := time.Since(start)

			require.Error(t, err)
			var ne net.Error
			require.False(t, errors.As(err, &ne) && ne.Timeout(), "the acceptor closed the connection: %v", err)
			require.GreaterOrEqual(t, elapsed, HandshakeTimeout)
			require.Equal(t, 1.0, failures(g, tc.port, reasonTimeout))
		})
	}

	t.Run("the accept loop keeps serving after the wrapped listener returns an error that is not a close", func(t *testing.T) {
		server, hook := newLoggedGuard(t, false, s1)
		lis := listenLocal(t)
		serveGRPC(t, NewRPCListener(server, &failOnceListener{Listener: lis}))

		require.NoError(t, check(newGRPCClient(t, lis.Addr().String(), nil)))
		require.True(t, hasAction(hook, logrus.WarnLevel, "raft_auth_accept"))
	})
}

// failOnceListener fails its first Accept with an error that is not
// net.ErrClosed, then accepts from the wrapped listener.
type failOnceListener struct {
	net.Listener
	failed atomic.Bool
}

func (l *failOnceListener) Accept() (net.Conn, error) {
	if l.failed.CompareAndSwap(false, true) {
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: syscall.EMFILE}
	}
	return l.Listener.Accept()
}

// startGRPC serves the grpc health service on a local port and returns its
// address. With a guard it serves on NewRPCListener, as rpc.Server.Open does
// for a node with a secret; with nil it serves plain grpc. The service reports
// SERVING for the service named marker.
func startGRPC(t *testing.T, g *Guard) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	serveOn := lis
	if g != nil {
		serveOn = NewRPCListener(g, lis)
	}
	serveGRPC(t, serveOn)
	return lis.Addr().String()
}

// serveGRPC serves the grpc health service on lis until the test ends.
func serveGRPC(t *testing.T, lis net.Listener) {
	t.Helper()
	srv := grpc.NewServer()
	hs := health.NewServer()
	hs.SetServingStatus(marker, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
}

// newGRPCClient returns a client of addr. With a guard it dials through
// DialRPC, as rpc.Client does for a node with a secret; with nil it dials
// plain grpc.
func newGRPCClient(t *testing.T, addr string, g *Guard) *grpc.ClientConn {
	t.Helper()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if g != nil {
		opts = append(opts, grpc.WithContextDialer(g.DialRPC))
	}
	conn, err := grpc.NewClient(addr, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func check(conn *grpc.ClientConn) error {
	return checkService(conn, "")
}

// checkService asks for the health of service, and fails unless it is
// SERVING.
func checkService(conn *grpc.ClientConn, service string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: service})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("service %q is %v", service, resp.GetStatus())
	}
	return nil
}
