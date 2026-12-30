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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDialRPC(t *testing.T) {
	t.Run("a client that does not enforce falls back against a plain grpc server, and logs no Warn or Error", func(t *testing.T) {
		addr := startGRPC(t, nil)
		client, logs := newLoggedGuard(t, false, s1)

		require.NoError(t, check(newGRPCClient(t, addr, client)))
		require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
		require.Empty(t, entriesAt(logs, logrus.WarnLevel))
		require.Empty(t, entriesAt(logs, logrus.ErrorLevel))
		lines := fallbacks(logs)
		require.Len(t, lines, 1)
		require.Equal(t, logrus.DebugLevel, lines[0].Level)
		require.Equal(t, portRPC.label, lines[0].Data["port"])
	})

	t.Run("a client with no secret refuses to dial and opens no connection", func(t *testing.T) {
		addr, accepted := startReplyServer(t, nil)
		client := newTestGuard(t, false, "")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := client.dial(ctx, portTCP, addr)
		require.ErrorIs(t, err, errNoSecret)
		require.Nil(t, conn)
		conn, err = dialRPC(t, client, addr, 5*time.Second)
		require.ErrorIs(t, err, errNoSecret)
		require.Nil(t, conn)

		// Had the client connected, the listener would accept its connection
		// before this one.
		later, err := net.Dial("tcp", addr)
		require.NoError(t, err)
		defer later.Close()
		require.Equal(t, later.LocalAddr().String(), receive(t, accepted), "the listener accepted no connection from the client")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("an enforcing client does not fall back on a non-TLS reply", func(t *testing.T) {
		addr := startGRPC(t, nil)
		client := newTestGuard(t, true, s1)

		_, err := dialRPC(t, client, addr, 5*time.Second)
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, err, &notTLS)
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a server that sends nothing is an error after HandshakeTimeout, not a fallback, under a longer context", func(t *testing.T) {
		addr := startSilentServer(t)
		client := newTestGuard(t, false, s1)

		start := time.Now()
		_, err := dialRPC(t, client, addr, 10*time.Second)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.GreaterOrEqual(t, elapsed, HandshakeTimeout)
		// The 2 s margin covers a loaded machine under -race; the 10 s
		// context is far beyond it.
		require.Less(t, elapsed, HandshakeTimeout+2*time.Second, "the handshake deadline, not the context, ended it")
		require.Equal(t, 0, tracked(client))
	})

	for _, p := range []port{portTCP, portRPC} {
		t.Run("on "+p.label+", a context that ends during the TLS handshake ends the dial, with no fallback", func(t *testing.T) {
			addr := startSilentServer(t)
			client, hook := newLoggedGuard(t, false, s1)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			start := time.Now()
			conn, err := client.dial(ctx, p, addr)
			elapsed := time.Since(start)
			if conn != nil {
				conn.Close()
			}
			require.Error(t, err)
			// A dial that ignores the context ends at HandshakeTimeout, 3 s.
			// The bound is half of that. It leaves 1.2 s after the context
			// ends, for a loaded machine.
			require.Less(t, elapsed, HandshakeTimeout/2, "the context, not the handshake deadline, ended it")
			require.Equal(t, 0, tracked(client))
			require.Empty(t, fallbacks(hook), "no fallback line")
		})
	}

	t.Run("a client that falls back sends first, so it reaches a plain grpc server through a relay that connects upstream only after the client's first byte", func(t *testing.T) {
		relay := startLazyRelay(t, startGRPC(t, nil))
		client := newTestGuard(t, false, s1)

		require.NoError(t, check(newGRPCClient(t, relay.addr, client)))
		require.Equal(t, 1, tracked(client), "the client fell back")
	})

	t.Run("a client that does not enforce and refuses the certificate of a server holding another secret falls back to plaintext and logs one Warn", func(t *testing.T) {
		server := newTestGuard(t, false, s1)
		addr := startGRPC(t, server)
		client, logs := newLoggedGuard(t, false, s2)

		require.NoError(t, check(newGRPCClient(t, addr, client)))
		require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
		require.Equal(t, 1, tracked(server), "the server accepted the plaintext redial")
		for _, g := range []*Guard{client, server} {
			require.Equal(t, 1.0, plaintext(g, portRPC))
			require.Equal(t, 0.0, plaintext(g, portTCP))
		}
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonTLS) >= 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 1.0, failures(server, portRPC, reasonTLS), "the server refused the first, TLS connection")

		lines := entriesAt(logs, logrus.WarnLevel)
		require.Len(t, lines, 1)
		require.Equal(t, "raft_auth_fallback", lines[0].Data["action"])
		require.Equal(t, portRPC.label, lines[0].Data["port"])
		require.Equal(t, addr, lines[0].Data["remote"])
		require.Contains(t, lines[0].Message, "certificate signed by unknown authority")
	})

	t.Run("an enforcing client refuses the certificate of a server holding another secret and does not fall back", func(t *testing.T) {
		addr := startGRPC(t, newTestGuard(t, false, s1))
		client, logs := newLoggedGuard(t, true, s2)

		err := check(newGRPCClient(t, addr, client))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Contains(t, status.Convert(err).Message(), "certificate signed by unknown authority")
		require.Equal(t, 0, tracked(client))
		require.Empty(t, fallbacks(logs))
	})

	for _, tc := range []struct {
		name  string
		reply []byte
		isErr func(t *testing.T, err error)
	}{
		{
			name:  "a TLS alert",
			reply: []byte{0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28}, // fatal handshake_failure
			isErr: func(t *testing.T, err error) {
				var remote *net.OpError
				require.ErrorAs(t, err, &remote)
				require.Equal(t, "remote error", remote.Op)
				require.EqualError(t, remote.Err, "tls: handshake failure")
			},
		},
		{
			name:  "a handshake record header that declares 65,535 bytes",
			reply: []byte{0x16, 0x03, 0x03, 0xff, 0xff},
			isErr: func(t *testing.T, err error) {
				var header tls.RecordHeaderError
				require.ErrorAs(t, err, &header)
				require.Nil(t, header.Conn)
			},
		},
	} {
		t.Run("a client that does not enforce whose server answers the ClientHello with "+tc.name+" returns that error and does not fall back", func(t *testing.T) {
			addr, accepted := startReplyServer(t, tc.reply)
			client, logs := newLoggedGuard(t, false, s1)

			_, err := dialRPC(t, client, addr, 5*time.Second)
			tc.isErr(t, err)
			require.Equal(t, 0, tracked(client))
			// A redial would connect before DialRPC returns. So if the
			// listener's second accept is this later dial, no redial happened.
			later, err := net.Dial("tcp", addr)
			require.NoError(t, err)
			defer later.Close()
			receive(t, accepted)
			require.Equal(t, later.LocalAddr().String(), receive(t, accepted), "the listener accepted no redial")
			require.Empty(t, fallbacks(logs))
		})
	}

	t.Run("a client that does not enforce and falls back from an enforcing server holding another secret fails its call, since the server refuses the plaintext redial", func(t *testing.T) {
		server := newTestGuard(t, true, s1)
		addr := startGRPC(t, server)
		client := newTestGuard(t, false, s2)

		err := check(newGRPCClient(t, addr, client))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonLegacy) >= 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, tracked(server))
		require.Eventually(t, func() bool { return tracked(client) == 0 }, 5*time.Second, 10*time.Millisecond,
			"the client closed its refused redial")
	})

	t.Run("a redial that track refuses is closed, and the dial returns errLegacyRefused", func(t *testing.T) {
		// The server answers the ClientHello without TLS, then reports how
		// the redial ended.
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { lis.Close() })
		redialEnd := make(chan error, 1)
		go func() {
			first, err := lis.Accept()
			if err != nil {
				return
			}
			defer first.Close()
			if err := replySettings(first); err != nil {
				return
			}
			redial, err := lis.Accept()
			if err != nil {
				return
			}
			defer redial.Close()
			redial.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, err = io.Copy(io.Discard, redial)
			redialEnd <- err
		}()
		// The client turns enforcement on when it logs its fallback, after it
		// read the setting and before it tracks the redial.
		client, enforce := newSwitchGuard(t, false, s1)
		client.logger.(*logrus.Logger).AddHook(onFallback(func() { enforce.SetValue(true) }))

		_, err = dialRPC(t, client, lis.Addr().String(), 5*time.Second)
		require.ErrorIs(t, err, errLegacyRefused)
		require.NoError(t, receive(t, redialEnd), "the client closed the redial")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a fallback's log line cuts the certificate error at maxFallbackErrLen bytes when the server's certificate lists many long names", func(t *testing.T) {
		addr := startManyNamesServer(t)
		client, logs := newLoggedGuard(t, false, s1)

		_, err := dialRPC(t, client, addr, 5*time.Second)
		require.NoError(t, err)
		lines := fallbacks(logs)
		require.Len(t, lines, 1)
		const prefix = "raft auth: peer's certificate did not verify, falling back to plaintext: "
		require.True(t, strings.HasPrefix(lines[0].Message, prefix), lines[0].Message)
		require.Len(t, lines[0].Message, len(prefix)+maxFallbackErrLen+len("..."))
		require.True(t, strings.HasSuffix(lines[0].Message, "..."))
		require.Contains(t, lines[0].Message, "x509: certificate is valid for")
	})

	t.Run("a client with the secret dials through a TCP relay to a server holding the secret under any node id", func(t *testing.T) {
		target := startGRPC(t, newNodeGuard(t, "b", false, s1))
		client := newNodeGuard(t, "a", false, s1)

		// The server does not enforce, so it accepts plaintext. An insecure
		// client shows that the relay sees the marker on a plaintext connection.
		plain := startRelay(t, target, false)
		require.NoError(t, checkService(newGRPCClient(t, plain.addr, nil), marker))
		require.True(t, plain.saw(t, marker))

		// The server answers SERVING only for the marker service, so the call
		// shows the marker reached it.
		relayed := startRelay(t, target, false)
		require.NoError(t, checkService(newGRPCClient(t, relayed.addr, client), marker))
		require.False(t, relayed.saw(t, marker))

		tampering := startRelay(t, target, true)
		err := checkService(newGRPCClient(t, tampering.addr, client), marker)
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Equal(t, 0, tracked(client), "the client did not fall back to plaintext")
	})

	t.Run("the returned connection carries no deadline", func(t *testing.T) {
		settings := []byte{0, 0, 0, 4, 0, 0, 0, 0, 0}
		for _, tc := range []struct {
			name string
			// lis serves the echo server. It sends greeting on each
			// connection before it echoes.
			lis      net.Listener
			greeting []byte
		}{
			{name: "TLS", lis: NewRPCListener(newTestGuard(t, false, s1), listenLocal(t))},
			// The SETTINGS frame makes the client fall back.
			{name: "fallback", lis: listenLocal(t), greeting: settings},
		} {
			addr := startEchoServer(t, tc.lis, tc.greeting)
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				// The context's deadline, 1 s away, bounds the handshake.
				conn, err := dialRPC(t, newTestGuard(t, false, s1), addr, time.Second)
				returned := time.Now()
				require.NoError(t, err)
				got := make([]byte, len(tc.greeting))
				_, err = io.ReadFull(conn, got)
				require.NoError(t, err)

				// By the time the client writes, any deadline left from the
				// context or from HandshakeTimeout has passed.
				time.Sleep(time.Until(returned.Add(HandshakeTimeout + 500*time.Millisecond)))
				_, err = conn.Write([]byte("Z"))
				require.NoError(t, err, "no write deadline is left")
				got = make([]byte, 1)
				_, err = io.ReadFull(conn, got)
				require.NoError(t, err, "no read deadline is left")
				require.Equal(t, "Z", string(got))
			})
		}
	})
}

// startSilentServer accepts connections until the test ends, reads what each
// sends and writes nothing. It returns the listen address.
func startSilentServer(t *testing.T) string {
	t.Helper()
	lis := listenLocal(t)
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
	return lis.Addr().String()
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return lis
}

// dialRPC runs DialRPC to addr under a context of the given timeout, and
// closes any returned connection when the test ends.
func dialRPC(t *testing.T, g *Guard, addr string, timeout time.Duration) (net.Conn, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := g.DialRPC(ctx, addr)
	if conn != nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, err
}

// startEchoServer accepts on lis until the test ends. On each connection it
// writes greeting, then writes back every byte it reads. It returns the listen
// address.
func startEchoServer(t *testing.T, lis net.Listener, greeting []byte) string {
	t.Helper()
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if _, err := c.Write(greeting); err != nil {
					return
				}
				io.Copy(c, c)
			}()
		}
	}()
	return lis.Addr().String()
}

// startReplyServer answers the first connection it accepts with reply, then
// reads from it until the client closes it. It closes every later connection at
// once. The channel carries the remote address of each accepted connection, in
// order.
func startReplyServer(t *testing.T, reply []byte) (string, <-chan string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	accepted := make(chan string, 3)
	go func() {
		first, err := lis.Accept()
		if err != nil {
			return
		}
		accepted <- first.RemoteAddr().String()
		go func() {
			defer first.Close()
			if _, err := first.Write(reply); err != nil {
				return
			}
			io.Copy(io.Discard, first)
		}()
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			accepted <- c.RemoteAddr().String()
			c.Close()
		}
	}()
	return lis.Addr().String(), accepted
}

// startManyNamesServer serves TLS with a self-signed certificate that lists 50
// DNS names of 200 bytes each and not the name a raft auth client expects. A
// client's error for it lists every name. It returns the listen address.
func startManyNamesServer(t *testing.T) string {
	t.Helper()
	names := make([]string, 50)
	for i := range names {
		names[i] = fmt.Sprintf("%s-%02d.example", strings.Repeat("a", 188), i)
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     names,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	require.NoError(t, err)
	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	})
	require.NoError(t, err)
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				io.Copy(io.Discard, c)
			}()
		}
	}()
	return lis.Addr().String()
}

func fallbacks(h *logrustest.Hook) []*logrus.Entry {
	var lines []*logrus.Entry
	for _, e := range h.AllEntries() {
		if e.Data["action"] == "raft_auth_fallback" {
			lines = append(lines, e)
		}
	}
	return lines
}

// onFallback is a logrus hook that calls f for each raft_auth_fallback entry.
type onFallback func()

func (onFallback) Levels() []logrus.Level {
	return logrus.AllLevels
}

func (f onFallback) Fire(e *logrus.Entry) error {
	if e.Data["action"] == "raft_auth_fallback" {
		f()
	}
	return nil
}
