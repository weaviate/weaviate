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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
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
	t.Run("a level-0 server accepts an insecure client and a TLS client", func(t *testing.T) {
		server := newTestGuard(t, 2, 0, s1)
		addr := startGRPC(t, ServerCredentials(server))

		require.NoError(t, check(newGRPCClient(t, addr, insecure.NewCredentials())))
		require.Equal(t, 1, tracked(server))

		client := newTestGuard(t, 2, 0, s1)
		require.NoError(t, check(newGRPCClient(t, addr, ClientCredentials(client))))
		require.Equal(t, 0, tracked(client), "the client did not fall back")
		require.Equal(t, 1, tracked(server), "the TLS connection is not tracked")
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
		t.Run(fmt.Sprintf("a level-%d client falls back against a server with no credentials, and logs no fallback", level), func(t *testing.T) {
			addr := startGRPC(t, nil)
			client, logs := newLoggedGuard(t, 2, level, s1)

			require.NoError(t, check(newGRPCClient(t, addr, ClientCredentials(client))))
			require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
			require.Empty(t, fallbacks(logs))
		})
	}

	t.Run("a level-2 client does not fall back, so a gossip member without the secret gets no connection from it", func(t *testing.T) {
		addr := startGRPC(t, nil)
		client := newTestGuard(t, 2, 2, s1)

		_, _, err := clientHandshake(t, client, addr, 5*time.Second)
		var notTLS tls.RecordHeaderError
		require.ErrorAs(t, err, &notTLS)
		require.Equal(t, 0, tracked(client))
		require.Error(t, check(newGRPCClient(t, addr, ClientCredentials(client))))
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
		_, _, err = clientHandshake(t, client, lis.Addr().String(), 10*time.Second)
		elapsed := time.Since(start)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.GreaterOrEqual(t, elapsed, handshakeTimeout)
		require.Less(t, elapsed, handshakeTimeout+2*time.Second, "the handshake deadline, not the 10 s context, ended it")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a client that falls back sends first, so it reaches an insecure server through a relay that connects upstream only after the client's first byte", func(t *testing.T) {
		relay := startLazyRelay(t, startGRPC(t, nil))
		client := newTestGuard(t, 2, 1, s1)

		require.NoError(t, check(newGRPCClient(t, relay.addr, ClientCredentials(client))))
		require.Equal(t, 1, tracked(client), "the client fell back")
	})

	t.Run("the fallback connection passes every byte through and clears its read deadline in the read that completes the first frame", func(t *testing.T) {
		frame := append(settingsHeader(6), 0, 3, 0, 0, 0, 100) // MAX_CONCURRENT_STREAMS 100
		later := []byte{0, 0, 0, 0x4, 0x1, 0, 0, 0, 0}         // SETTINGS ack
		empty := settingsHeader(0)
		var oneByte [][]byte
		for _, b := range append(slices.Clone(frame), later...) {
			oneByte = append(oneByte, []byte{b})
		}
		for _, tc := range []struct {
			name  string
			reads [][]byte
			// clearedBy is the read, counted from 1, that carries the
			// frame's last byte.
			clearedBy int
		}{
			{"one byte per read", oneByte, len(frame)},
			{"the header split across two reads", [][]byte{frame[:4], frame[4:9], frame[9:], later}, 3},
			{"the header, all but the last payload byte, then the last byte", [][]byte{frame[:9], frame[9:14], frame[14:], later}, 3},
			{"the frame's end together with later bytes", [][]byte{frame[:12], append(slices.Clone(frame[12:]), later...)}, 2},
			{"the whole frame and later bytes in one read", [][]byte{append(slices.Clone(frame), later...)}, 1},
			{"an empty payload", [][]byte{empty, later}, 1},
			{"an empty payload with its header split", [][]byte{empty[:5], append(slices.Clone(empty[5:]), later...)}, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sc := &scriptConn{reads: tc.reads}
				start := time.Now()
				conn := watchFirstFrame(context.Background(), sc)
				end := time.Now()

				buf := make([]byte, 64)
				for i, want := range tc.reads {
					n, err := conn.Read(buf)
					require.NoError(t, err, "read %d", i+1)
					require.Equal(t, want, buf[:n], "read %d", i+1)
				}
				require.Len(t, sc.calls, 2, "one read deadline armed, then cleared once: %v", sc.calls)
				require.Equal(t, "SetReadDeadline", sc.calls[0].method)
				require.WithinRange(t, sc.calls[0].at, start.Add(handshakeTimeout), end.Add(handshakeTimeout))
				require.Zero(t, sc.calls[0].afterReads, "armed before the first read")
				require.Equal(t, deadlineCall{method: "SetReadDeadline", afterReads: tc.clearedBy}, sc.calls[1],
					"cleared by the read that carries the frame's last byte")
			})
		}
	})

	t.Run("the fallback connection's read deadline is handshakeTimeout away, or the handshake context's deadline if that is earlier", func(t *testing.T) {
		earlier := time.Now().Add(handshakeTimeout / 3)
		ctx, cancel := context.WithDeadline(context.Background(), earlier)
		defer cancel()
		sc := &scriptConn{}
		watchFirstFrame(ctx, sc)
		require.Equal(t, []deadlineCall{{method: "SetReadDeadline", at: earlier}}, sc.calls)

		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		sc = &scriptConn{}
		start := time.Now()
		watchFirstFrame(ctx, sc)
		end := time.Now()
		require.Len(t, sc.calls, 1)
		require.Equal(t, "SetReadDeadline", sc.calls[0].method)
		require.WithinRange(t, sc.calls[0].at, start.Add(handshakeTimeout), end.Add(handshakeTimeout))
	})

	t.Run("the fallback connection refuses a first frame that is not SETTINGS or declares more than 16,384 bytes, in the read that completes the header", func(t *testing.T) {
		ping := append([]byte{0, 0, 8, 0x6, 0, 0, 0, 0, 0}, make([]byte, 8)...)
		for _, tc := range []struct {
			name  string
			reads [][]byte
			cause string
		}{
			{"a PING frame", [][]byte{ping}, "type 0x6, not SETTINGS"},
			{"a PING frame whose header is split across two reads", [][]byte{ping[:5], ping[5:]}, "type 0x6, not SETTINGS"},
			{"a SETTINGS frame of 16,385 bytes", [][]byte{{0, 0x40, 0x01, 0x4, 0, 0, 0, 0, 0}}, "declares 16385 payload bytes"},
			{"a SETTINGS frame of 65,536 bytes", [][]byte{{0x01, 0, 0, 0x4, 0, 0, 0, 0, 0}}, "declares 65536 payload bytes"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sc := &scriptConn{reads: tc.reads}
				conn := watchFirstFrame(context.Background(), sc)

				buf := make([]byte, 64)
				last := len(tc.reads) - 1
				for i, want := range tc.reads[:last] {
					n, err := conn.Read(buf)
					require.NoError(t, err, "read %d", i+1)
					require.Equal(t, want, buf[:n], "read %d", i+1)
				}
				n, err := conn.Read(buf)
				require.ErrorContains(t, err, tc.cause)
				require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
				require.Zero(t, n, "the refused read delivers no byte")
				require.Len(t, sc.calls, 1, "the deadline stays armed: %v", sc.calls)
			})
		}
	})

	for name, sent := range map[string][]byte{
		"nothing":                       nil,
		"part of the frame header":      settingsHeader(6)[:4],
		"all but the last payload byte": append(settingsHeader(6), 0, 3, 0, 0, 0),
	} {
		t.Run("a fallback redial whose server sends "+name+" and stalls passes those bytes through, then fails the reader with a timeout", func(t *testing.T) {
			done := make(chan struct{})
			t.Cleanup(func() { close(done) })
			// The server holds the connection open, and closes it after twice
			// the handshake timeout. A read with no deadline would wait for
			// that close and end without an error.
			addr := startFallbackServer(t, func(c net.Conn) {
				c.Write(sent)
				select {
				case <-done:
				case <-time.After(2 * handshakeTimeout):
				}
			})
			client := newTestGuard(t, 2, 0, s1)

			start := time.Now()
			conn, _, err := clientHandshake(t, client, addr, 10*time.Second)
			require.NoError(t, err)
			got, err := io.ReadAll(conn)
			elapsed := time.Since(start)
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, string(sent), string(got), "the bytes sent before the stall pass through")
			require.GreaterOrEqual(t, elapsed, handshakeTimeout)
			require.Less(t, elapsed, handshakeTimeout+2*time.Second, "the read deadline, not the server's close, ended the read")
		})
	}

	t.Run("a grpc client whose fallback server stalls inside its first frame fails its call within the read deadline and tracks no connection", func(t *testing.T) {
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		addr := startFallbackServer(t, func(c net.Conn) {
			c.Write(append(settingsHeader(6), 0, 3, 0))
			select {
			case <-done:
			case <-time.After(2 * handshakeTimeout):
			}
		})
		client := newTestGuard(t, 2, 0, s1)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		start := time.Now()
		_, err := healthpb.NewHealthClient(newGRPCClient(t, addr, ClientCredentials(client))).Check(ctx, &healthpb.HealthCheckRequest{})
		elapsed := time.Since(start)
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Contains(t, status.Convert(err).Message(), "i/o timeout")
		require.Less(t, elapsed, handshakeTimeout+2*time.Second, "the read deadline, not the server's close or the call's 10 s context, failed the call")
		require.Equal(t, 0, tracked(client))
	})

	t.Run("a fallback redial that track refuses because the working level reached 2 is closed and the refusal returned", func(t *testing.T) {
		redialled := make(chan net.Conn, 1)
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		addr := startFallbackServer(t, func(c net.Conn) {
			redialled <- c
			<-done
		})
		// The level check before the redial reads 1; track then reads 2.
		client := newTestGuard(t, 2, 1, s1)
		client.beforeTrack = func() { client.Raise(2) }

		_, _, err := clientHandshake(t, client, addr, 5*time.Second)
		require.ErrorIs(t, err, errLegacyRefused)
		require.Equal(t, 0, tracked(client))
		server := receive(t, redialled)
		server.SetReadDeadline(time.Now().Add(time.Second))
		_, err = server.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.EOF, "the client closed the redialled connection")
	})

	t.Run("a fallback redial passes the server's bytes through and leaves no deadline once the first frame is in", func(t *testing.T) {
		frame := append(settingsHeader(6), 0, 3, 0, 0, 0, 100) // MAX_CONCURRENT_STREAMS 100
		addr := startFallbackServer(t, func(c net.Conn) {
			c.Write(frame)
			// The server holds the connection open until the client writes a
			// byte, and answers that byte with one of its own.
			if _, err := io.ReadFull(c, make([]byte, 1)); err != nil {
				return
			}
			c.Write([]byte("Y"))
		})
		client := newTestGuard(t, 2, 0, s1)

		// The handshake context sets the read deadline, 1 s away.
		conn, _, err := clientHandshake(t, client, addr, time.Second)
		returned := time.Now()
		require.NoError(t, err)
		require.Equal(t, 1, tracked(client))
		got := make([]byte, len(frame))
		_, err = io.ReadFull(conn, got)
		require.NoError(t, err)
		require.Equal(t, frame, got)

		// The client waits before it writes. By then two deadlines would
		// have passed: the 1 s read deadline, and any deadline set to expire
		// handshakeTimeout after the redial.
		time.Sleep(time.Until(returned.Add(handshakeTimeout + 500*time.Millisecond)))
		_, err = conn.Write([]byte("Z"))
		require.NoError(t, err, "no write deadline was set")
		_, err = io.ReadFull(conn, got[:1])
		require.NoError(t, err, "the read deadline was cleared")
		require.Equal(t, "Y", string(got[:1]), "the server received the client's byte")
	})

	for name, dial := range map[string]func(net.Conn) error{
		"a TLS client":    handshakeWith(clientConfig(t, newTestGuard(t, 2, 0, s1), alpnH2), nil),
		"a legacy client": func(c net.Conn) error { _, err := c.Write([]byte("PRI ")); return err },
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
			require.WithinRange(t, dc.deadlines[len(dc.deadlines)-1], start.Add(handshakeTimeout), end.Add(handshakeTimeout))
		})
	}

	for _, level := range []uint32{0, 1} {
		t.Run(fmt.Sprintf("a level-%d client that refuses the certificate of a server holding another secret falls back to plaintext and logs it once at Warn", level), func(t *testing.T) {
			server := newTestGuard(t, 2, level, s1)
			addr := startGRPC(t, ServerCredentials(server))
			client, logs := newLoggedGuard(t, 2, level, s2)

			require.NoError(t, check(newGRPCClient(t, addr, ClientCredentials(client))))
			require.Equal(t, 1, tracked(client), "the redialled plaintext connection is tracked")
			require.Equal(t, 1, tracked(server), "the server accepted the plaintext redial")
			require.Eventually(t, func() bool {
				return failures(server, portRPC, reasonTLS) >= 1
			}, 5*time.Second, 10*time.Millisecond)
			require.Equal(t, 1.0, failures(server, portRPC, reasonTLS), "the server refused the first, TLS connection")

			lines := fallbacks(logs)
			require.Len(t, lines, 1)
			require.Equal(t, logrus.WarnLevel, lines[0].Level)
			require.Equal(t, portRPC.label, lines[0].Data["port"])
			require.Equal(t, addr, lines[0].Data["remote"])
			require.Contains(t, lines[0].Message, "certificate signed by unknown authority")
		})
	}

	t.Run("a level-2 client refuses the certificate of a server holding another secret and does not fall back", func(t *testing.T) {
		addr := startGRPC(t, ServerCredentials(newTestGuard(t, 2, 0, s1)))
		client, logs := newLoggedGuard(t, 2, 2, s2)

		err := check(newGRPCClient(t, addr, ClientCredentials(client)))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Contains(t, status.Convert(err).Message(), "certificate signed by unknown authority")
		require.Equal(t, 0, tracked(client))
		require.Empty(t, fallbacks(logs))
	})

	for _, level := range []uint32{0, 1} {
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
			t.Run(fmt.Sprintf("a level-%d client whose server answers the ClientHello with %s returns that error and does not fall back", level, tc.name), func(t *testing.T) {
				addr, accepted := startReplyServer(t, tc.reply)
				client, logs := newLoggedGuard(t, 2, level, s1)

				_, _, err := clientHandshake(t, client, addr, 5*time.Second)
				tc.isErr(t, err)
				require.Equal(t, 0, tracked(client))
				// A redial would connect before ClientHandshake returns, so
				// the listener would accept it before this later dial.
				later, err := net.Dial("tcp", addr)
				require.NoError(t, err)
				defer later.Close()
				receive(t, accepted)
				require.Equal(t, later.LocalAddr().String(), receive(t, accepted), "the listener accepted no redial")
				require.Empty(t, fallbacks(logs))
			})
		}
	}

	t.Run("a level-0 client that falls back from a level-2 server holding another secret fails its call, since the server refuses the plaintext redial", func(t *testing.T) {
		server := newTestGuard(t, 2, 2, s1)
		addr := startGRPC(t, ServerCredentials(server))
		client := newTestGuard(t, 2, 0, s2)

		err := check(newGRPCClient(t, addr, ClientCredentials(client)))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Eventually(t, func() bool {
			return failures(server, portRPC, reasonLegacy) >= 1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, tracked(server))
		require.Eventually(t, func() bool { return tracked(client) == 0 }, 5*time.Second, 10*time.Millisecond,
			"the client closed its refused redial")
	})

	t.Run("a TLS connection reports Handshake true and PrivacyAndIntegrity on both sides, and a legacy one reports Handshake false", func(t *testing.T) {
		server := ServerCredentials(newTestGuard(t, 2, 0, s1))
		serverInfo := func(info *credentials.AuthInfo) func(net.Conn) error {
			return func(c net.Conn) error {
				_, *info, _ = server.ServerHandshake(c)
				return nil
			}
		}
		tlsInfo := AuthInfo{CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}, Handshake: true}
		legacyInfo := AuthInfo{CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.NoSecurity}, Handshake: false}

		var clientTLS, serverTLS credentials.AuthInfo
		_, _ = pipe(func(c net.Conn) error {
			_, clientTLS, _ = ClientCredentials(newTestGuard(t, 2, 0, s1)).ClientHandshake(context.Background(), "", c)
			return nil
		}, serverInfo(&serverTLS))
		require.Equal(t, tlsInfo, clientTLS)
		require.Equal(t, tlsInfo, serverTLS)

		var serverLegacy credentials.AuthInfo
		_, _ = pipe(func(c net.Conn) error { _, err := c.Write([]byte("PRI ")); return err }, serverInfo(&serverLegacy))
		require.Equal(t, legacyInfo, serverLegacy)

		_, clientLegacy, err := clientHandshake(t, newTestGuard(t, 2, 0, s1), startGRPC(t, nil), 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, legacyInfo, clientLegacy)
	})

	t.Run("a fallback's log line cuts the certificate error at maxFallbackErrLen bytes when the server's certificate lists many long names", func(t *testing.T) {
		addr := startManyNamesServer(t)
		client, logs := newLoggedGuard(t, 2, 0, s1)

		_, _, err := clientHandshake(t, client, addr, 5*time.Second)
		require.NoError(t, err)
		lines := fallbacks(logs)
		require.Len(t, lines, 1)
		const prefix = "raft auth: peer's certificate did not verify, falling back to plaintext: "
		require.True(t, strings.HasPrefix(lines[0].Message, prefix), lines[0].Message)
		require.Len(t, lines[0].Message, len(prefix)+maxFallbackErrLen+len("..."))
		require.True(t, strings.HasSuffix(lines[0].Message, "..."))
		require.Contains(t, lines[0].Message, "x509: certificate is valid for")
	})

	t.Run("a client that falls back after it refuses the server's certificate reports Handshake false and NoSecurity", func(t *testing.T) {
		otherSecret := startGRPC(t, ServerCredentials(newTestGuard(t, 2, 0, s2)))
		_, info, err := clientHandshake(t, newTestGuard(t, 2, 0, s1), otherSecret, 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, AuthInfo{CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.NoSecurity}, Handshake: false}, info)
	})

	t.Run("a level-1 client dials through a TCP relay to a server holding the secret under any node id", func(t *testing.T) {
		target := startGRPC(t, ServerCredentials(newNodeGuard(t, "b", 2, 1, s1)))
		client := newNodeGuard(t, "a", 2, 1, s1)

		// The server still accepts plaintext at level 1. An insecure client
		// shows that the relay sees the marker on a plaintext connection.
		plain := startRelay(t, target, false)
		require.NoError(t, checkService(newGRPCClient(t, plain.addr, insecure.NewCredentials()), marker))
		require.True(t, plain.saw(t, marker))

		// The server answers SERVING only for the marker service, so the call
		// shows the marker reached it.
		relayed := startRelay(t, target, false)
		require.NoError(t, checkService(newGRPCClient(t, relayed.addr, ClientCredentials(client)), marker))
		require.False(t, relayed.saw(t, marker))

		tampering := startRelay(t, target, true)
		err := checkService(newGRPCClient(t, tampering.addr, ClientCredentials(client)), marker)
		require.Equal(t, codes.Unavailable, status.Code(err), err)
		require.Equal(t, 0, tracked(client), "the client did not fall back to plaintext")
	})
}

// startGRPC serves the grpc health service on a local port, with creds when
// they are not nil, and returns its address. The service reports SERVING for
// the service named marker.
func startGRPC(t *testing.T, creds credentials.TransportCredentials) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var opts []grpc.ServerOption
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	srv := grpc.NewServer(opts...)
	hs := health.NewServer()
	hs.SetServingStatus(marker, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// startFallbackServer acts as an old grpc server. It answers the first
// connection (the client's ClientHello) with a SETTINGS frame. It hands the
// second connection (the client's plaintext redial) to redial. It returns
// the listen address.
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

// startReplyServer answers the first connection it accepts with reply, then
// reads from it until the client closes it. It closes every later connection
// at once. It sends the remote address of each connection it accepts on the
// returned channel, in the order it accepts them, and returns the listen
// address.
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

// settingsHeader returns the header of an HTTP/2 SETTINGS frame that declares
// a payload of length bytes.
func settingsHeader(length byte) []byte {
	return []byte{0, 0, length, 0x4, 0, 0, 0, 0, 0}
}

func newGRPCClient(t *testing.T, addr string, creds credentials.TransportCredentials) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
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

// scriptConn is a net.Conn whose Read returns the entries of reads in order,
// one entry per call, then io.EOF. Each entry must fit the caller's buffer. It
// records every deadline call. Its other methods are not implemented.
type scriptConn struct {
	net.Conn
	reads [][]byte
	// done counts the Reads that have returned.
	done  int
	calls []deadlineCall
}

type deadlineCall struct {
	method string
	at     time.Time
	// afterReads is the number of Reads that had returned when the call was
	// made.
	afterReads int
}

func (c *scriptConn) Read(b []byte) (int, error) {
	if c.done == len(c.reads) {
		return 0, io.EOF
	}
	n := copy(b, c.reads[c.done])
	c.done++
	return n, nil
}

func (c *scriptConn) SetDeadline(t time.Time) error {
	c.calls = append(c.calls, deadlineCall{"SetDeadline", t, c.done})
	return nil
}

func (c *scriptConn) SetReadDeadline(t time.Time) error {
	c.calls = append(c.calls, deadlineCall{"SetReadDeadline", t, c.done})
	return nil
}

func (c *scriptConn) SetWriteDeadline(t time.Time) error {
	c.calls = append(c.calls, deadlineCall{"SetWriteDeadline", t, c.done})
	return nil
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

// fallbacks returns the entries whose action field is raft_auth_fallback. It
// checks no other field.
func fallbacks(h *logrustest.Hook) []*logrus.Entry {
	var lines []*logrus.Entry
	for _, e := range h.AllEntries() {
		if e.Data["action"] == "raft_auth_fallback" {
			lines = append(lines, e)
		}
	}
	return lines
}

// clientHandshake runs ClientHandshake on a fresh connection to addr, the way
// grpc does, under a context of the given timeout.
func clientHandshake(t *testing.T, g *Guard, addr string, timeout time.Duration) (net.Conn, credentials.AuthInfo, error) {
	t.Helper()
	raw, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { raw.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, info, err := ClientCredentials(g).ClientHandshake(ctx, addr, raw)
	if conn != nil {
		t.Cleanup(func() { conn.Close() })
	}
	return conn, info, err
}
