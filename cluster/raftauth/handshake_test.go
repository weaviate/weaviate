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
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

const (
	s1 = "first-raft-auth-secret-0123456789abcdef"
	s2 = "second-raft-auth-secret-0123456789abcdef"
)

func TestHandshake(t *testing.T) {
	t.Run("matching secret succeeds and reports the acceptor's level", func(t *testing.T) {
		dialer := newTestGuard(t, 2, 0, s1)
		acceptor := newTestGuard(t, 2, 1, s1)

		var level uint32
		dialErr, accErr := pipe(dialWith(dialer, channelTCP, &level), acceptWith(acceptor, portTCP))
		require.NoError(t, dialErr)
		require.NoError(t, accErr)
		require.Equal(t, uint32(1), level)
	})

	t.Run("wrong secret fails on both ends", func(t *testing.T) {
		acceptor := newTestGuard(t, 2, 0, s1)
		dialErr, accErr := pipe(dialWith(newTestGuard(t, 2, 0, s2), channelTCP, nil), acceptWith(acceptor, portTCP))
		require.ErrorIs(t, dialErr, errBadProof)
		require.Error(t, accErr)
		require.Equal(t, 1.0, failures(acceptor, portTCP, reasonAborted))

		// A dialler that skips the M2 check and signs M3 with its own key.
		wrong := newKey(s2)
		_, accErr = pipe(func(c net.Conn) error {
			rA := bytes.Repeat([]byte{7}, nonceLen)
			c.Write(m1For(wrong, rA))
			m2 := make([]byte, m2Len)
			if _, err := io.ReadFull(c, m2); err != nil {
				return err
			}
			_, err := c.Write(m3For(wrong, channelTCP, rA, m2))
			return err
		}, acceptWith(acceptor, portTCP))
		require.ErrorIs(t, accErr, errBadProof)
		require.Equal(t, 1.0, failures(acceptor, portTCP, reasonBadProof))
	})

	t.Run("a dialler holding {S2} against an acceptor holding only {S1} fails", func(t *testing.T) {
		dialer := newTestGuard(t, 2, 0, s2)
		acceptor := newTestGuard(t, 2, 1, s1)
		dialErr, accErr := pipe(dialWith(dialer, channelTCP, nil), acceptWith(acceptor, portTCP))
		require.ErrorIs(t, dialErr, errBadProof)
		require.Error(t, accErr)
	})

	t.Run("an unknown magic such as WRA9 is rejected and counted as an unknown version", func(t *testing.T) {
		for _, p := range []port{portTCP, portRPC} {
			acceptor := newTestGuard(t, 2, 0, s1)
			_, accErr := pipe(func(c net.Conn) error {
				_, err := c.Write(append([]byte("WRA9"), make([]byte, m1Len-magicLen)...))
				return err
			}, acceptWith(acceptor, p))
			require.ErrorIs(t, accErr, errUnknownVersion, p.channel)
			require.Equal(t, 1.0, failures(acceptor, p, reasonUnknownVersion), p.channel)
		}
	})

	t.Run("an M2 replayed as M3 fails", func(t *testing.T) {
		acceptor := newTestGuard(t, 2, 0, s1)
		_, accErr := pipe(func(c net.Conn) error {
			c.Write(m1For(newKey(s1), bytes.Repeat([]byte{7}, nonceLen)))
			m2 := make([]byte, m2Len)
			if _, err := io.ReadFull(c, m2); err != nil {
				return err
			}
			_, err := c.Write(m2[m2Len-tagLen:])
			return err
		}, acceptWith(acceptor, portTCP))
		require.ErrorIs(t, accErr, errBadProof)
		require.Equal(t, 1.0, failures(acceptor, portTCP, reasonBadProof))
	})

	t.Run("a proof from channel raft-tcp fails on raft-rpc", func(t *testing.T) {
		dialErr, accErr := pipe(dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil), acceptWith(newTestGuard(t, 2, 0, s1), portRPC))
		require.ErrorIs(t, dialErr, errBadProof)
		require.Error(t, accErr)
	})

	for name, tamper := range map[string]func(m2 []byte){
		"a tampered level byte fails": func(m2 []byte) { m2[magicLen+nonceLen] = 2 },
		"a tampered node id field fails": func(m2 []byte) {
			a := nodeDigest("a")
			copy(m2[magicLen+nonceLen+1:], a[:])
		},
	} {
		t.Run(name, func(t *testing.T) {
			// The acceptor is node b. The dialler accepts a and b, so only the
			// tag can catch the tampered M2.
			dc, pc := net.Pipe()
			pa, ac := net.Pipe()
			acceptor := newNodeGuard(t, "b", 2, 0, s1)
			accDone := make(chan error, 1)
			go func() {
				_, err := acceptor.accept(ac, portTCP)
				accDone <- err
			}()
			go func() {
				defer pa.Close()
				m1 := make([]byte, m1Len)
				if _, err := io.ReadFull(pc, m1); err != nil {
					return
				}
				pa.Write(m1)
				m2 := make([]byte, m2Len)
				if _, err := io.ReadFull(pa, m2); err != nil {
					return
				}
				tamper(m2)
				pc.Write(m2)
				io.Copy(pa, pc)
			}()

			_, err := newTestGuard(t, 2, 0, s1).initiate(context.Background(), dc, channelTCP, []string{"a", "b"})
			dc.Close()
			pc.Close()
			require.ErrorIs(t, err, errBadProof)
			require.Error(t, receive(t, accDone))
		})
	}

	for name, ids := range map[string][]string{
		"an initiator that names another node fails after M2 and sends no M3": {"a"},
		"an initiator that names no node fails after M2 and sends no M3":      nil,
	} {
		t.Run(name, func(t *testing.T) {
			acceptor := newNodeGuard(t, "b", 2, 0, s1)
			dialErr, accErr := pipe(dialNaming(newTestGuard(t, 2, 0, s1), channelTCP, nil, ids...), acceptWith(acceptor, portTCP))
			require.ErrorIs(t, dialErr, errWrongNode)
			require.ErrorContains(t, dialErr, fmt.Sprintf("%q", ids))
			require.NotContains(t, dialErr.Error(), "unexpected command")
			// EOF shows no M3 was sent: an M3 would have completed the
			// acceptor's side.
			require.ErrorIs(t, accErr, io.EOF)
			require.Equal(t, 1.0, failures(acceptor, portTCP, reasonAborted))
		})
	}

	t.Run("a non-WRA2 reply is reported as legacy", func(t *testing.T) {
		dialErr, _ := pipe(dialWith(newTestGuard(t, 2, 0, s1), channelRPC, nil), replySettings)
		require.ErrorIs(t, dialErr, errLegacy)
	})

	t.Run("a connection handed out by accept or initiate has its deadline cleared", func(t *testing.T) {
		var dc, ac deadlineConn
		dialErr, accErr := pipe(withDeadlines(&dc, dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil)),
			withDeadlines(&ac, acceptWith(newTestGuard(t, 2, 0, s1), portTCP)))
		require.NoError(t, dialErr)
		require.NoError(t, accErr)
		require.True(t, dc.deadline.set && dc.deadline.at.IsZero(), "dialler deadline %v", dc.deadline)
		require.True(t, ac.deadline.set && ac.deadline.at.IsZero(), "acceptor deadline %v", ac.deadline)

		var lc deadlineConn
		_, accErr = pipe(func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
			withDeadlines(&lc, acceptWith(newTestGuard(t, 2, 0, s1), portTCP)))
		require.NoError(t, accErr)
		require.True(t, lc.deadline.set && lc.deadline.at.IsZero(), "legacy acceptor deadline %v", lc.deadline)
	})

	t.Run("accept sets a 3-second deadline", func(t *testing.T) {
		var ac deadlineConn
		start := time.Now()
		dialErr, accErr := pipe(dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
			withDeadlines(&ac, acceptWith(newTestGuard(t, 2, 0, s1), portTCP)))
		end := time.Now()
		require.NoError(t, dialErr)
		require.NoError(t, accErr)
		require.WithinRange(t, ac.first, start.Add(3*time.Second), end.Add(3*time.Second))
	})

	t.Run("a W not followed by RA is legacy on raft-rpc and starts the handshake on raft-tcp", func(t *testing.T) {
		sendWXYZ := func(c net.Conn) error { _, err := c.Write([]byte("WXYZ")); return err }

		rpc := newTestGuard(t, 2, 0, s1)
		_, accErr := pipe(sendWXYZ, acceptWith(rpc, portRPC))
		require.NoError(t, accErr)
		require.Equal(t, 1, tracked(rpc))

		_, accErr = pipe(sendWXYZ, acceptWith(newTestGuard(t, 2, 0, s1), portTCP))
		require.ErrorIs(t, accErr, errUnknownVersion)
	})

	t.Run("M1, M2 and M3 match the wire layout and HMAC-SHA256 tags", func(t *testing.T) {
		// Message layouts:
		//   M1 (44 bytes): "WRA1", 8-byte key id, 32-byte rA.
		//   M2 (101 bytes): "WRA2", 32-byte rB, 1-byte level, 32-byte
		//     SHA-256 of the acceptor's node id, 32-byte tag.
		//   M3 (32 bytes): tag.
		m := hmac.New(sha256.New, []byte(s1))
		m.Write([]byte("weaviate-raft-auth-key-id"))
		id := m.Sum(nil)[:8]
		rA := bytes.Repeat([]byte{1}, 32)
		rB := bytes.Repeat([]byte{2}, 32)
		nodeSum := sha256.Sum256([]byte("weaviate-0"))
		node := nodeSum[:]

		for _, tc := range []struct {
			channel string
			port    port
		}{
			{"raft-tcp", portTCP},
			{"raft-rpc", portRPC},
		} {
			// Check the dialler's M1 and M3 against a hand-written acceptor.
			var level uint32
			dialErr, accErr := pipe(dialNaming(newTestGuard(t, 2, 0, s1), tc.channel, &level, "weaviate-0"), func(c net.Conn) error {
				m1 := make([]byte, 44)
				if _, err := io.ReadFull(c, m1); err != nil {
					return err
				}
				if string(m1[:4]) != "WRA1" || !bytes.Equal(m1[4:12], id) {
					return fmt.Errorf("M1 %x", m1)
				}
				rA := m1[12:]
				m2 := append([]byte("WRA2"), rB...)
				m2 = append(m2, 1)
				m2 = append(m2, node...)
				if _, err := c.Write(append(m2, wantTag(s1, tc.channel, "responder", rA, rB, 1, node)...)); err != nil {
					return err
				}
				m3 := make([]byte, 32)
				if _, err := io.ReadFull(c, m3); err != nil {
					return err
				}
				if !bytes.Equal(m3, wantTag(s1, tc.channel, "initiator", rA, rB, 1, node)) {
					return fmt.Errorf("M3 %x", m3)
				}
				return nil
			})
			require.NoError(t, dialErr, tc.channel)
			require.NoError(t, accErr, tc.channel)
			require.Equal(t, uint32(1), level, tc.channel)

			// Check the acceptor's M2 against a hand-written dialler.
			dialErr, accErr = pipe(func(c net.Conn) error {
				if _, err := c.Write(append(append([]byte("WRA1"), id...), rA...)); err != nil {
					return err
				}
				m2 := make([]byte, 101)
				if _, err := io.ReadFull(c, m2); err != nil {
					return err
				}
				rB, level := m2[4:36], m2[36]
				if string(m2[:4]) != "WRA2" || level != 1 || !bytes.Equal(m2[37:69], node) ||
					!bytes.Equal(m2[69:], wantTag(s1, tc.channel, "responder", rA, rB, level, node)) {
					return fmt.Errorf("M2 %x", m2)
				}
				_, err := c.Write(wantTag(s1, tc.channel, "initiator", rA, rB, level, node))
				return err
			}, acceptWith(newNodeGuard(t, "weaviate-0", 2, 1, s1), tc.port))
			require.NoError(t, dialErr, tc.channel)
			require.NoError(t, accErr, tc.channel)
		}
	})

	t.Run("an acceptor completes the handshake when M1 names a key id that is not its own", func(t *testing.T) {
		k := newKey(s1)
		other := newKey(s2)
		require.NotEqual(t, k.id, other.id)
		rA := bytes.Repeat([]byte{7}, nonceLen)

		for _, p := range []port{portTCP, portRPC} {
			dialErr, accErr := pipe(func(c net.Conn) error {
				if _, err := c.Write(m1For(other, rA)); err != nil {
					return err
				}
				m2 := make([]byte, m2Len)
				if _, err := io.ReadFull(c, m2); err != nil {
					return err
				}
				rB, level, node := splitM2(m2)
				if !bytes.Equal(m2[m2Len-tagLen:], k.proof(p.channel, roleResponder, rA, rB, level, node)) {
					return fmt.Errorf("M2 %x", m2)
				}
				_, err := c.Write(m3For(k, p.channel, rA, m2))
				return err
			}, acceptWith(newTestGuard(t, 2, 0, s1), p))
			require.NoError(t, dialErr, p.channel)
			require.NoError(t, accErr, p.channel)
		}
	})

	t.Run("the nonces on the wire are the bytes read from the guard's random source", func(t *testing.T) {
		k := newKey(s1)
		rA := bytes.Repeat([]byte{0xa1}, 32)
		rB := bytes.Repeat([]byte{0xb2}, 32)

		for _, tc := range []struct {
			channel string
			port    port
		}{
			{"raft-tcp", portTCP},
			{"raft-rpc", portRPC},
		} {
			dialer := newTestGuard(t, 2, 0, s1)
			dialer.rand = &nonceReader{t: t, b: rA}
			var m1 []byte
			dialErr, accErr := pipe(dialWith(dialer, tc.channel, nil), func(c net.Conn) error {
				m1 = make([]byte, 44)
				if _, err := io.ReadFull(c, m1); err != nil {
					return err
				}
				if _, err := c.Write(m2For(k, tc.channel, m1[12:], rB, 0)); err != nil {
					return err
				}
				_, err := io.ReadFull(c, make([]byte, 32))
				return err
			})
			require.NoError(t, dialErr, tc.channel)
			require.NoError(t, accErr, tc.channel)
			require.Equal(t, rA, m1[12:44], tc.channel)

			acceptor := newTestGuard(t, 2, 0, s1)
			acceptor.rand = &nonceReader{t: t, b: rB}
			var m2 []byte
			dialErr, accErr = pipe(func(c net.Conn) error {
				if _, err := c.Write(m1For(k, rA)); err != nil {
					return err
				}
				m2 = make([]byte, m2Len)
				if _, err := io.ReadFull(c, m2); err != nil {
					return err
				}
				_, err := c.Write(m3For(k, tc.channel, rA, m2))
				return err
			}, acceptWith(acceptor, tc.port))
			require.NoError(t, dialErr, tc.channel)
			require.NoError(t, accErr, tc.channel)
			require.Equal(t, rB, m2[4:36], tc.channel)
		}
	})

	t.Run("no error text contains unexpected command", func(t *testing.T) {
		k := newKey(s1)
		rA := bytes.Repeat([]byte{1}, nonceLen)
		noEntropy := errors.New("no entropy")
		readM1 := func(c net.Conn) ([]byte, error) {
			m1 := make([]byte, m1Len)
			_, err := io.ReadFull(c, m1)
			return m1, err
		}
		withRand := func(g *Guard, r io.Reader) *Guard {
			g.rand = r
			return g
		}

		for _, tc := range []struct {
			name string
			dial func(net.Conn) error
			acc  func(net.Conn) error
			// fromAcceptor selects which end's error the row checks.
			fromAcceptor bool
			want         error
		}{
			{
				name: "dialler holds no secret",
				dial: dialWith(newTestGuard(t, 2, 0, ""), channelTCP, nil),
				acc:  discard,
				want: errNoSecret,
			},
			{
				name: "dialler cannot generate a nonce",
				dial: dialWith(withRand(newTestGuard(t, 2, 0, s1), iotest.ErrReader(noEntropy)), channelTCP, nil),
				acc:  discard,
				want: noEntropy,
			},
			{
				name: "acceptor closes before M1",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc:  func(net.Conn) error { return nil },
				want: io.ErrClosedPipe,
			},
			{
				name: "acceptor closes after M1",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc:  func(c net.Conn) error { _, err := readM1(c); return err },
				want: io.EOF,
			},
			{
				name: "acceptor does not speak the handshake",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelRPC, nil),
				acc:  replySettings,
				want: errLegacy,
			},
			{
				name: "acceptor sends a short M2",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc: func(c net.Conn) error {
					if _, err := readM1(c); err != nil {
						return err
					}
					_, err := c.Write(magicM2)
					return err
				},
				want: io.EOF,
			},
			{
				name: "acceptor reflects the dialler's nonce",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc: func(c net.Conn) error {
					m1, err := readM1(c)
					if err != nil {
						return err
					}
					rA := m1[magicLen+keyIDLen:]
					_, err = c.Write(m2For(k, channelTCP, rA, rA, 0))
					return err
				},
				want: errReflectedNonce,
			},
			{
				name: "acceptor holds another secret",
				dial: dialWith(newTestGuard(t, 2, 0, s2), channelTCP, nil),
				acc:  acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				want: errBadProof,
			},
			{
				name: "acceptor closes before M3",
				dial: dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc: func(c net.Conn) error {
					m1, err := readM1(c)
					if err != nil {
						return err
					}
					_, err = c.Write(m2For(k, channelTCP, m1[magicLen+keyIDLen:], rA, 0))
					return err
				},
				want: io.ErrClosedPipe,
			},
			{
				name: "acceptor sends nothing",
				dial: func(c net.Conn) error {
					ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
					defer cancel()
					_, err := newTestGuard(t, 2, 0, s1).initiate(ctx, c, channelTCP, []string{testNode})
					return err
				},
				acc:  discard,
				want: os.ErrDeadlineExceeded,
			},
			{
				name:         "acceptor holds no secret",
				dial:         dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc:          acceptWith(newTestGuard(t, 2, 0, ""), portTCP),
				fromAcceptor: true,
				want:         errNoSecret,
			},
			{
				name:         "acceptor cannot generate a nonce",
				dial:         dialWith(newTestGuard(t, 2, 0, s1), channelTCP, nil),
				acc:          acceptWith(withRand(newTestGuard(t, 2, 0, s1), iotest.ErrReader(noEntropy)), portTCP),
				fromAcceptor: true,
				want:         noEntropy,
			},
			{
				name:         "dialler closes before its first byte",
				dial:         func(net.Conn) error { return nil },
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         io.EOF,
			},
			{
				name:         "dialler closes inside the magic",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte("WR")); return err },
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         io.ErrUnexpectedEOF,
			},
			{
				name:         "dialler sends an unknown version",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte("WRA9")); return err },
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portRPC),
				fromAcceptor: true,
				want:         errUnknownVersion,
			},
			{
				name:         "dialler closes inside M1",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte("WRA1abc")); return err },
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         io.ErrUnexpectedEOF,
			},
			{
				name:         "dialler reuses the acceptor's nonce",
				dial:         func(c net.Conn) error { _, err := c.Write(m1For(k, rA)); return err },
				acc:          acceptWith(withRand(newTestGuard(t, 2, 0, s1), bytes.NewReader(rA)), portTCP),
				fromAcceptor: true,
				want:         errReflectedNonce,
			},
			{
				name:         "dialler closes before M2",
				dial:         func(c net.Conn) error { _, err := c.Write(m1For(k, rA)); return err },
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         io.ErrClosedPipe,
			},
			{
				name: "dialler closes before M3",
				dial: func(c net.Conn) error {
					c.Write(m1For(k, rA))
					_, err := io.ReadFull(c, make([]byte, m2Len))
					return err
				},
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         io.EOF,
			},
			{
				name: "dialler sends a wrong M3",
				dial: func(c net.Conn) error {
					c.Write(m1For(k, rA))
					io.ReadFull(c, make([]byte, m2Len))
					_, err := c.Write(make([]byte, m3Len))
					return err
				},
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         errBadProof,
			},
			{
				name:         "dialler sends nothing",
				dial:         discard,
				acc:          acceptWith(newTestGuard(t, 2, 0, s1), portTCP),
				fromAcceptor: true,
				want:         os.ErrDeadlineExceeded,
			},
			{
				name:         "dialler skips the handshake at level 2",
				dial:         func(c net.Conn) error { _, err := c.Write([]byte{0}); return err },
				acc:          acceptWith(newTestGuard(t, 2, 2, s1), portTCP),
				fromAcceptor: true,
				want:         errLegacyRefused,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dialErr, accErr := pipe(tc.dial, tc.acc)
				err := dialErr
				if tc.fromAcceptor {
					err = accErr
				}
				require.ErrorIs(t, err, tc.want)
				require.NotContains(t, err.Error(), "unexpected command")
			})
		}
	})
}

// testNode is the node id of every guard from newTestGuard. Diallers in this
// package expect it unless a test says otherwise. preVote sends to this
// server id.
const testNode = "peer"

func newTestGuard(t *testing.T, maxLevel, level uint32, secret string) *Guard {
	t.Helper()
	return newNodeGuard(t, testNode, maxLevel, level, secret)
}

func newNodeGuard(t *testing.T, nodeID string, maxLevel, level uint32, secret string) *Guard {
	t.Helper()
	logger, _ := logrustest.NewNullLogger()
	g := NewGuard(secret, maxLevel, nodeID, prometheus.NewPedanticRegistry(), logger)
	g.Seed(level)
	return g
}

func failures(g *Guard, p port, reason string) float64 {
	return testutil.ToFloat64(g.failures.WithLabelValues(p.channel, reason))
}

func tracked(g *Guard) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.conns)
}

var errPipeStalled = errors.New("pipe: dial and acc did not both return within 10 s")

// pipe runs dial and acc on the two ends of a net.Pipe and closes each end
// when its function returns. If either is still running after 10 s, it closes
// both ends and returns errPipeStalled for both.
func pipe(dial, acc func(net.Conn) error) (dialErr, accErr error) {
	dc, ac := net.Pipe()
	var stalled atomic.Bool
	watchdog := time.AfterFunc(10*time.Second, func() {
		stalled.Store(true)
		dc.Close()
		ac.Close()
	})
	defer watchdog.Stop()
	done := make(chan error, 1)
	go func() {
		err := acc(ac)
		ac.Close()
		done <- err
	}()
	dialErr = dial(dc)
	dc.Close()
	accErr = <-done
	if stalled.Load() {
		return errPipeStalled, errPipeStalled
	}
	return dialErr, accErr
}

// receive returns the next value on ch. It fails t if none arrives within 5 s.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("no value received within 5 s")
		panic("unreachable")
	}
}

// dialWith runs the dialler side, accepting only testNode.
func dialWith(g *Guard, channel string, level *uint32) func(net.Conn) error {
	return dialNaming(g, channel, level, testNode)
}

// dialNaming runs the dialler side, accepting nodeIDs. If level is not nil,
// it stores the acceptor's working level there.
func dialNaming(g *Guard, channel string, level *uint32, nodeIDs ...string) func(net.Conn) error {
	return func(c net.Conn) error {
		l, err := g.initiate(context.Background(), c, channel, nodeIDs)
		if level != nil {
			*level = l
		}
		return err
	}
}

func acceptWith(g *Guard, p port) func(net.Conn) error {
	return func(c net.Conn) error {
		_, err := g.accept(c, p)
		return err
	}
}

// deadlineConn records the first and the last deadline set on it.
type deadlineConn struct {
	net.Conn
	first    time.Time
	deadline struct {
		set bool
		at  time.Time
	}
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	if !c.deadline.set {
		c.first = t
	}
	c.deadline.set, c.deadline.at = true, t
	return c.Conn.SetDeadline(t)
}

// withDeadlines runs f on the pipe end wrapped in d.
func withDeadlines(d *deadlineConn, f func(net.Conn) error) func(net.Conn) error {
	return func(c net.Conn) error {
		d.Conn = c
		return f(d)
	}
}

// nonceReader returns b from one read of exactly len(b) bytes. Any other read
// fails t and returns an error.
type nonceReader struct {
	t    *testing.T
	b    []byte
	read bool
}

func (r *nonceReader) Read(p []byte) (int, error) {
	if r.read || len(p) != len(r.b) {
		r.t.Errorf("nonce read of %d bytes, earlier read: %v", len(p), r.read)
		return 0, io.ErrUnexpectedEOF
	}
	r.read = true
	return copy(p, r.b), nil
}

func discard(c net.Conn) error {
	io.Copy(io.Discard, c)
	return nil
}

// replySettings answers M1 the way an old grpc server does, with an HTTP/2
// SETTINGS frame.
func replySettings(c net.Conn) error {
	if _, err := io.ReadFull(c, make([]byte, m1Len)); err != nil {
		return err
	}
	_, err := c.Write([]byte{0, 0, 0, 4, 0, 0, 0, 0, 0})
	return err
}

// wantTag computes the HMAC-SHA256 tag, keyed by secret, over the label,
// channel, role, rA, rB, level and node digest. It does not call key.proof.
func wantTag(secret, channel, role string, rA, rB []byte, level byte, node []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte("weaviate-raft-auth-v1" + channel + role))
	m.Write(rA)
	m.Write(rB)
	m.Write([]byte{level})
	m.Write(node)
	return m.Sum(nil)
}

func m1For(k key, rA []byte) []byte {
	m1 := append([]byte{}, magicM1...)
	m1 = append(m1, k.id[:]...)
	return append(m1, rA...)
}

// m2For builds the M2 of an acceptor that is testNode.
func m2For(k key, channel string, rA, rB []byte, level byte) []byte {
	node := nodeDigest(testNode)
	m2 := append([]byte{}, magicM2...)
	m2 = append(m2, rB...)
	m2 = append(m2, level)
	m2 = append(m2, node[:]...)
	return append(m2, k.proof(channel, roleResponder, rA, rB, level, node[:])...)
}

// splitM2 returns rB, the level and the node digest of m2.
func splitM2(m2 []byte) (rB []byte, level byte, node []byte) {
	return m2[magicLen : magicLen+nonceLen], m2[magicLen+nonceLen], m2[magicLen+nonceLen+1 : m2Len-tagLen]
}

// m3For returns the M3 that answers m2, signed with k.
func m3For(k key, channel string, rA, m2 []byte) []byte {
	rB, level, node := splitM2(m2)
	return k.proof(channel, roleInitiator, rA, rB, level, node)
}
