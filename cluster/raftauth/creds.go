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
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/credentials"
)

const (
	securityProtocol = "weaviate-raft-auth"

	// frameHeaderLen is the length of an HTTP/2 frame header: a 24-bit
	// payload length, an 8-bit type, 8 bits of flags and a 32-bit stream id.
	frameHeaderLen    = 9
	frameTypeSettings = 0x4
	// maxFirstFrameLen is the largest frame payload HTTP/2 allows before the
	// peers exchange settings.
	maxFirstFrameLen = 16384
	// maxFallbackErrLen caps the handshake error text in a log line. The peer
	// controls its length: the error can list the peer's certificate names, or
	// the cipher suites and protocols it offers.
	maxFallbackErrLen = 512
)

// AuthInfo is the credentials.AuthInfo of a connection on port 8301. A TLS
// connection reports PrivacyAndIntegrity. A legacy connection reports
// NoSecurity.
type AuthInfo struct {
	credentials.CommonAuthInfo
	// Handshake is true for a TLS connection and false for a legacy one, on
	// both the client and the server side.
	Handshake bool
}

func (AuthInfo) AuthType() string {
	return securityProtocol
}

// ValidateAuthority allows any :authority header.
func (AuthInfo) ValidateAuthority(string) error {
	return nil
}

type transportCredentials struct {
	guard *Guard
}

// ServerCredentials returns the grpc credentials for the server on port 8301.
func ServerCredentials(guard *Guard) credentials.TransportCredentials {
	return &transportCredentials{guard: guard}
}

// ClientCredentials returns the grpc credentials for a client of port 8301.
// They accept any server certificate issued under the authority.
func ClientCredentials(guard *Guard) credentials.TransportCredentials {
	return &transportCredentials{guard: guard}
}

func authInfo(handshake bool) AuthInfo {
	level := credentials.NoSecurity
	if handshake {
		level = credentials.PrivacyAndIntegrity
	}
	return AuthInfo{
		CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: level},
		Handshake:      handshake,
	}
}

// ServerHandshake applies the acceptor rule. On success it sets a new
// deadline, handshakeTimeout from now, to cover the HTTP/2 setup. grpc clears
// that deadline.
func (c *transportCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, handshake, err := c.guard.acceptHandshake(rawConn, portRPC)
	if err != nil {
		return nil, nil, err
	}
	rawConn.SetDeadline(time.Now().Add(handshakeTimeout))
	return conn, authInfo(handshake), nil
}

// ClientHandshake starts TLS and offers h2. While the node does not enforce, it
// redials in plaintext when the reply is not TLS (logged at Debug) or when it
// refuses the server's certificate (logged at Warn). Refusing the certificate
// protects nothing then: anyone on the network path can already force
// plaintext by answering without TLS. Every other failure, and every failure
// while the node enforces, is an error.
//
// It returns the redialled connection without reading from it, so grpc sends
// its preface first; see firstFrameConn.
func (c *transportCredentials) ClientHandshake(ctx context.Context, _ string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	cfg, err := c.guard.clientConfig(alpnH2)
	if err != nil {
		return nil, nil, err
	}
	tc := tls.Client(rawConn, cfg)
	err = handshakeTLS(ctx, tc)
	if err == nil {
		return tc, authInfo(true), nil
	}
	if c.guard.Enforcing() {
		return nil, nil, err
	}
	var notTLS tls.RecordHeaderError
	var badCert *tls.CertificateVerificationError
	switch {
	case errors.As(err, &notTLS) && notTLS.Conn != nil:
		c.guard.logger.WithFields(logrus.Fields{
			"action": "raft_auth_fallback",
			"port":   portRPC.label,
			"remote": rawConn.RemoteAddr().String(),
		}).Debug("raft auth: peer answered without TLS, falling back to plaintext")
	case errors.As(err, &badCert):
		c.guard.logCertFallback(portRPC, rawConn.RemoteAddr().String(), err)
	default:
		return nil, nil, err
	}

	rawConn.Close()
	// A plain dialer bypasses grpc's proxy and keepalive dialer.
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", rawConn.RemoteAddr().String())
	if err != nil {
		return nil, nil, err
	}
	legacy, ok := c.guard.track(watchFirstFrame(ctx, raw))
	if !ok {
		raw.Close()
		return nil, nil, errLegacyRefused
	}
	return legacy, authInfo(false), nil
}

func (g *Guard) logCertFallback(p port, remote string, err error) {
	g.logger.WithFields(logrus.Fields{
		"action": "raft_auth_fallback",
		"port":   p.label,
		"remote": remote,
	}).Warnf("raft auth: peer's certificate did not verify, falling back to plaintext: %s", truncate(err.Error(), maxFallbackErrLen))
}

func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "..."
}

// firstFrameConn wraps a plaintext redial handed to grpc. grpc writes its
// preface, then waits for the server's first HTTP/2 frame with no deadline. So
// watchFirstFrame sets a read deadline, and Read clears it once that frame has
// fully arrived.
//
// Read passes the socket's bytes through unchanged. The first frame must be
// SETTINGS with at most maxFirstFrameLen payload bytes; otherwise the Read that
// completes its header returns an error and 0 bytes. An old grpc server sends
// SETTINGS first, so a working old peer always passes.
//
// Only Read uses the fields below. grpc calls Read from one goroutine.
type firstFrameConn struct {
	net.Conn
	header [frameHeaderLen]byte
	// headerSeen counts the header bytes read so far.
	headerSeen int
	// payloadLeft counts the payload bytes not yet read, once the header is
	// complete.
	payloadLeft int
	// whole is true once the frame has fully arrived.
	whole bool
}

func watchFirstFrame(ctx context.Context, conn net.Conn) *firstFrameConn {
	deadline := time.Now().Add(handshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetReadDeadline(deadline)
	return &firstFrameConn{Conn: conn}
}

func (c *firstFrameConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.whole {
		return n, err
	}
	rest := b[:n]
	if c.headerSeen < frameHeaderLen {
		k := copy(c.header[c.headerSeen:], rest)
		c.headerSeen += k
		rest = rest[k:]
		if c.headerSeen < frameHeaderLen {
			return n, err
		}
		if typ := c.header[3]; typ != frameTypeSettings {
			return 0, fmt.Errorf("raft auth: first frame after plaintext redial has type %#x, not SETTINGS", typ)
		}
		c.payloadLeft = int(c.header[0])<<16 | int(c.header[1])<<8 | int(c.header[2])
		if c.payloadLeft > maxFirstFrameLen {
			return 0, fmt.Errorf("raft auth: first frame after plaintext redial declares %d payload bytes, above %d", c.payloadLeft, maxFirstFrameLen)
		}
	}
	if len(rest) < c.payloadLeft {
		c.payloadLeft -= len(rest)
		return n, err
	}
	c.whole = true
	c.SetReadDeadline(time.Time{})
	return n, err
}

func (c *transportCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: securityProtocol}
}

func (c *transportCredentials) Clone() credentials.TransportCredentials {
	return &transportCredentials{guard: c.guard}
}

// OverrideServerName is unused by grpc.
func (c *transportCredentials) OverrideServerName(string) error {
	return nil
}
