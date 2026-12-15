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
	frameHeaderLen = 9
	// frameTypeSettings is the type of an HTTP/2 SETTINGS frame.
	frameTypeSettings = 0x4
	// maxFirstFrameLen is the largest frame payload HTTP/2 allows before the
	// peers exchange settings.
	maxFirstFrameLen = 16384
	// maxFallbackErrLen is the longest handshake error text a log line
	// carries. The error can list the names in the peer's certificate, or the
	// cipher suites and protocols the peer offers, so the peer decides how
	// long it is.
	maxFallbackErrLen = 512
)

// AuthInfo is the credentials.AuthInfo of a connection on port 8301. A TLS
// connection reports PrivacyAndIntegrity. A legacy connection reports
// NoSecurity.
type AuthInfo struct {
	credentials.CommonAuthInfo
	// Handshake is true for a TLS connection. It is false for a legacy
	// connection, on both the client and the server side.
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

// ClientHandshake always starts TLS and offers h2. Before enforcement it
// redials in plaintext in two cases. First, the reply is not TLS, as from an
// old server or one with no secret. Second, this client refuses the server's
// certificate, as when the server holds another secret. It logs the first
// case at Debug and the second at Warn. Before enforcement anyone on the
// network path can already force plaintext by answering without TLS, so
// refusing the certificate protects nothing. While the node enforces, both
// failures are returned as errors. The fallback lets a node reach both old
// peers and enforcing peers.
// It returns the redialled connection without reading from it, so grpc sends
// its preface first; see firstFrameConn. Any other failure is returned as an
// error.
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
	if c.guard.enforcing() {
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

// logCertFallback logs at Warn that a dial on port p to remote falls back to
// plaintext because this node refused the peer's certificate, with err cut
// to maxFallbackErrLen bytes.
func (g *Guard) logCertFallback(p port, remote string, err error) {
	g.logger.WithFields(logrus.Fields{
		"action": "raft_auth_fallback",
		"port":   p.label,
		"remote": remote,
	}).Warnf("raft auth: peer's certificate did not verify, falling back to plaintext: %s", truncate(err.Error(), maxFallbackErrLen))
}

// truncate returns s cut to limit bytes, with "..." appended if it was cut.
func truncate(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit] + "..."
}

// firstFrameConn wraps a plaintext redial that is handed to grpc. grpc writes
// its preface, then waits for the server's first HTTP/2 frame with no
// deadline. watchFirstFrame sets a read deadline for that wait. Read clears it
// once the whole frame has arrived.
//
// Read returns the socket's bytes unchanged. Until the first frame has fully
// arrived, Read also checks it. The frame must be SETTINGS, with at most
// maxFirstFrameLen payload bytes. If it is not, the Read that completes the
// frame header returns an error and 0 bytes. An old grpc server sends its
// SETTINGS frame first, so a working old peer always passes.
//
// Only Read uses the fields below. grpc calls Read from one goroutine.
type firstFrameConn struct {
	net.Conn
	header [frameHeaderLen]byte
	// headerSeen counts the header bytes read so far.
	headerSeen int
	// Once the header is complete, payloadLeft counts the payload bytes not
	// yet read, until the frame is whole.
	payloadLeft int
	// whole is true once the frame has fully arrived and the deadline is
	// cleared.
	whole bool
}

// watchFirstFrame sets conn's read deadline to handshakeTimeout from now, or
// to ctx's deadline if that is sooner. It returns conn wrapped in a
// firstFrameConn.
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
