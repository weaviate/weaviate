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
	"io"
	"net"
	"syscall"

	"github.com/sirupsen/logrus"
)

// maxFallbackErrLen caps the handshake error text in a log line. The peer
// controls its length: the error can list the peer's certificate names, or the
// cipher suites and protocols it offers.
const maxFallbackErrLen = 512

// DialRPC dials addr, a peer's port 8301, for grpc.WithContextDialer. It
// applies the dialler rule of the package doc, falling back when the peer
// answers without TLS. The connection it returns needs no further handshake.
func (g *Guard) DialRPC(ctx context.Context, addr string) (net.Conn, error) {
	return g.dial(ctx, portRPC, addr)
}

// dial dials address on port p. With no secret it returns errNoSecret and
// opens no connection. With the secret it runs the TLS client handshake within
// ctx and HandshakeTimeout. While the node does not enforce, it redials in
// plaintext when p.peerNotTLS matches the handshake error (logged at Debug),
// or when it refuses the peer's certificate (logged at Warn). Every other
// failure, and every failure while the node enforces, is an error. The guard
// tracks each plaintext connection. The returned connection carries no
// deadline.
func (g *Guard) dial(ctx context.Context, p port, address string) (net.Conn, error) {
	if !g.Enabled() {
		return nil, errNoSecret
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	cfg, err := g.clientConfig()
	if err != nil {
		conn.Close()
		return nil, err
	}
	tc := tls.Client(conn, cfg)
	err = handshakeTLS(ctx, tc)
	if err == nil {
		return tc, nil
	}
	conn.Close()
	if g.Enforcing() {
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}
	var badCert *tls.CertificateVerificationError
	switch {
	case p.peerNotTLS(err):
		g.logger.WithFields(logrus.Fields{
			"action": "raft_auth_fallback",
			"port":   p.label,
			"remote": address,
		}).Debugf("raft auth: %s, falling back to plaintext: %v", p.notTLSReply, err)
	case errors.As(err, &badCert):
		g.logCertFallback(p, address, err)
	default:
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}

	conn, err = d.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	return g.trackDialled(conn, p)
}

func (g *Guard) trackDialled(conn net.Conn, p port) (net.Conn, error) {
	tc, ok := g.track(conn, p)
	if !ok {
		conn.Close()
		return nil, errLegacyRefused
	}
	return tc, nil
}

// peerClosed reports whether err shows that the peer closed the connection on
// receiving the ClientHello, as raft's own transport does. An old node and a
// node with no secret run raft's own transport on port 8300.
func peerClosed(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)
}

// peerAnsweredPlain reports whether err shows that the peer's first bytes are
// not a TLS record. A grpc server does this: it sends its SETTINGS frame
// before it reads. A RecordHeaderError with a nil Conn comes from a malformed
// TLS record instead, so it does not count.
func peerAnsweredPlain(err error) bool {
	var notTLS tls.RecordHeaderError
	return errors.As(err, &notTLS) && notTLS.Conn != nil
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
