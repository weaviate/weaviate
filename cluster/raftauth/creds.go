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
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"google.golang.org/grpc/credentials"
)

const securityProtocol = "weaviate-raft-auth"

// AuthInfo is the credentials.AuthInfo of a connection on port 8301. The
// handshake authenticates without encrypting, so it reports NoSecurity.
type AuthInfo struct {
	credentials.CommonAuthInfo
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

// ClientCredentials returns the grpc credentials for clients of port 8301.
func ClientCredentials(guard *Guard) credentials.TransportCredentials {
	return &transportCredentials{guard: guard}
}

func authInfo() AuthInfo {
	return AuthInfo{credentials.CommonAuthInfo{SecurityLevel: credentials.NoSecurity}}
}

// ServerHandshake applies the acceptor rule. On success it sets a new
// deadline, handshakeTimeout from now, to cover the HTTP/2 setup. grpc clears
// that deadline.
func (c *transportCredentials) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, err := c.guard.accept(rawConn, portRPC)
	if err != nil {
		return nil, nil, err
	}
	rawConn.SetDeadline(time.Now().Add(handshakeTimeout))
	return conn, authInfo(), nil
}

// ClientHandshake always sends M1. If the peer does not answer with the
// handshake, it redials in plaintext below working level 2 and returns the
// error at level 2. The fallback lets a node reach both old peers and level-2
// peers.
func (c *transportCredentials) ClientHandshake(ctx context.Context, _ string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	_, err := c.guard.initiate(ctx, rawConn, channelRPC)
	if err == nil {
		return rawConn, authInfo(), nil
	}
	if !errors.Is(err, errLegacy) || c.guard.Working() >= 2 {
		return nil, nil, err
	}

	rawConn.Close()
	// A plain dialer bypasses grpc's proxy and keepalive dialer.
	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", rawConn.RemoteAddr().String())
	if err != nil {
		return nil, nil, err
	}
	conn, err := awaitFirstByte(ctx, raw)
	if err != nil {
		raw.Close()
		return nil, nil, err
	}
	tc, ok := c.guard.track(conn)
	if !ok {
		conn.Close()
		return nil, nil, errLegacyRefused
	}
	return tc, authInfo(), nil
}

// awaitFirstByte reads the server's first byte on a plaintext redial, then
// clears the conn's deadline. The read fails after handshakeTimeout, or at
// ctx's deadline if that comes first. It returns conn with that byte put back.
// Without this read, grpc would wait for the server preface with no deadline.
// An old grpc server sends its SETTINGS frame before it reads anything, so a
// working old peer always passes.
func awaitFirstByte(ctx context.Context, conn net.Conn) (net.Conn, error) {
	deadline := time.Now().Add(handshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	head := make([]byte, 1)
	if _, err := io.ReadFull(conn, head); err != nil {
		return nil, fmt.Errorf("raft auth: read first byte after plaintext redial: %w", err)
	}
	conn.SetDeadline(time.Time{})
	return &prefixConn{Conn: conn, prefix: head}, nil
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
