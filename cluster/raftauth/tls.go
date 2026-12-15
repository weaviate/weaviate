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
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"time"
)

const (
	// handshakeTimeout bounds the acceptor's read of the first byte, the
	// TLS handshake on either side, and the wait for the server's first frame
	// after a plaintext redial.
	handshakeTimeout = 3 * time.Second

	// recordTypeHandshake is the first byte of a TLS connection: the record
	// type of the ClientHello.
	recordTypeHandshake = 0x16

	// authorityInfo is the HKDF info that derives the authority's key from
	// the secret.
	authorityInfo = "weaviate-raft-auth-ca-v1"
	// serverName is the DNS name of every node certificate. Clients verify it
	// in place of an address, so no address change affects a connection.
	serverName = "weaviate-raft"

	alpnH2 = "h2"
	// levelProtoPrefix is the prefix of the ALPN protocol name through which
	// a port 8301 server names its agreed level.
	levelProtoPrefix = "weaviate-raft-auth-level-"
)

var (
	// Every certificate is valid from notBefore to notAfter, so any clock in
	// that window accepts it.
	notBefore = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	notAfter  = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

	// levelProtos holds the level protocol of each level, indexed by level:
	// 0 before enforcement and 1 under it.
	levelProtos = []string{levelProto(0), levelProto(1)}
)

var (
	errNoSecret  = errors.New("raft auth: no secret configured")
	errWrongNode = errors.New("raft auth: peer is not the node dialled")
	errNoLevel   = errors.New("raft auth: peer named no raft auth level")
)

func levelProto(level uint32) string {
	return fmt.Sprintf("%s%d", levelProtoPrefix, level)
}

// newIdentity derives the authority from secret and issues a certificate
// under it for the node nodeID. It returns a pool holding only the authority,
// and the node certificate with its key.
func newIdentity(secret, nodeID string) (*x509.CertPool, *tls.Certificate, error) {
	ca, caKey, err := newAuthority(secret)
	if err != nil {
		return nil, nil, fmt.Errorf("authority: %w", err)
	}
	cert, err := newNodeCertificate(ca, caKey, nodeID)
	if err != nil {
		return nil, nil, fmt.Errorf("node certificate: %w", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return pool, cert, nil
}

// newAuthority returns the self-signed authority certificate and its key.
// The key is derived from secret, the template is fixed, and Ed25519 signs
// deterministically. So every node holding secret builds the same authority.
func newAuthority(secret string) (*x509.Certificate, ed25519.PrivateKey, error) {
	seed, err := hkdf.Key(sha256.New, []byte(secret), nil, authorityInfo, ed25519.SeedSize)
	if err != nil {
		return nil, nil, err
	}
	key := ed25519.NewKeyFromSeed(seed)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "weaviate raft auth authority"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return nil, nil, err
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	return ca, key, nil
}

// newNodeCertificate issues a certificate for the node nodeID under ca, with
// a fresh key. It names nodeID as its common name and serverName as its DNS
// name, and serves as both a server and a client certificate.
func newNodeCertificate(ca *x509.Certificate, caKey ed25519.PrivateKey, nodeID string) (*tls.Certificate, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: nodeID},
		DNSNames:     []string{serverName},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, pub, caKey)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}

// newServerConfig returns a TLS server config that requires a client
// certificate issued under the authority. With withLevel, as on port 8301,
// the server lists two ALPN protocols: first one that names its agreed
// level, then h2. It reads the agreed level for each connection. Go picks
// the first server protocol the client offers.
func (g *Guard) newServerConfig(withLevel bool) *tls.Config {
	cfg := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{*g.cert},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              g.pool,
		SessionTicketsDisabled: true,
	}
	if !withLevel {
		return cfg
	}
	base := cfg.Clone()
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		c := base.Clone()
		c.NextProtos = []string{levelProto(g.Agreed()), alpnH2}
		return c, nil
	}
	return cfg
}

// serverConfig returns the TLS server config for port p.
func (g *Guard) serverConfig(p port) (*tls.Config, error) {
	if !g.Enabled() {
		return nil, errNoSecret
	}
	if p.levelProto {
		return g.rpcServer, nil
	}
	return g.tcpServer, nil
}

// clientConfig returns the TLS client config. It accepts any server
// certificate issued under the authority, and offers nextProtos through ALPN.
func (g *Guard) clientConfig(nextProtos ...string) (*tls.Config, error) {
	if !g.Enabled() {
		return nil, errNoSecret
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{*g.cert},
		RootCAs:                g.pool,
		ServerName:             serverName,
		NextProtos:             nextProtos,
		SessionTicketsDisabled: true,
	}, nil
}

// handshakeTLS runs conn's handshake, on the client or the server side. The
// deadline is handshakeTimeout from now, or ctx's deadline if that is earlier.
// It clears the deadline afterwards.
func handshakeTLS(ctx context.Context, conn *tls.Conn) error {
	deadline := time.Now().Add(handshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	defer conn.SetDeadline(time.Time{})
	return conn.HandshakeContext(ctx)
}
