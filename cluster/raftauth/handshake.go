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
	"time"
)

const (
	magicLen = 4
	keyIDLen = 8
	nonceLen = 32
	nodeLen  = sha256.Size
	tagLen   = sha256.Size

	// M1 holds the magic, the key id and rA.
	m1Len = magicLen + keyIDLen + nonceLen
	// M2 holds the magic, rB, the level, the acceptor's node digest and the
	// tag.
	m2Len = magicLen + nonceLen + 1 + nodeLen + tagLen
	m3Len = tagLen

	handshakeTimeout = 3 * time.Second

	proofLabel = "weaviate-raft-auth-v1"
	keyIDLabel = "weaviate-raft-auth-key-id"

	// channelTCP and channelRPC bind a proof to the port it was made on.
	channelTCP = "raft-tcp"
	channelRPC = "raft-rpc"

	roleResponder = "responder"
	roleInitiator = "initiator"
)

var (
	magicM1 = []byte("WRA1")
	magicM2 = []byte("WRA2")
	// magicPrefix is shared by every handshake version.
	magicPrefix = []byte("WRA")
)

var (
	errLegacy         = errors.New("raft auth: peer did not answer with the handshake")
	errUnknownVersion = errors.New("raft auth: unknown handshake version")
	errBadProof       = errors.New("raft auth: peer did not prove the secret")
	errReflectedNonce = errors.New("raft auth: peer reused the nonce")
	errNoSecret       = errors.New("raft auth: no secret configured")
	errWrongNode      = errors.New("raft auth: peer is not the node dialled")
	errLegacyRefused  = errors.New("raft auth: connection without handshake refused at auth level 2")
)

type key struct {
	secret []byte
	id     [keyIDLen]byte
}

func newKey(secret string) key {
	k := key{secret: []byte(secret)}
	m := hmac.New(sha256.New, k.secret)
	m.Write([]byte(keyIDLabel))
	copy(k.id[:], m.Sum(nil))
	return k
}

// proof is HMAC(K, label ‖ channel ‖ role ‖ rA ‖ rB ‖ level ‖ node), where
// node is the SHA-256 of the acceptor's node id. Every input has a fixed
// length, so the concatenation is unambiguous.
func (k key) proof(channel, role string, rA, rB []byte, level byte, node []byte) []byte {
	m := hmac.New(sha256.New, k.secret)
	m.Write([]byte(proofLabel))
	m.Write([]byte(channel))
	m.Write([]byte(role))
	m.Write(rA)
	m.Write(rB)
	m.Write([]byte{level})
	m.Write(node)
	return m.Sum(nil)
}

// nodeDigest returns the SHA-256 of a node id, the form M2 carries.
func nodeDigest(nodeID string) [nodeLen]byte {
	return sha256.Sum256([]byte(nodeID))
}

func (g *Guard) nonce() ([]byte, error) {
	n := make([]byte, nonceLen)
	if _, err := io.ReadFull(g.rand, n); err != nil {
		return nil, fmt.Errorf("raft auth: generate nonce: %w", err)
	}
	return n, nil
}

// initiate runs the dialler side of the handshake on conn and returns the
// acceptor's working level from M2. nodeIDs lists the nodes the dialler
// accepts. After M2's tag verifies, initiate compares M2's node digest with
// nodeIDs. If none matches, or nodeIDs is empty, it returns errWrongNode and
// sends no M3, so the acceptor fails too. If the reply does not start with
// WRA2, it returns errLegacy and the caller decides whether to fall back.
func (g *Guard) initiate(ctx context.Context, conn net.Conn, channel string, nodeIDs []string) (uint32, error) {
	if !g.Enabled() {
		return 0, errNoSecret
	}
	deadline := time.Now().Add(handshakeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	defer conn.SetDeadline(time.Time{})

	rA, err := g.nonce()
	if err != nil {
		return 0, err
	}
	k := g.key
	m1 := make([]byte, 0, m1Len)
	m1 = append(m1, magicM1...)
	m1 = append(m1, k.id[:]...)
	m1 = append(m1, rA...)
	if _, err := conn.Write(m1); err != nil {
		return 0, fmt.Errorf("raft auth: send handshake: %w", err)
	}

	m2 := make([]byte, m2Len)
	if _, err := io.ReadFull(conn, m2[:magicLen]); err != nil {
		return 0, fmt.Errorf("raft auth: read handshake reply: %w", err)
	}
	if !bytes.Equal(m2[:magicLen], magicM2) {
		return 0, errLegacy
	}
	if _, err := io.ReadFull(conn, m2[magicLen:]); err != nil {
		return 0, fmt.Errorf("raft auth: read handshake reply: %w", err)
	}
	rB := m2[magicLen : magicLen+nonceLen]
	level := m2[magicLen+nonceLen]
	node := m2[magicLen+nonceLen+1 : magicLen+nonceLen+1+nodeLen]
	tag := m2[magicLen+nonceLen+1+nodeLen:]
	if bytes.Equal(rA, rB) {
		return 0, errReflectedNonce
	}

	if !hmac.Equal(tag, k.proof(channel, roleResponder, rA, rB, level, node)) {
		return 0, errBadProof
	}
	if !namesNode(node, nodeIDs) {
		return 0, fmt.Errorf("%w: %s proved another node than %q", errWrongNode, conn.RemoteAddr(), nodeIDs)
	}
	if _, err := conn.Write(k.proof(channel, roleInitiator, rA, rB, level, node)); err != nil {
		return 0, fmt.Errorf("raft auth: send handshake proof: %w", err)
	}
	return uint32(level), nil
}

// namesNode reports whether node is the digest of one of nodeIDs.
func namesNode(node []byte, nodeIDs []string) bool {
	for _, id := range nodeIDs {
		d := nodeDigest(id)
		if bytes.Equal(node, d[:]) {
			return true
		}
	}
	return false
}

// respond runs the acceptor side of the handshake on conn. head holds the
// bytes of M1 the caller already read. The caller owns the deadline.
func (g *Guard) respond(conn net.Conn, channel string, head []byte) error {
	if !g.Enabled() {
		return errNoSecret
	}
	m1 := make([]byte, m1Len)
	n := copy(m1, head)
	if n < magicLen {
		if _, err := io.ReadFull(conn, m1[n:magicLen]); err != nil {
			return fmt.Errorf("raft auth: read handshake: %w", err)
		}
		n = magicLen
	}
	if !bytes.Equal(m1[:magicLen], magicM1) {
		return fmt.Errorf("%w %q", errUnknownVersion, m1[:magicLen])
	}
	if _, err := io.ReadFull(conn, m1[n:]); err != nil {
		return fmt.Errorf("raft auth: read handshake: %w", err)
	}
	rA := m1[magicLen+keyIDLen:]

	k := g.key
	rB, err := g.nonce()
	if err != nil {
		return err
	}
	if bytes.Equal(rA, rB) {
		return errReflectedNonce
	}
	level := byte(g.Working())
	node := g.node[:]

	m2 := make([]byte, 0, m2Len)
	m2 = append(m2, magicM2...)
	m2 = append(m2, rB...)
	m2 = append(m2, level)
	m2 = append(m2, node...)
	m2 = append(m2, k.proof(channel, roleResponder, rA, rB, level, node)...)
	if _, err := conn.Write(m2); err != nil {
		return fmt.Errorf("raft auth: send handshake reply: %w", err)
	}

	m3 := make([]byte, m3Len)
	if _, err := io.ReadFull(conn, m3); err != nil {
		return fmt.Errorf("raft auth: read handshake proof: %w", err)
	}
	if !hmac.Equal(m3, k.proof(channel, roleInitiator, rA, rB, level, node)) {
		return errBadProof
	}
	return nil
}
