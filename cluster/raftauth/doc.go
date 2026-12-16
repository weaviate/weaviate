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

// Package raftauth runs both Raft ports over mutual TLS 1.3 built from the Raft
// secret alone. A party without the secret cannot connect, and cannot read or
// change traffic it relays.
//
// The cluster agrees on an auth level through Raft. It is 0 before enforcement
// and rises once, to 1, when every member has proved the secret. A node's
// working level is the level it enforces: the agreed level, or 0 while it has
// no secret or its RAFT_AUTH_DISABLE_ENFORCEMENT setting is true.
//
// Every node holding the secret derives the same certificate authority: HKDF of
// the secret seeds its Ed25519 key, and its certificate template is fixed. Each
// node issues itself a certificate under it, with a fresh key, the node id as
// common name and "weaviate-raft" as DNS name. Nothing touches disk.
// Certificates are valid from 2000 to 9999 and no TLS session is resumed, so
// any clock in that window works.
//
// Both ends verify the other's certificate against the authority alone and
// check no address. Only Guard.Probe also checks the node id, and it never
// falls back to plaintext. A port 8301 server names its agreed level as its
// first ALPN protocol, so the probe learns the level from the handshake.
//
// A legacy connection is one that does not start TLS: its first byte is not
// 0x16. Before enforcement the acceptor accepts and tracks it. While the node
// enforces, the acceptor refuses it, and enforcement closes the tracked ones. A
// node with no secret closes a TLS connection and logs it at Debug only.
//
// A node holding the secret always dials with TLS; a node with none dials in
// plaintext. Before enforcement the dialler redials in plaintext in two cases:
// the peer cannot answer with TLS (an old node, or one with no secret), or the
// dialler refuses the peer's certificate (the peer holds another secret), which
// it logs at Warn. While the node enforces, both cases are errors.
package raftauth
