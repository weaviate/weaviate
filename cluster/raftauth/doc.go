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

// Package raftauth runs both Raft ports over mutual TLS 1.3 built from the
// Raft secret alone. The cluster agrees on an auth level through Raft. It is
// 0 before enforcement and rises once, to 1, when every member has proved the
// secret. From then on each node enforces on every connection, unless its
// RAFT_AUTH_DISABLE_ENFORCEMENT setting is true. The working level is the
// level a node enforces: 1 while it enforces and 0 otherwise. A node with no
// secret never enforces.
//
// Every node holding the secret derives the same certificate authority: HKDF
// of the secret seeds its Ed25519 key, and its certificate is built from a
// fixed template. Each node issues itself a certificate under that authority,
// with a fresh key. The certificate's common name is the node id and its DNS
// name is "weaviate-raft". Nothing is read from or written to disk. Every
// certificate is valid from 2000 to 9999, and no TLS session is resumed, so
// any clock in that window works.
//
// Both ends verify the other's certificate against the authority alone. A
// party without the secret cannot connect, and cannot read or change the
// traffic it relays. Ordinary dials accept any certificate issued under the
// authority and check no address. Only Guard.Probe also checks the node id: it
// refuses a certificate that names a node other than the one it probes. A
// port 8301 server names its agreed level as its first ALPN protocol, so the
// probe learns the level from the TLS handshake.
//
// A legacy connection is one that does not start TLS. The acceptor tells it
// from a TLS connection by the first byte: 0x16 opens a TLS record. Before
// enforcement it accepts and tracks a legacy connection; while the node
// enforces it refuses one, and enforcement closes the tracked ones. A node
// with no secret closes a TLS connection at once and logs it at Debug only.
//
// A node holding the secret always starts TLS when it dials either port.
// Before enforcement, it redials in plaintext in two cases. First, the peer
// cannot answer with TLS: on port 8300 it closes the connection, and on port
// 8301 its reply is not TLS, as from an old node or one with no secret.
// Second, the dialler refuses the peer's certificate, as when the peer holds
// another secret. It logs the second case at Warn. A plaintext connection
// proves no secret. Guard.Probe has no fallback, so it still fails for a peer
// reached this way. While the node enforces, both failures are errors. A node
// with no secret dials in plaintext.
package raftauth
