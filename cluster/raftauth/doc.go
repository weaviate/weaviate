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
// Raft secret alone. It enforces, on every connection, the auth level the
// cluster agreed on through Raft.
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
// port 8301 server names its working level as its first ALPN protocol, so the
// probe learns the level from the TLS handshake.
//
// A legacy connection is one that does not start TLS. The acceptor tells it
// from a TLS connection by the first byte: 0x16 opens a TLS record. A dialler
// of port 8300 starts TLS from working level 1. A client of port 8301 always
// starts TLS. Below working level 2, it redials in plaintext in two cases.
// First, the reply is not TLS, as from an old server or one with no secret.
// Second, the client refuses the server's certificate, as when the server
// holds another secret. It logs the second case at Warn. A plaintext
// connection proves no secret. Guard.Probe has no fallback, so it still fails
// for a peer reached this way. At working level 2 the client returns both
// failures as errors.
package raftauth
