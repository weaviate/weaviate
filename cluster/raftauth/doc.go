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

// Package raftauth authenticates both Raft ports with a three-pass mutual
// handshake (ISO/IEC 9798-4 with HMAC-SHA256). It enforces, on every
// connection, the auth level the cluster agreed on through Raft.
//
// The handshake is three messages. The dialler opens the connection and the
// acceptor receives it:
//
//   - M1, dialler to acceptor: the magic "WRA1", the id of the dialler's key,
//     and a random nonce rA. It proves nothing. The acceptor does not read the
//     id. The id is sent so that a later version can accept more than one
//     secret without changing M1's layout.
//   - M2, acceptor to dialler: the magic "WRA2", a random nonce rB, the
//     acceptor's working level, the SHA-256 of the acceptor's node id, and a
//     tag. The tag proves the acceptor holds the secret and is that node. The
//     dialler compares that digest with the node ids it expects, and sends
//     no M3 if none matches.
//   - M3, dialler to acceptor: a tag. It proves the dialler holds the secret.
//
// Each tag is an HMAC over both nonces, the level, the acceptor's node
// digest, the port and the sender's role (see key.proof). The secret itself
// is never sent.
package raftauth
