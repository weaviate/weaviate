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
// A node enforces raft auth when it holds the secret and its RAFT_AUTH_ENFORCE
// setting is true. Each node decides for itself. The guard reads the setting on
// every connection, so a change through the runtime overrides file applies
// without a restart. The cluster is protected only once every node enforces: a
// node that does not enforce accepts plaintext Raft messages, and a party
// without the secret can act on the cluster through it.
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
// falls back to plaintext.
//
// A legacy connection is one that does not start TLS: its first byte is not
// 0x16. While the node does not enforce, the acceptor accepts and tracks it.
// While the node enforces, the acceptor refuses it, and turning enforcement on
// closes the tracked ones.
//
// A node with no secret uses none of this package's listeners. On port 8300 it
// runs raft's own transport, which fails a TLS connection as an unknown RPC
// type, logs an Error and closes it. On port 8301 it serves plain grpc.
// cluster.Store builds NewTransport, and rpc.Server.Open serves on
// NewRPCListener, only when a secret is set. This package refuses a guard with
// no secret. Guard.DialRPC and NewTransport return an error and open no
// connection or listener. The acceptor closes every connection and returns an
// error, so a listener from NewRPCListener passes none on.
//
// A node holding the secret always dials with TLS. While the node does not
// enforce, the dialler redials in plaintext in two cases: the peer cannot
// answer with TLS (an old node, or one with no secret), or the dialler refuses
// the peer's certificate (the peer holds another secret), which it logs at
// Warn. While the node enforces, both cases are errors. On port 8300, a peer
// that cannot answer with TLS closes the connection. On port 8301, it sends its
// grpc SETTINGS frame instead.
//
// On port 8301 the acceptor and the dialler run below grpc, through
// NewRPCListener and Guard.DialRPC. Every connection grpc sees needs no further
// handshake, so grpc runs with insecure transport credentials. A node holding
// the secret dials port 8301 directly, so it ignores HTTPS_PROXY. After a
// plaintext redial, grpc's connect deadline, not HandshakeTimeout, bounds the
// wait for the server's first HTTP/2 frame.
package raftauth
