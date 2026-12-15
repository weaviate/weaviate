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
	"fmt"
	"net"
	"slices"
)

// Probe runs the TLS client handshake against the peer's port 8301 at
// rpcAddr. It offers the two ALPN protocols that each name a level, and has
// no fallback. It returns the agreed level the negotiated protocol names, then
// closes the connection. Four kinds of peer fail it: an old binary, a peer
// with no secret, a peer with another secret, and a peer whose certificate
// names a node other than nodeID. A peer that holds the secret with
// enforcement disabled passes it.
func (g *Guard) Probe(ctx context.Context, rpcAddr, nodeID string) (uint32, error) {
	cfg, err := g.clientConfig(levelProtos...)
	if err != nil {
		return 0, err
	}
	// A failed check aborts the handshake on both ends.
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if name := cs.PeerCertificates[0].Subject.CommonName; name != nodeID {
			return fmt.Errorf("%w: %s holds the certificate of node %q, not %q", errWrongNode, rpcAddr, name, nodeID)
		}
		return nil
	}

	var d net.Dialer
	raw, err := d.DialContext(ctx, "tcp", rpcAddr)
	if err != nil {
		return 0, err
	}
	conn := tls.Client(raw, cfg)
	defer conn.Close()
	if err := handshakeTLS(ctx, conn); err != nil {
		return 0, err
	}
	proto := conn.ConnectionState().NegotiatedProtocol
	level := slices.Index(levelProtos, proto)
	if level < 0 {
		return 0, fmt.Errorf("%w: %s negotiated %q", errNoLevel, rpcAddr, proto)
	}
	return uint32(level), nil
}
