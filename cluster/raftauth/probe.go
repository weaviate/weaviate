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
)

// Probe runs the TLS client handshake against the peer's port 8301 at rpcAddr,
// with no fallback. It fails for an old binary, a peer with no secret or
// another secret, and a certificate that names a node other than nodeID. A
// peer that holds the secret passes, whatever its RAFT_AUTH_ENFORCE setting.
func (g *Guard) Probe(ctx context.Context, rpcAddr, nodeID string) error {
	cfg, err := g.clientConfig()
	if err != nil {
		return err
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
		return err
	}
	conn := tls.Client(raw, cfg)
	defer conn.Close()
	return handshakeTLS(ctx, conn)
}
