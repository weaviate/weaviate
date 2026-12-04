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
	"net"
)

// Probe runs the dialler side of the handshake against the peer's port 8301 at
// rpcAddr, with no fallback, and returns the peer's working level. An old
// binary, a peer with no secret, a peer with another secret and a peer whose
// node id is not nodeID all fail it.
func (g *Guard) Probe(ctx context.Context, rpcAddr, nodeID string) (uint32, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", rpcAddr)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	return g.initiate(ctx, conn, channelRPC, []string{nodeID})
}
