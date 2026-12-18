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
	"errors"
	"net"
	"time"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/log"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

var (
	errNotAdvertisable = errors.New("local bind address is not advertisable")
	errNotTCP          = errors.New("local address is not a TCP address")
)

// streamLayer is a raft.StreamLayer over TCP that applies the guard's acceptor
// and dialler rules. Its listen and dial logic is copied from
// raft.TCPStreamLayer, which cannot be reused: its fields and constructor are
// unexported, and the exported constructors hide the layer inside a transport.
// Close closes the listener only; Dial keeps working, as on
// raft.TCPStreamLayer.
type streamLayer struct {
	*guardedListener
	advertise net.Addr
}

// NewTransport returns a raft.NetworkTransport on bindAddr whose stream layer
// enforces guard on port 8300. It takes the settings
// resolver.NewTCPTransport passes to raft.NewTCPTransportWithConfig. With a
// guard that holds no secret it returns errNoSecret and opens no listener.
func NewTransport(
	guard *Guard,
	bindAddr string,
	advertise net.Addr,
	addrProvider raft.ServerAddressProvider,
	maxPool int,
	timeout time.Duration,
	logger *logrus.Logger,
) (*raft.NetworkTransport, error) {
	if !guard.Enabled() {
		return nil, errNoSecret
	}
	stream, err := newStreamLayer(guard, bindAddr, advertise, logger)
	if err != nil {
		return nil, err
	}
	return raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		ServerAddressProvider: addrProvider,
		MaxPool:               maxPool,
		Timeout:               timeout,
		Logger:                log.NewHCLogrusLogger("raft-net", logger),
		Stream:                stream,
	}), nil
}

func newStreamLayer(guard *Guard, bindAddr string, advertise net.Addr, logger logrus.FieldLogger) (*streamLayer, error) {
	list, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, err
	}
	l := &streamLayer{
		guardedListener: newGuardedListener(guard, portTCP, list, logger),
		advertise:       advertise,
	}

	addr, ok := l.Addr().(*net.TCPAddr)
	if !ok {
		list.Close()
		return nil, errNotTCP
	}
	if addr.IP == nil || addr.IP.IsUnspecified() {
		list.Close()
		return nil, errNotAdvertisable
	}

	enterrors.GoWrapper(l.serve, logger)
	return l, nil
}

func (l *streamLayer) Addr() net.Addr {
	if l.advertise != nil {
		return l.advertise
	}
	return l.guardedListener.Addr()
}

// Dial dials address within timeout, applying the dialler rule of
// Guard.dial. On this port, a node that does not enforce falls back to
// plaintext when the peer closes before any TLS reply, as an old raft
// transport and a node with no secret do. A peer that answers without TLS is
// an error, not a fallback.
func (l *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	// A zero timeout means no timeout, as for net.DialTimeout.
	ctx := context.Background()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	return l.guard.dial(ctx, portTCP, string(address))
}
