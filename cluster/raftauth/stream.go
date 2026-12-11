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
	"errors"
	"fmt"
	"net"
	"sync"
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

// streamLayer is a raft.StreamLayer over TCP that applies the guard's
// acceptor and dialler rules. Its listen and dial logic is copied from
// raft.TCPStreamLayer. Code outside the raft package cannot reuse that type:
// its fields and its constructor are unexported, and the exported
// constructors return a transport with the layer hidden inside.
type streamLayer struct {
	guard     *Guard
	advertise net.Addr
	listener  net.Listener
	logger    logrus.FieldLogger

	acceptCh  chan net.Conn
	closeCh   chan struct{}
	closeOnce sync.Once
}

// NewTransport returns a raft.NetworkTransport on bindAddr whose stream layer
// enforces guard on port 8300. It takes the settings
// resolver.NewTCPTransport passes to raft.NewTCPTransportWithConfig.
func NewTransport(
	guard *Guard,
	bindAddr string,
	advertise net.Addr,
	addrProvider raft.ServerAddressProvider,
	maxPool int,
	timeout time.Duration,
	logger *logrus.Logger,
) (*raft.NetworkTransport, error) {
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
		guard:     guard,
		advertise: advertise,
		listener:  list,
		logger:    logger,
		acceptCh:  make(chan net.Conn),
		closeCh:   make(chan struct{}),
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

// serve accepts raw connections and runs the acceptor rule on each in its
// own goroutine, so a silent peer does not delay the others.
func (l *streamLayer) serve() {
	const maxDelay = time.Second
	var delay time.Duration
	for {
		conn, err := l.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			delay = min(max(2*delay, 5*time.Millisecond), maxDelay)
			l.logger.WithField("action", "raft_auth_accept").Warnf("accept raft connection: %v", err)
			time.Sleep(delay)
			continue
		}
		delay = 0
		enterrors.GoWrapper(func() { l.handle(conn) }, l.logger)
	}
}

func (l *streamLayer) handle(raw net.Conn) {
	conn, err := l.guard.accept(raw, portTCP)
	if err != nil {
		return
	}
	select {
	case l.acceptCh <- conn:
	case <-l.closeCh:
		conn.Close()
	}
}

// Accept returns the next connection the acceptor rule let through. It
// returns an error only after Close, because raft backs off on every Accept
// error.
func (l *streamLayer) Accept() (net.Conn, error) {
	select {
	case conn := <-l.acceptCh:
		return conn, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

// Close closes the listener only; Dial keeps working, as on
// raft.TCPStreamLayer.
func (l *streamLayer) Close() error {
	var err error
	l.closeOnce.Do(func() {
		close(l.closeCh)
		err = l.listener.Close()
	})
	return err
}

func (l *streamLayer) Addr() net.Addr {
	if l.advertise != nil {
		return l.advertise
	}
	return l.listener.Addr()
}

// Dial runs the TLS client handshake at working level 1 and above, and
// returns the *tls.Conn. It accepts any server certificate issued under the
// authority. At level 0 it dials plaintext and tracks the connection in the
// guard.
func (l *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", string(address), timeout)
	if err != nil {
		return nil, err
	}
	if l.guard.Working() == 0 {
		tc, ok := l.guard.track(conn)
		if !ok {
			conn.Close()
			return nil, errLegacyRefused
		}
		return tc, nil
	}
	cfg, err := l.guard.clientConfig()
	if err != nil {
		conn.Close()
		return nil, err
	}
	tc := tls.Client(conn, cfg)
	if err := handshakeTLS(context.Background(), tc); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}
	return tc, nil
}
