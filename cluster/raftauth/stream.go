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
	"io"
	"net"
	"sync"
	"syscall"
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

// Dial dials address within timeout. With no secret it returns a plaintext
// connection, tracked in the guard. With the secret it runs the TLS client
// handshake and returns the *tls.Conn, accepting any server certificate
// issued under the authority. Before enforcement it redials in plaintext in
// two cases. First, the peer closes before any TLS reply, as an old raft
// transport and a node with no secret do. Second, this node refuses the
// peer's certificate, as when the peer holds another secret; it logs that
// case at Warn. Any other failure, and every failure while the node enforces,
// is an error.
func (l *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	// A zero timeout means no timeout, as for net.DialTimeout.
	ctx := context.Background()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", string(address))
	if err != nil {
		return nil, err
	}
	if !l.guard.Enabled() {
		return l.trackLegacy(conn)
	}
	cfg, err := l.guard.clientConfig()
	if err != nil {
		conn.Close()
		return nil, err
	}
	tc := tls.Client(conn, cfg)
	err = handshakeTLS(ctx, tc)
	if err == nil {
		return tc, nil
	}
	conn.Close()
	if l.guard.enforcing() {
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}
	var badCert *tls.CertificateVerificationError
	switch {
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET):
		l.logger.WithFields(logrus.Fields{
			"action": "raft_auth_fallback",
			"port":   portTCP.label,
			"remote": string(address),
		}).Debugf("raft auth: peer closed the connection before any TLS reply, falling back to plaintext: %v", err)
	case errors.As(err, &badCert):
		l.guard.logCertFallback(portTCP, string(address), err)
	default:
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}

	conn, err = d.DialContext(ctx, "tcp", string(address))
	if err != nil {
		return nil, err
	}
	return l.trackLegacy(conn)
}

// trackLegacy tracks conn, a plaintext connection this layer dialled, in the
// guard. If the guard refuses it because the node now enforces, trackLegacy
// closes conn and returns errLegacyRefused.
func (l *streamLayer) trackLegacy(conn net.Conn) (net.Conn, error) {
	tc, ok := l.guard.track(conn)
	if !ok {
		conn.Close()
		return nil, errLegacyRefused
	}
	return tc, nil
}
