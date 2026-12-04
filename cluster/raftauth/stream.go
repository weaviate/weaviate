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
	errNoProvider      = errors.New("no server address provider")
)

// streamLayer is a raft.StreamLayer over TCP that applies the guard's
// acceptor and dialler rules. Its listen and dial logic is copied from
// raft.TCPStreamLayer. Code outside the raft package cannot reuse that type:
// its fields and its constructor are unexported, and the exported
// constructors return a transport with the layer hidden inside.
//
// It is also the transport's raft.ServerAddressProvider. raft resolves a
// server id just before each dial, so the layer learns which server id the
// dial is for.
type streamLayer struct {
	guard     *Guard
	advertise net.Addr
	listener  net.Listener
	logger    logrus.FieldLogger

	// provider resolves server ids. It may be nil, and then no id resolves.
	provider raft.ServerAddressProvider
	// mu guards addrs.
	mu sync.Mutex
	// addrs maps each server id to its last resolved address, or to "" if
	// the last resolution failed. It holds one entry per server id. Several
	// ids may share one address.
	addrs map[raft.ServerID]raft.ServerAddress

	acceptCh  chan net.Conn
	closeCh   chan struct{}
	closeOnce sync.Once
}

// NewTransport returns a raft.NetworkTransport on bindAddr whose stream layer
// enforces guard on port 8300. It takes the settings
// resolver.NewTCPTransport passes to raft.NewTCPTransportWithConfig. The
// stream layer wraps addrProvider and serves as the transport's address
// provider.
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
	stream.provider = addrProvider
	return raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		ServerAddressProvider: stream,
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
		addrs:     map[raft.ServerID]raft.ServerAddress{},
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

// ServerAddr resolves id through the wrapped provider and records the
// outcome, so Dial knows which node to expect. raft resolves the same id from
// several goroutines at once. ServerAddr holds mu across the provider call,
// so an older resolution can never overwrite a newer one in the record. It
// changes only the record for id.
func (l *streamLayer) ServerAddr(id raft.ServerID) (raft.ServerAddress, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	addr, err := raft.ServerAddress(""), errNoProvider
	if l.provider != nil {
		addr, err = l.provider.ServerAddr(id)
	}
	if err != nil {
		l.addrs[id] = ""
	} else {
		l.addrs[id] = addr
	}
	return addr, err
}

// nodesAt returns the server ids whose last resolved address is address,
// plus the ids whose last resolution failed. raft resolves an id just before
// it dials. On success it dials the resolved address; on failure, the
// address in its configuration. Either way the id is in one of the two sets.
// The exception is when a later resolution of the same id changes its record
// before the dial. That dial then fails. raft retries failed replication and
// heartbeats with backoff, and asks for votes again in the next election.
func (l *streamLayer) nodesAt(address raft.ServerAddress) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var ids []string
	for id, addr := range l.addrs {
		if addr == address || addr == "" {
			ids = append(ids, string(id))
		}
	}
	return ids
}

// Dial runs the handshake at working level 1 and above. It accepts only the
// nodes nodesAt returns for address, read before the connection opens. If
// there are none, the handshake fails. At level 0 it dials plaintext and
// tracks the connection in the guard.
func (l *streamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	nodeIDs := l.nodesAt(address)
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
	if _, err := l.guard.initiate(context.Background(), conn, channelTCP, nodeIDs); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}
	return conn, nil
}
