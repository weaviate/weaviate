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
	"errors"
	"net"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// guardedListener is a net.Listener that applies the guard's acceptor rule
// for one port to every connection the wrapped listener accepts.
type guardedListener struct {
	guard  *Guard
	port   port
	inner  net.Listener
	logger logrus.FieldLogger

	acceptCh  chan net.Conn
	closeCh   chan struct{}
	closeOnce sync.Once
}

// NewRPCListener returns a listener for port 8301 that applies guard's
// acceptor rule to every connection lis accepts. Its Addr is lis's. With a
// guard that holds no secret, the listener closes every connection lis accepts
// and logs nothing about them. Its Accept blocks until Close.
func NewRPCListener(guard *Guard, lis net.Listener) net.Listener {
	l := newGuardedListener(guard, portRPC, lis, guard.logger)
	enterrors.GoWrapper(l.serve, l.logger)
	return l
}

// newGuardedListener returns the listener without starting serve.
func newGuardedListener(guard *Guard, p port, lis net.Listener, logger logrus.FieldLogger) *guardedListener {
	return &guardedListener{
		guard:    guard,
		port:     p,
		inner:    lis,
		logger:   logger,
		acceptCh: make(chan net.Conn),
		closeCh:  make(chan struct{}),
	}
}

// serve accepts raw connections and runs the acceptor rule on each in its
// own goroutine, so a silent peer does not delay the others.
func (l *guardedListener) serve() {
	const maxDelay = time.Second
	var delay time.Duration
	for {
		conn, err := l.inner.Accept()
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

func (l *guardedListener) handle(raw net.Conn) {
	conn, err := l.guard.accept(raw, l.port)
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
// error and grpc.Server.Serve returns on one that is not temporary.
func (l *guardedListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.acceptCh:
		return conn, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

// Close closes the wrapped listener. After Close, a connection the acceptor
// rule lets through is closed, unless an Accept call takes it first.
func (l *guardedListener) Close() error {
	var err error
	l.closeOnce.Do(func() {
		close(l.closeCh)
		err = l.inner.Close()
	})
	return err
}

func (l *guardedListener) Addr() net.Addr {
	return l.inner.Addr()
}
