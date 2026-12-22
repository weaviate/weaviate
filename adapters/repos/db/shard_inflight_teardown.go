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

package db

import (
	"context"
	"errors"
	"sync"

	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

var errShardTeardownInFlight = errors.New("a failed teardown of this shard still has a maintenance cycle running over its directory")

// inFlightTeardowns holds the dirs of dropped shards whose fenced cycle runs, working on fixed paths, have not ended yet.
var inFlightTeardowns = &shardDirClaims{claims: map[string]*shardDirClaim{}}

type shardDirClaims struct {
	mu     sync.Mutex
	claims map[string]*shardDirClaim
}

type shardDirClaim struct {
	holders int
	done    chan struct{}
}

func (c *shardDirClaims) claim(dir string) (release func()) {
	c.mu.Lock()
	defer c.mu.Unlock()

	cl, ok := c.claims[dir]
	if !ok {
		cl = &shardDirClaim{done: make(chan struct{})}
		c.claims[dir] = cl
	}
	cl.holders++
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if cl.holders--; cl.holders == 0 {
				delete(c.claims, dir)
				close(cl.done)
			}
		})
	}
}

// done returns a channel closed once dir is released, or nil when nothing claims it.
func (c *shardDirClaims) done(dir string) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()

	if cl, ok := c.claims[dir]; ok {
		return cl.done
	}
	return nil
}

// claimDirUntilCyclesEnd keeps the shard's dir claimed until every cycle callback a failed unregister fenced has finished its run.
func (s *Shard) claimDirUntilCyclesEnd() {
	release := inFlightTeardowns.claim(s.path())
	enterrors.GoWrapper(func() {
		defer release()
		if err := s.combinedCycleCallbacksCtrl().Unregister(context.Background()); err != nil {
			s.index.logger.WithFields(logrus.Fields{
				"action": "drop_shard",
				"class":  s.class.Class,
				"shard":  s.name,
			}).Errorf("waiting for fenced cycle callbacks of a dropped shard: %v", err)
		}
	}, s.index.logger)
}
