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
	"sync/atomic"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
)

// liveObjects is a shard's exact object count: seeded from Bucket.Count at
// load, then moved by each create or delete under the object's docIdLock.
// The zero value is unknown, as is a count that went negative.
type liveObjects struct {
	known atomic.Bool
	n     atomic.Int64
}

func (l *liveObjects) seed(n int64) {
	l.n.Store(n)
	l.known.Store(true)
}

func (l *liveObjects) add(delta int64) { l.n.Add(delta) }

func (l *liveObjects) get() (int64, bool) {
	n := l.n.Load()
	return n, l.known.Load() && n >= 0
}

// seedLiveObjects runs once the objects bucket has loaded, before any write
// can reach it. A lazy load's client can disconnect mid-load, and a cancelled
// seed would leave the count unknown for as long as the shard stays loaded.
func (s *Shard) seedLiveObjects(ctx context.Context) {
	count, err := s.store.Bucket(helpers.ObjectsBucketLSM).Count(context.WithoutCancel(ctx))
	if err != nil {
		s.index.logger.WithField("shard", s.name).
			Warnf("count objects at load, the shard's object count is unknown until it loads again: %v", err)
		return
	}
	s.liveObjects.seed(int64(count))
}
