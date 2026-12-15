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

//go:build integrationTest

package lsmkv

import (
	"context"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGeoPointsQueriesRaceWritesFlushAndCompaction pins that queries sharing a
// segment's reader with each other, with a flush and with a compaction always see
// every point that stays and none that was never written.
func TestGeoPointsQueriesRaceWritesFlushAndCompaction(t *testing.T) {
	const (
		fixedCount = 500
		firstNewID = 1000
		duration   = 1500 * time.Millisecond
	)

	for _, tt := range []struct {
		name  string
		pread bool
	}{
		{name: "mmap", pread: false},
		{name: "pread", pread: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			b := openGeoBucket(t, t.TempDir(), tt.pread)
			defer b.Shutdown(ctx)

			f := newGeoFixture(11)
			f.add(t, b, fixedCount)
			require.NoError(t, b.FlushAndSwitch())

			var (
				issued atomic.Uint64
				stop   atomic.Bool
				wg     sync.WaitGroup
			)
			live := map[uint64]struct{}{}
			rnd := rand.New(rand.NewSource(1))

			run := func(fn func()) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for !stop.Load() {
						fn()
					}
				}()
			}

			for i := 0; i < 3; i++ {
				run(func() {
					got, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
					if !assert.NoError(t, err) {
						stop.Store(true)
						return
					}
					seen := map[uint64]struct{}{}
					for _, id := range got.ToArray() {
						seen[id] = struct{}{}
						if id >= fixedCount && (id < firstNewID || id >= firstNewID+issued.Load()) {
							assert.Failf(t, "unknown doc ID", "doc ID %d was never added", id)
						}
					}
					for id := uint64(0); id < fixedCount; id++ {
						if _, ok := seen[id]; !ok {
							assert.Failf(t, "fixed doc ID missing", "doc ID %d", id)
							stop.Store(true)
							return
						}
					}
				})
			}

			// the only goroutine touching live and rnd
			run(func() {
				id := firstNewID + issued.Add(1) - 1
				if !assert.NoError(t, b.GeoPointsAdd(id, float32(rnd.Float64()*180-90), float32(rnd.Float64()*360-180))) {
					stop.Store(true)
					return
				}
				live[id] = struct{}{}
				if rnd.Intn(3) == 0 {
					victim := firstNewID + uint64(rnd.Int63n(int64(issued.Load())))
					if _, ok := live[victim]; ok {
						assert.NoError(t, b.GeoPointsRemove(victim))
						delete(live, victim)
					}
				}
			})

			run(func() {
				assert.NoError(t, b.FlushAndSwitch())
				time.Sleep(20 * time.Millisecond)
			})

			run(func() {
				_, err := b.disk.compactOnce(ctx)
				assert.NoError(t, err)
				time.Sleep(5 * time.Millisecond)
			})

			time.Sleep(duration)
			stop.Store(true)
			wg.Wait()
			require.False(t, t.Failed())
			require.NotZero(t, issued.Load())

			want := make([]uint64, 0, fixedCount+len(live))
			for id := uint64(0); id < fixedCount; id++ {
				want = append(want, id)
			}
			for id := range live {
				want = append(want, id)
			}
			sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })

			got, err := b.GeoPointsWithinRange(ctx, 0, 0, geoWorld)
			require.NoError(t, err)
			require.Equal(t, want, got.ToArray())
		})
	}
}
