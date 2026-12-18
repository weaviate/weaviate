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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
)

func asyncReplicationRegistered(s *Shard) bool {
	sched := s.index.asyncReplicationScheduler
	sched.mu.Lock()
	defer sched.mu.Unlock()
	_, ok := sched.entries[s]
	return ok
}

func timestampedObject(class string) *storobj.Object {
	obj := testObject(class)
	obj.Object.CreationTimeUnix = 1
	obj.Object.LastUpdateTimeUnix = 1
	return obj
}

// newAsyncReplicationShardFixture is a loaded shard holding one object a hash tree can index.
func newAsyncReplicationShardFixture(t *testing.T, lazy bool) shardFixture {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, singleShardState(), lazy, -1)
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("repo shutdown: %v", err)
		}
	})
	f := shardFixture{migrator: migrator, class: newClassWithWarmProp("AsyncStop")}
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{f.class}}}
	f = addDropQueuesClass(t, f)
	obj := timestampedObject(f.class.Class)
	f.shard = putDropQueuesObject(t, f, obj)
	f.id = obj.ID()
	return f
}

// startAsyncReplication enables async replication on s and waits until the shard is registered on its index's scheduler.
func startAsyncReplication(t *testing.T, s *Shard) {
	t.Helper()
	require.NoError(t, s.enableAsyncReplication(testCtx(), minAsyncReplicationConfig()))
	require.Eventually(t, func() bool {
		s.asyncReplicationRWMux.RLock()
		defer s.asyncReplicationRWMux.RUnlock()
		return s.hashtreeFullyInitialized
	}, 10*time.Second, 10*time.Millisecond)
	<-s.asyncRepDrained()
	require.True(t, asyncReplicationRegistered(s))
}

// armAsyncReplicationCancelPanic makes the shard's next async replication stop panic, after or instead of the real cancel.
func armAsyncReplicationCancelPanic(cancelFirst bool) func(t *testing.T, s *Shard) {
	return func(t *testing.T, s *Shard) {
		t.Helper()
		fired := new(atomic.Bool)
		s.asyncReplicationRWMux.Lock()
		defer s.asyncReplicationRWMux.Unlock()
		cancel := s.asyncReplicationCancelFunc
		s.asyncReplicationCancelFunc = func() {
			if !fired.CompareAndSwap(false, true) {
				cancel()
				return
			}
			if cancelFirst {
				cancel()
			}
			panic("injected async replication stop panic")
		}
	}
}

func requireAsyncReplicationStopped(t *testing.T, s *Shard) {
	t.Helper()
	require.False(t, asyncReplicationRegistered(s), "the async replication scheduler still holds the shard")
	select {
	case <-s.asyncRepDrained():
	default:
		require.Fail(t, "an async replication cycle still runs on the shard")
	}
}

var asyncReplicationStopPanics = []struct {
	name       string
	inPrologue bool
	arm        func(t *testing.T, s *Shard)
}{
	{name: "cancel then panic", arm: armAsyncReplicationCancelPanic(true)},
	{name: "cancel panics", arm: armAsyncReplicationCancelPanic(false)},
	{name: "shut context cancel before the stop", inPrologue: true, arm: armShutContextCancelPanic},
}

func TestShard_AsyncReplicationStopPanicDeregistersTheShard(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	type op struct {
		name       string
		drop       bool
		recreate   bool
		noPrologue bool
		run        func(t *testing.T, f shardFixture) error
	}
	ops := []op{
		{name: "shutdown", run: func(t *testing.T, f shardFixture) error {
			return f.entry.Shutdown(testCtx())
		}},
		{name: "COLD apply", run: func(t *testing.T, f shardFixture) error {
			return f.migrator.UpdateTenants(testCtx(), f.class, tenantUpdate(models.TenantActivityStatusCOLD, f.name), false)
		}},
		{name: "offload halt", noPrologue: true, run: func(t *testing.T, f shardFixture) error {
			return f.shard.HaltForTransfer(testCtx(), true)
		}},
	}
	for _, dr := range shardDrops {
		ops = append(ops, op{name: dr.name, drop: true, recreate: !dr.removesIndex, run: func(t *testing.T, f shardFixture) error {
			return dr.drop(f)
		}})
	}
	for _, lazy := range []bool{true, false} {
		for _, point := range asyncReplicationStopPanics {
			for _, o := range ops {
				if point.inPrologue && o.noPrologue {
					continue
				}
				t.Run(fmt.Sprintf("lazy=%t/%s/%s", lazy, point.name, o.name), func(t *testing.T) {
					f := newAsyncReplicationShardFixture(t, lazy)
					startAsyncReplication(t, f.shard)
					point.arm(t, f.shard)

					panicked, err := callRecovered(func() error { return o.run(t, f) })
					require.True(t, panicked || err != nil)
					requireAsyncReplicationStopped(t, f.shard)

					if !o.drop {
						require.NoError(t, f.index.DropLocalShard(f.name))
						requireAsyncReplicationStopped(t, f.shard)
					} else if !o.recreate {
						return
					}
					requireRecreatedWithoutObject(t, f)
					startAsyncReplication(t, putDropQueuesObject(t, f, timestampedObject(f.class.Class)))
				})
			}
		}
	}
}

func TestShard_AsyncReplicationStopKeepsTheCaptureOnlyWhenDrained(t *testing.T) {
	tests := []struct {
		name        string
		pinWorker   bool
		wantCapture bool
	}{
		{name: "drained", wantCapture: true},
		{name: "a worker outlives the drain", pinWorker: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAsyncReplicationShardFixture(t, false)
			startAsyncReplication(t, f.shard)
			if tt.pinWorker {
				prev := asyncReplicationWorkerDrainTimeout.Load()
				asyncReplicationWorkerDrainTimeout.Store(int64(time.Millisecond))
				f.shard.asyncRepWg.Add(1)
				t.Cleanup(func() {
					f.shard.asyncRepWg.Done()
					asyncReplicationWorkerDrainTimeout.Store(prev)
				})
			}

			captured := f.shard.mayStopAsyncReplication(true)
			require.Equal(t, tt.wantCapture, captured != nil)
			require.False(t, asyncReplicationRegistered(f.shard))
		})
	}
}
