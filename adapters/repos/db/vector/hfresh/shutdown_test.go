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

package hfresh

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

func TestHFreshShutdownPreservesReplicas(t *testing.T) {
	cfg, uc := makeHFreshConfig(t, 4)
	uc.MaxPostingSizeKB = 8
	uc.Distance = "l2-squared"
	cfg.DistanceProvider = distancer.NewL2SquaredProvider()
	cfg.Centroids.HNSWConfig.DistanceProvider = cfg.DistanceProvider
	t.Cleanup(func() { require.NoError(t, cfg.Scheduler.Close(context.Background())) })
	storeDir := t.TempDir()
	store := testinghelpers.NewDummyStoreFromFolder(storeDir, t)

	splitStarted, reassignStarted := make(chan struct{}), make(chan struct{})
	splitRelease, reassignRelease := make(chan struct{}), make(chan struct{})
	var splitOnce, reassignOnce, releaseSplit, releaseReassign sync.Once
	unblockSplit := func() { releaseSplit.Do(func() { close(splitRelease) }) }
	unblockReassign := func() { releaseReassign.Do(func() { close(reassignRelease) }) }
	var armed atomic.Bool
	vectors := map[uint64][]float32{0: {0, 0, 0, 0}}
	cfg.VectorForIDThunk = func(_ context.Context, id uint64) ([]float32, error) {
		if armed.Load() {
			if id == 0 {
				reassignOnce.Do(func() { close(reassignStarted); <-reassignRelease })
			} else {
				splitOnce.Do(func() { close(splitStarted); <-splitRelease })
			}
		}
		return vectors[id], nil
	}
	h := makeHFreshWithConfig(t, store, cfg, uc)
	t.Cleanup(func() {
		unblockSplit()
		unblockReassign()
		h.Shutdown(context.Background())
		store.Shutdown(context.Background())
	})
	for _, q := range []*queue.DiskQueue{h.taskQueue.analyzeQueue.DiskQueue, h.taskQueue.splitQueue, h.taskQueue.reassignQueue, h.taskQueue.mergeQueue} {
		require.NoError(t, q.Pause(t.Context()))
	}
	require.NoError(t, h.Add(t.Context(), 0, vectors[0]))
	var oldID uint64
	for id := range h.PostingMap.Iter() {
		oldID = id
	}
	require.NotZero(t, oldID)
	// Four live replicas, after the old posting was retired by maintenance.
	for _, center := range [][]float32{{1, 0, 0, 0}, {-1, 0, 0, 0}, {0, 1, 0, 0}, {0, -1, 0, 0}} {
		id, err := h.IDs.Next()
		require.NoError(t, err)
		require.NoError(t, h.Centroids.Insert(id, &Centroid{Uncompressed: center}))
		p := Posting{NewVector(0, VectorVersion(1), h.quantizer.CompressedBytes(h.quantizer.Encode(vectors[0])))}
		require.NoError(t, h.PostingStore.Put(t.Context(), id, p))
		require.NoError(t, h.setPostingVectorIDs(t.Context(), id, p))
	}
	require.NoError(t, h.Centroids.MarkAsDeleted(oldID))
	require.NoError(t, h.PostingStore.Put(t.Context(), oldID, Posting{}))
	require.NoError(t, h.setPostingVectorIDs(t.Context(), oldID, Posting{}))

	// An oversized, unrelated posting keeps the split worker busy. Its children
	// also need splits, exercising the split -> split handoff on shutdown.
	splitID, err := h.IDs.Next()
	require.NoError(t, err)
	center := []float32{100, 100, 0, 0}
	require.NoError(t, h.Centroids.Insert(splitID, &Centroid{Uncompressed: center}))
	p := make(Posting, 3*int(h.maxPostingSize))
	for i := range p {
		v := []float32{100, 100, 0, 0}
		v[i%2] += float32(i%17) / 10
		id := uint64(i + 1)
		vectors[id] = v
		p[i] = NewVector(id, VectorVersion(1), h.quantizer.CompressedBytes(h.quantizer.Encode(v)))
	}
	require.NoError(t, h.PostingStore.Put(t.Context(), splitID, p))
	require.NoError(t, h.setPostingVectorIDs(t.Context(), splitID, p))
	h.taskQueue.analyzeQueue.Resume()
	require.NoError(t, h.taskQueue.Flush())
	h.scheduler.Schedule(t.Context())
	require.NoError(t, h.taskQueue.analyzeQueue.Wait(t.Context()))
	require.Equal(t, 4, liveShutdownReplicas(t, h, 0))

	armed.Store(true)
	require.NoError(t, h.taskQueue.EnqueueSplit(splitID))
	require.NoError(t, h.taskQueue.EnqueueReassign(oldID, 0))
	require.NoError(t, h.taskQueue.Flush())
	h.taskQueue.splitQueue.Resume()
	h.taskQueue.reassignQueue.Resume()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, started := range []chan struct{}{splitStarted, reassignStarted} {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("maintenance worker did not start")
		}
	}
	done := make(chan error, 1)
	registered := h.scheduler.QueueCount()
	enterrors.GoWrapper(func() { done <- h.Shutdown(ctx) }, cfg.Logger)
	require.Eventually(t, func() bool {
		return h.scheduler.IsQueuePaused(h.taskQueue.analyzeQueue.ID()) || h.scheduler.QueueCount() < registered
	}, time.Second, time.Millisecond)
	unblockReassign()
	require.NoError(t, h.taskQueue.reassignQueue.Wait(ctx))
	unblockSplit()
	require.NoError(t, <-done)
	armed.Store(false)
	require.NoError(t, store.Shutdown(t.Context()))
	store = testinghelpers.NewDummyStoreFromFolder(storeDir, t)
	h = makeHFreshWithConfig(t, store, cfg, uc)
	h.waitForMaintenance(t)
	// Search can enqueue merges; keep the reopened snapshot stable while
	// observing versions and postings separately.
	for _, q := range []*queue.DiskQueue{h.taskQueue.analyzeQueue.DiskQueue, h.taskQueue.splitQueue, h.taskQueue.reassignQueue, h.taskQueue.mergeQueue} {
		require.NoError(t, q.Pause(t.Context()))
	}
	found, _, err := h.SearchByVector(t.Context(), vectors[0], 1, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{0}, found, "shutdown must preserve searchability after reopen")
	require.Equal(t, 4, liveShutdownReplicas(t, h, 0), "shutdown must preserve all live replicas after reopen")
	for id := range vectors {
		require.Positive(t, liveShutdownReplicas(t, h, id), "shutdown must preserve the vectors of an in-flight split")
	}
}

func liveShutdownReplicas(t *testing.T, h *HFresh, id uint64) int {
	t.Helper()
	version, err := h.VersionMap.Get(t.Context(), id)
	require.NoError(t, err)
	count := 0
	for postingID := range h.PostingMap.Iter() {
		p, err := h.PostingStore.Get(t.Context(), postingID)
		require.NoError(t, err)
		for _, v := range p {
			if v.ID() == id && v.Version() == version {
				count++
			}
		}
	}
	return count
}

// A maintenance task may hand work to any of the other queues, or to itself.
// Pausing scheduling must not close the writers while such tasks are running.
func TestHFreshShutdownDrainsMaintenanceHandoffs(t *testing.T) {
	cfg, uc := makeHFreshConfig(t, 4)
	scheduler := cfg.Scheduler
	logger := cfg.Logger
	t.Cleanup(func() { require.NoError(t, scheduler.Close(context.Background())) })
	store := testinghelpers.NewDummyStore(t)
	t.Cleanup(func() { require.NoError(t, store.Shutdown(context.Background())) })
	h := makeHFreshWithConfig(t, store, cfg, uc)
	require.NoError(t, h.taskQueue.Close(t.Context()))

	started := make(chan struct{}, 4)
	var release [4]chan struct{}
	var once [4]sync.Once
	unblock := func(i int) { once[i].Do(func() { close(release[i]) }) }
	results := make(chan error, 4)
	queues := make([]*queue.DiskQueue, 4)
	// analyze -> split, split -> split, reassign -> analyze, merge -> reassign
	targets := []int{1, 1, 0, 2}
	for i := range queues {
		release[i] = make(chan struct{})
		t.Cleanup(func() { unblock(i) })
		decoder := shutdownTaskDecoder{execute: func(context.Context) error {
			started <- struct{}{}
			<-release[i]
			err := queues[targets[i]].Push([]byte{1})
			results <- err
			return err
		}}
		var err error
		queues[i], err = queue.NewDiskQueue(queue.DiskQueueOptions{
			ID: fmt.Sprint(i), Dir: filepath.Join(t.TempDir(), "queue"), Logger: logger,
			Scheduler: scheduler, TaskDecoder: decoder,
		})
		require.NoError(t, err)
		require.NoError(t, queues[i].Init())
		require.NoError(t, queues[i].Push([]byte{1}))
		require.NoError(t, queues[i].Flush())
	}
	tq := TaskQueue{analyzeQueue: &analyzeQueue{DiskQueue: queues[0]}, splitQueue: queues[1], reassignQueue: queues[2], mergeQueue: queues[3], scheduler: scheduler}
	h.taskQueue = tq
	for _, q := range queues {
		scheduler.RegisterQueue(q)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range queues {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("maintenance worker did not start")
		}
	}
	done := make(chan error, 1)
	enterrors.GoWrapper(func() { done <- h.Shutdown(ctx) }, logger)
	// Keep each worker active until its own drain starts, including the last
	// queue, when an omitted drain would have closed its downstream writer.
	var released [4]bool
	require.Eventually(t, func() bool {
		all := true
		for i, q := range queues {
			if !released[i] && scheduler.IsQueuePaused(q.ID()) {
				released[i] = true
				unblock(i)
			}
			all = all && released[i]
		}
		return all
	}, 5*time.Second, time.Millisecond)
	for range queues {
		select {
		case err := <-results:
			if err != nil {
				t.Errorf("in-flight maintenance must be able to enqueue follow-up work: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("maintenance worker did not finish")
		}
	}
	require.NoError(t, <-done)
	require.Zero(t, scheduler.QueueCount())
}

type shutdownTaskDecoder struct{ execute func(context.Context) error }

func (d shutdownTaskDecoder) DecodeTask([]byte) (queue.Task, error) { return shutdownQueueTask(d), nil }

type shutdownQueueTask shutdownTaskDecoder

func (t shutdownQueueTask) Op() uint8                         { return 1 }
func (t shutdownQueueTask) Key() uint64                       { return 0 }
func (t shutdownQueueTask) Execute(ctx context.Context) error { return t.execute(ctx) }

// Once shutdown detaches a queue, another index may register the same ID.
// Closing the detached queue must not unregister that replacement.
func TestHFreshShutdownKeepsReplacementQueue(t *testing.T) {
	for _, mode := range []string{"single", "overlapping", "canceled overlap", "live overlap"} {
		t.Run(mode, func(t *testing.T) {
			overlapping := mode != "single"
			cfg, uc := makeHFreshConfig(t, 2)
			scheduler := cfg.Scheduler
			t.Cleanup(func() { require.NoError(t, scheduler.Close(context.Background())) })
			store := testinghelpers.NewDummyStore(t)
			t.Cleanup(func() { require.NoError(t, store.Shutdown(context.Background())) })
			createObjectsBucket(t, store)
			h, err := New(cfg, uc, store)
			require.NoError(t, err)
			t.Cleanup(func() { h.Shutdown(context.Background()) })
			require.NoError(t, h.taskQueue.splitQueue.Close(t.Context()))

			handoff := make(chan error, 1)
			started, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			decoder := shutdownTaskDecoder{execute: func(context.Context) error {
				close(started)
				<-release
				err := h.taskQueue.analyzeQueue.Push([]byte{1})
				handoff <- err
				return err
			}}
			split, err := queue.NewDiskQueue(queue.DiskQueueOptions{
				ID: h.taskQueue.splitQueue.ID(), Dir: filepath.Join(t.TempDir(), "split"),
				Logger: cfg.Logger, Scheduler: scheduler, TaskDecoder: decoder,
			})
			require.NoError(t, err)
			require.NoError(t, split.Init())
			h.taskQueue.splitQueue = split
			require.NoError(t, split.Push([]byte{1}))
			require.NoError(t, split.Flush())
			scheduler.RegisterQueue(split)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("split worker did not start")
			}
			delayedCtx, cancelDelayed := context.WithCancel(ctx)
			defer cancelDelayed()
			waiting := make(chan struct{})
			followerCtx := delayedCtx
			if mode == "live overlap" {
				followerCtx = &shutdownWaitContext{Context: delayedCtx, waiting: waiting}
			}
			var delayed chan error
			var resumeShutdown func()
			if overlapping {
				entered, resume := make(chan struct{}), make(chan struct{})
				var resumeOnce sync.Once
				unblockShutdown := func() { resumeOnce.Do(func() { close(resume) }) }
				h.ctx = &shutdownGateContext{Context: h.ctx, entered: entered, resume: resume}
				delayed = make(chan error, 1)
				enterrors.GoWrapper(func() { delayed <- h.Shutdown(followerCtx) }, cfg.Logger)
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("overlapping shutdown did not reach the cancellation check")
				}
				defer unblockShutdown()
				resumeShutdown = unblockShutdown
			}
			done := make(chan error, 1)
			enterrors.GoWrapper(func() { done <- h.Shutdown(ctx) }, cfg.Logger)
			require.Eventually(t, func() bool { return scheduler.IsQueuePaused(split.ID()) }, time.Second, time.Millisecond)
			// Shutdown is held in the split drain after unregistering analyze.
			processed := make(chan struct{}, 1)
			replacement, err := queue.NewDiskQueue(queue.DiskQueueOptions{
				ID: h.taskQueue.analyzeQueue.ID(), Dir: filepath.Join(t.TempDir(), "replacement"),
				Logger: cfg.Logger, Scheduler: scheduler,
				TaskDecoder: shutdownTaskDecoder{execute: func(context.Context) error {
					processed <- struct{}{}
					return nil
				}},
			})
			require.NoError(t, err)
			require.NoError(t, replacement.Init())
			t.Cleanup(func() { require.NoError(t, replacement.Close(context.Background())) })
			scheduler.RegisterQueue(replacement)
			if mode == "canceled overlap" {
				cancelDelayed()
				resumeShutdown()
				select {
				case err := <-delayed:
					require.Error(t, err)
				case <-time.After(time.Second):
					t.Error("canceled overlapping shutdown must not wait for the other shutdown's worker")
				}
			}
			returned := false
			if mode == "live overlap" {
				resumeShutdown()
				select {
				case <-waiting:
					// Both callers are live, with the split worker still held.
				case <-delayed:
					returned = true
					t.Error("overlapping shutdown must wait for active maintenance workers")
				case <-ctx.Done():
					t.Fatal("overlapping shutdown did not reach the split drain")
				}
			}
			unblock()
			shutdownErr, handoffErr := <-done, <-handoff
			if mode != "canceled overlap" {
				require.NoError(t, handoffErr, "shutdown must keep the original analyze writer open for the split handoff")
			}
			if mode == "single" || mode == "overlapping" {
				require.NoError(t, shutdownErr)
			}
			// Concurrent teardown can report already-closed resources. The live
			// overlap must still wait for split and preserve its handoff.
			if (mode == "overlapping" || mode == "live overlap") && !returned {
				resumeShutdown()
				select {
				case <-delayed:
				case <-ctx.Done():
					t.Fatal("overlapping shutdown did not finish")
				}
			}
			// Observe scheduler ownership through real work, not only a queue count.
			require.NoError(t, replacement.Push([]byte{1}))
			require.NoError(t, replacement.Flush())
			scheduler.Schedule(ctx)
			select {
			case <-processed:
			case <-time.After(time.Second):
				t.Error("shutdown must preserve a replacement queue's scheduler registration")
			}
		})
	}
}

// The follower first visits the completed analyze unregister, then waits for
// split. Observe that second cancellation check before releasing the worker.
type shutdownWaitContext struct {
	context.Context
	calls   atomic.Int32
	waiting chan struct{}
}

func (c *shutdownWaitContext) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.waiting)
	}
	return c.Context.Done()
}

// Hold one public Shutdown after it has observed an uncanceled index, while
// another Shutdown completes. Returning that saved result models the two calls
// both passing the entry check before either cancels the index.
type shutdownGateContext struct {
	context.Context
	calls   atomic.Int32
	entered chan struct{}
	resume  chan struct{}
}

func (c *shutdownGateContext) Err() error {
	err := c.Context.Err()
	if c.calls.Add(1) == 1 {
		close(c.entered)
		<-c.resume
	}
	return err
}
