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
	stderrors "errors"
	"fmt"
	"os"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// IMPORTANT:
// Be advised there exists LazyLoadShard::drop() implementation intended
// to drop shard that was not loaded (instantiated) yet.
// It deletes shard by performing required actions and removing entire shard directory.
// If there is any action that needs to be performed beside files/dirs being removed
// from shard directory, it needs to be reflected as well in LazyLoadShard::drop()
// method to keep drop behaviour consistent.
func (s *Shard) drop() (err error) {
	// The shard is out of the shard map before drop runs, so it stops being
	// counted even when the teardown below fails partway. Claiming the count
	// under shutdownLock keeps it outside performShutdown's gauge transition.
	// A shutdown starting mid-drop would otherwise leave it counted as unloading.
	s.shutdownLock.RLock()
	wasCounted := s.metricsRegistered.CompareAndSwap(true, false)
	countedUnloaded := s.shut.Load()
	s.shutdownLock.RUnlock()

	if wasCounted {
		defer func() {
			if countedUnloaded {
				s.metrics.baseMetrics.DeleteUnloadedShard(s.registration)
			} else {
				s.metrics.baseMetrics.DeleteLoadedShard(s.registration)
			}
		}()
	}

	// Registered first so it runs after the store and metadata close, on every exit.
	defer func() { err = stderrors.Join(err, s.renameDroppedShardDir()) }()

	// Guarantee the lsmkv store is shut down on every exit. The pre-Shutdown
	// steps below (queue/geo/vector-index Drop, cycle-callback Unregister)
	// early-return on failure, but store.Shutdown is the ONLY step that
	// deregisters this shard's buckets (each Bucket.Shutdown defers
	// Remove(registeredPath)) and closes their files. The store's already-closed
	// guard makes the happy-path second call a no-op. A fresh context is used so a
	// pre-Shutdown deadline expiry cannot also starve this shutdown.
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer shutdownCancel()
		if serr := s.store.Shutdown(shutdownCtx); serr != nil && !stderrors.Is(serr, lsmkv.ErrAlreadyClosed) {
			s.index.logger.WithFields(logrus.Fields{
				"action": "drop_shard",
				"class":  s.class.Class,
				"shard":  s.name,
			}).Errorf("best-effort store shutdown during shard drop failed: %v", serr)
		}
	}()

	// The shard metadata DB (index.db) is shard-owned: the per-index Drops
	// below no longer close it, so the drop must, or the handle and its mmap
	// outlive the directory removal below — deferred so the early-return
	// failure paths (queue, geo queue and vector-index drops) close it too,
	// or a drop retry would stall on the still-held flock. Best-effort: the
	// directory rename and async delete remove the file either way, and a
	// shard that was shut down before the drop already closed it (Close on a
	// closed bolt DB is a no-op).
	defer func() {
		if s.metadataDB == nil {
			return
		}
		if cerr := s.metadataDB.Close(); cerr != nil {
			s.index.logger.WithFields(logrus.Fields{
				"action": "drop_shard",
				"class":  s.class.Class,
				"shard":  s.name,
			}).Warnf("best-effort shard metadata db close during shard drop failed: %v", cerr)
		}
	}()

	// A drop that panics or fails before its own unregister must still stop the cycles on the dropped shard's indexes.
	unregisterAttempted := false
	defer func() {
		if !unregisterAttempted {
			s.unregisterCallbacksAfterFailedDrop()
		}
	}()

	// A panic before the queue and index drops finish must still take their queues off the scheduler.
	reached := map[string]struct{}{}
	var dropErrs []error
	queuesDropped := false
	defer func() {
		if !queuesDropped {
			// Last: an index whose own drop panicked is not retried, and its queues (HFresh's) must not stay registered.
			defer s.unregisterLeftoverQueues()
			for _, err := range dropErrs {
				s.logFailedQueueDrop(err)
			}
			s.dropQueuesAfterFailedDrop(reached)
		} else if s.teardownError() != nil {
			// A teardown that panicked closing a queue left it registered; the drop's second close is a no-op.
			s.unregisterLeftoverQueues()
		}
	}()

	// A panic before the async replication stop must still take the shard off the async replication scheduler.
	asyncReplicationStopped := false
	defer func() {
		if !asyncReplicationStopped {
			s.mayStopAsyncReplication(false)
		}
	}()

	// Drain before anything is torn down.
	if drainErr := s.drainRefsForDrop(); drainErr != nil {
		s.index.logger.WithFields(logrus.Fields{
			"action": "drop_shard",
			"class":  s.class.Class,
			"shard":  s.name,
		}).Errorf("proceeding with drop while references are still held; in-flight requests on this shard will fail: %v", drainErr)
	}

	defer s.releaseCountedStatus()

	s.shutCtxCancel(fmt.Errorf("drop %q", s.ID()))

	s.metrics.DeleteShardLabels(s.index.Config.ClassName.String(), s.name)
	s.replicationMap.clear()

	s.index.logger.WithFields(logrus.Fields{
		"action": "drop_shard",
		"class":  s.class.Class,
		"shard":  s.name,
	}).Debug("dropping shard")

	s.clearDimensionMetrics() // not deleted in s.metrics.DeleteShardLabels

	// persistHashtree=false: shard is being destroyed.
	asyncReplicationStopped = true
	s.mayStopAsyncReplication(false)

	ctx, cancel := context.WithTimeout(context.TODO(), 20*time.Second)
	defer cancel()

	s.dropQueuesAndIndexes(ctx, reached, func(err error) { dropErrs = append(dropErrs, err) })
	queuesDropped = true
	// Every queue and index is dropped before a failure is returned. A queue left
	// open stays registered on the scheduler, so a shard created again under
	// this name could not register its own.
	if len(dropErrs) > 0 {
		return stderrors.Join(dropErrs...)
	}

	// unregister all callbacks at once, in parallel
	unregisterAttempted = true
	if err = s.combinedCycleCallbacksCtrl().Unregister(ctx); err != nil {
		return err
	}

	// A shard shut down before the drop closed its store already, which is the
	// state this step wants. Failing here would abort the drop and leave the
	// shard's files behind.
	if err = s.store.Shutdown(ctx); err != nil && !stderrors.Is(err, lsmkv.ErrAlreadyClosed) {
		return errors.Wrap(err, "stop lsmkv store")
	}

	if _, err = os.Stat(s.pathLSM()); err == nil {
		err := os.RemoveAll(s.pathLSM())
		if err != nil {
			return errors.Wrapf(err, "remove lsm store at %s", s.pathLSM())
		}
	}
	// delete indexcount
	err = s.counter.Drop()
	if err != nil {
		return errors.Wrapf(err, "remove indexcount at %s", s.path())
	}

	// delete version
	err = s.versioner.Drop()
	if err != nil {
		return errors.Wrapf(err, "remove version at %s", s.path())
	}

	// delete property length tracker
	err = s.GetPropertyLengthTracker().Drop()
	if err != nil {
		return errors.Wrapf(err, "remove prop length tracker at %s", s.path())
	}

	if err = s.dropPropertyIndices(ctx); err != nil {
		return errors.Wrapf(err, "remove property specific indices at %s", s.path())
	}

	s.index.logger.WithFields(logrus.Fields{
		"action": "drop_shard",
		"class":  s.class.Class,
		"shard":  s.name,
	}).Debug("shard successfully dropped")

	return nil
}

// dropPropertyIndices releases propertyIndicesLock even when a geo index drop panics.
func (s *Shard) dropPropertyIndices(ctx context.Context) error {
	s.propertyIndicesLock.Lock()
	defer s.propertyIndicesLock.Unlock()
	return s.propertyIndices.DropAll(ctx)
}

// shutdownGeoIndices releases propertyIndicesLock even when a geo index shutdown panics.
func (s *Shard) shutdownGeoIndices(ctx context.Context) error {
	s.propertyIndicesLock.RLock()
	defer s.propertyIndicesLock.RUnlock()
	return s.propertyIndices.ShutdownGeoIndices(ctx)
}

// renameDroppedShardDir moves the shard dir off its live path and deletes it in the background.
func (s *Shard) renameDroppedShardDir() error {
	deleted, err := renameForAsyncDelete(s.path(), s.index.logger)
	if err != nil {
		renameErr := fmt.Errorf("rename shard for async delete: %w", err)
		s.index.logger.WithFields(logrus.Fields{
			"action": "drop_shard",
			"class":  s.class.Class,
			"shard":  s.name,
		}).Error(renameErr)
		return renameErr
	}
	// A bucket whose shutdown failed keeps its claim; its handles now sit in the renamed dir, so a re-create cannot reopen them.
	lsmkv.GlobalBucketRegistry.RemoveByPrefixes(s.pathLSM())
	if deleted != "" {
		spawnAsyncDelete(deleted, s.index.logger)
	}
	return nil
}

func (s *Shard) combinedCycleCallbacksCtrl() cyclemanager.CycleCallbackCtrl {
	return cyclemanager.NewCombinedCallbackCtrl(0, s.index.logger,
		s.cycleCallbacks.compactionCallbacksCtrl,
		s.cycleCallbacks.compactionAuxCallbacksCtrl,
		s.cycleCallbacks.flushCallbacksCtrl,
		s.cycleCallbacks.vectorCombinedCallbacksCtrl,
		s.cycleCallbacks.geoPropsCombinedCallbacksCtrl,
	)
}

// unregisterCallbacksAfterFailedDrop stops the cycles a failed drop left running on the dropped shard's indexes.
func (s *Shard) unregisterCallbacksAfterFailedDrop() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.combinedCycleCallbacksCtrl().Unregister(ctx); err != nil {
		s.index.logger.WithFields(logrus.Fields{
			"action": "drop_shard",
			"class":  s.class.Class,
			"shard":  s.name,
		}).Errorf("best-effort cycle callbacks unregister after a failed shard drop: %v", err)
	}
}

// dropQueuesAndIndexes drops the queues, then the vector indexes, not in reached; each is marked first so a panicking one is not retried.
func (s *Shard) dropQueuesAndIndexes(ctx context.Context, reached map[string]struct{}, report func(error)) {
	first := func(key string) bool {
		if _, ok := reached[key]; ok {
			return false
		}
		reached[key] = struct{}{}
		return true
	}

	// queues need to be closed first to make sure they are not writing anymore
	// to their associated vector index, as they might still be using the store
	// and other resources we are about to drop.
	_ = s.ForEachVectorQueue(func(targetVector string, queue *VectorIndexQueue) error {
		if !first("queue/" + targetVector) {
			return nil
		}
		if err := queue.Drop(ctx); err != nil {
			report(fmt.Errorf("close queue of vector %q at %s: %w", targetVector, s.path(), err))
		}
		return nil
	})
	_ = s.ForEachGeoQueue(func(propName string, queue *VectorIndexQueue) error {
		if !first("geo/" + propName) {
			return nil
		}
		if err := queue.Drop(ctx); err != nil {
			report(fmt.Errorf("close geo queue of prop %q at %s: %w", propName, s.path(), err))
		}
		return nil
	})
	_ = s.ForEachVectorIndex(func(targetVector string, index VectorIndex) error {
		if !first("index/" + targetVector) {
			return nil
		}
		if err := index.Drop(ctx); err != nil {
			report(fmt.Errorf("remove vector index of vector %q at %s: %w", targetVector, s.path(), err))
		}
		return nil
	})
}

// dropQueuesAfterFailedDrop drops what a panicking drop left, whose queues (HFresh's included) would stay on the scheduler.
// A panicking item is logged and not retried; the next round goes on with the rest.
func (s *Shard) dropQueuesAfterFailedDrop(reached map[string]struct{}) {
	for {
		before := len(reached)
		if s.dropQueuesRound(reached) || len(reached) == before {
			return
		}
	}
}

// dropQueuesRound reports whether the round finished; a panic in it is logged, so the drop's own panic is not replaced.
func (s *Shard) dropQueuesRound(reached map[string]struct{}) (finished bool) {
	defer func() {
		if r := recover(); r != nil {
			s.index.logger.WithFields(logrus.Fields{
				"action": "drop_shard",
				"class":  s.class.Class,
				"shard":  s.name,
			}).Errorf("best-effort queue and vector index drop after a failed shard drop panicked: %v", r)
			enterrors.PrintStack(s.index.logger)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s.dropQueuesAndIndexes(ctx, reached, s.logFailedQueueDrop)
	return true
}

// unregisterLeftoverQueues takes off the scheduler the queues of this shard a failed teardown or drop left registered.
func (s *Shard) unregisterLeftoverQueues() {
	if s.index.scheduler == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if ids := s.index.scheduler.UnregisterShardQueues(ctx, s.index.Config.ClassName.String(), s.name); len(ids) > 0 {
		s.index.logger.WithFields(logrus.Fields{
			"action": "drop_shard",
			"class":  s.class.Class,
			"shard":  s.name,
		}).Warnf("unregistered queues a failed shard teardown or drop left on the scheduler: %v", ids)
	}
}

func (s *Shard) logFailedQueueDrop(err error) {
	s.index.logger.WithFields(logrus.Fields{
		"action": "drop_shard",
		"class":  s.class.Class,
		"shard":  s.name,
	}).Errorf("best-effort queue and vector index drop after a failed shard drop: %v", err)
}
