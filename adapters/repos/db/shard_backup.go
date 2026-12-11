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
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/geo"
	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/file"
)

// haltedForTransfer is a lock-free probe: never parks behind backup prep, never misreads a concurrent reader as halted.
func (s *Shard) haltedForTransfer() bool {
	return s.haltForTransferCount.Load() > 0
}

// HaltForTransfer stops compaction, and flushing memtable and commit log to begin with backup or cloud offload.
// `HaltForTransferTimeout` bounds the preparation work (pausing compaction, flushing memtables,
// readying vector indexes and queues). A zero `HaltForTransferTimeout` means no bound.
func (s *Shard) HaltForTransfer(ctx context.Context, offloading bool) error {
	return s.haltForTransfer(ctx, offloading, newReindexGate(s.index.db, reindexGateMaxAge))
}

// haltForTransfer lets a backup share one gate, and so its task-list fetch, across all its shards.
func (s *Shard) haltForTransfer(ctx context.Context, offloading bool, gate reindexGate) (err error) {
	innerCtx := ctx
	if timeout := s.index.Config.HaltForTransferTimeout; timeout > 0 {
		var cancel context.CancelFunc
		innerCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	// Defers run last-in, first-out. This one is registered before the unlock
	// defer, so it runs after haltForTransferMux is released. The re-apply must
	// not run under haltForTransferMux. Only the error rollback below sets
	// rolledBackToResumed.
	var rolledBackToResumed bool
	defer func() {
		if rolledBackToResumed {
			// The caller's ctx can already be cancelled. The skipped enable must
			// still be applied, so use a fresh context.
			s.reapplyAsyncReplicationAfterResume(context.Background())
		}
	}()

	s.haltForTransferMux.Lock()
	defer s.haltForTransferMux.Unlock()

	// Check before bumping haltForTransferCount so a rejection does not
	// leave the counter incremented; the error path would not run a
	// matching resume.
	if !offloading {
		if blockedErr := s.index.refuseIfReindexInFlight(s.name, gate); blockedErr != nil {
			return blockedErr
		}
		if busy, reason := s.structuralVectorOpInFlight(); busy {
			return fmt.Errorf("%w: shard %q: %s; transfer deferred until it completes",
				enterrors.ErrShardBusyStructuralOp, s.name, reason)
		}
	}

	s.haltForTransferCount.Add(1)

	if offloading {
		// TODO: tenant offloading is calling HaltForTransfer but
		// if Shutdown is called this step is not needed.
		// persistHashtree=false: shard stays live and its .ht is not offloaded.
		s.mayStopAsyncReplication(false)
	}

	// Registered before the pause branch so it also runs when the count is above 1.
	// On error, mayForceResumeMaintenanceCycles undoes this call's increment and
	// resumes only when the count reaches 0. So a failed caller at count 2 drops it
	// to 1 and leaves the shard halted for the op that halted it first.
	defer func() {
		if err != nil {
			// each preparation step below wraps its own error; only append
			// the outcome of the cleanup attempt here
			if err2 := s.mayForceResumeMaintenanceCycles(ctx); err2 != nil {
				err = fmt.Errorf("%w: resume maintenance: %w", err, err2)
			}
			// Same gate as resumeMaintenanceCycles: re-apply an enable skipped
			// while halted only once the shard is fully resumed.
			rolledBackToResumed = s.haltForTransferCount.Load() == 0 && !s.resumeIncomplete.Load()
		}
	}()

	// Pause steps run only on the first halt. Re-pausing per halt would strand the
	// per-bucket pause-timer refcount (1 pause : 1 stop) and never observe the
	// Prometheus pause-duration timer.
	if s.haltForTransferCount.Load() == 1 {
		if err = s.store.PauseCompaction(innerCtx); err != nil {
			return fmt.Errorf("pause compaction: %w", err)
		}
		if err = s.cycleCallbacks.vectorCombinedCallbacksCtrl.Deactivate(innerCtx); err != nil {
			return fmt.Errorf("pause vector maintenance: %w", err)
		}
		if err = s.cycleCallbacks.geoPropsCombinedCallbacksCtrl.Deactivate(innerCtx); err != nil {
			return fmt.Errorf("pause geo props maintenance: %w", err)
		}
	} else {
		s.index.logger.WithField("shard", s.name).
			Debugf("shard already halted for transfer (count=%d); re-sealing state on shared halt", s.haltForTransferCount.Load())
	}

	// Seal steps run on EVERY halt: a second consumer's snapshot deliberately
	// excludes the active memtable/WAL and the active HNSW commit-log, so any
	// write that landed after the first consumer's flush must be re-sealed here or
	// it is silently dropped from the second consumer's snapshot.

	// get the queues ready for backup (e.g. enable maintenance mode, switch to new chunks)
	_ = s.ForEachVectorQueue(func(targetVector string, q *VectorIndexQueue) error {
		if err = q.PrepareForBackup(innerCtx); err != nil {
			return fmt.Errorf("prepare for backup of vector %q: %w", targetVector, err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("flush vector index queues: %w", err)
	}
	err = s.ForEachGeoQueue(func(_ string, q *VectorIndexQueue) error {
		if err = q.PrepareForBackup(innerCtx); err != nil {
			return fmt.Errorf("prepare for backup of geo index: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("flush geo index queues: %w", err)
	}

	// get the index ready for backup (e.g switch commit logs, pause operation queues), ensuring all data is flushed to disk
	err = s.ForEachVectorIndex(func(targetVector string, index VectorIndex) error {
		if err = index.PrepareForBackup(innerCtx); err != nil {
			return fmt.Errorf("prepare for backup of vector %q: %w", targetVector, err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	if err := s.ForEachGeoIndex(func(propName string, index *geo.Index) error {
		if err := index.PrepareForBackup(innerCtx); err != nil {
			return fmt.Errorf("prepare for backup of geo index %q: %w", propName, err)
		}
		return nil
	}); err != nil {
		return err
	}

	// Flush memtables after draining the queues and preparing the indexes.
	// Queue tasks (e.g. HNSW insertions) and index PrepareForBackup (e.g.
	// HFresh queue drains) may have written compressed vectors to the LSM
	// store after the initial FlushMemtables call above. Without this flush
	// those compressed vectors stay in the memtable (WAL only) and are absent
	// from the backup while the HNSW commit log references them — including
	// potentially as the entrypoint. On restore this leads to "entrypoint was
	// deleted in the object store" errors on every search.
	if err = s.store.FlushMemtables(innerCtx); err != nil {
		return fmt.Errorf("flush memtables after queue drain: %w", err)
	}

	return nil
}

// structuralVectorOpInFlight reports whether any vector index is mid-restructure
// (HNSW compression or dynamic flat→HNSW upgrade) — a snapshot taken now would
// be structurally inconsistent. reason names the first offending index.
func (s *Shard) structuralVectorOpInFlight() (busy bool, reason string) {
	_ = s.ForEachVectorIndex(func(name string, vi VectorIndex) error {
		if u, ok := vi.(upgradableIndexer); ok && u.UpgradeInProgress() {
			busy = true
			reason = fmt.Sprintf("vector %q: compression or flat→HNSW upgrade in progress", name)
		}
		return nil
	})
	return
}

// CreateBackupSnapshot halts compaction, lists backup files, hardlinks them into
// a staging directory, then immediately resumes compaction. This minimizes the
// compaction pause to just the time needed for enumeration and hardlink creation
// (typically 2-5s), rather than blocking for the entire upload duration.
// shardStaging.Dir must not exist, and its parent must. No vector index changes
// meanwhile, and the indexes no record names are left out.
func (s *Shard) CreateBackupSnapshot(ctx context.Context, sd *backup.ShardDescriptor, shardStaging backup.ShardStaging, gate reindexGate) (files []string, err error) {
	err = s.vectorLifecycle.Snapshot(func(unused helpers.VectorIndexArtifacts) (err error) {
		if err := s.haltForTransfer(ctx, false, gate); err != nil {
			return fmt.Errorf("halt for snapshot: %w", err)
		}
		// The caller's ctx can already be cancelled, and the resume must still run.
		defer func() {
			if rerr := s.resumeMaintenanceCycles(context.Background()); rerr != nil && err == nil {
				err = fmt.Errorf("resume maintenance after backup snapshot: %w", rerr)
			}
		}()

		files, err = s.ListBackupFiles(ctx, sd)
		if err != nil {
			return fmt.Errorf("list backup files: %w", err)
		}
		files, err = withoutIndexFiles(files, s.index.Config.RootPath, s.path(), s.pathLSM(), unused)
		if err != nil {
			return err
		}
		if err := os.Mkdir(shardStaging.Dir, 0o755); err != nil {
			return fmt.Errorf("create shard staging dir: %w", err)
		}

		staged := make(map[string]struct{})
		dstFor := func(relPath string) string { return backup.StagedFilePath(shardStaging, relPath) }

		err = s.ForEachVectorIndex(func(targetVector string, idx VectorIndex) error {
			relPaths, err := idx.SnapshotMutableFiles(ctx, s.index.Config.RootPath, dstFor)
			if err != nil {
				return fmt.Errorf("snapshot mutable files of vector %q: %w", targetVector, err)
			}
			for _, relPath := range relPaths {
				staged[relPath] = struct{}{}
			}
			return nil
		})
		if err != nil {
			return err
		}

		if s.metadataDB != nil {
			relPath, err := s.metadataDB.Snapshot(s.index.Config.RootPath, dstFor)
			if err != nil {
				return err
			}
			staged[relPath] = struct{}{}
		}

		listed := make(map[string]struct{}, len(files))
		for _, relPath := range files {
			listed[relPath] = struct{}{}
		}
		for relPath := range staged {
			if _, ok := listed[relPath]; !ok {
				files = append(files, relPath)
			}
		}

		pairs := make([]file.HardlinkPair, 0, len(files))
		for _, relPath := range files {
			if _, ok := staged[relPath]; ok {
				// already written as a consistent copy above; do not hardlink over it
				continue
			}
			pairs = append(pairs, file.HardlinkPair{
				Src: filepath.Join(s.index.Config.RootPath, relPath),
				Dst: dstFor(relPath),
			})
		}
		if err := file.HardlinkFiles(pairs); err != nil {
			return fmt.Errorf("hardlink backup files to staging: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}

// ListBackupFiles lists all files used to backup a shard
func (s *Shard) ListBackupFiles(ctx context.Context, ret *backup.ShardDescriptor) ([]string, error) {
	s.haltForTransferMux.Lock()
	defer s.haltForTransferMux.Unlock()

	if s.haltForTransferCount.Load() == 0 {
		return nil, fmt.Errorf("can not list files: illegal state: shard %q is not paused for transfer", s.name)
	}

	if err := s.readBackupMetadata(ret); err != nil {
		return nil, err
	}

	files, err := s.store.ListFiles(ctx, s.index.Config.RootPath)
	if err != nil {
		return nil, err
	}

	err = s.ForEachVectorIndex(func(targetVector string, idx VectorIndex) error {
		filesIdx, err := idx.ListFiles(ctx, s.index.Config.RootPath)
		if err != nil {
			return fmt.Errorf("list files of vector %q: %w", targetVector, err)
		}
		files = append(files, filesIdx...)
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = s.ForEachVectorQueue(func(targetVector string, queue *VectorIndexQueue) error {
		filesVq, err := queue.ForceSwitch(ctx, s.index.Config.RootPath)
		if err != nil {
			return fmt.Errorf("list files of queue %q: %w", targetVector, err)
		}
		files = append(files, filesVq...)
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = s.ForEachGeoQueue(func(propName string, queue *VectorIndexQueue) error {
		filesGq, err := queue.ForceSwitch(ctx, s.index.Config.RootPath)
		if err != nil {
			return fmt.Errorf("list files of geo queue %q: %w", propName, err)
		}
		files = append(files, filesGq...)
		return nil
	})
	if err != nil {
		return nil, err
	}

	if err := s.ForEachGeoIndex(func(propName string, index *geo.Index) error {
		filesGi, err := index.ListFiles(ctx, s.index.Config.RootPath)
		if err != nil {
			return fmt.Errorf("list files of geo index %q: %w", propName, err)
		}
		files = append(files, filesGi...)
		return nil
	}); err != nil {
		return nil, err
	}
	return files, nil
}

func (s *Shard) resumeMaintenanceCycles(ctx context.Context) error {
	s.haltForTransferMux.Lock()
	err := s.mayForceResumeMaintenanceCycles(ctx)
	fullyResumed := s.haltForTransferCount.Load() == 0 && !s.resumeIncomplete.Load()
	s.haltForTransferMux.Unlock()

	// Enables skipped while halted have no other re-derive path for plain halts.
	// A failed resume defers the re-apply to the retry that completes it.
	if fullyResumed {
		s.reapplyAsyncReplicationAfterResume(ctx)
	}
	return err
}

// retryIncompleteResume retries a failed resume that left the halt count at 0.
// It never decrements the count. At count > 0 another operation holds the halt,
// so it does nothing. The check and the retry both run under haltForTransferMux,
// so no new halt can start between them.
func (s *Shard) retryIncompleteResume(ctx context.Context) (err error) {
	var fullyResumed bool
	func() {
		s.haltForTransferMux.Lock()
		defer s.haltForTransferMux.Unlock()
		if s.haltForTransferCount.Load() > 0 || !s.resumeIncomplete.Load() {
			return
		}
		err = s.mayForceResumeMaintenanceCycles(ctx)
		fullyResumed = s.haltForTransferCount.Load() == 0 && !s.resumeIncomplete.Load()
	}()

	// The failed resume skipped this re-apply. As in resumeMaintenanceCycles, it
	// runs only once the shard is fully resumed.
	if fullyResumed {
		s.reapplyAsyncReplicationAfterResume(ctx)
	}
	return err
}

// reapplyAsyncReplicationAfterResume re-derives a skipped enable once a transfer halt fully lifts; disables are never skipped, so this only ever enables.
func (s *Shard) reapplyAsyncReplicationAfterResume(ctx context.Context) {
	if s.shutOrDropped() || s.shutdownRequested.Load() {
		return
	}
	if err := s.index.withAsyncReplicationApply(func() error {
		if s.shutOrDropped() || s.haltedForTransfer() {
			return nil // re-halted or tearing down; the next resume re-derives
		}
		enabled, config := s.index.asyncReplicationStateForShard(s.name)
		if !enabled {
			if !s.hasActiveAsyncReplicationTargetOverrides() {
				return nil
			}
			config = s.index.AsyncReplicationConfig()
		}
		return s.enableAsyncReplication(ctx, config)
	}); err != nil {
		s.index.logger.
			WithField("action", "async_replication").
			WithField("class_name", s.class.Class).
			WithField("shard_name", s.name).
			Errorf("re-applying async replication after transfer resume: %v", err)
	}
}

// mayForceResumeMaintenanceCycles must be called with haltForTransferMux held.
func (s *Shard) mayForceResumeMaintenanceCycles(ctx context.Context) error {
	if s.haltForTransferCount.Load() == 0 {
		if !s.resumeIncomplete.Load() {
			// noop, maintenance cycles not halted
			return nil
		}
		// a previous resume failed after dropping the count to 0; retry its work
	} else {
		s.haltForTransferCount.Add(-1)

		if s.haltForTransferCount.Load() > 0 {
			// maintenance cycles are not resumed as there is at least one active halt request
			return nil
		}
	}

	g := enterrors.NewErrorGroupWrapper(s.index.logger)

	g.Go(func() error {
		return s.store.ResumeCompaction(ctx)
	})
	g.Go(func() error {
		return s.cycleCallbacks.vectorCombinedCallbacksCtrl.Activate()
	})
	g.Go(func() error {
		return s.cycleCallbacks.geoPropsCombinedCallbacksCtrl.Activate()
	})

	g.Go(func() error {
		return s.ForEachVectorQueue(func(_ string, q *VectorIndexQueue) error {
			if err := q.DisableMaintenanceMode(); err != nil {
				return fmt.Errorf("resuming after backup: %w", err)
			}

			return nil
		})
	})
	g.Go(func() error {
		return s.ForEachGeoQueue(func(_ string, q *VectorIndexQueue) error {
			if err := q.DisableMaintenanceMode(); err != nil {
				return fmt.Errorf("resuming after backup: %w", err)
			}
			return nil
		})
	})
	g.Go(func() error {
		return s.ForEachVectorIndex(func(_ string, index VectorIndex) error {
			if err := index.ResumeAfterBackup(ctx); err != nil {
				return fmt.Errorf("resuming after backup: %w", err)
			}
			return nil
		})
	})
	g.Go(func() error {
		return s.ForEachGeoIndex(func(_ string, index *geo.Index) error {
			if err := index.ResumeAfterBackup(ctx); err != nil {
				return fmt.Errorf("resuming after backup: %w", err)
			}
			return nil
		})
	})

	if err := g.Wait(); err != nil {
		s.resumeIncomplete.Store(true)
		return fmt.Errorf("failed to resume maintenance cycles for shard '%s': %w", s.name, err)
	}

	s.resumeIncomplete.Store(false)
	return nil
}

func (s *Shard) readBackupMetadata(d *backup.ShardDescriptor) (err error) {
	d.Name = s.name

	d.Node = s.index.Config.NodeName

	fpath := s.counter.FileName()
	if d.DocIDCounter, err = os.ReadFile(fpath); err != nil {
		return fmt.Errorf("read shard doc-id-counter %s: %w", fpath, err)
	}
	d.DocIDCounterPath, err = filepath.Rel(s.index.Config.RootPath, fpath)
	if err != nil {
		return fmt.Errorf("docid counter path: %w", err)
	}
	fpath = s.GetPropertyLengthTracker().FileName()
	if d.PropLengthTracker, err = os.ReadFile(fpath); err != nil {
		return fmt.Errorf("read shard prop-lengths %s: %w", fpath, err)
	}
	d.PropLengthTrackerPath, err = filepath.Rel(s.index.Config.RootPath, fpath)
	if err != nil {
		return fmt.Errorf("proplength tracker path: %w", err)
	}
	fpath = s.versioner.path
	if d.Version, err = os.ReadFile(fpath); err != nil {
		return fmt.Errorf("read shard version %s: %w", fpath, err)
	}
	d.ShardVersionPath, err = filepath.Rel(s.index.Config.RootPath, fpath)
	if err != nil {
		return fmt.Errorf("shard version path: %w", err)
	}
	return nil
}

func (s *Shard) GetFileMetadata(ctx context.Context, relativeFilePath string) (file.FileMetadata, error) {
	s.haltForTransferMux.Lock()
	defer s.haltForTransferMux.Unlock()

	if s.haltForTransferCount.Load() == 0 {
		return file.FileMetadata{}, fmt.Errorf("can not open file %q for reading: illegal state: shard %q is not paused for transfer",
			relativeFilePath, s.name)
	}

	finalPath, err := s.sanitizeFilePath(relativeFilePath)
	if err != nil {
		return file.FileMetadata{}, fmt.Errorf("sanitize file path %q: %w", relativeFilePath, err)
	}
	return file.GetFileMetadata(finalPath)
}

func (s *Shard) GetFile(ctx context.Context, relativeFilePath string) (io.ReadCloser, error) {
	s.haltForTransferMux.Lock()
	defer s.haltForTransferMux.Unlock()

	if s.haltForTransferCount.Load() == 0 {
		return nil, fmt.Errorf("can not open file %q for reading: illegal state: shard %q is not paused for transfer",
			relativeFilePath, s.name)
	}

	finalPath, err := s.sanitizeFilePath(relativeFilePath)
	if err != nil {
		return nil, fmt.Errorf("sanitize file path %q: %w", relativeFilePath, err)
	}

	reader, err := os.Open(finalPath)
	if err != nil {
		return nil, fmt.Errorf("open file %q for reading: %w", relativeFilePath, err)
	}

	return reader, nil
}

func (s *Shard) sanitizeFilePath(relativeFilePath string) (string, error) {
	// clean the path to remove any ../ or ./ sequences
	cleanFilePath := filepath.Clean(relativeFilePath)
	if filepath.IsAbs(cleanFilePath) {
		return "", fmt.Errorf("relative file path %q is an absolute path", relativeFilePath)
	}
	combinedPath := filepath.Join(s.index.Config.RootPath, cleanFilePath)
	finalPath, err := filepath.EvalSymlinks(combinedPath)
	if err != nil {
		return "", fmt.Errorf("resolve symlinks for %q: %w", finalPath, err)
	}
	finalPath = filepath.Clean(finalPath)

	// Resolve symlinks in root path - this is important for testing on MacOs where /var is a symlink
	rootPath, err := filepath.EvalSymlinks(s.index.Config.RootPath)
	if err != nil {
		return "", fmt.Errorf("resolve symlinks for root path %q: %w", s.index.Config.RootPath, err)
	}

	rel, err := filepath.Rel(rootPath, finalPath)
	if err != nil {
		return "", fmt.Errorf("make %q relative to %q: %w", finalPath, rootPath, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("file path %q is outside shard root %q", finalPath, rootPath)
	}
	return finalPath, nil
}
