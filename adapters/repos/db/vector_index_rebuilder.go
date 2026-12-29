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
	"io/fs"
	"path/filepath"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
	"github.com/weaviate/weaviate/entities/diskio"
)

// vectorRebuildBatchSize is how many scanned vectors go into the candidate
// per AddBatch call.
const vectorRebuildBatchSize = 1000

// vectorIndexRebuilder replaces one named vector's index on a shard with a
// candidate built next to it. The source keeps serving until the switch; the
// vector's queue keeps every write from the start of the build, so the
// candidate replays them after it. The manifest records each step, so the
// shard's next load resolves a crash at any point.
type vectorIndexRebuilder struct {
	shard     *Shard
	lifecycle *vectorIndexLifecycle
	name      string
	rebuild   vectormanifest.Rebuild
	batchSize int // vectorRebuildBatchSize, smaller in tests

	// afterFill runs once the candidate holds every scanned vector, in tests only
	afterFill func()
}

func newVectorIndexRebuilder(l *vectorIndexLifecycle, name string, r vectormanifest.Rebuild) *vectorIndexRebuilder {
	return &vectorIndexRebuilder{shard: l.shard, lifecycle: l, name: name, rebuild: r, batchSize: vectorRebuildBatchSize}
}

// Run builds the candidate, switches the vector to it and deletes the source.
// An error before the switch leaves the source active and removes the
// candidate; after the switch, an error leaves cleanup the next load finishes.
func (r *vectorIndexRebuilder) Run(ctx context.Context) error {
	s := r.shard
	if !s.index.AsyncIndexingEnabled {
		return errors.New("rebuild vector index: async indexing is not enabled")
	}
	if r.name == "" {
		return errors.New("rebuild vector index: a named vector is required")
	}
	err := r.refuseMultivectorChange()
	if err != nil {
		return fmt.Errorf("rebuild vector index %q: %w", r.name, err)
	}

	var source, candidateEntry vectormanifest.Entry
	err = r.lifecycle.change(func() error {
		var err error
		source, candidateEntry, err = s.manifest.BeginRebuild(r.name, r.rebuild)
		return err
	})
	if err != nil {
		return fmt.Errorf("rebuild vector index: %w", err)
	}
	logger := s.index.logger.WithFields(logrus.Fields{
		"action":        "rebuild_vector_index",
		"shard":         s.ID(),
		"target_vector": r.name,
		"task_id":       r.rebuild.TaskID,
		"task_version":  r.rebuild.TaskVersion,
		"source":        source.StorageID,
		"candidate":     candidateEntry.StorageID,
	})

	// cleanup runs to the end even when ctx is what stopped the attempt
	cleanupCtx := context.WithoutCancel(ctx)

	candidate, err := r.build(ctx, candidateEntry)
	if err != nil {
		return r.discard(cleanupCtx, logger, candidate, err)
	}
	retired, err := r.activate(ctx, candidate)
	if err != nil {
		return r.discard(cleanupCtx, logger, candidate, err)
	}
	logger.Info("switched the vector to the rebuilt index")

	err = r.retire(cleanupCtx, retired)
	if err != nil {
		return fmt.Errorf("rebuild vector index %q: switched, but %w", r.name, err)
	}
	return nil
}

// refuseMultivectorChange fails when the candidate and the source disagree on
// multi-vectors: the scan reads the candidate's kind of vector, and the kept
// writes are the source's.
func (r *vectorIndexRebuilder) refuseMultivectorChange() error {
	if r.rebuild.Config == nil {
		return nil // the manifest refuses it
	}
	var source bool
	found, err := r.shard.WithVectorIndex(r.name, func(index VectorIndex) error {
		source = index.Multivector()
		return nil
	})
	if err != nil || !found {
		return err // the manifest refuses a vector without a record
	}
	candidate := r.rebuild.Config.IsMultiVector()
	if source != candidate {
		return fmt.Errorf("the source is %s and the candidate %s", vectorKind(source), vectorKind(candidate))
	}
	return nil
}

func vectorKind(multivector bool) string {
	if multivector {
		return "multi-vector"
	}
	return "single-vector"
}

// build creates the candidate, starts retaining the queue and fills the
// candidate from the object store. The candidate is returned on error too,
// when it was created, so the caller can remove it.
func (r *vectorIndexRebuilder) build(ctx context.Context, e vectormanifest.Entry) (VectorIndex, error) {
	s := r.shard
	candidate, err := s.initVectorIndex(ctx, r.name, e.StorageID, e.Config, false)
	if err != nil {
		return nil, fmt.Errorf("create the candidate: %w", err)
	}

	found, err := s.WithVectorIndexQueue(r.name, func(q *VectorIndexQueue) error {
		return q.Retain()
	})
	if err == nil && !found {
		err = errors.New("the vector has no index")
	}
	if err != nil {
		return candidate, fmt.Errorf("retain the queue: %w", err)
	}

	err = r.fill(ctx, candidate)
	if err != nil {
		return candidate, err
	}
	if r.afterFill != nil {
		r.afterFill()
	}

	// the candidate keeps part of its data in the shard's buckets, and its
	// commit log must not reach the disk before them
	err = s.store.WriteWALs()
	if err != nil {
		return candidate, fmt.Errorf("flush the shard's buckets: %w", err)
	}
	err = candidate.Flush()
	if err != nil {
		return candidate, fmt.Errorf("flush the candidate: %w", err)
	}
	// the flushes leave the files in the page cache, and the source is
	// deleted once the switch is recorded
	err = syncIndexFiles(s.path(), s.pathLSM(), e.StorageID)
	if err != nil {
		return candidate, fmt.Errorf("sync the candidate: %w", err)
	}
	return candidate, nil
}

// syncIndexFiles fsyncs every file and directory of the index at storageID.
// One a memtable flush removes while it runs needs nothing.
func syncIndexFiles(shardDir, lsmDir, storageID string) error {
	names := helpers.VectorIndexArtifactNamesForID(storageID)
	var roots []string
	for _, bucket := range names.LSMBuckets {
		roots = append(roots, filepath.Join(lsmDir, bucket))
	}
	for _, name := range names.ShardDirs {
		roots = append(roots, filepath.Join(shardDir, name))
	}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
			if err == nil {
				err = diskio.Fsync(path)
			}
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		})
		if err != nil {
			return err
		}
	}
	if err := diskio.Fsync(lsmDir); err != nil {
		return err
	}
	return diskio.Fsync(shardDir)
}

// fill adds every vector the object store holds for the named vector to the
// candidate, in batches.
func (r *vectorIndexRebuilder) fill(ctx context.Context, candidate VectorIndex) error {
	batch := make([]common.VectorRecord, 0, r.batchSize)
	add := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := common.AddVectorsToIndex(ctx, batch, candidate)
		if err != nil {
			return fmt.Errorf("add to the candidate: %w", err)
		}
		batch = batch[:0]
		return nil
	}
	err := r.shard.scanVectors(ctx, r.name, candidate.Multivector(), func(rec common.VectorRecord) error {
		batch = append(batch, rec)
		if len(batch) < r.batchSize {
			return nil
		}
		return add()
	})
	if err != nil {
		return err
	}
	return add()
}

// activate switches the vector to the candidate: with the queue held, the
// kept writes are queued again, once the source's users are gone the manifest
// records the switch, and the queue feeds the candidate. It returns the retired
// source.
func (r *vectorIndexRebuilder) activate(ctx context.Context, candidate VectorIndex) (VectorIndex, error) {
	s := r.shard
	// the waits below return at once when there is nothing to wait for
	err := ctx.Err()
	if err != nil {
		return nil, err
	}
	found, err := s.WithVectorIndexQueue(r.name, func(q *VectorIndexQueue) error {
		q.switching.Store(true)
		err := q.Pause(ctx)
		if err != nil {
			return err
		}
		// before the swap, which new searches wait for; nothing runs until the
		// queue resumes, so the source cannot pass the kept writes again
		err = q.Rewind()
		if err != nil {
			return fmt.Errorf("rewind the queue: %w", err)
		}
		err = q.ReleaseRetention()
		if err != nil {
			return fmt.Errorf("release the queue's retention: %w", err)
		}
		return nil
	})
	if !found {
		return nil, errors.New("the vector has no index")
	}

	var retired VectorIndex
	if err == nil {
		err = s.vectors.Switch(ctx, r.name, func(current VectorIndex, q *VectorIndexQueue) (VectorIndex, error) {
			if u, ok := current.(upgradableIndexer); ok && u.UpgradeInProgress() {
				return nil, errors.New("the source is being compressed")
			}
			// a snapshot copying the shard would pair the source's files with
			// a record naming the candidate; waiting would hold searches back
			err := r.lifecycle.tryChange(func() error {
				return s.manifest.SwitchRebuild(r.name, r.rebuild)
			})
			if err != nil {
				return nil, err
			}
			q.ResetWith(candidate)
			retired = current
			return candidate, nil
		})
	}

	_, _ = s.WithVectorIndexQueue(r.name, func(q *VectorIndexQueue) error {
		q.switching.Store(false)
		q.Resume()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return retired, nil
}

// retire deletes the source the switch retired, then has the manifest finish
// the rebuild. On error the task stays, so the next load finishes it.
func (r *vectorIndexRebuilder) retire(ctx context.Context, retired VectorIndex) error {
	return r.lifecycle.change(func() error {
		err := dropOneVectorIndex(ctx, retired)
		if err != nil {
			return fmt.Errorf("drop the source: %w", err)
		}
		return r.shard.manifest.FinishRebuild(ctx, r.name, r.rebuild)
	})
}

// discard undoes an attempt that did not switch, joining cause with what
// cleanup could not do. The task stays when the candidate could not be
// dropped, so the next load removes its files.
func (r *vectorIndexRebuilder) discard(ctx context.Context, logger logrus.FieldLogger,
	candidate VectorIndex, cause error,
) error {
	s := r.shard
	logger.Warnf("discarding the vector index rebuild: %v", cause)
	errs := []error{cause}

	_, err := s.WithVectorIndexQueue(r.name, func(q *VectorIndexQueue) error {
		return q.ReleaseRetention()
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("release the queue's retention: %w", err))
	}

	err = r.lifecycle.change(func() error {
		if candidate != nil {
			err := dropOneVectorIndex(ctx, candidate)
			if err != nil {
				return fmt.Errorf("drop the candidate: %w", err)
			}
		}
		return s.manifest.FinishRebuild(ctx, r.name, r.rebuild)
	})
	if err != nil {
		errs = append(errs, err)
	}
	return fmt.Errorf("rebuild vector index %q: %w", r.name, stderrors.Join(errs...))
}
