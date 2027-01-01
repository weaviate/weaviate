//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/replica"
)

// createAsyncCheckpoint applies a fan-out create; createdAt is the initiator's tie-breaker.
// An unloaded shard answers from its persisted hashtree without loading; otherwise nil when not hosted, 412 when unloaded.
func (i *Index) createAsyncCheckpoint(ctx context.Context, shardName string, cutoffMs int64, createdAt time.Time) error {
	if err := checkShardName(shardName); err != nil {
		return fmt.Errorf("create async checkpoint: %w", err)
	}
	// Never load a shard from async replication.
	shard, release, err := i.getLoadedShard(shardName)
	if err != nil {
		return fmt.Errorf("get shard %q: %w", shardName, err)
	}
	if shard == nil {
		return i.createUnloadedAsyncCheckpoint(ctx, shardName, cutoffMs, createdAt)
	}
	defer release()
	i.unloadedCheckpoints.clear(shardName)
	return shard.CreateAsyncCheckpoint(ctx, cutoffMs, createdAt)
}

// createAsyncCheckpointShards is best-effort: errors are joined (preserving
// errors.Is) so REST/gRPC mappers can still classify a sentinel result.
func (i *Index) createAsyncCheckpointShards(ctx context.Context, shardNames []string, cutoffMs int64, createdAt time.Time) error {
	var (
		errsMu sync.Mutex
		errs   []error
	)
	eg, ctx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	eg.SetLimit(_NUMCPU)
	for _, shardName := range shardNames {
		shardName := shardName
		eg.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := i.createAsyncCheckpoint(ctx, shardName, cutoffMs, createdAt); err != nil {
				errsMu.Lock()
				errs = append(errs, err)
				errsMu.Unlock()
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	return errors.Join(errs...)
}

func (i *Index) deleteAsyncCheckpointShards(ctx context.Context, shardNames []string) error {
	var (
		errsMu sync.Mutex
		errs   []error
	)
	eg, ctx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	eg.SetLimit(_NUMCPU)
	for _, shardName := range shardNames {
		shardName := shardName
		eg.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := i.deleteAsyncCheckpoint(ctx, shardName); err != nil {
				errsMu.Lock()
				errs = append(errs, err)
				errsMu.Unlock()
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	return errors.Join(errs...)
}

// deleteAsyncCheckpoint is idempotent.
func (i *Index) deleteAsyncCheckpoint(ctx context.Context, shardName string) error {
	i.unloadedCheckpoints.delete(shardName)
	shard, release, err := i.getLoadedShard(shardName)
	if err != nil {
		return fmt.Errorf("get shard %q: %w", shardName, err)
	}
	if shard == nil {
		return nil
	}
	defer release()
	return shard.DeleteAsyncCheckpoint(ctx)
}

// getAsyncCheckpointShardStatus omits unloaded shards without a persisted-hashtree checkpoint, so absence still means "not on this node" and CutoffMs == 0 "loaded but inactive".
// Per-shard failures are logged and dropped so one bad shard can't deny status for the rest.
func (i *Index) getAsyncCheckpointShardStatus(ctx context.Context, shardNames []string) (map[string]replica.AsyncCheckpointShardStatus, error) {
	out := make(map[string]replica.AsyncCheckpointShardStatus, len(shardNames))
	var mu sync.Mutex
	record := func(shardName string, status replica.AsyncCheckpointShardStatus) {
		mu.Lock()
		defer mu.Unlock()
		out[shardName] = status
	}

	eg, ctx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	eg.SetLimit(_NUMCPU)
	for _, shardName := range shardNames {
		shardName := shardName
		eg.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			shard, release, err := i.getLoadedShard(shardName)
			if err != nil {
				i.logger.WithFields(logrus.Fields{
					"action": "async_checkpoint_local",
					"op":     "status",
					"class":  i.Config.ClassName,
					"shard":  shardName,
				}).Debugf("get shard failed; skipping: %v", err)
				return nil
			}
			if shard == nil {
				status, ok := i.unloadedAsyncCheckpointStatus(shardName)
				if !ok {
					return nil
				}
				record(shardName, status)
				return nil
			}
			defer release()
			i.unloadedCheckpoints.clear(shardName)
			if lazy, ok := asLazyLoadShard(shard); ok && !lazy.IsAsyncCheckpointHostable() {
				return nil
			}
			root, cutoffMs, createdAt, _ := shard.AsyncCheckpointRoot(ctx)
			record(shardName, replica.AsyncCheckpointShardStatus{
				Root:      root,
				CutoffMs:  cutoffMs,
				CreatedAt: createdAt,
			})
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

// resolveShardNames prefers schemaReader.LocalShards over ForEachShard
// because the in-memory map can lag RAFT during a schema-change race.
func (i *Index) resolveShardNames(shards []string) []string {
	if len(shards) > 0 {
		return shards
	}
	if i.schemaReader != nil {
		if locals, err := i.schemaReader.LocalShards(i.Config.ClassName.String()); err == nil {
			return locals
		}
	}
	var all []string
	_ = i.ForEachShard(func(name string, _ ShardLike) error {
		all = append(all, name)
		return nil
	})
	return all
}

// asyncCheckpointBroadcaster is the fan-out seam; tests substitute a stub.
type asyncCheckpointBroadcaster interface {
	LocalNodeName() string
	BroadcastCreateAsyncCheckpoint(ctx context.Context, shardNames []string, cutoffMs int64, createdAt time.Time) (successes, failures int)
	BroadcastDeleteAsyncCheckpoint(ctx context.Context, shardNames []string) (successes, failures int)
	BroadcastGetAsyncCheckpointStatus(ctx context.Context, shardNames []string) (statuses map[string][]replica.AsyncCheckpointNodeStatus, successes, failures int)
}

// CreateAsyncCheckpoints picks one createdAt for the whole fan-out so every
// replica records the same convergence tie-breaker. Best-effort: per-shard
// failures are logged, but the call returns nil and divergence reconciles
// on the next cycle. An error means nothing was created: a ctx dead on entry
// fails, but one cancelled mid-fan-out returns nil since a replica may have applied it.
func (i *Index) CreateAsyncCheckpoints(ctx context.Context, cutoffMs int64, shards []string) error {
	return i.createAsyncCheckpoints(ctx, cutoffMs, shards, i.replicator)
}

func (i *Index) createAsyncCheckpoints(ctx context.Context, cutoffMs int64, shards []string, broadcaster asyncCheckpointBroadcaster) error {
	if cutoffMs <= 0 {
		return fmt.Errorf("cutoffMs must be > 0, got %d", cutoffMs)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("create async checkpoints: %w", err)
	}
	targets := i.resolveShardNames(shards)
	createdAt := time.Now().UTC()

	var localSuccesses, localFailures atomic.Int64
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	eg.SetLimit(_NUMCPU)
	for _, shardName := range targets {
		shardName := shardName
		eg.Go(func() error {
			if err := i.createAsyncCheckpoint(egCtx, shardName, cutoffMs, createdAt); err != nil {
				localFailures.Add(1)
				// Debug, not Warn: "shard not loaded here" is expected for fan-out.
				i.logger.WithFields(logrus.Fields{
					"action": "async_checkpoint_local",
					"op":     "create",
					"class":  i.Config.ClassName,
					"shard":  shardName,
				}).Debugf("async-checkpoint local create failed: %v", err)
				return nil
			}
			localSuccesses.Add(1)
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		i.logger.WithFields(logrus.Fields{
			"action": "async_checkpoint_local",
			"op":     "create",
			"class":  i.Config.ClassName,
		}).Warnf("local async-checkpoint create fan-out panicked: %v", err)
	}

	remoteSuccesses, remoteFailures := broadcaster.BroadcastCreateAsyncCheckpoint(ctx, targets, cutoffMs, createdAt)

	i.logger.WithFields(logrus.Fields{
		"action":           "async_checkpoint",
		"op":               "create",
		"class":            i.Config.ClassName,
		"shards":           len(targets),
		"cutoff_ms":        cutoffMs,
		"created_at":       createdAt,
		"local_successes":  int(localSuccesses.Load()),
		"local_failures":   int(localFailures.Load()),
		"remote_successes": remoteSuccesses,
		"remote_failures":  remoteFailures,
	}).Debug("async-checkpoint create completed")
	return nil
}

func (i *Index) DeleteAsyncCheckpoints(ctx context.Context, shards []string) error {
	return i.deleteAsyncCheckpoints(ctx, shards, i.replicator)
}

func (i *Index) deleteAsyncCheckpoints(ctx context.Context, shards []string, broadcaster asyncCheckpointBroadcaster) error {
	targets := i.resolveShardNames(shards)
	var localSuccesses, localFailures atomic.Int64
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(i.logger, ctx)
	eg.SetLimit(_NUMCPU)
	for _, shardName := range targets {
		shardName := shardName
		eg.Go(func() error {
			if err := i.deleteAsyncCheckpoint(egCtx, shardName); err != nil {
				localFailures.Add(1)
				i.logger.WithFields(logrus.Fields{
					"action": "async_checkpoint_local",
					"op":     "delete",
					"class":  i.Config.ClassName,
					"shard":  shardName,
				}).Debugf("local async-checkpoint delete failed: %v", err)
				return nil
			}
			localSuccesses.Add(1)
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		i.logger.WithFields(logrus.Fields{
			"action": "async_checkpoint_local",
			"op":     "delete",
			"class":  i.Config.ClassName,
		}).Warnf("local async-checkpoint delete fan-out panicked: %v", err)
	}
	remoteSuccesses, remoteFailures := broadcaster.BroadcastDeleteAsyncCheckpoint(ctx, targets)
	i.logger.WithFields(logrus.Fields{
		"action":           "async_checkpoint",
		"op":               "delete",
		"class":            i.Config.ClassName,
		"shards":           len(targets),
		"local_successes":  int(localSuccesses.Load()),
		"local_failures":   int(localFailures.Load()),
		"remote_successes": remoteSuccesses,
		"remote_failures":  remoteFailures,
	}).Debug("async-checkpoint delete completed")
	return nil
}

func (i *Index) GetAsyncCheckpointStatus(ctx context.Context, shards []string) (map[string][]replica.AsyncCheckpointNodeStatus, error) {
	return i.getAsyncCheckpointStatus(ctx, shards, i.replicator)
}

func (i *Index) getAsyncCheckpointStatus(ctx context.Context, shards []string, broadcaster asyncCheckpointBroadcaster) (map[string][]replica.AsyncCheckpointNodeStatus, error) {
	targets := i.resolveShardNames(shards)

	out, remoteSuccesses, remoteFailures := broadcaster.BroadcastGetAsyncCheckpointStatus(ctx, targets)

	localStatuses, err := i.getAsyncCheckpointShardStatus(ctx, targets)
	if err != nil {
		return nil, fmt.Errorf("get local checkpoint status: %w", err)
	}
	localNode := broadcaster.LocalNodeName()
	for shardName, s := range localStatuses {
		out[shardName] = append(out[shardName], replica.AsyncCheckpointNodeStatus{
			Node:      localNode,
			CutoffMs:  s.CutoffMs,
			CreatedAt: s.CreatedAt,
			Root:      s.Root,
		})
	}

	// Debug: convergence planning polls this every few seconds per class.
	i.logger.WithFields(logrus.Fields{
		"action":           "async_checkpoint",
		"op":               "status",
		"class":            i.Config.ClassName,
		"shards":           len(targets),
		"local_present":    len(localStatuses),
		"remote_successes": remoteSuccesses,
		"remote_failures":  remoteFailures,
	}).Debug("async-checkpoint status completed")
	return out, nil
}
