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
	"maps"
	"runtime"
	"slices"
	"sort"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/cluster/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// GetNodeStatus returns the status of all Weaviate nodes.
func (db *DB) GetNodeStatus(ctx context.Context, className, shardName string, verbosity string) ([]*models.NodeStatus, error) {
	// nodes join and leave while this runs, so the same read has to size the
	// slice and drive the loop
	nodeNames := db.nodeSelector.AllNames()
	nodeStatuses := make([]*models.NodeStatus, len(nodeNames))
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	eg.SetLimit(_NUMCPU)
	for i, nodeName := range nodeNames {
		i, nodeName := i, nodeName
		eg.Go(func() error {
			status, err := db.GetOneNodeStatus(ctx, nodeName, className, shardName, verbosity)
			if err != nil {
				return fmt.Errorf("node: %v: %w", nodeName, err)
			}
			if status.Status == nil {
				return enterrors.NewErrNotFound(
					fmt.Errorf("class %q not found", className))
			}
			nodeStatuses[i] = status

			return nil
		}, nodeName)
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	sort.Slice(nodeStatuses, func(i, j int) bool {
		return nodeStatuses[i].Name < nodeStatuses[j].Name
	})
	return nodeStatuses, nil
}

func (db *DB) GetOneNodeStatus(ctx context.Context, nodeName, className, shardName, output string) (*models.NodeStatus, error) {
	if db.localNodeName == nodeName {
		status, err := db.LocalNodeStatus(ctx, className, shardName, output)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, types.ErrDeadlineExceeded) {
			// a local scan or class version wait that ran out of time times out
			// this node alone, instead of failing the status of every node
			return timedOutNodeStatus(nodeName), nil
		}
		return status, err
	}
	var schemaVersion uint64
	if className != "" {
		schemaVersion = db.schemaReader.ReadOnlyVersionedClass(className).Version
	}
	status, err := db.remoteNode.GetNodeStatus(ctx, nodeName, className, shardName, output, schemaVersion)
	if err != nil {
		// the reported status carries no reason, so the cause is only visible here
		db.logger.Warnf("node %q did not report its status: %v", nodeName, err)

		// errors.As needs a value target: the client returns these errors by value
		var errSendHttpRequest enterrors.ErrSendHttpRequest
		switch {
		case errors.As(err, &errSendHttpRequest):
			if errors.Is(errSendHttpRequest.Unwrap(), context.DeadlineExceeded) {
				return timedOutNodeStatus(nodeName), nil
			}

			return unavailableNodeStatus(nodeName), nil
		case errors.As(err, &enterrors.ErrOpenHttpRequest{}):
			return unavailableNodeStatus(nodeName), nil
		case errors.As(err, &enterrors.ErrUnexpectedStatusCode{}):
			// a node that answers with an error, e.g. because it is shutting down,
			// is reported as unavailable instead of failing the status of every node
			return unavailableNodeStatus(nodeName), nil
		default:
			return nil, err
		}
	}
	return status, nil
}

func timedOutNodeStatus(nodeName string) *models.NodeStatus {
	timeout := models.NodeStatusStatusTIMEOUT
	return &models.NodeStatus{Name: nodeName, Status: &timeout}
}

func unavailableNodeStatus(nodeName string) *models.NodeStatus {
	unavailable := models.NodeStatusStatusUNAVAILABLE
	return &models.NodeStatus{Name: nodeName, Status: &unavailable}
}

// IncomingGetNodeStatus first waits, as indexForSchemaVersion does, so a node
// that has not applied the class yet does not report it missing, and a class this
// node has still answers when the wait fails. It reports this node as timed out
// when the wait hits RAFT_CONSISTENCY_WAIT_TIMEOUT for a class it does not have,
// and as unavailable while it is not ready and does not have it.
// A shard scan runs out of time only once the asker has given up, so its error
// is returned.
func (db *DB) IncomingGetNodeStatus(ctx context.Context, className, shardName, verbosity string,
	schemaVersion uint64,
) (*models.NodeStatus, error) {
	var err error
	if className != "" {
		_, err = db.indexForSchemaVersion(ctx, schema.ClassName(className), schemaVersion)
	}
	var status *models.NodeStatus
	if err == nil {
		status, err = db.LocalNodeStatus(ctx, className, shardName, verbosity)
	}
	if errors.Is(err, types.ErrDeadlineExceeded) {
		return timedOutNodeStatus(db.localNodeName), nil
	}
	if errors.Is(err, errNodeNotReady) {
		return unavailableNodeStatus(db.localNodeName), nil
	}
	return status, err
}

func (db *DB) LocalNodeStatus(ctx context.Context, className, shardName, output string) (*models.NodeStatus, error) {
	if className != "" {
		index, err := db.indexForRead(ctx, schema.ClassName(className))
		if err != nil {
			return nil, err
		}
		if index == nil {
			// class not found
			return &models.NodeStatus{}, nil
		}
	}

	var (
		shards    []*models.NodeShardStatus
		nodeStats *models.NodeStats
	)
	if output == verbosity.OutputVerbose {
		var err error
		nodeStats, err = db.localNodeShardStats(ctx, &shards, className, shardName)
		if err != nil {
			return nil, err
		}
	}

	clusterHealthStatus := models.NodeStatusStatusHEALTHY
	if db.nodeSelector.ClusterHealthScore() > 0 {
		clusterHealthStatus = models.NodeStatusStatusUNHEALTHY
	}

	status := models.NodeStatus{
		Name:            db.localNodeName,
		Version:         db.config.ServerVersion,
		GitHash:         db.config.GitHash,
		Status:          &clusterHealthStatus,
		Shards:          shards,
		Stats:           nodeStats,
		BatchStats:      db.localNodeBatchStats(),
		OperationalMode: db.config.OperationalMode.Get(),
	}

	return &status, nil
}

func (db *DB) localNodeShardStats(ctx context.Context,
	status *[]*models.NodeShardStatus, className, shardName string,
) (*models.NodeStats, error) {
	var objectCount, shardCount int64
	if className == "" {
		// scanning every shard takes far too long to hold indexLock
		indices := db.copyIndices()
		// a fixed order keeps repeated scans from reshuffling the reported collections
		for _, name := range slices.Sorted(maps.Keys(indices)) {
			idx := indices[name]
			if idx == nil {
				db.logger.WithField("action", "local_node_status_for_all").
					Warningf("no resource found for index %q", name)
				continue
			}
			objects, shards, err := scanIndexShards(ctx, idx, status, shardName)
			if err != nil {
				return nil, err
			}
			objectCount, shardCount = objectCount+objects, shardCount+shards
		}
		return &models.NodeStats{
			ObjectCount: objectCount,
			ShardCount:  shardCount,
		}, nil
	}

	idx := db.GetIndex(ctx, schema.ClassName(className))
	if idx == nil {
		db.logger.WithField("action", "local_node_status_for_class").
			Warningf("no index found for class %q", className)
		return nil, nil
	}
	objectCount, shardCount, err := scanIndexShards(ctx, idx, status, shardName)
	if err != nil {
		return nil, err
	}
	return &models.NodeStats{
		ObjectCount: objectCount,
		ShardCount:  shardCount,
	}, nil
}

// errIndexClosed stands in for a close whose cause was never signalled. No
// production teardown leaves one: [DB.DeleteIndex] signals errIndexDropped
// before it drops, and [Index.Shutdown] signals errIndexShutdown.
var errIndexClosed = errors.New("collection is closed")

// scanIndexShards appends the shard statuses of one index to status. A closed
// index and an unfinished scan contribute nothing, but only a collection being
// deleted may be left out without an error: anything else would report a live
// collection as empty.
func scanIndexShards(ctx context.Context, idx *Index,
	status *[]*models.NodeShardStatus, shardName string,
) (objectCount, shardCount int64, err error) {
	idx.dropIndex.RLock()
	defer idx.dropIndex.RUnlock()

	idx.closeLock.RLock()
	defer idx.closeLock.RUnlock()

	var shards []*models.NodeShardStatus
	if idx.closed {
		err = context.Cause(idx.closeRequestedCtx)
		if err == nil {
			err = errIndexClosed
		}
	} else {
		scanCtx, done := idx.cancelOnCloseRequested(ctx)
		defer done()

		objectCount, shardCount, err = idx.getShardsNodeStatus(scanCtx, &shards, shardName)
	}
	if err != nil {
		// the collection is named only here: the error reaches callers that this
		// endpoint does not check a read permission against
		idx.logger.Warnf("node status scan of collection %q stopped: %v", idx.Config.ClassName, err)
		if errors.Is(err, errIndexDropped) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	*status = append(*status, shards...)
	return objectCount, shardCount, nil
}

func (db *DB) localNodeBatchStats() *models.BatchStats {
	rate := db.ratePerSecond.Load()
	stats := &models.BatchStats{RatePerSecond: rate}
	if !db.AsyncIndexingEnabled {

		ql := int64(len(db.jobQueueCh))
		stats.QueueLength = &ql
	}
	return stats
}

// getShardsNodeStatus modifies the status slice to include the shard statuses.
// If shardName is provided, it will only get the status of the specific shard.
// Otherwise, it will get the status of all shards.
// Returns the total object count and the number of shards.
// If an error is returned, the counts and the status slice hold a partial result.
func (i *Index) getShardsNodeStatus(ctx context.Context,
	status *[]*models.NodeShardStatus, shardName string,
) (totalCount, shardCount int64, err error) {
	if ctx.Err() != nil {
		return 0, 0, context.Cause(ctx)
	}

	shards := map[string]ShardLike{}
	if err = i.ForEachShard(func(name string, shard ShardLike) error {
		if shardName == "" || shardName == name {
			shards[name] = shard
		}
		return nil
	}); err != nil {
		return 0, 0, err
	}

	// the state is read once the shard list is fixed, so a shard created while
	// the scan runs is left out instead of reported with a guessed replica count
	replicationFactor, replicaCounts := i.readReplicationDetails()
	replicaCountOf := func(name string) int64 {
		if count, ok := replicaCounts[name]; ok {
			return count
		}
		// a shard the read did not cover holds as many replicas as the collection asks for
		return replicationFactor
	}

	// a fixed order keeps repeated scans from reshuffling the reported shards
	for _, name := range slices.Sorted(maps.Keys(shards)) {
		if ctx.Err() != nil {
			return totalCount, shardCount, context.Cause(ctx)
		}
		shardStatus, objectCount := i.shardNodeStatus(ctx, name, shards[name], replicationFactor, replicaCountOf(name))
		totalCount += objectCount
		*status = append(*status, shardStatus)
		shardCount++
	}
	return totalCount, shardCount, nil
}

// shardNodeStatus reports one shard from the loaded *Shard behind its map entry; it takes no create lock, load mutex or pin.
func (i *Index) shardNodeStatus(ctx context.Context, name string, shard ShardLike,
	replicationFactor, replicas int64,
) (status *models.NodeShardStatus, objectCount int64) {
	for attempt := 1; ; attempt++ {
		entry, live := i.nodeStatusShard(name, shard)
		// An unload still deciding moves its shut shard on to a teardown or back to open, so the read waits for that until cancelled.
		for live != nil {
			if status, ok := i.loadedShardNodeStatus(ctx, name, live, replicationFactor, replicas); ok {
				return status, status.ObjectCount
			}
			if ctx.Err() != nil || !shutByDecidingUnload(entry, live) {
				break
			}
			runtime.Gosched()
			entry, live = i.nodeStatusShard(name, shard)
		}
		// A reload clears the saved figures once it publishes, so a shard loaded meanwhile is resolved again.
		status, stable := i.coldShardNodeStatus(name, entry, replicationFactor, replicas)
		if stable || attempt == shardResolveAttempts {
			return status, status.ObjectCount
		}
	}
}

// shutByDecidingUnload reports a shard shut by an unload still deciding, whose phase moves to Tearing next or back to None on any other exit.
func shutByDecidingUnload(entry, live ShardLike) bool {
	inner, isShard := live.(*Shard)
	lazy, isLazy := asLazyLoadShard(entry)
	return isShard && isLazy && inner.shut.Load() && lazy.unloadPhase.Load() == unloadPhaseDeciding
}

// loadedShardNodeStatus reads a loaded shard and takes no create lock, load mutex or pin; ok is false once its teardown or drop started.
func (i *Index) loadedShardNodeStatus(ctx context.Context, name string, shard ShardLike,
	replicationFactor, replicas int64,
) (status *models.NodeShardStatus, ok bool) {
	inner, isShard := shard.(*Shard)
	if isShard && inner.shutOrDropRequested() {
		return nil, false
	}

	count, err := shard.ObjectCountAsync(ctx)
	if err != nil {
		i.logger.Warnf("error while getting object count for shard %s: %v", shard.Name(), err)
	}

	// FIXME stats of target vectors
	var queueLen int64
	_ = shard.ForEachVectorQueue(func(_ string, queue *VectorIndexQueue) error {
		queueLen += queue.Size()
		return nil
	})
	_ = shard.ForEachGeoQueue(func(_ string, queue *VectorIndexQueue) error {
		queueLen += queue.Size()
		return nil
	})

	status = &models.NodeShardStatus{
		Name:                   name,
		Class:                  i.Config.ClassName.String(),
		ObjectCount:            count,
		VectorIndexingStatus:   shard.GetStatus().String(),
		VectorQueueLength:      queueLen,
		Compressed:             isAnyVectorIndexCompressed(shard),
		Loaded:                 true,
		AsyncReplicationStatus: shard.getAsyncReplicationStats(ctx),
		ReplicationFactor:      replicationFactor,
		NumberOfReplicas:       replicas,
	}
	// Both flags only go true, so a shard still open here was open for every read above.
	if isShard && inner.shutOrDropRequested() {
		return nil, false
	}
	return status, true
}

// coldShardNodeStatus reports an unloaded shard and takes no create lock, load mutex or pin; stable is false if the shard loaded or was replaced during the read.
func (i *Index) coldShardNodeStatus(name string, shard ShardLike, replicationFactor, replicas int64,
) (status *models.NodeShardStatus, stable bool) {
	status = &models.NodeShardStatus{
		Name:              name,
		Class:             i.Config.ClassName.String(),
		Loaded:            false,
		ReplicationFactor: replicationFactor,
		NumberOfReplicas:  replicas,
	}
	cur := i.shards.Load(name)
	if cur == nil {
		// A removed shard is shut or being shut, and its accessors can wait on that, so none is called.
		status.VectorIndexingStatus = storagestate.StatusShutdown.String()
		return status, true
	}
	// A shard replaced in the map, as a reinit or a deactivate and reactivate does, is resolved again.
	current := cur == shard
	lazy, isLazy := asLazyLoadShard(shard)
	if !isLazy {
		status.VectorIndexingStatus = shard.GetStatus().String()
		return status, current
	}
	// Read before the figures: a reload that clears it after leaves the shard published, never cold.
	idle := lazy.idleUnloaded.Load()
	// An idle-unloaded shard the map still holds reports the count and compression a reload would; any other reports neither.
	if current {
		if count, ok := lazy.idleUnloadedCount(); ok {
			status.ObjectCount = count
		}
		status.Compressed = lazy.idleUnloadedCompressed()
	}
	status.VectorIndexingStatus = coldWrapperStatus(shard, lazy, idle).String()
	return status, current && lazy.currentShard() == nil
}

// coldWrapperStatus is a cold wrapper's status and takes no create lock, load mutex or pin; a shut or torn shard it still publishes reports its own.
func coldWrapperStatus(shard ShardLike, lazy *LazyLoadShard, idle bool) storagestate.Status {
	if lazy.unloadPhase.Load() != unloadPhaseTearing {
		if inner := lazy.currentShard(); inner != nil {
			return inner.GetStatus()
		}
	}
	if _, ok := shard.(*RecoveringShard); ok && lazy.currentShard() == nil {
		return storagestate.StatusRecovering
	}
	status, _ := lazy.coldStatus(idle)
	return status
}

// nodeStatusShard returns the map entry to report and the loaded *Shard behind it to read, live nil when cold; it takes no create lock, load mutex or pin.
func (i *Index) nodeStatusShard(name string, shard ShardLike) (entry, live ShardLike) {
	cur := i.shards.Load(name)
	if cur == nil {
		return shard, nil
	}
	lazy, ok := asLazyLoadShard(cur)
	if !ok {
		return cur, cur
	}
	if inner := lazy.currentShard(); inner != nil {
		return cur, inner
	}
	return cur, nil
}

// readReplicationDetails reads the sharding state once for the whole collection,
// so that scanning it cannot cost a schema read per shard. The map covers only
// the shards the schema holds when the read runs. A collection the schema does
// not hold returns a zero factor and a nil map.
//
// A collection whose local index outlives its schema entry has been deleted, and
// does not come back by waiting, so the read does not retry.
func (i *Index) readReplicationDetails() (replicationFactor int64, replicaCounts map[string]int64) {
	class := i.Config.ClassName.String()
	err := i.schemaReader.Read(class, false, func(_ *models.Class, state *sharding.State) error {
		replicationFactor = state.ReplicationFactor
		replicaCounts = make(map[string]int64, len(state.Physical))
		for shardName, physical := range state.Physical {
			replicaCounts[shardName] = int64(len(physical.BelongsToNodes))
		}
		return nil
	})
	if err != nil {
		i.logger.Errorf("error while getting replication details of collection %s: %v", class, err)
	}
	return replicationFactor, replicaCounts
}

func isAnyVectorIndexCompressed(shard ShardLike) bool {
	var compressed bool
	shard.ForEachVectorIndex(func(_ string, index VectorIndex) error {
		compressed = compressed || vectorIndexCompressedNoWait(index)
		return nil
	})
	return compressed
}

// compressedNoWaiter is a vector index that reports its compression without waiting on its lock.
type compressedNoWaiter interface {
	TryCompressed() (compressed, ok bool)
}

// vectorIndexCompressedNoWait counts an index whose lock a writer holds or waits for as uncompressed rather than wait for it.
func vectorIndexCompressedNoWait(index VectorIndex) bool {
	if try, ok := index.(compressedNoWaiter); ok {
		compressed, _ := try.TryCompressed()
		return compressed
	}
	return index.Compressed()
}

func (db *DB) GetNodeStatistics(ctx context.Context) ([]*models.Statistics, error) {
	// nodes join and leave while this runs, so the same read has to size the
	// slice and drive the loop
	nodeNames := db.nodeSelector.AllNames()
	nodeStatistics := make([]*models.Statistics, len(nodeNames))
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	eg.SetLimit(_NUMCPU)
	for i, nodeName := range nodeNames {
		i, nodeName := i, nodeName
		eg.Go(func() error {
			statistics, err := db.getNodeStatistics(ctx, nodeName)
			if err != nil {
				return fmt.Errorf("node: %v: %w", nodeName, err)
			}
			nodeStatistics[i] = statistics

			return nil
		}, nodeName)
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	sort.Slice(nodeStatistics, func(i, j int) bool {
		return nodeStatistics[i].Name < nodeStatistics[j].Name
	})
	return nodeStatistics, nil
}

func (db *DB) IncomingGetNodeStatistics() (*models.Statistics, error) {
	return db.localNodeStatistics()
}

func (db *DB) localNodeStatistics() (*models.Statistics, error) {
	stats := db.membership.Stats()
	var raft *models.RaftStatistics
	raftStats, ok := stats["raft"].(map[string]string)
	if ok {
		raft = &models.RaftStatistics{
			AppliedIndex:             raftStats["applied_index"],
			CommitIndex:              raftStats["commit_index"],
			FsmPending:               raftStats["fsm_pending"],
			LastContact:              raftStats["last_contact"],
			LastLogIndex:             raftStats["last_log_index"],
			LastLogTerm:              raftStats["last_log_term"],
			LastSnapshotIndex:        raftStats["last_snapshot_index"],
			LastSnapshotTerm:         raftStats["last_snapshot_term"],
			LatestConfiguration:      stats["raft_latest_configuration_servers"],
			LatestConfigurationIndex: raftStats["latest_configuration_index"],
			NumPeers:                 raftStats["num_peers"],
			ProtocolVersion:          raftStats["protocol_version"],
			ProtocolVersionMax:       raftStats["protocol_version_max"],
			ProtocolVersionMin:       raftStats["protocol_version_min"],
			SnapshotVersionMax:       raftStats["snapshot_version_max"],
			SnapshotVersionMin:       raftStats["snapshot_version_min"],
			State:                    raftStats["state"],
			Term:                     raftStats["term"],
		}
	}
	status := models.StatisticsStatusHEALTHY
	if db.nodeSelector.ClusterHealthScore() > 0 {
		status = models.StatisticsStatusUNHEALTHY
	}
	statistics := &models.Statistics{
		Status:                  &status,
		Name:                    stats["id"].(string),
		LeaderAddress:           stats["leader_address"],
		LeaderID:                stats["leader_id"],
		Ready:                   stats["ready"].(bool),
		IsVoter:                 stats["is_voter"].(bool),
		Open:                    stats["open"].(bool),
		Bootstrapped:            stats["bootstrapped"].(bool),
		InitialLastAppliedIndex: stats["last_store_log_applied_index"].(uint64),
		DbLoaded:                stats["db_loaded"].(bool),
		Candidates:              stats["candidates"],
		Raft:                    raft,
	}
	return statistics, nil
}

func (db *DB) getNodeStatistics(ctx context.Context, nodeName string) (*models.Statistics, error) {
	if db.localNodeName == nodeName {
		return db.localNodeStatistics()
	}
	statistics, err := db.remoteNode.GetStatistics(ctx, nodeName)
	if err != nil {
		// the reported status carries no reason, so the cause is only visible here
		db.logger.Warnf("node %q did not report its statistics: %v", nodeName, err)

		// errors.As needs a value target: the client returns these errors by value
		var errSendHttpRequest enterrors.ErrSendHttpRequest
		switch {
		case errors.As(err, &errSendHttpRequest):
			if errors.Is(errSendHttpRequest.Unwrap(), context.DeadlineExceeded) {
				nodeTimeout := models.StatisticsStatusTIMEOUT
				return &models.Statistics{Name: nodeName, Status: &nodeTimeout}, nil
			}

			nodeUnavailable := models.StatisticsStatusUNAVAILABLE
			return &models.Statistics{Name: nodeName, Status: &nodeUnavailable}, nil
		case errors.As(err, &enterrors.ErrOpenHttpRequest{}):
			nodeUnavailable := models.StatisticsStatusUNAVAILABLE
			return &models.Statistics{Name: nodeName, Status: &nodeUnavailable}, nil
		default:
			return nil, err
		}
	}
	return statistics, nil
}
