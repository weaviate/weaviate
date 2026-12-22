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
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/replication/changelog"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/multi"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

// replicaPreparer is the two-phase-commit prepare surface of a shard.
type replicaPreparer interface {
	preparePutObject(context.Context, string, *storobj.Object) replica.SimpleResponse
	preparePutObjects(context.Context, string, []*storobj.Object) replica.SimpleResponse
	prepareMergeObject(context.Context, string, *objects.MergeDocument) replica.SimpleResponse
	prepareDeleteObject(context.Context, string, strfmt.UUID, time.Time) replica.SimpleResponse
	prepareDeleteObjects(context.Context, string, []strfmt.UUID, time.Time, bool) replica.SimpleResponse
	prepareAddReferences(context.Context, string, []objects.BatchReference) replica.SimpleResponse
}

// Makes a dropped prepare method a build failure rather than a runtime miss in writableShard.
var (
	_ replicaPreparer = (*Shard)(nil)
	_ replicaPreparer = (*LazyLoadShard)(nil)
)

// shardChangeLogger is the replica-movement change-capture surface of a shard,
// kept off ShardLike so general shard users and the mock do not carry it.
type shardChangeLogger interface {
	// ActivateChangeLog registers a change-capture log under opID and returns
	// it for in-process callers.
	ActivateChangeLog(ctx context.Context, opID string) (*changelog.ChangeLog, error)
	// SnapshotChangeLogLSN returns the current LSN without sealing the log.
	SnapshotChangeLogLSN(ctx context.Context, opID string) (uint64, error)
	// FinalizeChangeLog drains the pre-seal in-flight PREPARE set, then
	// seals the log and returns the final LSN. Tailers drain to finalLSN
	// and EOF.
	FinalizeChangeLog(ctx context.Context, opID string) (uint64, error)
	// StopChangeCapture unregisters and deactivates the log without sealing.
	StopChangeCapture(ctx context.Context, opID string) error
	// GetChangeLog returns the active log for opID, or (nil, false) if none.
	GetChangeLog(ctx context.Context, opID string) (*changelog.ChangeLog, bool)
}

// Makes a dropped change-log method a build failure rather than a runtime miss in withShardForChangeLog.
var (
	_ shardChangeLogger = (*Shard)(nil)
	_ shardChangeLogger = (*LazyLoadShard)(nil)
)

func (db *DB) ReplicateObject(ctx context.Context, class,
	shard, requestID string, object *storobj.Object,
	schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateObject(ctx, shard, requestID, object, schemaVersion)
}

func (db *DB) ReplicateObjects(ctx context.Context, class,
	shard, requestID string, objects []*storobj.Object, schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateObjects(ctx, shard, requestID, objects, schemaVersion)
}

func (db *DB) ReplicateUpdate(ctx context.Context, class,
	shard, requestID string, mergeDoc *objects.MergeDocument,
	schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateUpdate(ctx, shard, requestID, mergeDoc, schemaVersion)
}

func (db *DB) ReplicateDeletion(ctx context.Context, class,
	shard, requestID string, uuid strfmt.UUID, deletionTime time.Time,
	schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateDeletion(ctx, shard, requestID, uuid, deletionTime, schemaVersion)
}

func (db *DB) ReplicateDeletions(ctx context.Context, class,
	shard, requestID string, uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateDeletions(ctx, shard, requestID, uuids, deletionTime, dryRun, schemaVersion)
}

func (db *DB) ReplicateReferences(ctx context.Context, class,
	shard, requestID string, refs []objects.BatchReference,
	schemaVersion uint64,
) replica.SimpleResponse {
	if resp := db.waitForSchemaVersionForIndexWrite(ctx, schemaVersion); resp != nil {
		return *resp
	}

	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.ReplicateReferences(ctx, shard, requestID, refs, schemaVersion)
}

func (db *DB) OverwriteObjects(ctx context.Context, className, shard string, vobjects []*objects.VObject) ([]types.RepairResponse, error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.OverwriteObjects(ctx, shard, vobjects)
}

func (db *DB) FetchObject(ctx context.Context, className, shardName string, id strfmt.UUID, schemaVersion uint64) (replica.Replica, error) {
	index, pr := db.replicatedIndexForRead(ctx, className, schemaVersion)
	if pr != nil {
		return replica.Replica{}, pr.FirstError()
	}
	return index.FetchObject(ctx, shardName, id)
}

func (db *DB) FetchObjects(ctx context.Context, className, shardName string, ids []strfmt.UUID, schemaVersion uint64) ([]replica.Replica, error) {
	index, pr := db.replicatedIndexForRead(ctx, className, schemaVersion)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.FetchObjects(ctx, shardName, ids)
}

func (db *DB) DigestObjects(ctx context.Context, className, shardName string, ids []strfmt.UUID, schemaVersion uint64) (result []types.RepairResponse, err error) {
	index, pr := db.replicatedIndexForRead(ctx, className, schemaVersion)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.DigestObjects(ctx, shardName, ids)
}

func (db *DB) DigestObjectsInRange(ctx context.Context, className, shardName string, initialUUID, finalUUID strfmt.UUID, limit int, schemaVersion uint64) (result []types.RepairDigest, err error) {
	index, pr := db.replicatedIndexForRead(ctx, className, schemaVersion)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.DigestObjectsInRange(ctx, shardName, initialUUID, finalUUID, limit)
}

func (db *DB) CompareDigests(ctx context.Context, className, shardName string, digests []types.RepairDigest) ([]types.RepairDigest, error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.CompareDigests(ctx, shardName, digests)
}

func (db *DB) HashTreeLevel(ctx context.Context, className, shardName string, level int, discriminant *hashtree.Bitset) (digests []hashtree.Digest, err error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.HashTreeLevel(ctx, shardName, level, discriminant)
}

func (db *DB) CompareHashTreeRoots(ctx context.Context, className string, roots map[string]hashtree.Digest) ([]string, error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.CompareHashTreeRoots(ctx, roots)
}

func (db *DB) CountObjects(ctx context.Context, indexName string, shardName string) (int, error) {
	index, pr := db.replicatedIndex(ctx, indexName)
	if pr != nil {
		return 0, pr.FirstError()
	}
	return index.CountObjects(ctx, shardName)
}

func (db *DB) FindUUIDs(ctx context.Context, indexName, shardName string,
	f *filters.LocalFilter, limit int,
) ([]strfmt.UUID, error) {
	index, pr := db.replicatedIndex(ctx, indexName)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.IncomingFindUUIDs(ctx, shardName, f, limit)
}

func (db *DB) CreateAsyncCheckpoint(ctx context.Context, className string, shardNames []string, cutoffMs int64, createdAt time.Time) error {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return pr.FirstError()
	}
	return index.createAsyncCheckpointShards(ctx, index.resolveShardNames(shardNames), cutoffMs, createdAt)
}

func (db *DB) DeleteAsyncCheckpoint(ctx context.Context, className string, shardNames []string) error {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return pr.FirstError()
	}
	return index.deleteAsyncCheckpointShards(ctx, index.resolveShardNames(shardNames))
}

func (db *DB) GetAsyncCheckpointStatus(ctx context.Context, className string, shardNames []string) (map[string]replica.AsyncCheckpointShardStatus, error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	targets := index.resolveShardNames(shardNames)
	return index.getAsyncCheckpointShardStatus(ctx, targets)
}

func (db *DB) CreateAsyncCheckpoints(ctx context.Context, className string, cutoffMs int64, shards []string) error {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return pr.FirstError()
	}
	return index.CreateAsyncCheckpoints(ctx, cutoffMs, shards)
}

func (db *DB) DeleteAsyncCheckpoints(ctx context.Context, className string, shards []string) error {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return pr.FirstError()
	}
	return index.DeleteAsyncCheckpoints(ctx, shards)
}

func (db *DB) GetAsyncCheckpointNodeStatuses(ctx context.Context, className string, shards []string) (map[string][]replica.AsyncCheckpointNodeStatus, error) {
	index, pr := db.replicatedIndex(ctx, className)
	if pr != nil {
		return nil, pr.FirstError()
	}
	return index.GetAsyncCheckpointStatus(ctx, shards)
}

func (db *DB) CommitReplication(ctx context.Context,
	class, shard, requestID string,
) any {
	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.CommitReplication(ctx, shard, requestID)
}

func (db *DB) AbortReplication(ctx context.Context,
	class, shard, requestID string,
) any {
	index, pr := db.replicatedIndex(ctx, class)
	if pr != nil {
		return *pr
	}

	return index.AbortReplication(ctx, shard, requestID)
}

func (db *DB) replicatedIndex(ctx context.Context, name string) (idx *Index, resp *replica.SimpleResponse) {
	return db.replicaIndex(name, func() (*Index, error) {
		return db.indexForRead(ctx, schema.ClassName(name))
	})
}

// replicatedIndexForRead is replicatedIndex for a read another node sent: it
// looks the index up as indexForSchemaVersion does.
func (db *DB) replicatedIndexForRead(ctx context.Context, name string, schemaVersion uint64) (*Index, *replica.SimpleResponse) {
	return db.replicaIndex(name, func() (*Index, error) {
		return db.indexForSchemaVersion(ctx, schema.ClassName(name), schemaVersion)
	})
}

func (db *DB) replicaIndex(name string, lookup func() (*Index, error)) (*Index, *replica.SimpleResponse) {
	if !db.StartupComplete() {
		return nil, &replica.SimpleResponse{Errors: []replicaerrors.Error{
			*replicaerrors.NewError(replicaerrors.StatusNotReady, name),
		}}
	}

	idx, err := lookup()
	if err != nil {
		return nil, &replica.SimpleResponse{Errors: []replicaerrors.Error{{
			Code: replicaerrors.StatusPreconditionFailed, Msg: err.Error(), Err: err,
		}}}
	}
	if idx == nil {
		return nil, &replica.SimpleResponse{Errors: []replicaerrors.Error{
			*replicaerrors.NewError(replicaerrors.StatusClassNotFound, name),
		}}
	}
	return idx, nil
}

func (db *DB) waitForSchemaVersionForIndexWrite(ctx context.Context, schemaVersion uint64) *replica.SimpleResponse {
	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		// Msg carries the human-readable detail because Err is not
		// serialised over the wire (json:"-"); without Msg the remote
		// coordinator would see an empty error and treat it as success.
		return &replica.SimpleResponse{Errors: []replicaerrors.Error{{
			Code: replicaerrors.StatusPreconditionFailed,
			Msg:  fmt.Sprintf("waiting for schema version %d: %v", schemaVersion, err),
			Err:  err,
		}}}
	}
	return nil
}

// writableShard runs f with the named shard pinned, releasing on every path so
// callers cannot leak one. Skips f if the shard is not local or is read-only.
func (i *Index) writableShard(ctx context.Context, name string, f func(shard replicaPreparer) replica.SimpleResponse) replica.SimpleResponse {
	localShard, release, err := i.getOrInitShard(ctx, name)
	defer release()
	if err != nil {
		return replica.SimpleResponse{Errors: []replicaerrors.Error{
			{Code: replicaerrors.StatusShardNotFound, Msg: fmt.Sprintf("error getting or initializing shard %q: %v", name, err), Err: err},
		}}
	}
	if localShard.isReadOnly() != nil {
		return replica.SimpleResponse{Errors: []replicaerrors.Error{{
			Code: replicaerrors.StatusReadOnly, Msg: name,
		}}}
	}
	preparer, ok := localShard.(replicaPreparer)
	if !ok {
		return replica.SimpleResponse{Errors: []replicaerrors.Error{{
			Code: replicaerrors.StatusPreconditionFailed,
			Msg:  fmt.Sprintf("shard %q does not implement replicaPreparer", name),
		}}}
	}
	return f(preparer)
}

func (i *Index) ReplicateObject(ctx context.Context, shard, requestID string, object *storobj.Object, _ uint64) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.preparePutObject(ctx, requestID, object)
	})
}

func (i *Index) ReplicateUpdate(ctx context.Context, shard, requestID string, doc *objects.MergeDocument, _ uint64) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.prepareMergeObject(ctx, requestID, doc)
	})
}

func (i *Index) ReplicateDeletion(ctx context.Context, shard, requestID string, uuid strfmt.UUID, deletionTime time.Time, _ uint64) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.prepareDeleteObject(ctx, requestID, uuid, deletionTime)
	})
}

func (i *Index) ReplicateObjects(ctx context.Context, shard, requestID string, objects []*storobj.Object, _ uint64) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.preparePutObjects(ctx, requestID, objects)
	})
}

func (i *Index) ReplicateDeletions(ctx context.Context, shard, requestID string,
	uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, _ uint64,
) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.prepareDeleteObjects(ctx, requestID, uuids, deletionTime, dryRun)
	})
}

func (i *Index) ReplicateReferences(ctx context.Context, shard, requestID string, refs []objects.BatchReference, _ uint64) replica.SimpleResponse {
	return i.writableShard(ctx, shard, func(localShard replicaPreparer) replica.SimpleResponse {
		return localShard.prepareAddReferences(ctx, requestID, refs)
	})
}

// CommitReplication runs the task a prepare left on the shard. It reads the
// loaded shard directly, since refusing a commit the namespace already admitted
// at prepare would leave that task behind with nothing to remove it. A nil
// return reports the task gone, as it does for an unknown request id.
func (i *Index) CommitReplication(ctx context.Context, shard, requestID string) any {
	localShard, release, err := i.getLoadedShard(shard)
	if err != nil {
		return replica.SimpleResponse{Errors: []replicaerrors.Error{
			{Code: replicaerrors.StatusShardNotFound, Msg: fmt.Sprintf("error getting shard %q: %v", shard, err), Err: err},
		}}
	}
	defer release()

	// The task lives only in the loaded shard, so an unloaded one has lost it.
	if localShard == nil {
		return nil
	}

	i.backupLock.RLock(shard)
	defer i.backupLock.RUnlock(shard)

	resp := localShard.commitReplication(ctx, requestID)
	i.recordReplicatedDeletions(localShard, resp)
	return resp
}

// AbortReplication drops the task a prepare left on the shard, reading the
// loaded shard directly for the same reason as [Index.CommitReplication]. An
// unloaded shard holds no task, so the abort is already done.
func (i *Index) AbortReplication(ctx context.Context, shard, requestID string) any {
	localShard, release, err := i.getLoadedShard(shard)
	if err != nil {
		return replica.SimpleResponse{Errors: []replicaerrors.Error{
			{Code: replicaerrors.StatusShardNotFound, Msg: fmt.Sprintf("error getting shard %q: %v", shard, err), Err: err},
		}}
	}
	defer release()

	if localShard == nil {
		return replica.SimpleResponse{}
	}

	return localShard.abortReplication(ctx, requestID)
}

func (i *Index) IncomingFilePutter(ctx context.Context, shardName,
	filePath string,
) (io.WriteCloser, error) {
	ctx = withBackgroundShardAccess(ctx)
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return nil, fmt.Errorf("incoming file putter get shard %s err: %w", shardName, err)
	}
	defer release()

	if shard == nil {
		return nil, fmt.Errorf("incoming file putter get shard %s: shard not found", shardName)
	}

	return shard.filePutter(ctx, filePath)
}

func (i *Index) IncomingCreateShard(ctx context.Context, className string, shardName string) error {
	if err := i.initLocalShard(ctx, shardName); err != nil {
		return fmt.Errorf("incoming create shard: %w", err)
	}
	return nil
}

func (i *Index) IncomingReinitShard(ctx context.Context, shardName string) error {
	err := func() error {
		i.closeLock.Lock()
		defer i.closeLock.Unlock()

		if i.closed {
			return errAlreadyShutdown
		}

		i.shardCreateLocks.Lock(shardName)
		defer i.shardCreateLocks.Unlock(shardName)

		shard, ok := i.shards.LoadAndDelete(shardName)
		if ok {
			if _, err := shutdownOrRestoreShard(ctx, i, shardName, shard); err != nil &&
				!errors.Is(err, errAlreadyShutdown) {
				return err
			}
		}

		return nil
	}()
	if err != nil {
		return err
	}

	return i.initLocalShard(ctx, shardName)
}

func (i *Index) IncomingStartChangeCapture(ctx context.Context, shardName, opID string) error {
	const action = "incoming start change capture"
	loaded, err := i.withShardForChangeLog(ctx, shardName, true, func(shard shardChangeLogger) error {
		if _, err := shard.ActivateChangeLog(ctx, opID); err != nil {
			return fmt.Errorf("activate op %q: %w", opID, err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	if !loaded { // unreachable; asserted so a miss cannot report success
		return errShardNotLoaded(action, shardName)
	}
	return nil
}

// withShardForChangeLog runs f against the named shard's change-capture
// surface, owning the pin lifetime, and reports whether the shard was there.
//
// Only activation passes forceInit; it has to load the shard to record
// anything. Drain reads must not: loading sweeps the changelog dir, so a read
// that initialized would delete the log it came for, and a shard unloaded
// since capture began captured nothing.
func (i *Index) withShardForChangeLog(ctx context.Context, shardName string, forceInit bool,
	f func(shard shardChangeLogger) error,
) (loaded bool, err error) {
	var (
		shard   ShardLike
		release func()
	)
	if forceInit {
		shard, release, err = i.getOrInitShard(ctx, shardName)
	} else {
		shard, release, err = i.getLoadedShard(shardName)
	}
	defer release()
	if err != nil {
		return false, fmt.Errorf("get shard %q: %w", shardName, err)
	}
	if shard == nil { // only without forceInit
		return false, nil
	}

	// Always succeeds in production per the assertions above; MockShardLike
	// does not implement it, so tests driving capture through a mock land here.
	cl, ok := shard.(shardChangeLogger)
	if !ok {
		return false, fmt.Errorf("shard %q does not implement shardChangeLogger", shardName)
	}
	return true, f(cl)
}

// errShardNotLoaded reports a change-log request for a shard this node does not
// hold loaded. The message must not contain changelog.ErrMsgNoActiveLog or
// changelog.ErrMsgNoActiveChangeCaptureLog: isCCLAlreadyGone in
// cluster/replication matches both and marks the movement complete, but an
// unloaded shard means writes since the unload were never captured.
func errShardNotLoaded(action, shardName string) error {
	return fmt.Errorf("%s: shard %q is not loaded", action, shardName)
}

// IncomingGetChangeLog returns a tailer over the shard's active log. Caller
// owns Close; the tailer has its own file handle and outlives this call.
// untilLSN is the inclusive upper bound on emitted LSNs.
func (i *Index) IncomingGetChangeLog(ctx context.Context, shardName, opID string, untilLSN uint64) (*changelog.Tailer, error) {
	const action = "incoming get change log"
	var tailer *changelog.Tailer
	loaded, err := i.withShardForChangeLog(ctx, shardName, false, func(shard shardChangeLogger) error {
		log, ok := shard.GetChangeLog(ctx, opID)
		if !ok {
			return fmt.Errorf("%s %q on shard %q", changelog.ErrMsgNoActiveLog, opID, shardName)
		}
		var err error
		tailer, err = log.NewTailerWithCap(0, untilLSN)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", action, err)
	}
	if !loaded {
		return nil, errShardNotLoaded(action, shardName)
	}
	return tailer, nil
}

// IncomingSnapshotChangeLogLSN returns the current LSN without sealing the log.
func (i *Index) IncomingSnapshotChangeLogLSN(ctx context.Context, shardName, opID string) (uint64, error) {
	const action = "incoming snapshot change-log LSN"
	var lsn uint64
	loaded, err := i.withShardForChangeLog(ctx, shardName, false, func(shard shardChangeLogger) error {
		var err error
		if lsn, err = shard.SnapshotChangeLogLSN(ctx, opID); err != nil {
			return fmt.Errorf("op %q: %w", opID, err)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("%s: %w", action, err)
	}
	if !loaded {
		return 0, errShardNotLoaded(action, shardName)
	}
	return lsn, nil
}

// IncomingFinalizeChangeLog seals the log and returns the final LSN. The wait
// for in-flight writes to drain can run for as long as the caller's context
// allows, so it holds only the shutdown refcount — an unload attempted mid-seal
// fails rather than tearing the shard down under it.
func (i *Index) IncomingFinalizeChangeLog(ctx context.Context, shardName, opID string) (uint64, error) {
	const action = "incoming finalize change log"
	var finalLSN uint64
	loaded, err := i.withShardForChangeLog(ctx, shardName, false, func(shard shardChangeLogger) error {
		var err error
		if finalLSN, err = shard.FinalizeChangeLog(ctx, opID); err != nil {
			return fmt.Errorf("op %q: %w", opID, err)
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("%s: %w", action, err)
	}
	if !loaded {
		return 0, errShardNotLoaded(action, shardName)
	}
	return finalLSN, nil
}

// IncomingStopChangeCapture deactivates the log and removes its file. An
// unloaded shard collects nothing, so stopping is already done — loading it to
// serve a teardown would materialize a shard the caller never asked for. Its
// log file is removed when the shard next loads.
func (i *Index) IncomingStopChangeCapture(ctx context.Context, shardName, opID string) error {
	const action = "incoming stop change capture"
	loaded, err := i.withShardForChangeLog(ctx, shardName, false, func(shard shardChangeLogger) error {
		if err := shard.StopChangeCapture(ctx, opID); err != nil {
			return fmt.Errorf("op %q: %w", opID, err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	if !loaded {
		i.logger.WithFields(logrus.Fields{
			"action":   "change_capture_log",
			"op_id":    opID,
			"shard":    shardName,
			"resident": i.shards.Load(shardName) != nil,
		}).Debug("no loaded shard to stop change capture on")
	}
	return nil
}

// IncomingAddAsyncReplicationTargetNode adds the given target node override for async replication.
// If the target node override already exists with a different upper time bound, the existing
// override will use the maximum upper time bound between the two. Async replication will be
// started if it's not already running.
func (i *Index) IncomingAddAsyncReplicationTargetNode(
	ctx context.Context,
	shardName string,
	targetNodeOverride additional.AsyncReplicationTargetNodeOverride,
) error {
	ctx = withBackgroundShardAccess(ctx)
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return fmt.Errorf("incoming add async replication get shard %s err: %w", shardName, err)
	}
	defer release()
	if shard == nil {
		return fmt.Errorf("incoming add async replication get shard %s: shard not found", shardName)
	}

	return shard.addTargetNodeOverride(ctx, targetNodeOverride)
}

// IncomingRemoveAsyncReplicationTargetNode removes the given target node override for async
// replication. The removal is a no-op if the target node override does not exist
// or if the upper time bound of the given target node override is less than the existing
// override's upper time bound. If there are no target node overrides left, async replication
// will be reset to it's default configuration.
func (i *Index) IncomingRemoveAsyncReplicationTargetNode(ctx context.Context,
	shardName string,
	targetNodeOverride additional.AsyncReplicationTargetNodeOverride,
) error {
	ctx = withBackgroundShardAccess(ctx)
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return fmt.Errorf("incoming remove async replication get shard %s err: %w", shardName, err)
	}
	defer release()
	if shard == nil {
		return fmt.Errorf("incoming remove async replication get shard %s: shard not found", shardName)
	}

	return shard.removeTargetNodeOverride(ctx, targetNodeOverride)
}

// IncomingAllRemoveAsyncReplicationTargetNodes removes all target node overrides for async
// replication. Async replication will be reset to it's default configuration.
func (i *Index) IncomingRemoveAllAsyncReplicationTargetNodes(ctx context.Context,
	shardName string,
) error {
	ctx = withBackgroundShardAccess(ctx)
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return fmt.Errorf("incoming remove all async replication get shard %s err: %w", shardName, err)
	}
	defer release()
	if shard == nil {
		return fmt.Errorf("incoming remove all async replication get shard %s: shard not found", shardName)
	}

	return shard.removeAllTargetNodeOverrides(ctx)
}

func (s *Shard) filePutter(ctx context.Context,
	filePath string,
) (io.WriteCloser, error) {
	// filePath originates from an attacker-controllable cluster API URL segment.
	// It uses the same data-root-relative format as the read side
	// (GetFile/GetFileMetadata), but a write must never land outside this
	// shard's own directory.
	relPath, err := s.shardRelativeFilePath(filePath)
	if err != nil {
		return nil, fmt.Errorf("sanitize file path %q: %w", filePath, err)
	}

	// os.Root confines every path operation to the shard directory, including
	// symlinks in intermediate directories or at the destination file, and is
	// not subject to check-then-use races.
	root, err := os.OpenRoot(s.path())
	if err != nil {
		return nil, fmt.Errorf("open shard root for %s: %w", filePath, err)
	}
	defer root.Close()

	if dir := filepath.Dir(relPath); dir != "." {
		if err := root.MkdirAll(dir, os.ModePerm); err != nil {
			return nil, fmt.Errorf("create parent folder for %s: %w", filePath, err)
		}
	}

	f, err := root.Create(relPath)
	if err != nil {
		return nil, fmt.Errorf("open file %q for writing: %w", filePath, err)
	}

	return f, nil
}

// shardRelativeFilePath validates a data-root-relative file path
// (<index>/<shard>/...) and returns it relative to the shard directory. It
// rejects absolute paths, traversal and paths that belong to another index or
// shard.
func (s *Shard) shardRelativeFilePath(filePath string) (string, error) {
	cleanFilePath := filepath.Clean(filePath)
	if !filepath.IsLocal(cleanFilePath) {
		return "", fmt.Errorf("file path %q is not a local relative path", filePath)
	}

	shardPrefix := filepath.Join(s.index.ID(), s.name)
	relPath, err := filepath.Rel(shardPrefix, cleanFilePath)
	if err != nil || relPath == "." || !filepath.IsLocal(relPath) {
		return "", fmt.Errorf("file path %q is outside shard directory %q", filePath, shardPrefix)
	}
	return relPath, nil
}

// OverwriteObjects if their state didn't change in the meantime
// It returns nil if all object have been successfully overwritten
// and otherwise a list of failed operations.
func (idx *Index) OverwriteObjects(ctx context.Context,
	shard string, updates []*objects.VObject,
) ([]types.RepairResponse, error) {
	ctx = withReplicaRepair(ctx)

	// Never load from a repair write: a cold replica is activated by real
	// traffic, not by async replication or read repair.
	s, release, err := idx.getLoadedShard(shard)
	if err != nil {
		return nil, fmt.Errorf("shard %q: %w", shard, err)
	}

	defer release()
	if s == nil {
		return nil, fmt.Errorf("%w: shard %q not loaded on this node", errAsyncReplicationNotActive, shard)
	}

	if err := idx.ensureShardLocallyReady(s); err != nil {
		return nil, err
	}

	var result []types.RepairResponse
	applied := 0

	updateBatch := make([]*storobj.Object, 0, len(updates))

	for i, u := range updates {
		incomingObj := u.LatestObject
		lastUpdateTime := u.LastUpdateTimeUnixMilli

		// raw path: decode once for indexing, persist the bytes verbatim on write.
		// FromBinaryDisk (canonical class) because the on-disk class-name may be
		// empty, which FromBinaryNetwork rejects.
		var rawObj *storobj.Object
		if u.RawBytes != nil {
			decoded, decErr := storobj.FromBinaryDisk(u.RawBytes, idx.Config.ClassName.String())
			if decErr != nil {
				result = append(result, types.RepairResponse{
					Err: fmt.Sprintf("decode raw object at position %d: %v", i, decErr),
				})
				continue
			}
			decoded.PrecomputedDiskBinary = u.RawBytes
			rawObj = decoded
			lastUpdateTime = rawObj.LastUpdateTimeUnix()
		}

		if (u.Deleted && u.ID == "") ||
			(!u.Deleted && rawObj == nil && (incomingObj == nil || incomingObj.ID == "")) {
			msg := fmt.Sprintf("received nil object or empty uuid at position %d", i)
			result = append(result, types.RepairResponse{Err: msg})
			continue
		}

		var id strfmt.UUID
		switch {
		case u.Deleted:
			id = u.ID
		case rawObj != nil:
			id = rawObj.ID()
		default:
			id = incomingObj.ID
		}

		var currUpdateTime int64 // 0 means object doesn't exist on this node
		var locallyDeleted bool

		localObj, err := s.ObjectDigestErrDeleted(ctx, id)
		if err == nil {
			currUpdateTime = localObj.UpdateTime
		} else if lsmkv.IsDeleted(err) {
			locallyDeleted = true
			var errDeleted lsmkv.ErrDeleted
			if errors.As(err, &errDeleted) {
				currUpdateTime = errDeleted.DeletionTime().UnixMilli()
			} // otherwise an unknown deletion time
		} else if !lsmkv.IsNotFound(err) {
			result = append(result, types.RepairResponse{
				ID:  id.String(),
				Err: err.Error(),
			})
			continue
		}

		if currUpdateTime != u.StaleUpdateTime {

			if currUpdateTime == lastUpdateTime {
				// local object was updated in the mean time, no need to do anything
				continue
			}

			// a conflict is returned except for a particular situation
			// that can be locally solved at this point:
			// the node propagating the object change may have no information about
			// the object from this node because it was deleted, it means that
			// if a time-based resolution is used and the update was more recent
			// than the deletion, the object update can be proccessed despite
			// the fact `currUpdateTime == u.StaleUpdateTime` does not hold.
			if !locallyDeleted ||
				idx.DeletionStrategy() != models.ReplicationConfigDeletionStrategyTimeBasedResolution ||
				currUpdateTime > lastUpdateTime {
				// object changed and its state differs from recent known state
				r := types.RepairResponse{
					ID:         id.String(),
					Deleted:    locallyDeleted,
					UpdateTime: currUpdateTime,
					Err:        "conflict",
				}

				result = append(result, r)
				continue
			}
			// the object is locally deleted, the resolution strategy is time-based and
			// the deletion was not made after the received update
		}

		// another validation is needed for backward-compatibility reasons:
		// objects may have been deleted without a deletionTime, it means
		// if an object is locally deleted currUpdateTime == 0
		// so to avoid creating/updating the locally deleted object
		// time-based strategy and a more recent creation/update is required
		if !u.Deleted && locallyDeleted &&
			(idx.DeletionStrategy() != models.ReplicationConfigDeletionStrategyTimeBasedResolution ||
				currUpdateTime > lastUpdateTime) {
			r := types.RepairResponse{
				ID:         id.String(),
				Deleted:    locallyDeleted,
				UpdateTime: currUpdateTime,
				Err:        "conflict",
			}

			result = append(result, r)
			continue
		}

		if u.Deleted {
			err := s.DeleteObject(ctx, u.ID, time.UnixMilli(u.LastUpdateTimeUnixMilli))
			if err != nil {
				r := types.RepairResponse{
					ID:  u.ID.String(),
					Err: fmt.Sprintf("overwrite deleted object: %v", err),
				}
				result = append(result, r)
			} else {
				applied++
			}
			continue
		}

		if rawObj != nil {
			updateBatch = append(updateBatch, rawObj)
		} else {
			cp := *incomingObj
			// The object is shared with goroutines that read it concurrently; give FromObject a private copy to write on.
			if props, ok := cp.Properties.(map[string]interface{}); ok {
				cp.Properties = maps.Clone(props)
			}
			updateBatch = append(updateBatch, storobj.FromObject(&cp, u.Vector, u.Vectors, u.MultiVectors))
		}
	}

	if len(updateBatch) > 0 {
		errs := s.PutObjectBatch(ctx, updateBatch)
		applied += len(updateBatch)
		if len(errs) != 0 {
			for i := range errs {
				id := updateBatch[i].ID()
				err := errs[i]
				if err != nil {
					applied--
					r := types.RepairResponse{
						ID:  id.String(),
						Err: fmt.Sprintf("overwrite stale object: %v", err),
					}
					result = append(result, r)
				}
			}
		}
	}

	// Only a repair that changed data counts as access; comparing alone does not.
	if applied > 0 {
		idx.recordShardAccess(ctx, s)
	}

	return result, nil
}

func (i *Index) IncomingOverwriteObjects(ctx context.Context,
	shardName string, vobjects []*objects.VObject,
) ([]types.RepairResponse, error) {
	return i.OverwriteObjects(ctx, shardName, vobjects)
}

// ChangeLogReplayEntry is the decoded form of a single changelog frame for
// target-side replay.
type ChangeLogReplayEntry struct {
	ID                      strfmt.UUID
	LastUpdateTimeUnixMilli int64
	IsDelete                bool
	// Payload is the raw storobj.Object bytes for PUTs; empty for deletes.
	Payload []byte
}

type changeLogReplayCtxKey struct{}

// withChangeLogReplay marks a write as change-log replay so putObjectLSM/DeleteObject
// drop it when the local object is newer (atomic under the docIdLock), and
// PutObjectBatch skips the object cap.
func withChangeLogReplay(ctx context.Context) context.Context {
	return context.WithValue(ctx, changeLogReplayCtxKey{}, true)
}

func fromChangeLogReplay(ctx context.Context) bool {
	v, _ := ctx.Value(changeLogReplayCtxKey{}).(bool)
	return v
}

type replicaRepairCtxKey struct{}

// withReplicaRepair marks a write as replica repair so PutObjectBatch skips the
// object cap.
func withReplicaRepair(ctx context.Context) context.Context {
	return context.WithValue(ctx, replicaRepairCtxKey{}, true)
}

func fromReplicaRepair(ctx context.Context) bool {
	v, _ := ctx.Value(replicaRepairCtxKey{}).(bool)
	return v
}

// OverwriteObjectsFromChangeLog replays entries under pure LWW by
// LastUpdateTimeUnixMilli — no StaleUpdateTime conflicts and no
// DeletionStrategy, unlike OverwriteObjects. Entries MUST be in LSN order;
// contiguous PUTs coalesce into one PutObjectBatch, and a DELETE flushes the
// buffer first so PUT-then-DELETE for the same UUID never reorders.
func (idx *Index) OverwriteObjectsFromChangeLog(
	ctx context.Context, shard string, updates []ChangeLogReplayEntry,
) error {
	if len(updates) == 0 {
		return nil
	}
	debugEnabled := idx.debugLoggingEnabled()

	ctx = withChangeLogReplay(ctx)

	s, release, err := idx.getOrInitShardForReplication(ctx, shard)
	if err != nil {
		return fmt.Errorf("get shard %q for change-log replay: %w", shard, err)
	}
	defer release()
	if s == nil {
		return fmt.Errorf("shard %q not found locally", shard)
	}

	type pendingPut struct {
		decoded *storobj.Object
		ts      int64
	}
	pending := map[strfmt.UUID]pendingPut{}

	var appliedPuts, appliedDeletes []strfmt.UUID

	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		objs := make([]*storobj.Object, 0, len(pending))
		for _, p := range pending {
			objs = append(objs, p.decoded)
		}
		errs := s.PutObjectBatch(ctx, objs)
		for _, e := range errs {
			if e != nil {
				return fmt.Errorf("replay put batch: %w", e)
			}
		}
		if debugEnabled {
			for _, o := range objs {
				appliedPuts = append(appliedPuts, o.ID())
			}
		}
		clear(pending)
		return nil
	}

	for i := range updates {
		if err := ctx.Err(); err != nil {
			return err
		}
		u := &updates[i]

		if u.IsDelete {
			if err := flushPending(); err != nil {
				return err
			}
			if err := s.DeleteObject(ctx, u.ID, time.UnixMilli(u.LastUpdateTimeUnixMilli)); err != nil {
				return fmt.Errorf("replay delete for %s: %w", u.ID, err)
			}
			if debugEnabled {
				appliedDeletes = append(appliedDeletes, u.ID)
			}
			continue
		}

		// The payload is the source's disk encoding, whose class name is empty
		// when the source runs with SkipWriteClassNameOnDisk.
		decoded, err := storobj.FromBinaryDisk(u.Payload, idx.Config.ClassName.String())
		if err != nil {
			// Flush first so entries before the failure are durable on retry.
			if flushErr := flushPending(); flushErr != nil {
				return flushErr
			}
			return fmt.Errorf("replay decode payload for %s: %w", u.ID, err)
		}
		// Dedupe by max LastUpdateTimeUnixMilli rather than relying on
		// PutObjectBatch's own dedupe — findDuplicatesInBatchObjects keeps the
		// LAST occurrence by index, not the highest timestamp, so a
		// clock-skewed source whose LSN order disagrees with timestamp order
		// would otherwise let an older PUT win over a newer one.
		if existing, ok := pending[u.ID]; ok && existing.ts >= u.LastUpdateTimeUnixMilli {
			continue
		}
		pending[u.ID] = pendingPut{decoded: decoded, ts: u.LastUpdateTimeUnixMilli}
	}

	if err := flushPending(); err != nil {
		return err
	}
	idx.logger.WithFields(logrus.Fields{
		"action":          "change_capture_log",
		"shard":           shard,
		"entries":         len(updates),
		"puts_applied":    appliedPuts,
		"deletes_applied": appliedDeletes,
	}).Debug("change-capture log replay batch applied")
	return nil
}

func (i *Index) DigestObjects(ctx context.Context,
	shardName string, ids []strfmt.UUID,
) (result []types.RepairResponse, err error) {
	s, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return nil, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()

	if s == nil {
		return nil, fmt.Errorf("shard %q not found locally", shardName)
	}

	if err := i.ensureShardLocallyReady(s); err != nil {
		return nil, err
	}

	multiIDs := make([]multi.Identifier, len(ids))
	for j := range multiIDs {
		multiIDs[j] = multi.Identifier{ID: ids[j].String()}
	}

	objs, err := s.ObjectDigests(ctx, multiIDs)
	if err != nil {
		return nil, fmt.Errorf("shard objects digest: %w", err)
	}

	for j := range objs {
		if objs[j].ID != "" {
			continue
		}

		deleted, deletionTime, err := s.WasDeleted(ctx, ids[j])
		if err != nil {
			return nil, err
		}

		var updateTime int64
		if deleted && !deletionTime.IsZero() {
			updateTime = deletionTime.UnixMilli()
		}

		objs[j] = types.RepairResponse{
			ID:         ids[j].String(),
			Deleted:    deleted,
			UpdateTime: updateTime,
			// TODO: use version when supported
			Version: 0,
		}
	}

	return objs, nil
}

func (i *Index) IncomingDigestObjects(ctx context.Context,
	shardName string, ids []strfmt.UUID,
) (result []types.RepairResponse, err error) {
	return i.DigestObjects(ctx, shardName, ids)
}

func (i *Index) DigestObjectsInRange(ctx context.Context,
	shardName string, initialUUID, finalUUID strfmt.UUID, limit int,
) (result []types.RepairDigest, err error) {
	// Never load from async replication; empty success for unloaded would invite full propagation.
	shard, release, err := i.getLoadedShard(shardName)
	if err != nil {
		return nil, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()
	if shard == nil {
		return nil, fmt.Errorf("%w: shard %q not loaded on this node", errAsyncReplicationNotActive, shardName)
	}

	return shard.ObjectDigestsInRange(ctx, initialUUID, finalUUID, limit)
}

func (i *Index) IncomingDigestObjectsInRange(ctx context.Context,
	shardName string, initialUUID, finalUUID strfmt.UUID, limit int,
) (result []types.RepairDigest, err error) {
	return i.DigestObjectsInRange(ctx, shardName, initialUUID, finalUUID, limit)
}

func (i *Index) CompareDigests(ctx context.Context,
	shardName string, sourceDigests []types.RepairDigest,
) ([]types.RepairDigest, error) {
	// Never load from async replication's propagation pre-check.
	shard, release, err := i.getLoadedShard(shardName)
	if err != nil {
		return nil, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()
	if shard == nil {
		return nil, fmt.Errorf("%w: shard %q not loaded on this node", errAsyncReplicationNotActive, shardName)
	}

	return shard.CompareDigests(ctx, sourceDigests)
}

func (i *Index) HashTreeLevel(ctx context.Context,
	shardName string, level int, discriminant *hashtree.Bitset,
) (digests []hashtree.Digest, err error) {
	// Never load a shard from async replication.
	shard, release, err := i.getLoadedShard(shardName)
	if err != nil {
		return nil, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()
	if shard == nil {
		return nil, fmt.Errorf("%w: shard %q not loaded on this node", errAsyncReplicationNotActive, shardName)
	}

	return shard.HashTreeLevel(ctx, level, discriminant)
}

func (i *Index) IncomingHashTreeLevel(ctx context.Context,
	shardName string, level int, discriminant *hashtree.Bitset,
) (digests []hashtree.Digest, err error) {
	return i.HashTreeLevel(ctx, shardName, level, discriminant)
}

// CompareHashTreeRoots: differing, not-ready, or erroring shards diverge (source descends); unloaded ones are omitted without loading.
func (i *Index) CompareHashTreeRoots(ctx context.Context,
	roots map[string]hashtree.Digest,
) ([]string, error) {
	diverging := make([]string, 0, len(roots))
	for shardName, sourceRoot := range roots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		diverges := func() bool {
			shard, release, err := i.getLoadedShard(shardName)
			defer release() // non-nil on every path, including errors
			if err != nil {
				return true // teardown/closing: descend, never read as converged
			}
			if shard == nil {
				return false // not loaded here: omit without loading
			}
			root, ok := shard.HashTreeRoot()
			return !ok || root != sourceRoot
		}()
		if diverges {
			diverging = append(diverging, shardName)
		}
	}
	return diverging, nil
}

func (i *Index) IncomingCompareHashTreeRoots(ctx context.Context,
	roots map[string]hashtree.Digest,
) ([]string, error) {
	return i.CompareHashTreeRoots(ctx, roots)
}

func (i *Index) CountObjects(ctx context.Context, shardName string) (int, error) {
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return 0, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()
	if shard == nil {
		return 0, fmt.Errorf("shard %q does not exist locally", shardName)
	}

	return shard.ObjectCount(ctx)
}

func (i *Index) IncomingCountObjects(ctx context.Context, shardName string) (int, error) {
	return i.CountObjects(ctx, shardName)
}

func (i *Index) FetchObject(ctx context.Context,
	shardName string, id strfmt.UUID,
) (replica.Replica, error) {
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return replica.Replica{}, fmt.Errorf("%w: shard %q", err, shardName)
	}

	defer release()

	if shard == nil {
		return replica.Replica{}, fmt.Errorf("shard %q does not exist locally", shardName)
	}

	if err := i.ensureShardLocallyReady(shard); err != nil {
		return replica.Replica{}, err
	}

	obj, err := shard.ObjectByID(ctx, id, nil, additional.Properties{})
	if err != nil {
		return replica.Replica{}, fmt.Errorf("shard %q read repair get object: %w", shard.ID(), err)
	}

	if obj == nil {
		deleted, deletionTime, err := shard.WasDeleted(ctx, id)
		if err != nil {
			return replica.Replica{}, err
		}

		var updateTime int64
		if !deletionTime.IsZero() {
			updateTime = deletionTime.UnixMilli()
		}

		return replica.Replica{
			ID:                      id,
			Deleted:                 deleted,
			LastUpdateTimeUnixMilli: updateTime,
		}, nil
	}

	return replica.Replica{
		Object:                  obj,
		ID:                      obj.ID(),
		LastUpdateTimeUnixMilli: obj.LastUpdateTimeUnix(),
	}, nil
}

func (i *Index) FetchObjects(ctx context.Context,
	shardName string, ids []strfmt.UUID,
) ([]replica.Replica, error) {
	shard, release, err := i.GetShard(ctx, shardName)
	if err != nil {
		return nil, fmt.Errorf("%w: shard %q", err, shardName)
	}
	defer release()
	if shard == nil {
		return nil, fmt.Errorf("shard %q does not exist locally", shardName)
	}

	if err := i.ensureShardLocallyReady(shard); err != nil {
		return nil, err
	}

	objs, err := shard.MultiObjectByID(ctx, wrapIDsInMulti(ids))
	if err != nil {
		return nil, fmt.Errorf("shard %q replication multi get objects: %w", shard.ID(), err)
	}

	resp := make([]replica.Replica, len(ids))

	for j, obj := range objs {
		if obj == nil {
			deleted, deletionTime, err := shard.WasDeleted(ctx, ids[j])
			if err != nil {
				return nil, err
			}

			var updateTime int64
			if !deletionTime.IsZero() {
				updateTime = deletionTime.UnixMilli()
			}

			resp[j] = replica.Replica{
				ID:                      ids[j],
				Deleted:                 deleted,
				LastUpdateTimeUnixMilli: updateTime,
			}
		} else {
			resp[j] = replica.Replica{
				Object:                  obj,
				ID:                      obj.ID(),
				LastUpdateTimeUnixMilli: obj.LastUpdateTimeUnix(),
			}
		}
	}

	return resp, nil
}
