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

package backup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/config"
)

type backupper struct {
	node           string
	logger         logrus.FieldLogger
	cfg            config.Backup
	sourcer        Sourcer
	rbacSourcer    RBACSnapshotter
	dynUserSourcer dynUserSnapshotter
	backends       BackupBackendProvider
	// shardCoordinationChan is sync and coordinate operations
	shardSyncChan
}

func newBackupper(node string, logger logrus.FieldLogger, cfg config.Backup, sourcer Sourcer, rbacSourcer RBACSnapshotter, dynUserSourcer dynUserSnapshotter, backends BackupBackendProvider,
) *backupper {
	return &backupper{
		node:           node,
		logger:         logger,
		cfg:            cfg,
		sourcer:        sourcer,
		rbacSourcer:    rbacSourcer,
		dynUserSourcer: dynUserSourcer,
		backends:       backends,
		shardSyncChan:  shardSyncChan{coordChan: make(chan interface{}, 5), logger: logger},
	}
}

func (b *backupper) OnStatus(ctx context.Context, req *StatusRequest) (reqState, error) {
	// check if backup is still active
	st := b.lastOp.get()
	if st.ID == req.ID {
		return st, nil // st contains path, which is the homedir, a combination of bucket and path
	}

	// The backup might have been already created.
	store, err := nodeBackend(b.node, b.backends, req.Backend, req.ID, req.Bucket, req.Path)
	if err != nil {
		return reqState{}, fmt.Errorf("no backup provider %q, did you enable the right module?", req.Backend)
	}

	meta, err := store.Meta(ctx, req.ID, store.bucket, store.path)
	if err != nil {
		// Only once the descriptor turns out to have nothing to say. It is the
		// durable record of the operation; the remembered failure covers the
		// single case that leaves none, which is a descriptor that was never
		// written.
		if reason, ok := b.lastOp.rememberedFailure(req.ID); ok {
			return reqState{ID: req.ID, Status: backup.Failed, Err: reason}, nil
		}
		path := fmt.Sprintf("%s/%s", req.ID, BackupFile)
		return reqState{}, fmt.Errorf("cannot get status while backing up: %w: %q: %w", errMetaNotFound, path, err)
	}
	if meta.Error != "" {
		return reqState{}, errors.New(meta.Error)
	}

	return reqState{
		Starttime: meta.StartedAt,
		ID:        req.ID,
		Path:      store.HomeDir(store.bucket, store.path),
		Status:    backup.Status(meta.Status),
	}, nil
}

// publishFailure ends the operation on the slot with its reason. The paths that
// fail before any descriptor is written have nowhere else to leave one, so
// without this the operator polls a backup that failed minutes ago and is told
// only that its metadata is missing.
func (b *backupper) publishFailure(err error) {
	b.lastAsyncError = err
	b.lastOp.setFailed(err.Error())
}

// checkIDUnused refuses an id that already has a backup at the requested location.
// The coordinator writes the global descriptor only once every node has answered,
// so finding one means the id belongs to another backup.
func (b *backupper) checkIDUnused(ctx context.Context, store nodeStore, req *Request) error {
	// The GCS client retries a failing read until its context ends.
	ctx, cancel := context.WithTimeout(ctx, _TimeoutCanCommit)
	defer cancel()
	return checkIfBackupExists(ctx, coordStore{objectStore{backend: store.backend, backupId: req.ID, bucket: req.Bucket, path: req.Path}})
}

// backup checks if the node is ready to back up (can commit phase)
//
// Moreover it starts a goroutine in the background which waits for the
// next instruction from the coordinator (second phase).
// It will start the backup as soon as it receives an ack, or abort otherwise
func (b *backupper) backup(ctx context.Context, store nodeStore, req *Request) (CanCommitResponse, error) {
	id := req.ID
	expiration := min(req.Duration, maxBooking(false))
	ret := CanCommitResponse{
		Method:  OpCreate,
		ID:      req.ID,
		Timeout: expiration,
	}

	// make sure there is no active backup
	if prevID := b.lastOp.renew(id, req.AttemptID, store.HomeDir(req.Bucket, req.Path), req.Bucket, req.Path); prevID != "" {
		return ret, fmt.Errorf("backup %s already in progress", prevID)
	}
	// Another backup with this id may have finished since OnCanCommit checked. None
	// can finish on this node while the slot is booked.
	if err := b.checkIDUnused(ctx, store, req); err != nil {
		b.lastOp.reset()
		return ret, err
	}

	b.waitingForCoordinatorToCommit.Store(true) // is set to false by wait()
	// waits for ack from coordinator in order to processed with the backup
	f := func() {
		defer b.lastOp.reset()
		if err := b.waitForCoordinator(expiration, id); err != nil {
			b.logger.WithField("action", "create_backup").
				Error(err)
			b.publishFailure(err)
			return
		}

		selection := snapshotSelection{users: req.Users, roles: req.Roles, skipUsers: req.SkipUsers, skipRoles: req.SkipRoles}
		provider := newUploader(b.cfg, b.sourcer, b.rbacSourcer, b.dynUserSourcer, selection, store, req.ID, &b.lastOp, b.logger).
			withCompression(newZipConfig(req.Compression)).
			withShardDesignations(req.ShardDesignations)

		compressionType, err := CompressionTypeFromLevel(req.Level)
		if err != nil {
			b.logger.WithField("action", "create_backup").Error(err)
			b.publishFailure(err)
			return
		}

		// the coordinator might want to abort the backup
		done := make(chan struct{})
		ctx := b.withCancellation(context.Background(), id, done, b.logger)
		defer close(done)
		logFields := logrus.Fields{"action": "create_backup", "backup_id": req.ID, "override_bucket": req.Bucket, "override_path": req.Path, "routine_pool_size": provider.GoPoolSize}

		baseBackupID := req.BaseBackupID
		startedAt := time.Now().UTC()
		baseDescrs, err := resolveBaseBackupChain(ctx, baseBackupID, startedAt, store.bucket, store.path, compressionType, store.BaseMetaForBackupID)
		if err != nil {
			if !errors.As(err, &backup.ErrNotFound{}) {
				b.logger.WithFields(logFields).Error(err)
				b.publishFailure(err)
				return
			}
			// This node was absent from the base backup (it joined the cluster
			// since, or a shard landed on it after the base was taken), so it has
			// no descriptor there: back it up in full instead of failing the whole backup.
			b.logger.WithFields(logFields).Warn("node not present in base backup, uploading full backup for this node")
			baseDescrs = nil
			// Clear the base ID so the descriptor reflects the full backup we actually took.
			baseBackupID = ""
		}
		if err := validateBaseChunkKeys(baseDescrs); err != nil {
			b.logger.WithFields(logFields).Error(err)
			b.publishFailure(err)
			return
		}

		// DedupeEffective, not DedupeReplicas: the version tracks the coordinator's planning outcome, uniform across node descriptors.
		version := Version
		if req.DedupeEffective {
			version = VersionDedupeReplicas
		}
		result := backup.BackupDescriptor{
			StartedAt:       startedAt,
			ID:              id,
			Classes:         make([]backup.ClassDescriptor, 0, len(req.Classes)),
			Version:         version,
			ServerVersion:   config.ServerVersion,
			CompressionType: &compressionType,
			BaseBackupID:    baseBackupID,
			DedupeReplicas:  req.DedupeEffective,
		}

		b.logger.WithFields(logFields).Info("starting backup")
		if err := provider.all(ctx, req.Classes, &result, baseDescrs, req.Bucket, req.Path); err != nil {
			b.logger.WithFields(logFields).Error(err)
			b.lastAsyncError = err
		} else {
			b.logger.WithFields(logFields).Info("backup completed successfully")
		}
		result.CompletedAt = time.Now().UTC()
	}
	enterrors.GoWrapper(f, b.logger)

	return ret, nil
}

// validateBaseChunkKeys refuses bases whose backup ids or chunk keys would be copied into the new backup unrestorable.
// A class backup id is copied only alongside a big-file chunk, so a class without any (e.g. a base written before
// incremental backups, which has no backup id either) is not checked.
func validateBaseChunkKeys(baseDescrs []*backup.BaseBackupDescriptor) error {
	for _, d := range baseDescrs {
		for _, cls := range d.Classes {
			if hasBigFileChunks(cls) {
				if err := validateID(cls.BackupID); err != nil {
					return fmt.Errorf("base backup class=%q: backup id %q: %w", cls.Name, cls.BackupID, err)
				}
			}
			for _, shard := range cls.Shards {
				for file, info := range shard.BigFilesChunk {
					for _, k := range info.ChunkKeys {
						if !isChunkKeyOf(cls.Name, k) {
							return fmt.Errorf("base backup class=%q shard=%q file=%q: invalid chunk key %q", cls.Name, shard.Name, file, k)
						}
					}
				}
			}
		}
	}
	return nil
}

func hasBigFileChunks(cls backup.BaseClassDescriptor) bool {
	for _, shard := range cls.Shards {
		if len(shard.BigFilesChunk) > 0 {
			return true
		}
	}
	return false
}

type ChainDescriptor interface {
	GetBaseBackupID() string
	GetCompressionType() backup.CompressionType
	GetStatus() backup.Status
	GetStartedAt() time.Time
	GetVersion() string
	GetServerVersion() string
}

// resolveBaseBackupChain follows the chain of base backups and validates them.
// It returns all base backup descriptors in the chain, ordered from the most recent
// (the requested baseBackupID) to the oldest (the full backup).
// childStartedAt is the StartedAt of the backup that references baseBackupID.
// It validates:
//   - No circular references in the backup chain
//   - All backups in the chain exist
//   - All backups have compression type set
//   - All backups have the same compression type as requested
//   - All backups are in a format this build can restore
//   - Each base started strictly before the backup that depends on it. A base whose
//     StartedAt is not older was re-created after its dependent (backup ids reuse the
//     same object paths), so the dependent no longer points at the bytes it was built
//     from and restoring it would silently return the wrong data.
func resolveBaseBackupChain[T ChainDescriptor](
	ctx context.Context,
	baseBackupID string,
	childStartedAt time.Time,
	bucket, path string,
	compression backup.CompressionType,
	fetchMeta func(ctx context.Context, backupID, bucket, path string) (T, error),
) ([]T, error) {
	if baseBackupID == "" {
		return nil, nil
	}

	var baseDescrs []T
	visitedIDs := make(map[string]struct{})
	nextID := baseBackupID

	for {
		if err := validateID(nextID); err != nil {
			return nil, fmt.Errorf("base backup id %q: %w", nextID, err)
		}
		// Check for circular references
		if _, ok := visitedIDs[nextID]; ok {
			return nil, fmt.Errorf("circular references in backup ids detected, all visited IDs: %v, circular ID %v", visitedIDs, nextID)
		}
		visitedIDs[nextID] = struct{}{}

		// Fetch the backup descriptor
		baseDescr, err := fetchMeta(ctx, nextID, bucket, path)
		if err != nil {
			return nil, fmt.Errorf("could not fetch base backup: %w", err)
		}

		if baseDescr.GetCompressionType() != compression {
			return nil, fmt.Errorf("backup %q has compression type %q, expected %q", nextID, baseDescr.GetCompressionType(), compression)
		}

		if baseDescr.GetStatus() != backup.Success {
			return nil, fmt.Errorf("backup %q has status %q, expected %q", nextID, baseDescr.GetStatus(), backup.Success)
		}

		startedAt := baseDescr.GetStartedAt()
		if !startedAt.Before(childStartedAt) {
			return nil, fmt.Errorf("base backup %q started at %s is not older than the backup that depends on it (started at %s): the base was re-created and the chain is no longer valid",
				nextID, startedAt.UTC().Format(time.RFC3339), childStartedAt.UTC().Format(time.RFC3339))
		}
		// An unrestorable base makes the whole chain unrestorable, so refuse it at creation.
		if err := checkRestorableVersion(baseDescr.GetVersion(), baseDescr.GetServerVersion()); err != nil {
			return nil, fmt.Errorf("base backup %q: %w", nextID, err)
		}

		baseDescrs = append(baseDescrs, baseDescr)

		// Check if we've reached the end of the chain
		if baseDescr.GetBaseBackupID() == "" {
			break
		}
		childStartedAt = startedAt
		nextID = baseDescr.GetBaseBackupID()
	}

	return baseDescrs, nil
}
