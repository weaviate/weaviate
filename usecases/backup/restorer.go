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
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

type restorer struct {
	node              string // node name
	logger            logrus.FieldLogger
	sourcer           Sourcer
	backends          BackupBackendProvider
	namespacesEnabled bool
	shardSyncChan

	// TODO: keeping status in memory after restore has been done
	// is not a proper solution for communicating status to the user.
	// On app crash or restart this data will be lost
	// This should be regarded as workaround and should be fixed asap
	restoreStatusMap sync.Map

	// attemptsMu makes booking the slot and writing the attempt record one step.
	attemptsMu sync.Mutex
}

func newRestorer(node string, logger logrus.FieldLogger,
	sourcer Sourcer, backends BackupBackendProvider, namespacesEnabled bool,
) *restorer {
	return &restorer{
		node:              node,
		logger:            logger,
		sourcer:           sourcer,
		backends:          backends,
		namespacesEnabled: namespacesEnabled,
		shardSyncChan:     shardSyncChan{coordChan: make(chan interface{}, 5), logger: logger},
	}
}

// stagedDirs records the staging dirs one restore attempt created; the paths are class-scoped, so cleanup additionally checks the on-disk marker before removing.
type stagedDirs struct {
	mu        sync.Mutex
	attemptID string
	// attemptDir is the attempt's own staging root; empty for the legacy class-keyed layout.
	attemptDir string
	dirs       []string
}

// writer points fw at this attempt's staging layout; only legacy dirs are recorded, an attempt dir is removed whole.
func (s *stagedDirs) writer(fw *fileWriter) *fileWriter {
	if s.attemptDir != "" {
		return fw.withAttemptStagingDir(s.attemptDir)
	}
	return fw.withStagedRecorder(s.record).withAttemptID(s.attemptID)
}

func (s *stagedDirs) record(dir string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dirs = append(s.dirs, dir)
}

func (s *stagedDirs) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.dirs)
}

// bookSlot reserves the restore slot. With AttemptStaging it also writes the attempt record
// under attemptsMu, so the record exists only for an attempt that holds the slot, before any staging.
func (r *restorer) bookSlot(req *Request, destPath string, store nodeStore) (string, error) {
	if req.AttemptStaging && !validAttemptID(req.AttemptID) {
		return "", fmt.Errorf("invalid restore attempt id %q: want a uuid", req.AttemptID)
	}
	r.attemptsMu.Lock()
	defer r.attemptsMu.Unlock()
	if prevID := r.lastOp.renew(req.ID, req.AttemptID, destPath, req.Bucket, req.Path); prevID != "" {
		return "", fmt.Errorf("restore %s already in progress", prevID)
	}
	if !req.AttemptStaging {
		return "", nil
	}
	dir := attemptStagingDir(store.SourceDataPath(), req.AttemptID)
	if err := writeAttemptRecord(dir, attemptRecord{BackupID: req.ID, Coordinator: req.Coordinator}); err != nil {
		r.lastOp.reset()
		return "", err
	}
	return dir, nil
}

func (r *restorer) restore(
	req *Request,
	desc *backup.BackupDescriptor,
	store nodeStore,
) (CanCommitResponse, error) {
	return r.startRestore(req, store, func(ctx context.Context, staged *stagedDirs) error {
		return r.restoreAll(ctx, desc, req.CPUPercentage, store, req.Bucket, req.Path, !r.namespacesEnabled, staged)
	})
}

// startRestore reserves the restore slot and runs work in a coordinator-gated goroutine; RAFT applies staged files after Finalizing.
func (r *restorer) startRestore(req *Request, store nodeStore, work func(ctx context.Context, staged *stagedDirs) error) (CanCommitResponse, error) {
	expiration := min(req.Duration, maxBooking(req.DedupeReplicas))
	ret := CanCommitResponse{
		Method:  req.Method,
		ID:      req.ID,
		Timeout: expiration,
	}

	destPath := store.HomeDir(req.Bucket, req.Path)

	if lastOp := r.lastOp.get(); lastOp.ID == req.ID &&
		(lastOp.Status == backup.Cancelling || lastOp.Status == backup.Cancelled) {
		err := fmt.Errorf("restore %s cancellation in progress, please wait for it to complete", req.ID)
		return ret, err
	}

	attemptDir, err := r.bookSlot(req, destPath, store)
	if err != nil {
		return ret, err
	}
	r.waitingForCoordinatorToCommit.Store(true) // is set to false by wait()

	staged := &stagedDirs{attemptID: req.AttemptID, attemptDir: attemptDir}
	f := func() {
		var err error
		status := Status{
			Path:      destPath,
			StartedAt: time.Now().UTC(),
			Status:    backup.Transferring,
			attemptID: req.AttemptID,
		}
		backgroundDone := monitoring.GetBackgroundProcessMetrics().Started(monitoring.ProcessRestore)
		defer func() {
			backgroundDone()
			status.CompletedAt = time.Now().UTC()
			if err == nil {
				status.Status = backup.Success
			} else {
				status.Err = err.Error()
				// Check if error is due to cancellation
				if errors.Is(err, context.Canceled) {
					status.Status = backup.Cancelled
				} else {
					status.Status = backup.Failed
					monitoring.GetBackgroundProcessMetrics().Failed(monitoring.ProcessRestore)
				}
				// A failed attempt gets no RESTORE_CLASS, and an older leader refuses RESTORE_ATTEMPT_DONE.
				if staged.attemptDir != "" {
					if rerr := os.RemoveAll(staged.attemptDir); rerr != nil {
						r.logger.WithField("backup_id", req.ID).Warnf("remove restore attempt staging %s: %v", staged.attemptDir, rerr)
					}
				}
				// A later RAFT-applied RestoreClassDir would adopt leftovers; remove only dirs still marked as this attempt's.
				for _, dir := range staged.list() {
					if req.AttemptID != "" && !stagingMarkerMatches(dir, req.AttemptID) {
						r.logger.WithField("backup_id", req.ID).Warnf("keep restore staging dir %s: owned by another attempt", dir)
						continue
					}
					if rerr := os.RemoveAll(dir); rerr != nil {
						r.logger.WithField("backup_id", req.ID).Warnf("remove restore staging dir %s: %v", dir, rerr)
					}
				}
			}
			r.restoreStatusMap.Store(basePath(req.Backend, req.ID), status)
			r.lastOp.reset()
		}()

		if err = r.waitForCoordinator(expiration, req.ID); err != nil {
			r.logger.WithField("action", "restore_backup").
				Error(err)
			r.lastAsyncError = err
			return
		}

		// the coordinator might want to abort the restore
		done := make(chan struct{})
		ctx := r.withCancellation(context.Background(), req.ID, done, r.logger)
		defer close(done)

		err = work(ctx, staged)
		logFields := logrus.Fields{"action": "restore", "backup_id": req.ID}
		if err != nil {
			r.logger.WithFields(logFields).Error(err)
		} else {
			r.logger.WithFields(logFields).Info("backup restored successfully")
		}
	}
	enterrors.GoWrapper(f, r.logger)

	return ret, nil
}

// restoreAll restores classes in temporary directories on the filesystem.
// The final backup restoration is orchestrated by the raft store. Roles and
// dynamic users are not restored here: the coordinator applies them
// cluster-wide through one RAFT entry once staging has committed.
func (r *restorer) restoreAll(ctx context.Context,
	desc *backup.BackupDescriptor, cpuPercentage int,
	store nodeStore, overrideBucket, overridePath string,
	stripNamespaces bool, staged *stagedDirs,
) error {
	compressionType := desc.GetCompressionType()
	r.lastOp.set(backup.Transferring)

	// Check for cancellation before starting restore operations
	if err := ctx.Err(); err != nil {
		r.lastOp.set(backup.Cancelled)
		return fmt.Errorf("restore cancelled: %w", err)
	}

	for _, cdesc := range desc.Classes {
		// Check for cancellation before each class restore
		if err := ctx.Err(); err != nil {
			r.lastOp.set(backup.Cancelled)
			return fmt.Errorf("restore cancelled: %w", err)
		}
		if err := r.restoreOne(ctx, &cdesc, compressionType, cpuPercentage, store, overrideBucket, overridePath, stripNamespaces, staged); err != nil {
			if errors.Is(err, context.Canceled) {
				r.lastOp.set(backup.Cancelled)
				return fmt.Errorf("restore cancelled: %w", err)
			}
			return fmt.Errorf("restore class %s: %w", cdesc.Name, err)
		}
		r.logger.WithField("action", "restore").
			WithField("backup_id", desc.ID).
			WithField("class", cdesc.Name).Info("successfully restored")
	}

	return nil
}

func getType(myvar interface{}) string {
	if t := reflect.TypeOf(myvar); t.Kind() == reflect.Pointer {
		return "*" + t.Elem().Name()
	} else {
		return t.Name()
	}
}

func (r *restorer) restoreOne(ctx context.Context,
	desc *backup.ClassDescriptor, compressionType backup.CompressionType,
	cpuPercentage int, store nodeStore,
	overrideBucket, overridePath string,
	stripNamespaces bool, staged *stagedDirs,
) (err error) {
	classLabel := desc.Name
	if monitoring.GetMetrics().Group {
		classLabel = "n/a"
	}
	metric, err := monitoring.GetMetrics().BackupRestoreDurations.GetMetricWithLabelValues(getType(store.backend), classLabel)
	if err == nil {
		timer := prometheus.NewTimer(metric)
		defer timer.ObserveDuration()
	}

	fw := staged.writer(newFileWriter(r.sourcer, store, r.logger).WithPoolPercentage(cpuPercentage))

	// Local staging dir uses the post-strip name so the RAFT-applied
	// RestoreClassDir (sees the stripped class.Class) finds the files.
	// Object-storage chunk paths keep desc.Name — see fileWriter.Write.
	materializedName := desc.Name
	if stripNamespaces {
		materializedName = namespacing.StripQualification(desc.Name)
	}

	if err := fw.Write(ctx, desc, materializedName, overrideBucket, overridePath, compressionType); err != nil {
		return fmt.Errorf("write files: %w", err)
	}

	// The records name the node the backup was taken on, so under a node mapping
	// the shard would set them aside and serve the migrated indexes empty.
	indexPath := filepath.Join(fw.tempDir, materializedName, strings.ToLower(materializedName))
	if err := r.sourcer.AdoptRestoredMigrationRecords(indexPath, desc, r.node, store.node); err != nil {
		return fmt.Errorf("adopt migration records: %w", err)
	}
	return nil
}

// status reports ID's restore; a non-empty attemptID never matches another attempt's status.
func (r *restorer) status(backend, ID, attemptID string) (Status, error) {
	if st := r.lastOp.get(); st.ID == ID && !attemptsDiffer(attemptID, st.AttemptID) {
		return Status{
			Path:      st.Path,
			StartedAt: st.Starttime,
			Status:    st.Status,
		}, nil
	}
	ref := basePath(backend, ID)
	istatus, ok := r.restoreStatusMap.Load(ref)
	if !ok {
		err := fmt.Errorf("status not found: %s", ref)
		return Status{}, backup.NewErrNotFound(err)
	}
	st := istatus.(Status)
	if attemptsDiffer(attemptID, st.attemptID) {
		err := fmt.Errorf("status not found: %s attempt %s", ref, attemptID)
		return Status{}, backup.NewErrNotFound(err)
	}
	return st, nil
}

func attemptsDiffer(a, b string) bool {
	return a != "" && b != "" && a != b
}

func (r *restorer) validate(ctx context.Context, store *nodeStore, req *Request) (*backup.BackupDescriptor, []string, error) {
	destPath := store.HomeDir(req.Bucket, req.Path)
	meta, err := store.Meta(ctx, req.ID, req.Bucket, req.Path)
	if err != nil {
		nerr := backup.ErrNotFound{}
		if errors.As(err, &nerr) {
			return nil, nil, fmt.Errorf("restorer cannot validate: %w: %q (%w)", errMetaNotFound, destPath, err)
		}
		return nil, nil, fmt.Errorf("find backup %s: %w", destPath, err)
	}
	if err := validateNodeMeta(meta, destPath, req.ID); err != nil {
		return nil, nil, err
	}
	cs := meta.List()
	if len(req.Classes) > 0 {
		if first := meta.AllExist(req.Classes); first != "" {
			err = fmt.Errorf("class %s doesn't exist in the backup, but does have %v: ", first, cs)
			return nil, cs, err
		}
		meta.Include(req.Classes)
	}

	return meta, cs, nil
}

// validateNodeMeta checks a per-node descriptor is the requested, successful, restorable backup.
func validateNodeMeta(meta *backup.BackupDescriptor, destPath, reqID string) error {
	if meta.ID != reqID {
		return fmt.Errorf("wrong backup file: restore request asked for %q but the per-node descriptor at %q reports backup ID %q (this happens when metadata from a different backup was placed into this slot, or a prior aborted restore wrote stale state; remove %s/ on the backend and retry with the original backup ID)",
			reqID, path.Join(destPath, BackupFile), meta.ID, destPath)
	}
	if meta.Status != backup.Success {
		return fmt.Errorf("invalid backup in restorer %s status: %s", destPath, meta.Status)
	}
	if err := checkRestorableVersion(meta.Version, meta.ServerVersion); err != nil {
		return err
	}
	// Mirrors the scheduler's global gate: a 3.x per-node descriptor without the flag (or the reverse) is tampered or corrupt; OnCanCommit's legacy branch separately refuses any deduped descriptor so it is never restored thin.
	if major, ok := parseMajor(meta.Version); ok && (major >= 3) != meta.DedupeReplicas {
		return fmt.Errorf("corrupted backup file: version %s inconsistent with dedupeReplicas=%v", meta.Version, meta.DedupeReplicas)
	}
	if err := meta.Validate(); err != nil {
		return fmt.Errorf("corrupted backup file: %w", err)
	}
	if err := validateIncrementalRefs(meta); err != nil {
		return fmt.Errorf("corrupted backup file: %w", err)
	}
	return nil
}
