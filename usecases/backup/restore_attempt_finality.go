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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/weaviate/weaviate/entities/backup"
)

const (
	// coordinatingDir is reserved under TempDirectory and never a class name.
	coordinatingDir = ".coordinating"
	// restoreAttemptsKeyDir holds one finished object per restore attempt under the backup's location.
	restoreAttemptsKeyDir = "restore_attempts"
)

var errNoBackupBackends = errors.New("no backup backend to check whether a restore attempt finished")

// processIncarnation tells this process's coordinating records from those of a process that is gone; coordinators never resume a restore.
var processIncarnation = uuid.NewString()

// attemptFinishedRecord is written only by an attempt's coordinator, or for a dead one by the janitor, once the attempt submits no more RESTORE_CLASS entries.
type attemptFinishedRecord struct {
	AttemptID  string        `json:"attemptId"`
	Status     backup.Status `json:"status"`
	FinishedAt time.Time     `json:"finishedAt"`
}

// coordinatingRecord marks an attempt this node coordinates; it is removed only after the attempt's finished object is written.
type coordinatingRecord struct {
	BackupID  string    `json:"backupId"`
	Backend   string    `json:"backend"`
	Bucket    string    `json:"bucket"`
	Path      string    `json:"path"`
	StartedAt time.Time `json:"startedAt"`
	Process   string    `json:"process"`
}

func restoreAttemptKey(attemptID string) string {
	return restoreAttemptsKeyDir + "/" + attemptID + sidecarExt
}

func coordinatingPath(tempDir, attemptID string) string {
	return filepath.Join(tempDir, coordinatingDir, attemptID+sidecarExt)
}

func writeCoordinatingRecord(tempDir, attemptID string, rec coordinatingRecord) error {
	return writeAttemptJSON(filepath.Join(tempDir, coordinatingDir), attemptID, rec)
}

func readCoordinatingRecord(tempDir, attemptID string) (coordinatingRecord, error) {
	var rec coordinatingRecord
	raw, err := os.ReadFile(coordinatingPath(tempDir, attemptID))
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, fmt.Errorf("decode %s: %w", coordinatingPath(tempDir, attemptID), err)
	}
	return rec, nil
}

// coordinatorGone reports whether rec belongs to a coordinator that will submit nothing more: another process, or this one no longer running it.
func coordinatorGone(rec coordinatingRecord, attemptID string, coordInFlight func() string) bool {
	if rec.Process != processIncarnation {
		return true
	}
	return coordInFlight != nil && coordInFlight() != attemptID
}

// localCoordinatorGone reports whether this node coordinated attemptID in a process that can no longer submit for it.
func localCoordinatorGone(tempDir, attemptID string, coordInFlight func() string) bool {
	rec, err := readCoordinatingRecord(tempDir, attemptID)
	return err == nil && coordinatorGone(rec, attemptID, coordInFlight)
}

func putAttemptFinished(ctx context.Context, backends BackupBackendProvider, backendName, backupID, bucket, path string, rec attemptFinishedRecord) error {
	if backends == nil {
		return errNoBackupBackends
	}
	store, err := coordBackend(backends, backendName, backupID, bucket, path)
	if err != nil {
		return fmt.Errorf("backup backend %q: %w", backendName, err)
	}
	return store.putAttemptFinished(ctx, rec, bucket, path)
}

func (s *coordStore) putAttemptFinished(ctx context.Context, rec attemptFinishedRecord, bucket, path string) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal finished record: %w", err)
	}
	if err := s.backend.PutObject(ctx, s.backupId, restoreAttemptKey(rec.AttemptID), bucket, path, raw); err != nil {
		return fmt.Errorf("put finished record of restore attempt %q: %w", rec.AttemptID, err)
	}
	return nil
}

// getAttemptFinished tells a missing finished object (found false) from a failed read (err).
func getAttemptFinished(ctx context.Context, backends BackupBackendProvider, backendName, backupID, bucket, path, attemptID string) (attemptFinishedRecord, bool, error) {
	var rec attemptFinishedRecord
	if backends == nil {
		return rec, false, errNoBackupBackends
	}
	store, err := coordBackend(backends, backendName, backupID, bucket, path)
	if err != nil {
		return rec, false, fmt.Errorf("backup backend %q: %w", backendName, err)
	}
	raw, err := store.backend.GetObject(ctx, backupID, restoreAttemptKey(attemptID), bucket, path)
	if err != nil {
		var notFound backup.ErrNotFound
		if errors.As(err, &notFound) {
			return rec, false, nil
		}
		return rec, false, fmt.Errorf("read finished record of restore attempt %q: %w", attemptID, err)
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, false, fmt.Errorf("decode finished record of restore attempt %q: %w", attemptID, err)
	}
	return rec, true, nil
}

// attemptFinished returns why attemptID may still submit RESTORE_CLASS entries, or "" once that is proven.
func attemptFinished(ctx context.Context, backends BackupBackendProvider, tempDir string, sc attemptSidecar, attemptID string, coordInFlight func() string) string {
	// The coordinating process is gone and coordinators never resume, so no backend write is needed for the proof.
	if localCoordinatorGone(tempDir, attemptID, coordInFlight) {
		return ""
	}
	rec, found, err := getAttemptFinished(ctx, backends, sc.Backend, sc.BackupID, sc.Bucket, sc.Path, attemptID)
	if err != nil {
		return err.Error()
	}
	if !found || rec.AttemptID != attemptID {
		return fmt.Sprintf("restore attempt %q has not been finished by its coordinator", attemptID)
	}
	return ""
}

// coordinatorAttempt reports the restore attempt this process coordinates; unset until the scheduler is wired, which treats this process's records as live.
type coordinatorAttempt struct {
	fn atomic.Pointer[func() string]
}

func (c *coordinatorAttempt) set(fn func() string) {
	c.fn.Store(&fn)
}

func (c *coordinatorAttempt) get() func() string {
	if c == nil {
		return nil
	}
	if p := c.fn.Load(); p != nil {
		return *p
	}
	return nil
}
