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
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
)

const (
	// stagingSidecarDir is reserved under TempDirectory and never a class name.
	stagingSidecarDir = ".attempts"
	// stagingTombstonePrefix is reserved under TempDirectory and never a class name: staging renamed to it is removed outside stagingMu.
	stagingTombstonePrefix = ".removing-"

	releaseQueueSize    = 64
	releasePollInterval = 100 * time.Millisecond
)

type releaseJob struct {
	backupID  string
	attemptID string
	dirs      []string
}

var (
	errReleaseQueueFull = errors.New("restore staging release queue full")
	errReleaserStopped  = errors.New("restore staging releaser stopped")
)

// stagingReleaser removes staging dirs a coordinator released, one job at a time, only while they still carry the released attempt's marker.
type stagingReleaser struct {
	logger       logrus.FieldLogger
	stagingMu    *sync.Mutex
	inFlight     func() string // attempt holding the restore slot
	jobs         chan releaseJob
	ctx          context.Context
	cancel       context.CancelFunc
	start        sync.Once
	done         chan struct{}
	pollInterval time.Duration

	afterTombstone func(tomb string)      // test hook after releasing stagingMu, before removing the tombstone
	onInFlightWait func(attemptID string) // test hook each time a job waits for its attempt to leave the slot
}

func newStagingReleaser(logger logrus.FieldLogger, stagingMu *sync.Mutex, inFlight func() string) *stagingReleaser {
	ctx, cancel := context.WithCancel(context.Background())
	return &stagingReleaser{
		logger:       logger,
		stagingMu:    stagingMu,
		inFlight:     inFlight,
		jobs:         make(chan releaseJob, releaseQueueSize),
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		pollInterval: releasePollInterval,
	}
}

// enqueue queues job for removal; an error means it was not queued, so the coordinator reports this node as keeping the staging.
func (s *stagingReleaser) enqueue(job releaseJob) error {
	if s.ctx.Err() != nil {
		s.logKept(job, "shutting down")
		return errReleaserStopped
	}
	s.start.Do(func() { enterrors.GoWrapper(s.run, s.logger) })
	select {
	case s.jobs <- job:
		return nil
	default:
		s.logKept(job, "release queue full")
		return errReleaseQueueFull
	}
}

// shutdown stops the worker and waits for it; queued jobs are dropped and their dirs kept.
func (s *stagingReleaser) shutdown(ctx context.Context) error {
	s.cancel()
	s.start.Do(func() { close(s.done) })
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *stagingReleaser) run() {
	defer close(s.done)
	for {
		select {
		case <-s.ctx.Done():
			s.drain()
			return
		case job := <-s.jobs:
			s.process(job)
		}
	}
}

func (s *stagingReleaser) drain() {
	for {
		select {
		case job := <-s.jobs:
			s.logKept(job, "shutting down")
		default:
			return
		}
	}
}

func (s *stagingReleaser) process(job releaseJob) {
	// The attempt's own failure path cleans up; removing under it would leave unmarked leftovers.
	if !s.waitUntilNotInFlight(job.attemptID) {
		s.logKept(job, "shutting down")
		return
	}
	for _, dir := range job.dirs {
		s.remove(job, dir)
	}
}

func (s *stagingReleaser) waitUntilNotInFlight(attemptID string) bool {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for attemptID != "" && s.inFlight() == attemptID {
		if s.onInFlightWait != nil {
			s.onInFlightWait(attemptID)
		}
		select {
		case <-s.ctx.Done():
			return false
		case <-ticker.C:
		}
	}
	return true
}

func (s *stagingReleaser) remove(job releaseJob, dir string) {
	logger := s.logger.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": job.backupID, "attempt_id": job.attemptID, "path": dir})
	tomb, ok := s.tombstone(job, dir, logger)
	if !ok {
		return
	}
	if s.afterTombstone != nil {
		s.afterTombstone(tomb)
	}
	removeTombstone(tomb, logger)
	logger.Infof("removed released restore staging dir %s", dir)
}

func (s *stagingReleaser) tombstone(job releaseJob, dir string, logger logrus.FieldLogger) (string, bool) {
	s.stagingMu.Lock()
	defer s.stagingMu.Unlock()
	if !stagingMarkerMatches(dir, job.attemptID) {
		logger.Debugf("keep restore staging dir %s: not staged by the released attempt", dir)
		return "", false
	}
	tomb, err := tombstoneStaging(dir)
	if err != nil {
		logger.Warnf("remove released restore staging dir %s: %v", dir, err)
		return "", false
	}
	return tomb, true
}

// tombstoneStaging runs under stagingMu: renaming dir within its parent leaves no partly removed, adoptable class dir on a crash.
func tombstoneStaging(dir string) (string, error) {
	tomb := filepath.Join(filepath.Dir(dir), stagingTombstonePrefix+uuid.NewString())
	if err := os.Rename(dir, tomb); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("move %s to %s: %w", dir, tomb, err)
	}
	return tomb, nil
}

// removeTombstone runs outside stagingMu; a leftover is removed on a later start.
func removeTombstone(tomb string, logger logrus.FieldLogger) {
	if tomb == "" {
		return
	}
	if err := os.RemoveAll(tomb); err != nil {
		logger.WithField("tombstone", tomb).Warnf("remove restore staging tombstone %s, retried later: %v", tomb, err)
	}
}

func isStagingTombstone(name string) bool {
	return strings.HasPrefix(name, stagingTombstonePrefix)
}

// removeStagingTombstones removes the tombstones a crash left under tempDir; RestoreClassDir never adopts one, so this is safe before log replay.
func removeStagingTombstones(tempDir string, logger logrus.FieldLogger) {
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			logger.WithField("path", tempDir).Warnf("list restore staging dir %s: %v", tempDir, err)
		}
		return
	}
	for _, e := range entries {
		if isStagingTombstone(e.Name()) {
			removeTombstone(filepath.Join(tempDir, e.Name()), logger)
		}
	}
}

func (s *stagingReleaser) logKept(job releaseJob, reason string) {
	s.logger.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": job.backupID, "attempt_id": job.attemptID}).
		Warnf("keep released restore staging dirs %v: %s", job.dirs, reason)
}

// validReleaseClass rejects wire class names that could address anything but one class staging dir.
func validReleaseClass(name string) bool {
	return filepath.IsLocal(name) && !strings.ContainsAny(name, `/\`) && name != "." && name != stagingSidecarDir && name != coordinatingDir &&
		!isStagingTombstone(name)
}

// releaseStaging queues removal of the classes a coordinator released; older coordinators never send any.
func (r *restorer) releaseStaging(req *AbortRequest) error {
	if len(req.ReleaseClasses) == 0 {
		return nil
	}
	logger := r.logger.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": req.ID})
	if req.AttemptID == "" {
		logger.Warnf("ignore staging release of %v without an attempt id", req.ReleaseClasses)
		return nil
	}
	backend, err := r.backends.BackupBackend(req.Backend, modulecapabilities.BackendUseCaseBackup)
	if err != nil {
		logger.Warnf("keep released restore staging %v: backend %q: %v", req.ReleaseClasses, req.Backend, err)
		return fmt.Errorf("release restore staging: backend %q: %w", req.Backend, err)
	}
	tempDir := filepath.Join(backend.SourceDataPath(), TempDirectory)
	dirs := make([]string, 0, len(req.ReleaseClasses))
	for _, cls := range req.ReleaseClasses {
		if !validReleaseClass(cls) {
			logger.Warnf("ignore staging release of invalid class name %q", cls)
			continue
		}
		dirs = append(dirs, filepath.Join(tempDir, cls))
	}
	if len(dirs) == 0 {
		return nil
	}
	if err := r.releaser.enqueue(releaseJob{backupID: req.ID, attemptID: req.AttemptID, dirs: dirs}); err != nil {
		return fmt.Errorf("release restore staging %v: %w", req.ReleaseClasses, err)
	}
	return nil
}
