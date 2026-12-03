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
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/config"
)

const (
	sidecarExt = ".json"
	// sidecarGCGrace covers file timestamps lagging time.Now; a sidecar only lingers one more run.
	sidecarGCGrace = time.Minute
)

var validAttemptIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// validAttemptID reports whether id is safe as a sidecar file name.
func validAttemptID(id string) bool {
	return validAttemptIDRe.MatchString(id)
}

// attemptSidecar locates an attempt's backup location, where its coordinator writes the finished object the proof reads.
type attemptSidecar struct {
	BackupID  string    `json:"backupId"`
	Backend   string    `json:"backend"`
	Bucket    string    `json:"bucket"`
	Path      string    `json:"path"`
	CreatedAt time.Time `json:"createdAt"`
}

func sidecarPath(tempDir, attemptID string) string {
	return filepath.Join(tempDir, stagingSidecarDir, attemptID+sidecarExt)
}

// writeAttemptSidecar writes the sidecar atomically, so a reader never sees a partial file.
func writeAttemptSidecar(tempDir, attemptID string, sc attemptSidecar) error {
	return writeAttemptJSON(filepath.Join(tempDir, stagingSidecarDir), attemptID, sc)
}

// writeAttemptJSON writes dir/<attemptID>.json atomically, so a reader never sees a partial file.
func writeAttemptJSON(dir, attemptID string, v interface{}) error {
	if !validAttemptID(attemptID) {
		return fmt.Errorf("invalid restore attempt id %q", attemptID)
	}
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal restore attempt file: %w", err)
	}
	tmp, err := os.CreateTemp(dir, attemptID+".*.tmp")
	if err != nil {
		return fmt.Errorf("create restore attempt file in %s: %w", dir, err)
	}
	if err := writeAndClose(tmp, raw); err != nil {
		if rerr := os.Remove(tmp.Name()); rerr != nil {
			err = errors.Join(err, rerr)
		}
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, attemptID+sidecarExt)); err != nil {
		if rerr := os.Remove(tmp.Name()); rerr != nil {
			err = errors.Join(err, rerr)
		}
		return fmt.Errorf("publish restore attempt file: %w", err)
	}
	return nil
}

func writeAndClose(f *os.File, raw []byte) error {
	_, werr := f.Write(raw)
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return fmt.Errorf("write restore attempt file %s: %w", f.Name(), err)
	}
	return nil
}

func readAttemptSidecar(tempDir, attemptID string) (attemptSidecar, error) {
	var sc attemptSidecar
	raw, err := os.ReadFile(sidecarPath(tempDir, attemptID))
	if err != nil {
		return sc, err
	}
	if err := json.Unmarshal(raw, &sc); err != nil {
		return sc, fmt.Errorf("decode %s: %w", sidecarPath(tempDir, attemptID), err)
	}
	return sc, nil
}

// restoreStagingJanitor reclaims class staging whose attempt provably ended and that no committed RESTORE_CLASS still needs; every doubt keeps the dir.
type restoreStagingJanitor struct {
	logger       logrus.FieldLogger
	backends     BackupBackendProvider
	prover       appliedIndexProver
	inFlight     func() string // attempt holding the participant restore slot
	coordAttempt *coordinatorAttempt
	node         string // written as the coordinator of recovered attempts
	stagingMu    *sync.Mutex
	interval     time.Duration
	dataPath     string

	ctx            context.Context
	cancel         context.CancelFunc
	start          sync.Once
	done           chan struct{}
	afterProof     func()            // test hook between the proof and taking stagingMu
	afterTombstone func(tomb string) // test hook after releasing stagingMu, before removing the tombstone
	now            func() time.Time
	newTicker      func(d time.Duration) (<-chan time.Time, func()) // test hook replacing the interval ticker
}

func newRestoreStagingJanitor(logger logrus.FieldLogger, backends BackupBackendProvider, prover appliedIndexProver,
	inFlight func() string, coordAttempt *coordinatorAttempt, stagingMu *sync.Mutex, interval time.Duration,
) *restoreStagingJanitor {
	if interval <= 0 {
		interval = config.DefaultBackupRestoreStagingJanitorInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &restoreStagingJanitor{
		logger:       logger.WithField("action", "restore_staging_janitor"),
		backends:     backends,
		prover:       prover,
		inFlight:     inFlight,
		coordAttempt: coordAttempt,
		stagingMu:    stagingMu,
		interval:     interval,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		now:          time.Now,
		newTicker: func(d time.Duration) (<-chan time.Time, func()) {
			t := time.NewTicker(d)
			return t.C, t.Stop
		},
	}
}

// startOn runs the janitor once now and then every interval until shutdown; shutdown consumes the Once, so a later start is a no-op.
func (j *restoreStagingJanitor) startOn(dataPath string) {
	j.start.Do(func() {
		j.dataPath = dataPath
		enterrors.GoWrapper(j.loop, j.logger)
	})
}

// shutdown stops the janitor and waits for the current run to end.
func (j *restoreStagingJanitor) shutdown(ctx context.Context) error {
	j.cancel()
	j.start.Do(func() { close(j.done) })
	select {
	case <-j.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("restore staging janitor: %w", ctx.Err())
	}
}

func (j *restoreStagingJanitor) loop() {
	defer close(j.done)
	j.runOnce(j.ctx)
	ticks, stop := j.newTicker(j.interval)
	defer stop()
	for {
		select {
		case <-j.ctx.Done():
			return
		case <-ticks:
			j.runOnce(j.ctx)
		}
	}
}

// runOnce checks every class staging dir once, then drops sidecars no remaining dir references.
func (j *restoreStagingJanitor) runOnce(ctx context.Context) {
	tempDir := filepath.Join(j.dataPath, TempDirectory)
	runStart := j.now()
	inFlightAtStart := j.inFlight()
	j.recoverDeadCoordinators(ctx, tempDir, runStart)
	removeStagingTombstones(tempDir, j.logger)
	entries, err := os.ReadDir(tempDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			j.logger.WithField("path", tempDir).Warnf("list restore staging dir %s: %v", tempDir, err)
		}
		return
	}
	proof := newStagingProof(j.prover, nil, nil)
	finished := map[string]string{} // marker to why its attempt may not have finished, once per run
	referenced := map[string]struct{}{}
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		if isStagingTombstone(e.Name()) {
			continue
		}
		if !e.IsDir() || e.Name() == stagingSidecarDir || e.Name() == coordinatingDir {
			continue
		}
		if marker := j.reclaim(ctx, tempDir, filepath.Join(tempDir, e.Name()), proof, finished); marker != "" {
			referenced[marker] = struct{}{}
		}
	}
	if ctx.Err() != nil {
		return
	}
	j.collectSidecars(tempDir, referenced, runStart, inFlightAtStart)
}

// reclaim removes dir when it is proven dead and returns the marker of a dir it kept.
func (j *restoreStagingJanitor) reclaim(ctx context.Context, tempDir, dir string, proof *stagingProof, finished map[string]string) string {
	raw, err := os.ReadFile(filepath.Join(dir, stagingMarkerFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			j.keep(dir, "", "", "no staging marker, staged by an older version")
		} else {
			j.keep(dir, "", "", fmt.Sprintf("read staging marker: %v", err))
		}
		return ""
	}
	marker := string(raw)
	if !validAttemptID(marker) {
		j.keep(dir, marker, "", "invalid staging marker")
		return marker
	}
	if marker == j.inFlight() {
		return marker
	}
	sc, err := readAttemptSidecar(tempDir, marker)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			j.keep(dir, marker, "", "no attempt sidecar, staged by an older version")
		} else {
			j.keep(dir, marker, "", fmt.Sprintf("read attempt sidecar: %v", err))
		}
		return marker
	}
	reason, checked := finished[marker]
	if !checked {
		reason = attemptFinished(ctx, j.backends, tempDir, sc, marker, j.coordAttempt.get())
		finished[marker] = reason
	}
	if reason != "" {
		j.keep(dir, marker, sc.BackupID, reason)
		return marker
	}
	if err := proof.prove(ctx); err != nil {
		j.keep(dir, marker, sc.BackupID, fmt.Sprintf("cannot prove no committed restore still needs it: %v", err))
		return marker
	}
	if j.afterProof != nil {
		j.afterProof()
	}
	return j.removeIfStill(dir, marker, sc.BackupID)
}

// recoverDeadCoordinators writes the finished object of attempts this node coordinated in a process that is gone, then drops their records.
func (j *restoreStagingJanitor) recoverDeadCoordinators(ctx context.Context, tempDir string, runStart time.Time) {
	dir := filepath.Join(tempDir, coordinatingDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			j.logger.WithField("path", dir).Warnf("list restore coordinating records in %s: %v", dir, err)
		}
		return
	}
	coordInFlight := j.coordAttempt.get()
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		p := filepath.Join(dir, e.Name())
		id, isRecord := strings.CutSuffix(e.Name(), sidecarExt)
		if !isRecord || !validAttemptID(id) {
			// a temp file older than the grace is never under an atomic write any more
			if info, err := e.Info(); err == nil && info.Mode().IsRegular() && info.ModTime().Before(runStart.Add(-sidecarGCGrace)) {
				if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
					j.logger.WithField("path", p).Warnf("remove %s: %v", p, err)
				}
			}
			continue
		}
		rec, err := readCoordinatingRecord(tempDir, id)
		if err != nil {
			j.logger.WithField("path", p).Warnf("keep restore coordinating record %s: %v", p, err)
			continue
		}
		if !coordinatorGone(rec, id, coordInFlight) {
			continue
		}
		logger := j.logger.WithFields(logrus.Fields{"path": p, "attempt_id": id, "backup_id": rec.BackupID})
		_, found, err := getAttemptFinished(ctx, j.backends, rec.Backend, rec.BackupID, rec.Bucket, rec.Path, id)
		if err != nil {
			logger.Warnf("keep restore coordinating record %s, retry next run: %v", p, err)
			continue
		}
		if !found {
			if err := putAttemptFinished(ctx, j.backends, rec.Backend, rec.BackupID, rec.Bucket, rec.Path, attemptFinishedRecord{
				AttemptID: id, Status: backup.Failed, FinishedAt: time.Now().UTC(), Coordinator: j.node,
			}); err != nil {
				logger.Warnf("keep restore coordinating record %s, retry next run: %v", p, err)
				continue
			}
		}
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Warnf("remove restore coordinating record %s: %v", p, err)
			continue
		}
		logger.Infof("recorded restore attempt %s of a coordinator that is gone as finished", id)
	}
}

func (j *restoreStagingJanitor) removeIfStill(dir, marker, backupID string) string {
	tomb, kept := j.tombstoneIfStill(dir, marker, backupID)
	if kept != "" || tomb == "" {
		return kept
	}
	if j.afterTombstone != nil {
		j.afterTombstone(tomb)
	}
	logger := j.logger.WithFields(logrus.Fields{"path": dir, "attempt_id": marker, "backup_id": backupID})
	removeTombstone(tomb, logger)
	logger.Infof("removed restore staging dir %s of ended restore attempt %s", dir, marker)
	return ""
}

// tombstoneIfStill re-checks the marker under stagingMu and renames dir to a tombstone; it returns the marker of a dir it kept.
func (j *restoreStagingJanitor) tombstoneIfStill(dir, marker, backupID string) (tomb, kept string) {
	j.stagingMu.Lock()
	defer j.stagingMu.Unlock()
	raw, err := os.ReadFile(filepath.Join(dir, stagingMarkerFile))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return "", ""
	case err != nil:
		j.keep(dir, marker, backupID, fmt.Sprintf("re-read staging marker: %v", err))
		return "", marker
	case string(raw) != marker:
		j.keep(dir, string(raw), backupID, fmt.Sprintf("staging marker changed from %q", marker))
		return "", string(raw)
	case j.inFlight() == marker:
		return "", marker
	}
	tomb, err = tombstoneStaging(dir)
	if err != nil {
		j.keep(dir, marker, backupID, fmt.Sprintf("remove: %v", err))
		return "", marker
	}
	return tomb, ""
}

func (j *restoreStagingJanitor) keep(dir, marker, backupID, reason string) {
	j.logger.WithFields(logrus.Fields{
		"path":       dir,
		"attempt_id": marker,
		"backup_id":  backupID,
	}).Warnf("keep restore staging dir %s: %s", dir, reason)
}

// collectSidecars removes sidecars no kept dir references; an attempt in flight at either sample, or one started during this run, keeps its sidecar.
func (j *restoreStagingJanitor) collectSidecars(tempDir string, referenced map[string]struct{}, runStart time.Time, inFlightAtStart string) {
	dir := filepath.Join(tempDir, stagingSidecarDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			j.logger.WithField("path", dir).Warnf("list restore attempt sidecars in %s: %v", dir, err)
		}
		return
	}
	inFlightNow := j.inFlight()
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() || !info.ModTime().Before(runStart.Add(-sidecarGCGrace)) {
			continue
		}
		id, isSidecar := strings.CutSuffix(e.Name(), sidecarExt)
		if isSidecar && validAttemptID(id) {
			if _, ok := referenced[id]; ok || id == inFlightAtStart || id == inFlightNow {
				continue
			}
		} else if inFlightAtStart != "" || inFlightNow != "" {
			continue
		}
		p := filepath.Join(dir, e.Name())
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			j.logger.WithField("path", p).Warnf("remove restore attempt sidecar %s: %v", p, err)
		}
	}
}
