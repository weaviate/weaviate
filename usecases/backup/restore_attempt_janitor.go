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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/cluster"
)

const (
	_RestoreAttemptSweepPeriod  = 30 * time.Second
	_TimeoutRestoreAttemptQuery = 10 * time.Second
)

// errAttemptRunning means the coordinator still runs the attempt, the normal state of a participant that finished staging first.
var errAttemptRunning = errors.New("coordinator still runs the attempt")

// restoreAttemptJanitor reclaims attempt staging whose RESTORE_ATTEMPT_DONE was never proposed or never applied here:
// a crashed participant or coordinator, a failed proposal or a snapshot install that skipped the entry.
type restoreAttemptJanitor struct {
	root     string
	node     string
	restorer *restorer
	local    func(ctx context.Context, req *StatusRequest) *StatusResponse
	client   client
	hosts    cluster.HostnameResolver
	ender    restoreAttemptEnder
	logger   logrus.FieldLogger
	// warned holds attempts already warned about; only the sweeping goroutine touches it.
	warned map[string]struct{}
}

// StartRestoreAttemptJanitor sweeps the restore attempts under dataPath at once and then periodically until ctx ends.
func (m *Handler) StartRestoreAttemptJanitor(ctx context.Context, dataPath string, client client,
	hosts cluster.HostnameResolver, ender restoreAttemptEnder,
) {
	j := m.newRestoreAttemptJanitor(dataPath, client, hosts, ender)
	enterrors.GoWrapper(func() { j.run(ctx) }, m.logger)
}

func (m *Handler) newRestoreAttemptJanitor(dataPath string, client client,
	hosts cluster.HostnameResolver, ender restoreAttemptEnder,
) *restoreAttemptJanitor {
	return &restoreAttemptJanitor{
		root:     dataPath,
		node:     m.node,
		restorer: m.restorer,
		local:    m.OnStatus,
		client:   client,
		hosts:    hosts,
		ender:    ender,
		logger:   m.logger.WithField("action", "restore_attempt_janitor"),
		warned:   map[string]struct{}{},
	}
}

func (j *restoreAttemptJanitor) run(ctx context.Context) {
	t := time.NewTicker(_RestoreAttemptSweepPeriod)
	defer t.Stop()
	for {
		j.sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (j *restoreAttemptJanitor) sweep(ctx context.Context) {
	dir := filepath.Join(j.root, TempDirectory, attemptsDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			j.logger.WithField("path", dir).Warnf("read restore attempts: %v", err)
		}
		return
	}
	for _, e := range entries {
		if ctx.Err() != nil {
			return
		}
		name, p := e.Name(), filepath.Join(dir, e.Name())
		if id, _, released := strings.Cut(name, releasedAttemptMark); released && validAttemptID(id) {
			j.remove(p)
			continue
		}
		if validAttemptID(name) {
			j.sweepAttempt(ctx, p, name)
		}
	}
}

func (j *restoreAttemptJanitor) sweepAttempt(ctx context.Context, dir, id string) {
	rec, doomed, skip, err := j.claim(dir, id)
	if doomed != "" {
		j.remove(doomed)
	}
	if skip {
		return
	}
	if err == nil {
		err = j.end(ctx, id, rec.Coordinator)
	}
	if err == nil {
		return
	}
	l := j.logger.WithFields(logrus.Fields{"attempt_id": id, "backup_id": rec.BackupID, "coordinator": rec.Coordinator})
	if _, warned := j.warned[id]; warned || errors.Is(err, errAttemptRunning) {
		l.Debugf("keep restore attempt staging %s: %v", dir, err)
		return
	}
	j.warned[id] = struct{}{}
	l.Warnf("keep restore attempt staging %s: %v", dir, err)
}

// claim reads, under attemptsMu, the record of an attempt the local slot no longer holds; debris without a record is renamed to doomed and skipped.
func (j *restoreAttemptJanitor) claim(dir, id string) (rec attemptRecord, doomed string, skip bool, err error) {
	j.restorer.attemptsMu.Lock()
	defer j.restorer.attemptsMu.Unlock()
	if j.restorer.lastOp.get().AttemptID == id {
		return rec, "", true, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, attemptFile))
	if errors.Is(err, fs.ErrNotExist) {
		doomed = releasedAttemptDir(dir)
		if err := os.Rename(dir, doomed); err != nil {
			j.logger.WithField("path", dir).Warnf("release restore attempt debris: %v", err)
			return rec, "", true, nil
		}
		return rec, doomed, true, nil
	}
	if err != nil {
		return rec, "", false, fmt.Errorf("read attempt record: %w", err)
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, "", false, fmt.Errorf("decode attempt record: %w", err)
	}
	return rec, "", false, nil
}

// end proposes the attempt's end once its coordinator reports it over; only an explicit answer counts,
// since a partitioned coordinator may still propose the attempt's RESTORE_CLASS entries.
func (j *restoreAttemptJanitor) end(ctx context.Context, id, coordinator string) error {
	qctx, cancel := context.WithTimeout(ctx, _TimeoutRestoreAttemptQuery)
	defer cancel()
	req := &StatusRequest{Method: OpRestoreAttempt, AttemptID: id}
	var resp *StatusResponse
	if coordinator == j.node {
		resp = j.local(qctx, req)
	} else {
		host, ok := j.hosts.NodeHostname(coordinator)
		if !ok {
			return fmt.Errorf("coordinator %q does not resolve", coordinator)
		}
		var err error
		if resp, err = j.client.Status(qctx, host, req); err != nil {
			return fmt.Errorf("ask coordinator: %w", err)
		}
	}
	if !resp.AttemptOver {
		if resp.Err != "" {
			return fmt.Errorf("coordinator cannot answer: %s", resp.Err)
		}
		return errAttemptRunning
	}
	dctx, dcancel := context.WithTimeout(ctx, _TimeoutRestoreAttemptDone)
	defer dcancel()
	if err := j.ender.RestoreAttemptDone(dctx, id); err != nil {
		return fmt.Errorf("propose attempt end: %w", err)
	}
	return nil
}

func (j *restoreAttemptJanitor) remove(p string) {
	if err := os.RemoveAll(p); err != nil {
		j.logger.WithField("path", p).Warnf("remove released restore attempt staging: %v", err)
	}
}
