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
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/usecases/config"
)

// recordingAttemptEnder stands in for *cluster.Raft; onDone runs inside the call, before it is recorded.
type recordingAttemptEnder struct {
	mu     sync.Mutex
	calls  []string
	err    error
	onDone func(attemptID string)
}

func (e *recordingAttemptEnder) RestoreAttemptDone(_ context.Context, attemptID string) error {
	if e.onDone != nil {
		e.onDone(attemptID)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, attemptID)
	return e.err
}

func (e *recordingAttemptEnder) recorded() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls)
}

type fakeHosts map[string]string

func (f fakeHosts) NodeHostname(node string) (string, bool) {
	h, ok := f[node]
	return h, ok
}

type janitorFixture struct {
	root   string
	m      *Handler
	j      *restoreAttemptJanitor
	client *fakeClient
	ender  *recordingAttemptEnder
	hook   *test.Hook
}

func newJanitorFixture(t *testing.T) *janitorFixture {
	t.Helper()
	f := &janitorFixture{root: t.TempDir(), m: createManager(nil, nil, nil, nil), client: &fakeClient{}, ender: &recordingAttemptEnder{}}
	f.j = f.m.newRestoreAttemptJanitor(f.root, f.client, fakeHosts{"N2": "host-n2"}, f.ender)
	logger, hook := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	f.j.logger, f.hook = logger, hook
	return f
}

func (f *janitorFixture) levels(level logrus.Level) int {
	n := 0
	for _, e := range f.hook.AllEntries() {
		if e.Level == level {
			n++
		}
	}
	return n
}

func TestRestoreAttemptJanitorSweep(t *testing.T) {
	askX := &StatusRequest{Method: OpRestoreAttempt, AttemptID: attemptX}
	foreign := []string{"Article", strings.ToUpper(attemptX), "Article" + releasedAttemptMark + "1"}
	tests := []struct {
		name        string
		coordinator string
		debris      []string
		slotHeld    bool
		cancelled   bool
		localOver   bool
		resp        *StatusResponse
		respErr     error
		enderErr    error
		wantDone    bool
		wantWarn    bool
		wantEntries []string
	}{
		{name: "slot held: kept without asking", coordinator: "N2", slotHeld: true, wantEntries: []string{attemptX}},
		{name: "coordinator still runs it: kept", coordinator: "N2", resp: &StatusResponse{}, wantEntries: []string{attemptX}},
		{name: "older coordinator: kept", coordinator: "N2", resp: &StatusResponse{Status: backup.Failed, Err: "unknown backup operation"}, wantWarn: true, wantEntries: []string{attemptX}},
		{name: "coordinator unreachable: kept", coordinator: "N2", respErr: errors.New("connection refused"), wantWarn: true, wantEntries: []string{attemptX}},
		{name: "coordinator does not resolve: kept", coordinator: "gone", wantWarn: true, wantEntries: []string{attemptX}},
		{name: "over: DONE proposed, dir left to its apply", coordinator: "N2", resp: &StatusResponse{AttemptOver: true}, wantDone: true, wantEntries: []string{attemptX}},
		{name: "DONE proposal fails: retried, warned once", coordinator: "N2", resp: &StatusResponse{AttemptOver: true}, enderErr: errors.New("leader unavailable"), wantDone: true, wantWarn: true, wantEntries: []string{attemptX}},
		{name: "local coordinator answers without RPC", coordinator: nodeName, localOver: true, wantDone: true, wantEntries: []string{attemptX}},
		{name: "debris without a record and released leftovers: removed", debris: []string{attemptX, attemptY + releasedAttemptMark + "00ff"}},
		{name: "shutdown: nothing touched", debris: []string{attemptX}, cancelled: true, wantEntries: []string{attemptX}},
		{name: "foreign names: untouched", debris: foreign, wantEntries: foreign},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newJanitorFixture(t)
			for _, d := range tt.debris {
				writeTestFile(t, filepath.Join(f.root, TempDirectory, attemptsDir, d, "Article", "seg"), "x")
			}
			if tt.debris == nil {
				require.NoError(t, writeAttemptRecord(attemptStagingDir(f.root, attemptX), attemptRecord{BackupID: "bak", Coordinator: tt.coordinator}))
			}
			if tt.slotHeld {
				require.Empty(t, f.m.restorer.lastOp.renew("bak", attemptX, "", "", ""))
			}
			f.m.SetCoordinatorCanceller(&recordingCanceller{over: tt.localOver})
			if tt.resp != nil || tt.respErr != nil {
				f.client.On("Status", mock.Anything, "host-n2", askX).Return(tt.resp, tt.respErr).Twice()
			}
			f.ender.err = tt.enderErr

			ctx, cancel := context.WithCancel(context.Background())
			if tt.cancelled {
				cancel()
			}
			f.j.sweep(ctx)
			assert.ElementsMatch(t, tt.wantEntries, attemptsEntries(t, f.root))
			f.j.sweep(ctx)
			cancel()

			f.client.AssertExpectations(t)
			if tt.wantDone {
				assert.Equal(t, []string{attemptX, attemptX}, f.ender.recorded())
			} else {
				assert.Empty(t, f.ender.recorded())
			}
			if assert.Equal(t, tt.wantWarn, f.levels(logrus.WarnLevel) == 1) && tt.wantWarn {
				assert.Equal(t, logrus.Fields{"attempt_id": attemptX, "backup_id": "bak", "coordinator": tt.coordinator}, f.hook.AllEntries()[0].Data)
			}
		})
	}
}

func TestOnStatusRestoreAttemptOver(t *testing.T) {
	tests := []struct {
		name     string
		slot     string
		ask      string
		unwired  bool
		wantOver bool
	}{
		{name: "slot holds the attempt", slot: attemptX, ask: attemptX},
		{name: "empty slot, e.g. after a restart", ask: attemptX, wantOver: true},
		{name: "invalid attempt id", ask: "not-a-uuid"},
		{name: "scheduler not wired yet", ask: attemptX, unwired: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := createManager(nil, nil, nil, nil)
			s := newFakeScheduler(nil).scheduler()
			if !tt.unwired {
				m.SetCoordinatorCanceller(s)
			}
			if tt.slot != "" {
				require.Empty(t, s.restorer.lastOp.renew("bak", tt.slot, "", "", ""))
			}

			resp := m.OnStatus(context.Background(), &StatusRequest{Method: OpRestoreAttempt, AttemptID: tt.ask})

			assert.Equal(t, tt.wantOver, resp.AttemptOver)
			assert.Empty(t, resp.Err)
		})
	}
}

func TestCoordinatorRestoreEndsTheAttempt(t *testing.T) {
	const backupID = "attempt-end"
	tests := []struct {
		name        string
		n2          backup.Status
		cancelled   bool
		wantStatus  backup.Status
		wantClasses int32
	}{
		{name: "success", n2: backup.Success, wantStatus: backup.Success, wantClasses: 1},
		{name: "a participant fails", n2: backup.Failed, wantStatus: backup.Failed},
		{name: "cancelled", n2: backup.Success, cancelled: true, wantStatus: backup.Cancelled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					any   = mock.Anything
					nodes = []string{"N1", "N2"}
					c     *coordinator
					seen  struct {
						classes int32
						slot    string
					}
				)
				fc := newFakeCoordinator(newFakeNodeResolver(nodes))
				fc.attemptEnder.onDone = func(string) {
					seen.classes, seen.slot = fc.schema.restoreClassCalls.Load(), c.lastOp.get().AttemptID
				}
				staging := mock.MatchedBy(func(r *Request) bool {
					return r.AttemptStaging && r.Coordinator == "coordinator-node" && r.AttemptID == attemptX
				})
				for _, n := range nodes {
					fc.client.On("CanCommit", any, n, staging).Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: maxBooking(false)}, nil)
					fc.client.On("Commit", any, n, any).Return(nil)
				}
				fc.client.On("Status", any, "N1", any).Return(&StatusResponse{Status: backup.Success}, nil)
				fc.client.On("Status", any, "N2", any).Return(&StatusResponse{Status: tt.n2, Err: string(tt.n2)}, nil).Run(func(mock.Arguments) {
					if tt.cancelled {
						fc.backend.Lock()
						defer fc.backend.Unlock()
						fc.backend.glMeta.Status = backup.Cancelled
					}
				})
				fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
				fc.backend.On("GetObject", any, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
				fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil)
				desc := &backup.DistributedBackupDescriptor{
					StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success, Version: Version, ServerVersion: config.ServerVersion,
					Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Class-A"}}, "N2": {Classes: []string{"Class-A"}}},
				}
				c = fc.coordinator()
				req := newReq([]string{}, "s3", "")
				req.AttemptID = attemptX

				require.NoError(t, c.Restore(context.Background(), coordStore{objectStore{fc.backend, backupID, "", "", ""}},
					&req, desc, []backup.ClassDescriptor{{Name: "Class-A"}}, rolesAndUsersBlobs{}))
				time.Sleep(time.Hour)
				synctest.Wait()

				assert.Empty(t, c.lastOp.get().Status)

				assert.Equal(t, tt.wantStatus, c.descriptor.Status)
				assert.Equal(t, []string{attemptX}, fc.attemptEnder.recorded())
				assert.Equal(t, tt.wantClasses, seen.classes)
				assert.Equal(t, tt.wantClasses, fc.schema.restoreClassCalls.Load())
				if tt.wantClasses > 0 {
					assert.Equal(t, attemptX, fc.schema.lastAttemptID)
				}
				assert.Equal(t, attemptX, seen.slot)
			})
		})
	}
}
