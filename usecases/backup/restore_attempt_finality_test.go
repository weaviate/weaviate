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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
)

// TestCoordinatorGone pins which coordinating records belong to a coordinator that can submit nothing more.
func TestCoordinatorGone(t *testing.T) {
	tests := []struct {
		name    string
		process string
		coord   func() string
		want    bool
	}{
		{name: "another process", process: "an-earlier-process", coord: func() string { return "a1" }, want: true},
		{name: "another process, unwired", process: "an-earlier-process", want: true},
		{name: "this process running it", process: processIncarnation, coord: func() string { return "a1" }},
		{name: "this process running another attempt", process: processIncarnation, coord: func() string { return "a2" }, want: true},
		{name: "this process idle", process: processIncarnation, coord: func() string { return "" }, want: true},
		{name: "this process, unwired", process: processIncarnation},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, coordinatorGone(coordinatingRecord{Process: tc.process}, "a1", tc.coord))
		})
	}
}

// TestGetAttemptFinished pins that a missing finished object is told apart from a failed read.
func TestGetAttemptFinished(t *testing.T) {
	good, err := json.Marshal(attemptFinishedRecord{AttemptID: "a1", Status: backup.Success})
	require.NoError(t, err)
	tests := []struct {
		name      string
		raw       []byte
		err       error
		wantFound bool
		wantErr   bool
	}{
		{name: "found", raw: good, wantFound: true},
		{name: "not found", err: backup.NewErrNotFound(errors.New("missing"))},
		{name: "wrapped not found", err: errors.Join(errors.New("ctx"), backup.NewErrNotFound(errors.New("missing")))},
		{name: "read error", err: errors.New("timeout"), wantErr: true},
		{name: "internal error", err: backup.NewErrInternal(errors.New("disk")), wantErr: true},
		{name: "corrupt object", raw: []byte("{"), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := modulecapabilities.NewMockBackupBackend(t)
			b.EXPECT().GetObject(mock.Anything, "b1", restoreAttemptKey("a1"), "bkt", "pfx").Return(tc.raw, tc.err)

			rec, found, err := getAttemptFinished(context.Background(), &fakeBackupBackendProvider{backend: b}, "s3", "b1", "bkt", "pfx", "a1")

			require.Equal(t, tc.wantFound, found)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.wantFound {
				require.Equal(t, "a1", rec.AttemptID)
			}
		})
	}
}

// TestRestoreAttemptKey pins the per-attempt object key under the backup's location.
func TestRestoreAttemptKey(t *testing.T) {
	require.Equal(t, "restore_attempts/a1.json", restoreAttemptKey("a1"))
}

// TestHandlerSharesRestoreCoordinatorAttempt pins that the coordinator attempt reaches both the participant proof and the janitor.
func TestHandlerSharesRestoreCoordinatorAttempt(t *testing.T) {
	m := createManager(nil, nil, newFakeBackend(), nil)
	require.Nil(t, m.janitor.coordAttempt.get())

	m.SetRestoreCoordinatorAttempt(func() string { return "a7" })

	require.Equal(t, "a7", m.janitor.coordAttempt.get()())
	require.Equal(t, "a7", m.restorer.coordAttempt.get()())
}

// TestSchedulerRestoreCoordinatorAttempt pins that the scheduler reports the attempt holding its restore slot.
func TestSchedulerRestoreCoordinatorAttempt(t *testing.T) {
	s := newFakeScheduler(nil).scheduler()
	require.Empty(t, s.RestoreCoordinatorAttempt())
	require.Empty(t, s.restorer.lastOp.renew("b1", "a1", "p", "", ""))
	require.Equal(t, "a1", s.RestoreCoordinatorAttempt())
	s.restorer.lastOp.reset()
	require.Empty(t, s.RestoreCoordinatorAttempt())
}
