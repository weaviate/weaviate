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

// This is an external test package because the filesystem module imports usecases/backup.
package backup_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/moduletools"
	modstgfs "github.com/weaviate/weaviate/modules/backup-filesystem"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	ubak "github.com/weaviate/weaviate/usecases/backup"
	"github.com/weaviate/weaviate/usecases/license"
)

// newFilesystemScheduler builds a single-node scheduler over a real filesystem
// module whose backup root is an empty temp dir.
func newFilesystemScheduler(t *testing.T, authorizer *mocks.FakeAuthorizer, selector ubak.Selector) (*ubak.Scheduler, *test.Hook) {
	t.Setenv("BACKUP_FILESYSTEM_PATH", t.TempDir())
	t.Setenv("BACKUP_FILESYSTEM_ALLOWED_PATHS", "")
	params := moduletools.NewMockModuleInitParams(t)
	params.EXPECT().GetLogger().Return(logrus.New())
	params.EXPECT().GetDataPath().Return(t.TempDir())
	fs := modstgfs.New()
	require.NoError(t, fs.Init(context.Background(), params))

	backends := ubak.NewMockBackupBackendProvider(t)
	backends.EXPECT().BackupBackend(modstgfs.Name, mock.Anything).Return(fs, nil)
	nodes := ubak.NewMockNodeResolver(t)
	nodes.EXPECT().NodeCount().Return(1).Maybe()
	logger, logs := test.NewNullLogger()
	return ubak.NewScheduler(authorizer, nil, selector, func() license.Mode { return license.FeatureOff }, nil, nil, nil, backends, nodes, "", nil, nil, nil, nil, nil, logger), logs
}

// A create whose path leaves the backup root is refused before any node is asked to write.
func TestSchedulerCreateFilesystemBackupOutsideRoot(t *testing.T) {
	selector := ubak.NewMockSelector(t)
	selector.EXPECT().ListClasses(mock.Anything).Return([]string{"C"})
	selector.EXPECT().Backupable(mock.Anything, []string{"C"}).Return(nil)
	scheduler, _ := newFilesystemScheduler(t, mocks.NewMockAuthorizer(), selector)

	_, err := scheduler.Backup(context.Background(), nil, &ubak.BackupRequest{
		ID: "b1", Backend: modstgfs.Name, Include: []string{"C"}, Path: "/etc/x",
	})
	require.ErrorContains(t, err, "/etc/x")
	assert.True(t, errors.As(err, &backup.ErrUnprocessable{}), "want 422, got %v", err)
}

// A restore without include must not reveal to an unauthorized caller whether its path is allowed or holds a backup.
func TestSchedulerRestoreFilesystemPathAuthorization(t *testing.T) {
	errAuthzDown := errors.New("authorizer unavailable")
	tests := []struct {
		name    string
		path    string
		include []string
		exclude []string
		setup   func(*mocks.FakeAuthorizer)
		wantErr any
	}{
		{name: "denied caller, path outside every root", path: "/etc/x", setup: denyAll, wantErr: &authzerrors.Forbidden{}},
		{name: "denied caller, path inside the root", path: "sub", setup: denyAll, wantErr: &authzerrors.Forbidden{}},
		{name: "caller without the wildcard, exclude given", path: "sub", exclude: []string{"C"}, setup: denyWildcard, wantErr: &authzerrors.Forbidden{}},
		{name: "allowed caller, path outside every root", path: "/etc/x", wantErr: &backup.ErrUnprocessable{}},
		{name: "allowed caller, path inside the root", path: "sub", wantErr: &backup.ErrNotFound{}},
		{name: "caller allowed on the included class only", path: "sub", include: []string{"C"}, setup: denyWildcard, wantErr: &backup.ErrNotFound{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			if tt.setup != nil {
				tt.setup(authorizer)
			}
			scheduler, _ := newFilesystemScheduler(t, authorizer, ubak.NewMockSelector(t))

			_, err := scheduler.Restore(context.Background(), nil, &ubak.BackupRequest{
				ID: "b1", Backend: modstgfs.Name, Path: tt.path, Include: tt.include, Exclude: tt.exclude,
			}, false)
			require.ErrorAs(t, err, tt.wantErr)
			if errors.As(err, &authzerrors.Forbidden{}) {
				calls := authorizer.Calls()
				require.NotEmpty(t, calls)
				last := calls[len(calls)-1]
				assert.Equal(t, authorization.CREATE, last.Verb)
				assert.Equal(t, authorization.Backups(), last.Resources)
			}
		})
	}

	t.Run("authorizer failure is not reported as a missing backup", func(t *testing.T) {
		authorizer := mocks.NewMockAuthorizer()
		authorizer.SetErr(errAuthzDown)
		scheduler, _ := newFilesystemScheduler(t, authorizer, ubak.NewMockSelector(t))

		_, err := scheduler.Restore(context.Background(), nil, &ubak.BackupRequest{ID: "b1", Backend: modstgfs.Name, Path: "sub"}, false)
		require.ErrorContains(t, err, errAuthzDown.Error())
		assert.False(t, errors.As(err, &backup.ErrNotFound{}), "got %v", err)
		assert.False(t, errors.As(err, &authzerrors.Forbidden{}), "got %v", err)
	})

	t.Run("denial reads the same whether the backup exists or not", func(t *testing.T) {
		restore := func(t *testing.T, withDescriptor bool) error {
			authorizer := mocks.NewMockAuthorizer()
			denyAll(authorizer)
			scheduler, _ := newFilesystemScheduler(t, authorizer, ubak.NewMockSelector(t))
			if withDescriptor {
				desc, err := json.Marshal(backup.DistributedBackupDescriptor{
					ID: "b1", Status: backup.Success, Nodes: map[string]*backup.NodeDescriptor{"n1": {Classes: []string{"C"}}},
				})
				require.NoError(t, err)
				dir := filepath.Join(os.Getenv("BACKUP_FILESYSTEM_PATH"), "sub", "b1")
				require.NoError(t, os.MkdirAll(dir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(dir, ubak.GlobalBackupFile), desc, 0o644))
			}
			_, err := scheduler.Restore(context.Background(), nil, &ubak.BackupRequest{ID: "b1", Backend: modstgfs.Name, Path: "sub"}, false)
			require.ErrorAs(t, err, &authzerrors.Forbidden{})
			return err
		}
		assert.Equal(t, restore(t, false).Error(), restore(t, true).Error())
	})
}

// A refused path is a 422, not a 500, and is never logged as a backend read failure.
func TestSchedulerRestorationStatusFilesystemPathOutsideRoot(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(*mocks.FakeAuthorizer)
		wantErr any
	}{
		{name: "allowed caller", wantErr: &backup.ErrUnprocessable{}},
		{name: "denied caller", setup: denyAll, wantErr: &authzerrors.Forbidden{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			if tt.setup != nil {
				tt.setup(authorizer)
			}
			scheduler, logs := newFilesystemScheduler(t, authorizer, ubak.NewMockSelector(t))

			_, err := scheduler.RestorationStatus(context.Background(), nil, modstgfs.Name, "b1", "", "/etc/x")
			require.ErrorAs(t, err, tt.wantErr)
			for _, e := range logs.AllEntries() {
				assert.NotEqual(t, logrus.WarnLevel, e.Level, e.Message)
			}
		})
	}
}

// A cancel with a refused path is a 422 and aborts nothing, rather than a 204.
func TestSchedulerCancelFilesystemPathOutsideRoot(t *testing.T) {
	tests := []struct {
		name   string
		cancel func(s *ubak.Scheduler) error
	}{
		{name: "cancel backup", cancel: func(s *ubak.Scheduler) error {
			return s.Cancel(context.Background(), nil, modstgfs.Name, "b1", "", "/etc/x")
		}},
		{name: "cancel restore", cancel: func(s *ubak.Scheduler) error {
			return s.CancelRestore(context.Background(), nil, modstgfs.Name, "b1", "", "/etc/x")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheduler, _ := newFilesystemScheduler(t, mocks.NewMockAuthorizer(), ubak.NewMockSelector(t))

			require.ErrorAs(t, tt.cancel(scheduler), &backup.ErrUnprocessable{})
		})
	}
}

func denyAll(a *mocks.FakeAuthorizer) { a.SetErr(authzerrors.NewForbidden(nil, "create", "backups")) }

func denyWildcard(a *mocks.FakeAuthorizer) { a.Deny(authorization.Backups()...) }
