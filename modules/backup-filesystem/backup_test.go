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

package modstgfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/moduletools"
)

func TestBackend_StoreBackup(t *testing.T) {
	backupRelativePath := filepath.Join("./backups", "some", "nested", "dir")
	backupAbsolutePath := t.TempDir()

	ctx := context.Background()

	t.Run("fails init fs module with empty backup path", func(t *testing.T) {
		module := New()
		err := module.initBackupBackend(ctx, "")

		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "empty backup path provided")
	})

	t.Run("fails init fs module with relative backup path", func(t *testing.T) {
		module := New()
		err := module.initBackupBackend(ctx, backupRelativePath)

		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "relative backup path provided")
	})

	t.Run("inits backup module with absolute backup path", func(t *testing.T) {
		module := New()
		err := module.initBackupBackend(ctx, backupAbsolutePath)

		assert.Nil(t, err)

		_, err = os.Stat(backupAbsolutePath)
		assert.Nil(t, err)
	})
}

func TestInitAllowedPaths(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		want    []string
		wantErr bool
	}{
		{name: "empty allows only the backups path"},
		{name: "spaces and trailing comma are cleaned", env: " /mnt/a , /mnt/b/../c/ ,", want: []string{"/mnt/a", "/mnt/c"}},
		{name: "relative entry fails", env: "/mnt/a,mnt/b", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(backupsPathName, t.TempDir())
			t.Setenv(allowedPathsName, tt.env)
			params := moduletools.NewMockModuleInitParams(t)
			params.EXPECT().GetLogger().Return(logrus.New())
			params.EXPECT().GetDataPath().Return(t.TempDir())

			m := New()
			err := m.Init(context.Background(), params)
			if tt.wantErr {
				require.ErrorContains(t, err, allowedPathsName)
				return
			}
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want, m.allowedPaths)
		})
	}
}

func TestResolvePath(t *testing.T) {
	root := t.TempDir()
	allowed := filepath.Join(t.TempDir(), "allowed")
	outside := t.TempDir()

	tests := []struct {
		name         string
		backupsPath  string
		overridePath string
		wantPath     string
		wantErr      string
	}{
		{name: "empty override uses the root", backupsPath: root, wantPath: root},
		{name: "relative override stays inside the root", backupsPath: root, overridePath: "a/b", wantPath: filepath.Join(root, "a", "b")},
		{name: "relative override whose name starts with dots", backupsPath: root, overridePath: "..nightly", wantPath: filepath.Join(root, "..nightly")},
		{name: "relative override escapes the root", backupsPath: root, overridePath: "../x", wantErr: `"../x"`},
		{name: "relative override escapes through a subdir", backupsPath: root, overridePath: "a/../../x", wantErr: `"a/../../x"`},
		{name: "absolute override equal to the root", backupsPath: root, overridePath: root, wantPath: root},
		{name: "absolute override under the root", backupsPath: root, overridePath: root + "/a/./b", wantPath: filepath.Join(root, "a", "b")},
		{name: "absolute override dot-dot out of the root", backupsPath: root, overridePath: root + "/../x", wantErr: "/../x"},
		{name: "absolute override under an allowed root", backupsPath: root, overridePath: allowed + "/a", wantPath: filepath.Join(allowed, "a")},
		{name: "absolute override sharing a prefix with an allowed root", backupsPath: root, overridePath: allowed + "-x", wantErr: allowed + "-x"},
		{name: "absolute override outside every root", backupsPath: root, overridePath: outside, wantErr: outside},
		{name: "export backend trusts the override", overridePath: outside, wantPath: outside},
		{name: "export backend without override fails", wantErr: "backup path must not be empty"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &Module{backupsPath: tt.backupsPath, allowedPaths: []string{allowed}}
			p, err := m.resolvePath(tt.overridePath)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				if tt.backupsPath != "" {
					assert.True(t, errors.As(err, &backup.ErrUnprocessable{}), "want 422, got %v", err)
					assert.Equal(t, filepath.Join(tt.overridePath, "id"), m.HomeDir("id", "", tt.overridePath))
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantPath, p)
			assert.Equal(t, filepath.Join(tt.wantPath, "id"), m.HomeDir("id", "", tt.overridePath))
		})
	}
}

// stubReader yields payload and then fails with readErr, or ends cleanly when
// readErr is nil. It records the error Write signals back to the producer.
type stubReader struct {
	payload    *bytes.Reader
	readErr    error
	closedWith error
}

func (s *stubReader) Read(p []byte) (int, error) {
	if s.payload.Len() > 0 {
		return s.payload.Read(p)
	}
	if s.readErr != nil {
		return 0, s.readErr
	}
	return 0, io.EOF
}

func (s *stubReader) Close() error { return nil }

func (s *stubReader) CloseWithError(err error) error {
	s.closedWith = err
	return nil
}

func TestWriteStoresOnlyCompleteFiles(t *testing.T) {
	readErr := errors.New("scan failed")

	tests := []struct {
		name string
		// content already at the target path before the write, if any
		existing    string
		payload     string
		readErr     error
		wantContent string
		wantMissing bool
	}{
		{
			name:        "complete copy stores the file",
			payload:     "full-payload",
			wantContent: "full-payload",
		},
		{
			name:        "empty payload stores an empty file",
			wantContent: "",
		},
		{
			name:        "read failing mid-stream stores nothing",
			payload:     "truncated-par",
			readErr:     readErr,
			wantMissing: true,
		},
		{
			name:        "read failing before any byte stores nothing",
			readErr:     readErr,
			wantMissing: true,
		},
		{
			name:        "shorter rewrite leaves no trailing bytes",
			existing:    "a-much-longer-previous-payload",
			payload:     "short",
			wantContent: "short",
		},
		{
			name:        "failed rewrite keeps the existing file",
			existing:    "a-much-longer-previous-payload",
			payload:     "short",
			readErr:     readErr,
			wantContent: "a-much-longer-previous-payload",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			basePath := t.TempDir()
			backupPath := filepath.Join(basePath, "backup-1", "chunk-0")

			if tt.existing != "" {
				require.NoError(t, os.MkdirAll(filepath.Dir(backupPath), os.ModePerm))
				require.NoError(t, os.WriteFile(backupPath, []byte(tt.existing), os.ModePerm))
			}

			m := &Module{backupsPath: basePath, logger: logrus.New()}
			r := &stubReader{payload: bytes.NewReader([]byte(tt.payload)), readErr: tt.readErr}

			written, err := m.Write(context.Background(), "backup-1", "chunk-0", "", "", r)

			if tt.readErr != nil {
				require.ErrorIs(t, err, tt.readErr)
				require.ErrorIs(t, r.closedWith, tt.readErr)
			} else {
				require.NoError(t, err)
				require.NoError(t, r.closedWith)
			}
			// written counts bytes read off the producer, not bytes stored: on the
			// error path the copied bytes are discarded rather than kept.
			assert.Equal(t, int64(len(tt.payload)), written)

			content, err := os.ReadFile(backupPath)
			if tt.wantMissing {
				require.ErrorIs(t, err, os.ErrNotExist, "no file may be left behind")
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantContent, string(content))
			}

			_, err = os.Stat(backupPath + ".tmp")
			require.ErrorIs(t, err, os.ErrNotExist, "temp file must not survive the write")
		})
	}
}

type bufWriteCloser struct{ bytes.Buffer }

func (*bufWriteCloser) Close() error { return nil }

func TestObjectPathStaysInsideRoot(t *testing.T) {
	setup := func(t *testing.T) (string, *Module) {
		root := t.TempDir()
		backups := filepath.Join(root, "backups")
		require.NoError(t, os.MkdirAll(filepath.Join(root, "escape", "node1"), os.ModePerm))
		require.NoError(t, os.WriteFile(filepath.Join(root, "secret.tar"), []byte("secret"), os.ModePerm))
		require.NoError(t, os.WriteFile(filepath.Join(root, "escape", "node1", "chunk"), []byte("secret"), os.ModePerm))
		return root, &Module{backupsPath: backups, logger: logrus.New()}
	}
	reads := []struct{ name, backupID, key string }{
		{name: "key", backupID: "base/node1", key: "../../../secret.tar"},
		{name: "backup id", backupID: "../escape/node1", key: "chunk"},
		{name: "absolute key", backupID: "base/node1", key: "/secret.tar"},
		{name: "empty key", backupID: "base/node1", key: ""},
	}
	for _, tc := range reads {
		t.Run("read "+tc.name, func(t *testing.T) {
			_, m := setup(t)
			w := &bufWriteCloser{}
			_, err := m.Read(context.Background(), tc.backupID, tc.key, "", "", w)
			require.Error(t, err)
			assert.False(t, errors.As(err, &backup.ErrNotFound{}))
			assert.Zero(t, w.Len())

			got, err := m.GetObject(context.Background(), tc.backupID, tc.key, "", "")
			require.Error(t, err)
			assert.False(t, errors.As(err, &backup.ErrNotFound{}))
			assert.Empty(t, got)
		})
	}

	writes := []struct{ name, backupID, key string }{
		{name: "backup id", backupID: "../x", key: "k"},
		{name: "key", backupID: "id", key: "../../x"},
		{name: "nested key", backupID: "id", key: "Class/../../../x"},
	}
	for _, tc := range writes {
		t.Run("write "+tc.name, func(t *testing.T) {
			root, m := setup(t)
			_, err := m.Write(context.Background(), tc.backupID, tc.key, "", "",
				&stubReader{payload: bytes.NewReader([]byte("evil"))})
			require.Error(t, err)
			require.Error(t, m.PutObject(context.Background(), tc.backupID, tc.key, "", "", []byte("evil")))
			_, err = os.Stat(filepath.Join(root, "x"))
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}

	t.Run("canonical paths round-trip", func(t *testing.T) {
		_, m := setup(t)
		ctx := context.Background()
		_, err := m.Write(ctx, "id/node1", "Class/chunk-1", "", "", &stubReader{payload: bytes.NewReader([]byte("data"))})
		require.NoError(t, err)
		w := &bufWriteCloser{}
		_, err = m.Read(ctx, "id/node1", "Class/chunk-1", "", "", w)
		require.NoError(t, err)
		assert.Equal(t, "data", w.String())

		require.NoError(t, m.PutObject(ctx, "id/node1", "backup.json", "", "", []byte("{}")))
		got, err := m.GetObject(ctx, "id/node1", "backup.json", "", "")
		require.NoError(t, err)
		assert.Equal(t, "{}", string(got))

		_, err = m.GetObject(ctx, "id/node1", "missing.json", "", "")
		assert.True(t, errors.As(err, &backup.ErrNotFound{}))
	})
}
