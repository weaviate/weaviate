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
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/moduletools"
	ubak "github.com/weaviate/weaviate/usecases/backup"
)

const (
	Name            = "backup-filesystem"
	AltName1        = "filesystem"
	backupsPathName = "BACKUP_FILESYSTEM_PATH"
	// allowedPathsName lists directories besides BACKUP_FILESYSTEM_PATH that a
	// request's absolute backup path may point into.
	allowedPathsName = "BACKUP_FILESYSTEM_ALLOWED_PATHS"
)

type Module struct {
	logger        logrus.FieldLogger
	dataPath      string // path to the current (operational) data
	backupsPath   string // complete(?) path to the directory that holds all the backups
	allowedPaths  []string
	exportBackend *Module // export-only backend: no default bucket or path; the scheduler supplies both
}

func New() *Module {
	return &Module{}
}

func (m *Module) Name() string {
	return Name
}

func (m *Module) IsExternal() bool {
	return false
}

func (m *Module) AltNames() []string {
	return []string{AltName1}
}

func (m *Module) Type() modulecapabilities.ModuleType {
	return modulecapabilities.Backup
}

func (m *Module) Init(ctx context.Context,
	params moduletools.ModuleInitParams,
) error {
	m.logger = params.GetLogger()
	m.dataPath = params.GetDataPath()
	backupsPath := os.Getenv(backupsPathName)
	if err := m.initBackupBackend(ctx, backupsPath); err != nil {
		return fmt.Errorf("init backup backend: %w", err)
	}
	allowedPaths, err := parseAllowedPaths(os.Getenv(allowedPathsName))
	if err != nil {
		return fmt.Errorf("init backup backend: %w", err)
	}
	m.allowedPaths = allowedPaths

	// Create a separate export backend with no default bucket or path.
	// The export scheduler supplies both via EXPORT_DEFAULT_BUCKET
	// and EXPORT_DEFAULT_PATH.
	m.exportBackend = &Module{
		logger:   m.logger,
		dataPath: m.dataPath,
	}

	return nil
}

// HomeDir returns backupID's directory under the one resolvePath picks for
// overridePath, or under a refused overridePath, since no file is written there.
func (m *Module) HomeDir(backupID, overrideBucket, overridePath string) string {
	dir, err := m.resolvePath(overridePath)
	if err != nil {
		dir = overridePath
	}
	return m.makeBackupDirPath(dir, backupID)
}

func (m *Module) AllBackups(ctx context.Context) ([]*backup.DistributedBackupDescriptor, error) {
	backups, err := os.ReadDir(m.backupsPath)
	if err != nil {
		return nil, fmt.Errorf("open backups path: %w", err)
	}

	var keys []string
	for _, bak := range backups {
		if !bak.IsDir() {
			continue
		}
		fileName := path.Join(m.backupsPath, bak.Name(), ubak.GlobalBackupFile)
		if _, err := os.Stat(fileName); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("stat backup file %q: %w", fileName, err)
			}
			continue
		}
		keys = append(keys, fileName)
	}

	return ubak.FetchBackupDescriptors(ctx, m.logger, keys, func(_ context.Context, key string) ([]byte, error) {
		return os.ReadFile(key)
	})
}

func (m *Module) MetaInfo() (map[string]interface{}, error) {
	metaInfo := make(map[string]interface{})
	metaInfo["backupsPath"] = m.backupsPath
	return metaInfo, nil
}

func (m *Module) makeBackupDirPath(path, id string) string {
	return filepath.Join(path, id)
}

// ExportBackend returns the export-specific backend. It has no default
// bucket or path; the export scheduler supplies both via
// EXPORT_DEFAULT_BUCKET and EXPORT_DEFAULT_PATH.
func (m *Module) ExportBackend() modulecapabilities.BackupBackend {
	return m.exportBackend
}

// verify we implement the modules.Module interface
var (
	_ = modulecapabilities.Module(New())
	_ = modulecapabilities.BackupBackend(New())
	_ = modulecapabilities.MetaProvider(New())
	_ = modulecapabilities.ExportBackendProvider(New())
)
