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

package db

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/schema"
)

// cleanupRootPathOnStartup removes staging/marker dirs left behind by a
// crash. The in-memory state that tracks these is rebuilt from scratch on
// startup, so any matching dir on disk is by definition orphan.
func cleanupRootPathOnStartup(rootPath string, logger logrus.FieldLogger) error {
	entries, err := os.ReadDir(rootPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // initial startup
		}
		return err
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		switch {
		case strings.HasPrefix(name, backup.DeleteMarker):
			if err := os.RemoveAll(filepath.Join(rootPath, name)); err != nil {
				return err
			}
			logger.WithFields(logrus.Fields{
				"action":     "startup",
				"directory":  name,
				"index_path": filepath.Join(rootPath, name),
				"index":      name[len(backup.DeleteMarker):],
			}).Info("removed partially deleted index directory: " + name + " Did Weaviate crash?")

		case strings.HasPrefix(name, backup.BackupStagingPrefix):
			if err := os.RemoveAll(filepath.Join(rootPath, name)); err != nil {
				return err
			}
			logger.WithFields(logrus.Fields{
				"action":    "startup",
				"directory": name,
			}).Info("removed orphaned backup staging directory")

		case strings.HasPrefix(name, replicaStagingPrefix):
			// Hardlinks inside pin compaction reclamation until we remove the dir.
			if err := os.RemoveAll(filepath.Join(rootPath, name)); err != nil {
				return err
			}
			logger.WithFields(logrus.Fields{
				"action":    "startup",
				"directory": name,
			}).Info("removed orphaned replica staging directory")
		}
	}

	return nil
}

// warnUnownedIndexDirs logs every root directory that holds shard data but is
// not the index directory of any of classes. Nothing is modified.
func (db *DB) warnUnownedIndexDirs(classes []string) {
	root := db.config.RootPath
	entries, err := os.ReadDir(root)
	if err != nil {
		if !os.IsNotExist(err) {
			db.logger.WithField("action", "startup").
				Warnf("could not scan %q for unowned index directories: %v", root, err)
		}
		return
	}

	owned := make(map[string]struct{}, len(classes))
	for _, c := range classes {
		owned[indexID(schema.ClassName(c))] = struct{}{}
	}

	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
			strings.HasPrefix(name, backup.DeleteMarker) ||
			strings.HasPrefix(name, backup.BackupStagingPrefix) ||
			strings.HasPrefix(name, replicaStagingPrefix) ||
			strings.HasSuffix(name, asyncDeleteSuffix) {
			continue
		}
		if _, ok := owned[name]; ok {
			continue
		}
		path := filepath.Join(root, name)
		if !hasShardStore(path) {
			continue
		}
		db.logger.WithFields(logrus.Fields{
			"action":    "startup",
			"directory": name,
			"path":      path,
		}).Warnf("directory %q holds shard data that no collection in the schema owns and will not be served; "+
			"a collection created later whose lowercased name is %q would open it", name, name)
	}
}
