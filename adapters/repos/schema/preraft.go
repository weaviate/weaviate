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

package schema

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/sirupsen/logrus"
	bolt "go.etcd.io/bbolt"

	"github.com/weaviate/weaviate/entities/diskio"
)

var (
	schemaBucket = []byte("schema")
	// schemaKey held the whole schema as JSON until the per-class layout replaced it.
	schemaKey = []byte("schema")
)

// eTypeClass prefixes the bucket of each class in the per-class layout.
const eTypeClass byte = 2

// RetirePreRaftSchema renames dataPath/schema.db to schema.db.pre-raft, never
// over an earlier one. Without RAFT state it first reads the file: when the file
// holds classes it reports unmigrated and renames nothing. A failed rename is
// only logged.
func RetirePreRaftSchema(dataPath string, hasRaftState bool, logger logrus.FieldLogger) (unmigrated bool, err error) {
	path := filepath.Join(dataPath, "schema.db")
	if !hasRaftState {
		if found, err := hasClasses(path); err != nil || found {
			return found, err
		}
	}
	if renamed, err := rename(path); err != nil {
		logger.Warnf("rename %s, which RAFT replaced: %v", path, err)
	} else if renamed {
		logger.Infof("renamed %s, which RAFT replaced, to schema.db.pre-raft", path)
	}
	return false, nil
}

func rename(from string) (bool, error) {
	to := from + ".pre-raft"
	if exists, err := diskio.FileExists(from); err != nil || !exists {
		return false, err
	}
	if exists, err := diskio.FileExists(to); err != nil || exists {
		return false, err
	}
	return true, os.Rename(from, to)
}

func hasClasses(path string) (bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("stat %q: %w", path, err)
	}
	if info.Size() == 0 { // read-only bolt cannot open a file it never initialised
		return false, nil
	}

	db, err := bolt.Open(path, 0o600, &bolt.Options{ReadOnly: true, Timeout: 5 * time.Second})
	if err != nil {
		return false, fmt.Errorf("open %q: %w", path, err)
	}
	defer db.Close()

	found := false
	err = db.View(func(tx *bolt.Tx) error {
		root := tx.Bucket(schemaBucket)
		if root == nil {
			return nil
		}
		if data := root.Get(schemaKey); len(data) > 0 {
			var state struct {
				ObjectSchema *struct {
					Classes []json.RawMessage `json:"classes"`
				} `json:"object"`
			}
			if err := json.Unmarshal(data, &state); err != nil {
				return fmt.Errorf("parse schema: %w", err)
			}
			if state.ObjectSchema != nil && len(state.ObjectSchema.Classes) > 0 {
				found = true
				return nil
			}
		}
		c := root.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if k[0] == eTypeClass {
				found = true
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("read %q: %w", path, err)
	}
	return found, nil
}
