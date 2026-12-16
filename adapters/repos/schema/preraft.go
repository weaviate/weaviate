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

	bolt "go.etcd.io/bbolt"
)

var (
	schemaBucket = []byte("schema")
	// schemaKey held the whole schema as JSON until the per-class layout replaced it.
	schemaKey = []byte("schema")
)

// eTypeClass prefixes the bucket of each class in the per-class layout.
const eTypeClass byte = 2

// HasPreRaftSchema reports whether dataPath/schema.db holds any class.
func HasPreRaftSchema(dataPath string) (bool, error) {
	path := filepath.Join(dataPath, "schema.db")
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
