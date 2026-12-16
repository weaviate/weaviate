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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

func TestHasPreRaftSchema(t *testing.T) {
	var (
		keyConfig = []byte{1, 0}
		keyMeta   = []byte{5, 0}
	)
	tests := []struct {
		name    string
		write   func(tx *bolt.Tx) error // nil: no schema.db
		empty   bool                    // a zero-length schema.db
		want    bool
		wantErr bool
	}{
		{name: "no schema.db"},
		{name: "zero-length schema.db", empty: true},
		{name: "no schema bucket", write: func(tx *bolt.Tx) error { return nil }},
		{
			name: "bucket with config only, as v1.25+ creates it",
			write: func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil {
					return err
				}
				return b.Put(keyConfig, []byte(`{"Version":2}`))
			},
		},
		{
			name: "per-class layout with a class",
			write: func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil {
					return err
				}
				if err := b.Put(keyConfig, []byte(`{"Version":2}`)); err != nil {
					return err
				}
				cls, err := b.CreateBucket(append([]byte{eTypeClass}, "Article"...))
				if err != nil {
					return err
				}
				return cls.Put(keyMeta, []byte(`{"class":"Article"}`))
			},
			want: true,
		},
		{
			name: "single-key layout with a class",
			write: func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil {
					return err
				}
				return b.Put(schemaKey, []byte(`{"object":{"classes":[{"class":"Article"}]},"ShardingState":{}}`))
			},
			want: true,
		},
		{
			name: "single-key layout without classes",
			write: func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil {
					return err
				}
				return b.Put(schemaKey, []byte(`{"object":{"classes":[]}}`))
			},
		},
		{
			name: "single-key layout unparsable",
			write: func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil {
					return err
				}
				return b.Put(schemaKey, []byte(`{"object":`))
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if tt.empty {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "schema.db"), nil, 0o600))
			}
			if tt.write != nil {
				db, err := bolt.Open(filepath.Join(dir, "schema.db"), 0o600, nil)
				require.NoError(t, err)
				require.NoError(t, db.Update(tt.write))
				require.NoError(t, db.Close())
			}

			got, err := HasPreRaftSchema(dir)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}
