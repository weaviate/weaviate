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

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

func TestHasClasses(t *testing.T) {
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

			got, err := hasClasses(filepath.Join(dir, "schema.db"))
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestRetirePreRaftSchema(t *testing.T) {
	writeText := func(name, content string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
		}
	}
	writeBolt := func(withClass bool) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			db, err := bolt.Open(filepath.Join(dir, "schema.db"), 0o600, nil)
			require.NoError(t, err)
			require.NoError(t, db.Update(func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket(schemaBucket)
				if err != nil || !withClass {
					return err
				}
				_, err = b.CreateBucket(append([]byte{eTypeClass}, "Article"...))
				return err
			}))
			require.NoError(t, db.Close())
		}
	}

	tests := []struct {
		name           string
		hasRaftState   bool
		setup          []func(t *testing.T, dir string)
		wantUnmigrated bool
		wantErr        bool
		wantFiles      []string
		wantContent    map[string]string
	}{
		{name: "RAFT state, no schema.db", hasRaftState: true},
		{
			name:         "RAFT state, schema.db is renamed unread",
			hasRaftState: true,
			setup:        []func(*testing.T, string){writeText("schema.db", "v1.24")},
			wantFiles:    []string{"schema.db.pre-raft"},
			wantContent:  map[string]string{"schema.db.pre-raft": "v1.24"},
		},
		{
			name:         "RAFT state, an earlier schema.db.pre-raft is never overwritten",
			hasRaftState: true,
			setup:        []func(*testing.T, string){writeText("schema.db", "v1.41"), writeText("schema.db.pre-raft", "v1.24")},
			wantFiles:    []string{"schema.db", "schema.db.pre-raft"},
			wantContent:  map[string]string{"schema.db": "v1.41", "schema.db.pre-raft": "v1.24"},
		},
		{
			name:           "no RAFT state, schema.db with classes stays",
			setup:          []func(*testing.T, string){writeBolt(true)},
			wantUnmigrated: true,
			wantFiles:      []string{"schema.db"},
		},
		{
			name:      "no RAFT state, schema.db without classes is renamed",
			setup:     []func(*testing.T, string){writeBolt(false)},
			wantFiles: []string{"schema.db.pre-raft"},
		},
		{
			name:      "no RAFT state, unreadable schema.db stays",
			setup:     []func(*testing.T, string){writeText("schema.db", "not bolt")},
			wantErr:   true,
			wantFiles: []string{"schema.db"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, setup := range tt.setup {
				setup(t, dir)
			}
			logger, _ := logrustest.NewNullLogger()

			unmigrated, err := RetirePreRaftSchema(dir, tt.hasRaftState, logger)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantUnmigrated, unmigrated)

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			var files []string
			for _, e := range entries {
				files = append(files, e.Name())
			}
			require.ElementsMatch(t, tt.wantFiles, files)
			for name, want := range tt.wantContent {
				got, err := os.ReadFile(filepath.Join(dir, name))
				require.NoError(t, err)
				require.Equal(t, want, string(got))
			}
		})
	}
}
