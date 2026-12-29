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
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/schema"
)

func TestEnsureShardDir(t *testing.T) {
	tests := []struct {
		name      string
		shardName string
		wantErr   bool
	}{
		{name: "plain shard", shardName: "abc123"},
		{name: "tenant name", shardName: "tenant-A_1"},
		{name: "empty", shardName: "", wantErr: true},
		{name: "dot", shardName: ".", wantErr: true},
		{name: "dot dot", shardName: "..", wantErr: true},
		{name: "parent traversal", shardName: "../escape", wantErr: true},
		{name: "nested", shardName: "a/b", wantErr: true},
		{name: "absolute", shardName: "/tmp/escape", wantErr: true},
		{name: "trailing slash", shardName: "abc/", wantErr: true},
		{name: "root", shardName: "/", wantErr: true},
		{name: "recovery folder", shardName: "abc.recovering", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			idx := &Index{Config: IndexConfig{RootPath: root, ClassName: schema.ClassName("Paragraph")}}

			err := idx.ensureShardDir(tt.shardName)

			if tt.wantErr {
				require.Error(t, err)
				entries, rerr := os.ReadDir(root)
				require.NoError(t, rerr)
				require.Empty(t, entries)
				return
			}
			require.NoError(t, err)
			fi, err := os.Stat(filepath.Join(root, "paragraph", tt.shardName))
			require.NoError(t, err)
			require.True(t, fi.IsDir())
		})
	}
}

func TestRefusesShardNameOutsideIndex(t *testing.T) {
	const className, shardName = "ShardNameOutsideIndex", "../planted/shard1"

	for name, call := range map[string]func(context.Context, *DB, *Index) error{
		"replicated write": func(ctx context.Context, db *DB, _ *Index) error {
			resp := db.ReplicateDeletions(ctx, className, shardName, "req1", nil, time.Now(), false, 0)
			return resp.FirstError()
		},
		"probe": func(ctx context.Context, _ *DB, idx *Index) error {
			_, _, err := idx.IncomingProbeShardData(ctx, shardName)
			return err
		},
		"async checkpoint": func(ctx context.Context, db *DB, _ *Index) error {
			now := time.Now()
			return db.CreateAsyncCheckpoint(ctx, className, []string{shardName}, now.Add(time.Hour).UnixMilli(), now)
		},
		"export": func(ctx context.Context, db *DB, _ *Index) error {
			_, err := db.SnapshotShards(ctx, className, []string{shardName}, "export1")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, className, singleShardState())

			require.ErrorContains(t, call(testCtx(), f.migrator.db, f.index), "invalid shard name")

			require.NoDirExists(t, filepath.Join(f.index.Config.RootPath, "planted"))
		})
	}
}
