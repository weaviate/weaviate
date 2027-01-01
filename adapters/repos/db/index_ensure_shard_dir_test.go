//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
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

func TestRefusesOpIDOutsideIndex(t *testing.T) {
	const className = "OpIDOutsideIndex"
	// Both lead to <root>/planted, from the folder each request puts its files in.
	const changeLogOpID, stagingOpID = "../../../planted/op", "x/../planted/op"

	for name, call := range map[string]func(ctx context.Context, idx *Index, shardName string) error{
		"start change capture": func(ctx context.Context, idx *Index, shardName string) error {
			return idx.IncomingStartChangeCapture(ctx, shardName, changeLogOpID)
		},
		"create replica snapshot": func(ctx context.Context, idx *Index, shardName string) error {
			_, err := idx.IncomingCreateReplicaSnapshot(ctx, shardName, stagingOpID)
			return err
		},
		"release replica snapshot": func(ctx context.Context, idx *Index, _ string) error {
			return idx.IncomingReleaseReplicaSnapshot(ctx, stagingOpID)
		},
	} {
		t.Run(name, func(t *testing.T) {
			state := singleShardState()
			f := newAddPropertyLazyFixture(t, className, state)
			root := f.index.Config.RootPath

			// Creating and releasing a snapshot both delete this folder first.
			stagingDir := replicaStagingDir(root, stagingOpID, className)
			require.Equal(t, filepath.Join(root, "planted"), filepath.Dir(stagingDir))
			require.NoError(t, os.MkdirAll(stagingDir, 0o755))
			kept := filepath.Join(stagingDir, "kept")
			require.NoError(t, os.WriteFile(kept, nil, 0o644))

			require.ErrorContains(t, call(testCtx(), f.index, state.AllPhysicalShards()[0]), "invalid op ID")

			require.FileExists(t, kept)
			require.NoFileExists(t, filepath.Join(root, "planted", "op"+changelogFileExtension))
		})
	}
}
