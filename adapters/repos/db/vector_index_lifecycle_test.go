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

//go:build integrationTest

package db

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
	"github.com/weaviate/weaviate/entities/backup"
)

// waitForWaitingChange waits until a change to the shard's vector indexes
// waits for the guard that l's caller holds for reading.
func waitForWaitingChange(t *testing.T, l *vectorIndexLifecycle) {
	t.Helper()
	require.Eventually(t, func() bool {
		if l.guard.TryRLock() {
			l.guard.RUnlock()
			return false
		}
		return true
	}, 10*time.Second, time.Millisecond)
}

// A rebuild begins only once no snapshot holds the shard, and a second
// rebuild of the same vector is refused while the first one runs.
func TestVectorIndexLifecycle_OneRebuildPerVector(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	l := shard.vectorLifecycle
	r := vectormanifest.Rebuild{TaskID: "task-1", TaskVersion: 1, CandidateID: testCandidateID, Config: flatRebuildConfig()}

	l.guard.RLock() // as a snapshot does
	done := make(chan error, 1)
	go func() { done <- l.Rebuild(ctx, "foo", r) }()
	waitForWaitingChange(t, l)
	requireNoTasks(t, shard)

	require.ErrorContains(t, l.Rebuild(ctx, "foo", r), `vector "foo" is already being rebuilt`)

	l.guard.RUnlock()
	require.NoError(t, <-done)
	assert.EqualValues(t, common.IndexTypeFlat, fooIndexType(t, shard))
	requireNoTasks(t, shard)
	l.mu.Lock()
	assert.Empty(t, l.rebuilds)
	l.mu.Unlock()
}

// copiedFilesOf lists the files of the shard's index at storageID among
// files, which are relative to base.
func copiedFilesOf(shard *Shard, storageID, base string, files []string) []string {
	names := helpers.VectorIndexArtifactNamesForID(storageID)
	var paths []string
	for _, bucket := range names.LSMBuckets {
		paths = append(paths, filepath.Join(shard.pathLSM(), bucket))
	}
	for _, dir := range names.ShardDirs {
		paths = append(paths, filepath.Join(shard.path(), dir))
	}
	var found []string
	for _, file := range files {
		abs := filepath.Join(base, file)
		for _, path := range paths {
			if abs == path || strings.HasPrefix(abs, path+string(filepath.Separator)) {
				found = append(found, file)
			}
		}
	}
	return found
}

// A backup or a replica transfer taken during a rebuild copies the source,
// and none of the candidate's files.
func TestVectorIndexLifecycle_CopiesLeaveTheCandidateOut(t *testing.T) {
	copies := map[string]func(t *testing.T, ctx context.Context, shard *Shard) (files []string, base string){
		"backup": func(t *testing.T, ctx context.Context, shard *Shard) ([]string, string) {
			var sd backup.ShardDescriptor
			staging := backup.NewShardStaging(t.TempDir(), shard.name, 255)
			files, err := shard.CreateBackupSnapshot(ctx, &sd, staging, newReindexGate(shard.index.db, reindexGateMaxAge))
			require.NoError(t, err)
			return files, shard.index.Config.RootPath
		},
		"replica transfer": func(t *testing.T, ctx context.Context, shard *Shard) ([]string, string) {
			files, err := shard.CreateReplicaSnapshot(ctx, t.TempDir())
			require.NoError(t, err)
			return files, shard.path()
		},
	}
	for name, copyShard := range copies {
		t.Run(name, func(t *testing.T) {
			ctx := testCtx()
			shard, _, _ := rebuildTestShard(t, ctx)
			candidateID := "vectors_" + testCandidateID

			var files []string
			var base string
			rebuild := fooRebuild(shard, flatRebuildConfig())
			rebuild.afterFill = func() {
				require.NotEmpty(t, indexFiles(t, shard, candidateID))
				files, base = copyShard(t, ctx, shard)
			}
			require.NoError(t, rebuild.Run(ctx))

			assert.NotEmpty(t, copiedFilesOf(shard, "vectors_foo", base, files))
			assert.Empty(t, copiedFilesOf(shard, candidateID, base, files))
		})
	}
}

// A switch that meets a snapshot is refused, as the snapshot would see the
// source's files with a record naming the candidate. The source keeps serving.
func TestVectorIndexLifecycle_SwitchRefusedDuringASnapshot(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	l := shard.vectorLifecycle
	source := recorded(shard, "foo", "vectors_foo", "ready")

	entered, release := make(chan struct{}), make(chan struct{})
	snapshotDone := make(chan error, 1)
	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.afterFill = func() {
		go func() {
			snapshotDone <- l.Snapshot(func(helpers.VectorIndexArtifacts) error {
				close(entered)
				<-release
				return nil
			})
		}()
		<-entered
		// the discard after the refusal waits for the snapshot to end
		go func() {
			assert.Eventually(t, func() bool {
				if l.guard.TryRLock() {
					l.guard.RUnlock()
					return false
				}
				return true
			}, 10*time.Second, time.Millisecond)
			close(release)
		}()
	}
	err := rebuild.Run(ctx)
	require.ErrorIs(t, err, errShardSnapshotInProgress)
	require.NoError(t, <-snapshotDone)

	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, source, rec)
	requireNoTasks(t, shard)
	assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))
	assert.EqualValues(t, common.IndexTypeHNSW, fooIndexType(t, shard))
}
