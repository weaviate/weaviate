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
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// rebuildTestShard is an async-indexing shard whose named vector "foo" is an
// hnsw index holding queuedObjectCount objects, doc IDs 0 to 19.
func rebuildTestShard(t *testing.T, ctx context.Context) (*Shard, *models.Class, []*storobj.Object) {
	t.Helper()
	tt := queuedVectorIndexCases()[2]
	shard, _, class := newQueuedVectorShard(t, ctx, tt, false)
	objects := make([]*storobj.Object, queuedObjectCount)
	for i := range objects {
		objects[i] = tt.object(i)
		require.NoError(t, shard.PutObject(ctx, objects[i]))
	}
	waitForQueueToDrain(t, shard, "foo")
	return shard, class, objects
}

// fooObject is object i of rebuildTestShard's kind, with a vector for "foo".
func fooObject(i int) *storobj.Object {
	return queuedVectorIndexCases()[2].object(i)
}

func flatRebuildConfig() entflat.UserConfig {
	cfg := entflat.UserConfig{}
	cfg.SetDefaults()
	return cfg
}

// fooRebuild rebuilds "foo" with cfg at testCandidateID.
func fooRebuild(shard *Shard, cfg schemaConfig.VectorIndexConfig) *vectorIndexRebuilder {
	return newVectorIndexRebuilder(shard.vectorLifecycle, "foo", vectormanifest.Rebuild{
		TaskID: "task-1", TaskVersion: 1, CandidateID: testCandidateID, Config: cfg,
	})
}

func requireNoTasks(t *testing.T, shard *Shard) {
	t.Helper()
	tasks, err := tasksOf(shard).Load()
	require.NoError(t, err)
	require.Empty(t, tasks)
}

// indexFiles lists the files of the shard's index at storageID that exist.
func indexFiles(t *testing.T, shard *Shard, storageID string) []string {
	t.Helper()
	names := helpers.VectorIndexArtifactNamesForID(storageID)
	var paths []string
	for _, bucket := range names.LSMBuckets {
		paths = append(paths, filepath.Join(shard.pathLSM(), bucket))
	}
	for _, dir := range names.ShardDirs {
		paths = append(paths, filepath.Join(shard.path(), dir))
	}
	var existing []string
	for _, path := range paths {
		_, err := os.Stat(path)
		if err == nil {
			existing = append(existing, path)
		}
	}
	return existing
}

// containedDocs lists which of docIDs foo's active index holds.
func containedDocs(t *testing.T, shard *Shard, docIDs ...uint64) map[uint64]bool {
	t.Helper()
	contained := map[uint64]bool{}
	found, err := shard.WithVectorIndex("foo", func(index VectorIndex) error {
		for _, id := range docIDs {
			contained[id] = index.ContainsDoc(id)
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, found)
	return contained
}

func docRange(from, to uint64) []uint64 {
	ids := make([]uint64, 0, to-from)
	for id := from; id < to; id++ {
		ids = append(ids, id)
	}
	return ids
}

// fooIndexType is the type of foo's active index.
func fooIndexType(t *testing.T, shard *Shard) common.IndexType {
	t.Helper()
	var typ common.IndexType
	found, err := shard.WithVectorIndex("foo", func(index VectorIndex) error {
		typ = index.Type()
		return nil
	})
	require.NoError(t, err)
	require.True(t, found)
	return typ
}

// The candidate replaces the source: it holds every stored vector, the writes
// made during the rebuild arrive by replay, the record names it with the
// source's queue, and the source and the task are gone. The next load opens
// it once the schema has its config.
func TestVectorIndexRebuilder_ReplacesTheIndex(t *testing.T) {
	ctx := testCtx()
	shard, class, objects := rebuildTestShard(t, ctx)
	sourceDir := filepath.Join(shard.path(), helpers.GetHNSWCommitLogDirName("foo"))
	require.DirExists(t, sourceDir)

	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.afterFill = func() {
		// after the scan: only the queue can carry these to the candidate
		for i := queuedObjectCount; i < queuedObjectCount+5; i++ {
			require.NoError(t, shard.PutObject(ctx, fooObject(i)))
		}
		require.NoError(t, shard.DeleteObject(ctx, objects[0].ID(), time.Now()))
	}
	require.NoError(t, rebuild.Run(ctx))
	waitForQueueToDrain(t, shard, "foo")
	found, err := shard.WithVectorIndexQueue("foo", func(q *VectorIndexQueue) error {
		assert.False(t, q.switching.Load())
		// the rebuild released its retention, so another one can retain
		require.NoError(t, q.Retain())
		return q.ReleaseRetention()
	})
	require.NoError(t, err)
	require.True(t, found)

	rec, ok, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, manifestRecord{
		PhysicalID: testCandidateID,
		IndexType:  "flat",
		State:      "ready",
		QueueID:    "vectors_foo",
		Config:     flatRebuildConfig(),
	}, rec)
	requireNoTasks(t, shard)
	assert.NoDirExists(t, sourceDir)
	assert.EqualValues(t, common.IndexTypeFlat, fooIndexType(t, shard))
	want := map[uint64]bool{0: false}
	for _, id := range docRange(1, queuedObjectCount+5) {
		want[id] = true
	}
	assert.Equal(t, want, containedDocs(t, shard, docRange(0, queuedObjectCount+5)...))

	class.VectorConfig["foo"] = models.VectorConfig{VectorIndexType: "flat", VectorIndexConfig: flatRebuildConfig()}
	shard.index.vectorIndexUserConfigLock.Lock()
	shard.index.vectorIndexUserConfigs["foo"] = flatRebuildConfig()
	shard.index.vectorIndexUserConfigLock.Unlock()
	shard = reload(t, ctx, shard, class)
	waitForQueueToDrain(t, shard, "foo")
	assert.EqualValues(t, common.IndexTypeFlat, fooIndexType(t, shard))
	assert.Equal(t, want, containedDocs(t, shard, docRange(0, queuedObjectCount+5)...))
	requireNoTasks(t, shard)
}

// A rebuild keeping the index type survives a restart with the schema
// unchanged: the load opens the candidate's files.
func TestVectorIndexRebuilder_SameTypeSurvivesARestart(t *testing.T) {
	ctx := testCtx()
	shard, class, _ := rebuildTestShard(t, ctx)
	cfg := enthnsw.NewDefaultUserConfig()
	cfg.EF = 200

	require.NoError(t, fooRebuild(shard, cfg).Run(ctx))
	shard = reload(t, ctx, shard, class)
	waitForQueueToDrain(t, shard, "foo")

	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, testCandidateID, rec.PhysicalID)
	assert.Equal(t, "vectors_foo", rec.QueueID)
	assert.NotEmpty(t, indexFiles(t, shard, rec.storageID()))
	assert.Empty(t, indexFiles(t, shard, "vectors_foo"))
	for id, ok := range containedDocs(t, shard, docRange(0, queuedObjectCount)...) {
		assert.True(t, ok, "doc %d is in the candidate after the restart", id)
	}
	requireNoTasks(t, shard)
}

// Writes made while the rebuild runs, over a fill of several batches, all
// reach the candidate: the scan or the replay carries each one.
func TestVectorIndexRebuilder_WritesDuringTheBuild(t *testing.T) {
	// the fill alone can take most of testCtx's 30s under the race detector
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	shard, _, _ := rebuildTestShard(t, ctx)
	const batchSize = 100
	const stored = 2*batchSize + 100
	for i := queuedObjectCount; i < stored; i++ {
		require.NoError(t, shard.PutObject(ctx, fooObject(i)))
	}
	waitForQueueToDrain(t, shard, "foo")

	const written = 300
	writes := make(chan error, 1)
	go func() {
		for i := stored; i < stored+written; i++ {
			err := shard.PutObject(ctx, fooObject(i))
			if err != nil {
				writes <- err
				return
			}
		}
		writes <- nil
	}()
	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.batchSize = batchSize
	require.NoError(t, rebuild.Run(ctx))
	require.NoError(t, <-writes)
	waitForQueueToDrain(t, shard, "foo")

	assert.EqualValues(t, common.IndexTypeFlat, fooIndexType(t, shard))
	for id, ok := range containedDocs(t, shard, docRange(0, stored+written)...) {
		assert.True(t, ok, "doc %d is in the candidate", id)
	}
}

// A rebuild cancelled before the switch leaves the source active with every
// write, and removes the candidate, the task and the retention.
func TestVectorIndexRebuilder_DiscardsWhenCancelled(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	source := recorded(shard, "foo", "vectors_foo", "ready")

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.afterFill = func() {
		for i := queuedObjectCount; i < queuedObjectCount+5; i++ {
			require.NoError(t, shard.PutObject(ctx, fooObject(i)))
		}
		cancel()
	}
	err := rebuild.Run(runCtx)
	require.ErrorIs(t, err, context.Canceled)

	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, source, rec)
	requireNoTasks(t, shard)
	assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))

	waitForQueueToDrain(t, shard, "foo")
	found, err := shard.WithVectorIndexQueue("foo", func(q *VectorIndexQueue) error {
		assert.False(t, q.switching.Load())
		// a later attempt can retain again
		require.NoError(t, q.Retain())
		return q.ReleaseRetention()
	})
	require.NoError(t, err)
	require.True(t, found)
	assert.EqualValues(t, common.IndexTypeHNSW, fooIndexType(t, shard))
	for id, ok := range containedDocs(t, shard, docRange(0, queuedObjectCount+5)...) {
		assert.True(t, ok, "doc %d reaches the source", id)
	}
}

// A switch that times out waiting for the source's users, after the kept
// writes were queued again, leaves the source with every write.
func TestVectorIndexRebuilder_DiscardsWhenTheSwitchTimesOut(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	source := recorded(shard, "foo", "vectors_foo", "ready")
	shard.vectors.drainTimeout = 200 * time.Millisecond

	var release func()
	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.afterFill = func() {
		for i := queuedObjectCount; i < queuedObjectCount+5; i++ {
			require.NoError(t, shard.PutObject(ctx, fooObject(i)))
		}
		var ok bool
		_, release, ok = shard.AcquireVectorIndex("foo")
		require.True(t, ok)
	}
	err := rebuild.Run(ctx)
	require.ErrorContains(t, err, "wait for the users")
	release()

	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, source, rec)
	requireNoTasks(t, shard)
	assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))
	waitForQueueToDrain(t, shard, "foo")
	assert.EqualValues(t, common.IndexTypeHNSW, fooIndexType(t, shard))
	for id, ok := range containedDocs(t, shard, docRange(0, queuedObjectCount+5)...) {
		assert.True(t, ok, "doc %d reaches the source", id)
	}
	found, err := shard.WithVectorIndexQueue("foo", func(q *VectorIndexQueue) error {
		assert.False(t, q.switching.Load())
		require.NoError(t, q.Retain())
		return q.ReleaseRetention()
	})
	require.NoError(t, err)
	require.True(t, found)
}

// A backup that holds the queue at the switch fails it before the record
// changes: the source keeps every write.
func TestVectorIndexRebuilder_DiscardsWhenABackupHoldsTheQueue(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	source := recorded(shard, "foo", "vectors_foo", "ready")

	rebuild := fooRebuild(shard, flatRebuildConfig())
	rebuild.afterFill = func() {
		require.NoError(t, shard.PutObject(ctx, fooObject(queuedObjectCount)))
		_, err := shard.WithVectorIndexQueue("foo", func(q *VectorIndexQueue) error {
			return q.PrepareForBackup(ctx)
		})
		require.NoError(t, err)
	}
	err := rebuild.Run(ctx)
	require.ErrorContains(t, err, "maintenance mode")

	_, err = shard.WithVectorIndexQueue("foo", func(q *VectorIndexQueue) error {
		return q.DisableMaintenanceMode()
	})
	require.NoError(t, err)
	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, source, rec)
	requireNoTasks(t, shard)
	assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))
	waitForQueueToDrain(t, shard, "foo")
	for id, ok := range containedDocs(t, shard, docRange(0, queuedObjectCount+1)...) {
		assert.True(t, ok, "doc %d reaches the source", id)
	}
}

// A rebuild that cannot start leaves the shard as it was.
func TestVectorIndexRebuilder_Refusals(t *testing.T) {
	ctx := testCtx()
	tests := []struct {
		name    string
		prepare func(t *testing.T, shard *Shard, r *vectorIndexRebuilder)
		wantErr string
		// wantTasks are the vectors left with a task
		wantTasks []string
	}{
		{
			name:    "the unnamed vector",
			prepare: func(_ *testing.T, _ *Shard, r *vectorIndexRebuilder) { r.name = "" },
			wantErr: "a named vector is required",
		},
		{
			name:    "a vector without a record",
			prepare: func(_ *testing.T, _ *Shard, r *vectorIndexRebuilder) { r.name = "missing" },
			wantErr: "no mapping record",
		},
		{
			name: "a rebuild already in progress",
			prepare: func(t *testing.T, shard *Shard, _ *vectorIndexRebuilder) {
				task := fooRebuildTask("hnsw", "flat")
				task.Candidate.PhysicalID = "other-id"
				require.NoError(t, tasksOf(shard).Put("foo", task))
			},
			wantErr:   "is in progress",
			wantTasks: []string{"foo"},
		},
		{
			name: "an index being rebuilt in place",
			prepare: func(t *testing.T, shard *Shard, _ *vectorIndexRebuilder) {
				require.NoError(t, shard.manifest.Reset("foo"))
			},
			wantErr: "the index is creating, not ready",
		},
		{
			// the scan would read no vector, and the kept writes are single ones
			name: "a multi-vector candidate for a single-vector source",
			prepare: func(_ *testing.T, _ *Shard, r *vectorIndexRebuilder) {
				cfg := enthnsw.NewDefaultUserConfig()
				cfg.Multivector.Enabled = true
				r.rebuild.Config = cfg
			},
			wantErr: "the source is single-vector and the candidate multi-vector",
		},
		{
			name:    "a candidate at the source's ID",
			prepare: func(_ *testing.T, _ *Shard, r *vectorIndexRebuilder) { r.rebuild.CandidateID = "vectors_foo" },
			wantErr: "is not a generated ID",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shard, _, _ := rebuildTestShard(t, ctx)
			rebuild := fooRebuild(shard, flatRebuildConfig())
			tt.prepare(t, shard, rebuild)

			err := rebuild.Run(ctx)
			require.ErrorContains(t, err, tt.wantErr)
			tasks, err := tasksOf(shard).Load()
			require.NoError(t, err)
			assert.Equal(t, tt.wantTasks, tasks)
			assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))
		})
	}
}

// The rebuilder needs the queue to keep the writes made during the rebuild.
func TestVectorIndexRebuilder_RefusesWithoutAsyncIndexing(t *testing.T) {
	ctx := testCtx()
	shardLike, _ := testShardWithSettings(t, ctx, &models.Class{Class: "SyncRebuild"}, flatRebuildConfig(), false, false)
	shard := underlyingShard(t, shardLike)

	err := fooRebuild(shard, flatRebuildConfig()).Run(ctx)
	require.ErrorContains(t, err, "async indexing is not enabled")
	requireNoTasks(t, shard)
	assert.Empty(t, indexFiles(t, shard, "vectors_"+testCandidateID))
}

// Every file of the index is synced: one that cannot be opened fails it, and
// one already gone does not.
func TestSyncIndexFiles(t *testing.T) {
	shardDir := t.TempDir()
	lsmDir := filepath.Join(shardDir, "lsm")
	id := "vectors_" + testCandidateID
	bucket := filepath.Join(lsmDir, helpers.VectorsBucketNameForID(id))
	require.NoError(t, os.MkdirAll(bucket, 0o755))
	segment := filepath.Join(bucket, "segment-1.db")
	require.NoError(t, os.WriteFile(segment, []byte("x"), 0o600))
	commitLog := filepath.Join(shardDir, helpers.HNSWCommitLogDirNameForID(id))
	require.NoError(t, os.MkdirAll(commitLog, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(commitLog, "1"), []byte("x"), 0o600))

	require.NoError(t, syncIndexFiles(shardDir, lsmDir, id))

	if os.Geteuid() == 0 {
		t.Skip("root opens a file without permissions")
	}
	require.NoError(t, os.Chmod(segment, 0))
	t.Cleanup(func() { os.Chmod(segment, 0o600) })
	require.ErrorIs(t, syncIndexFiles(shardDir, lsmDir, id), fs.ErrPermission)
}
