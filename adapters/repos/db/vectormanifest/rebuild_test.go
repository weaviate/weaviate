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

package vectormanifest

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// testRebuild rebuilds a vector as hfresh at "a-b", the task rebuildOf
// describes.
func testRebuild() Rebuild {
	return Rebuild{TaskID: "task-1", TaskVersion: 1, CandidateID: "a-b", Config: enthfresh.NewDefaultUserConfig()}
}

func requireTasks(t *testing.T, m *Manifest, want map[string]rebuildTask) {
	t.Helper()
	tasks, err := m.tasks.Load()
	require.NoError(t, err)
	if want == nil {
		want = map[string]rebuildTask{}
	}
	assert.Equal(t, want, tasks)
}

func TestManifest_BeginRebuild(t *testing.T) {
	dir := t.TempDir()
	m := loaded(t, dir, "title", "body")
	r := testRebuild()

	source, candidate, err := m.BeginRebuild("title", r)
	require.NoError(t, err)
	assert.Equal(t, Entry{
		Name: "title", StorageID: "vectors_title", QueueID: "vectors_title",
		IndexType: "hnsw", Config: enthnsw.NewDefaultUserConfig(),
	}, source)
	assert.Equal(t, Entry{
		Name: "title", StorageID: "vectors_a-b", QueueID: "vectors_title",
		IndexType: "hfresh", Config: r.Config,
	}, candidate)
	requireTasks(t, m, map[string]rebuildTask{"title": rebuildOf("vectors_title", "a-b")})

	entry, _, err := m.Get("title")
	require.NoError(t, err)
	assert.Equal(t, source, entry, "the record names the source until the switch")
}

// A rebuild that cannot start writes no task.
func TestManifest_BeginRebuildRefuses(t *testing.T) {
	inProgress := rebuildOf("vectors_title", "c-d")
	bodyTask := rebuildOf("vectors_body", "a-b")
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Manifest, dir string, r *Rebuild) (vector string)
		wantErr string
		// wantTasks are the tasks left in place
		wantTasks map[string]rebuildTask
	}{
		{
			name:    "a vector without a record",
			prepare: func(*testing.T, *Manifest, string, *Rebuild) string { return "ghost" },
			wantErr: "no mapping record",
		},
		{
			name: "an index being created",
			prepare: func(t *testing.T, m *Manifest, _ string, _ *Rebuild) string {
				require.NoError(t, m.Reset("title"))
				return "title"
			},
			wantErr: "the index is creating, not ready",
		},
		{
			name: "an index being dropped",
			prepare: func(t *testing.T, m *Manifest, _ string, _ *Rebuild) string {
				_, err := m.BeginDrop("title")
				require.NoError(t, err)
				return "title"
			},
			wantErr: "the index is dropping, not ready",
		},
		{
			name: "a rebuild in progress",
			prepare: func(t *testing.T, m *Manifest, _ string, _ *Rebuild) string {
				require.NoError(t, m.tasks.Put("title", inProgress))
				return "title"
			},
			wantErr:   `rebuild task "task-1" is in progress`,
			wantTasks: map[string]rebuildTask{"title": inProgress},
		},
		{
			name: "a name-derived candidate ID",
			prepare: func(_ *testing.T, _ *Manifest, _ string, r *Rebuild) string {
				r.CandidateID = "vectors_body"
				return "title"
			},
			wantErr: `candidate ID "vectors_body" is not a generated ID`,
		},
		{
			name: "a candidate ID no file can be named by",
			prepare: func(_ *testing.T, _ *Manifest, _ string, r *Rebuild) string {
				r.CandidateID = "a/b-c"
				return "title"
			},
			wantErr: "candidate: physical id",
		},
		{
			name: "no task ID",
			prepare: func(_ *testing.T, _ *Manifest, _ string, r *Rebuild) string {
				r.TaskID = ""
				return "title"
			},
			wantErr: "empty task id",
		},
		{
			name: "no config",
			prepare: func(_ *testing.T, _ *Manifest, _ string, r *Rebuild) string {
				r.Config = nil
				return "title"
			},
			wantErr: "no config for the candidate",
		},
		{
			name: "a candidate at another vector's index",
			prepare: func(t *testing.T, m *Manifest, _ string, _ *Rebuild) string {
				rec, _, err := m.records.Get("body")
				require.NoError(t, err)
				rec.PhysicalID = "a-b"
				require.NoError(t, m.records.Put("body", rec))
				return "title"
			},
			wantErr: `with vector "body"`,
		},
		{
			name: "a candidate at another rebuild's index",
			prepare: func(t *testing.T, m *Manifest, _ string, _ *Rebuild) string {
				require.NoError(t, m.tasks.Put("body", bodyTask))
				return "title"
			},
			wantErr:   `with vector "body"`,
			wantTasks: map[string]rebuildTask{"body": bodyTask},
		},
		{
			name: "a candidate whose files exist",
			prepare: func(t *testing.T, _ *Manifest, dir string, _ *Rebuild) string {
				plant(t, files(dir, "vectors_a-b")...)
				return "title"
			},
			wantErr: `the candidate "a-b" already has`,
		},
		{
			// an hnsw index opens a snapshot without its commit log
			name: "a candidate with only a snapshot left",
			prepare: func(t *testing.T, _ *Manifest, dir string, r *Rebuild) string {
				r.Config = enthnsw.NewDefaultUserConfig()
				plant(t, filepath.Join(dir, "vectors_a-b.hnsw.snapshot.d"))
				return "title"
			},
			wantErr: `vectors_a-b.hnsw.snapshot.d" on disk`,
		},
		{
			name: "a candidate with only a compressed bucket left",
			prepare: func(t *testing.T, _ *Manifest, dir string, _ *Rebuild) string {
				plant(t, filepath.Join(dir, "lsm", "vectors_compressed_a-b"))
				return "title"
			},
			wantErr: `vectors_compressed_a-b" on disk`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m := loaded(t, dir, "title", "body")
			r := testRebuild()
			vector := tt.prepare(t, m, dir, &r)

			_, _, err := m.BeginRebuild(vector, r)
			require.ErrorContains(t, err, tt.wantErr)
			requireTasks(t, m, tt.wantTasks)
		})
	}
}

func TestManifest_SwitchRebuild(t *testing.T) {
	dir := t.TempDir()
	m := loaded(t, dir, "title")
	r := testRebuild()
	_, candidate, err := m.BeginRebuild("title", r)
	require.NoError(t, err)
	plant(t, files(dir, "vectors_a-b")...)

	require.NoError(t, m.SwitchRebuild("title", r))
	entry, ok, err := m.Get("title")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, candidate, entry)
	rec, _, err := m.records.Get("title")
	require.NoError(t, err)
	assert.Equal(t, "ready", rec.State)
	requireTasks(t, m, map[string]rebuildTask{"title": rebuildOf("vectors_title", "a-b")})
}

// A switch that is refused leaves the record as it was.
func TestManifest_SwitchRebuildRefuses(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Manifest, dir string, r *Rebuild)
		wantErr string
	}{
		{
			name:    "no rebuild task",
			prepare: func(*testing.T, *Manifest, string, *Rebuild) {},
			wantErr: "no rebuild task",
		},
		{
			name: "another attempt's task",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				r.TaskVersion++
			},
			wantErr: `the rebuild task is "task-1" version 1, another attempt`,
		},
		{
			name: "a record that no longer names the source",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				rec, _, err := m.records.Get("title")
				require.NoError(t, err)
				rec.PhysicalID = "c-d"
				require.NoError(t, m.records.Put("title", rec))
			},
			wantErr: `the mapping names "c-d", not the source "vectors_title"`,
		},
		{
			name: "an index being dropped",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				_, err := m.BeginDrop("title")
				require.NoError(t, err)
			},
			wantErr: "the index is dropping, not ready",
		},
		{
			name: "a candidate whose directory is missing",
			prepare: func(t *testing.T, m *Manifest, _ string, r *Rebuild) {
				_, _, err := m.BeginRebuild("title", *r)
				require.NoError(t, err)
			},
			wantErr: "sync directory",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m := loaded(t, dir, "title")
			r := testRebuild()
			tt.prepare(t, m, dir, &r)
			before, _, err := m.records.Get("title")
			require.NoError(t, err)

			err = m.SwitchRebuild("title", r)
			require.ErrorContains(t, err, tt.wantErr)
			after, _, err := m.records.Get("title")
			require.NoError(t, err)
			assert.Equal(t, before, after)
		})
	}
}

// begin starts r on title and plants the files building its candidate leaves.
func begin(t *testing.T, m *Manifest, dir string, r Rebuild) {
	t.Helper()
	_, _, err := m.BeginRebuild("title", r)
	require.NoError(t, err)
	plant(t, files(dir, "vectors_a-b")...)
}

// Finishing deletes whichever index the record does not name, spares the
// queue and the other vectors, and deletes the task last.
func TestManifest_FinishRebuild(t *testing.T) {
	sourceDir := func(dir string) string { return filepath.Join(dir, "vectors_title.hnsw.commitlog.d") }
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Manifest, dir string, r *Rebuild)
		wantErr string
		// gone and kept are the index directories deleted and left
		gone, kept []string
		wantTasks  map[string]rebuildTask
	}{
		{
			name: "after the switch",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				require.NoError(t, m.SwitchRebuild("title", *r))
			},
			gone: []string{"vectors_title"}, kept: []string{"vectors_a-b"},
		},
		{
			name: "without a switch",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
			},
			gone: []string{"vectors_a-b"}, kept: []string{"vectors_title"},
		},
		{
			name:    "nothing to finish",
			prepare: func(*testing.T, *Manifest, string, *Rebuild) {},
			kept:    []string{"vectors_title"},
		},
		{
			name: "another attempt's task",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				r.TaskVersion++
			},
			wantErr:   "another attempt",
			kept:      []string{"vectors_title", "vectors_a-b"},
			wantTasks: map[string]rebuildTask{"title": rebuildOf("vectors_title", "a-b")},
		},
		{
			name: "a drop in progress, which takes both",
			prepare: func(t *testing.T, m *Manifest, dir string, r *Rebuild) {
				begin(t, m, dir, *r)
				_, err := m.BeginDrop("title")
				require.NoError(t, err)
			},
			kept:      []string{"vectors_title", "vectors_a-b"},
			wantTasks: map[string]rebuildTask{"title": rebuildOf("vectors_title", "a-b")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m := loaded(t, dir, "title", "body")
			plant(t, files(dir, "vectors_title")...)
			plant(t, files(dir, "vectors_body")...)
			queueDir := filepath.Join(dir, "vectors_title.queue.d")
			plant(t, queueDir)
			r := testRebuild()
			tt.prepare(t, m, dir, &r)

			err := m.FinishRebuild(t.Context(), "title", r)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			for _, id := range tt.gone {
				for _, path := range files(dir, id) {
					assert.NoDirExists(t, path)
				}
			}
			for _, id := range append(tt.kept, "vectors_body") {
				for _, path := range files(dir, id) {
					assert.DirExists(t, path)
				}
			}
			if slices.Contains(tt.gone, "vectors_title") {
				assert.NoDirExists(t, sourceDir(dir))
			} else {
				assert.DirExists(t, sourceDir(dir))
			}
			assert.DirExists(t, queueDir)
			requireTasks(t, m, tt.wantTasks)
		})
	}
}

// A finish that could not delete everything keeps the task for the retry.
func TestManifest_FinishRebuildKeepsTheTaskWhenAFileStays(t *testing.T) {
	dir := t.TempDir()
	m := loaded(t, dir, "title")
	r := testRebuild()
	begin(t, m, dir, r)

	removeBucket := m.removeBucket
	m.removeBucket = func(context.Context, string) error { return assert.AnError }
	require.ErrorIs(t, m.FinishRebuild(t.Context(), "title", r), assert.AnError)
	requireTasks(t, m, map[string]rebuildTask{"title": rebuildOf("vectors_title", "a-b")})

	m.removeBucket = removeBucket
	require.NoError(t, m.FinishRebuild(t.Context(), "title", r))
	for _, path := range files(dir, "vectors_a-b") {
		assert.NoDirExists(t, path)
	}
	requireTasks(t, m, nil)
}

// A restart after each call resolves the rebuild as FinishRebuild would: the
// source stays before the switch, the candidate after it, and the writes kept
// during the rebuild are served to the candidate.
func TestManifest_OpenAfterEachRebuildStep(t *testing.T) {
	tests := []struct {
		name     string
		switched bool
		kept     string
		gone     string
		rewound  bool
	}{
		{name: "after BeginRebuild", kept: "vectors_title", gone: "vectors_a-b"},
		{name: "after SwitchRebuild", switched: true, kept: "vectors_a-b", gone: "vectors_title", rewound: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m := loaded(t, dir, "title")
			plant(t, files(dir, "vectors_title")...)
			r := testRebuild()
			begin(t, m, dir, r)
			schema := schemaVectors{"title": enthnsw.NewDefaultUserConfig()}
			if tt.switched {
				require.NoError(t, m.SwitchRebuild("title", r))
				schema["title"] = r.Config
			}
			chunk := filepath.Join(dir, "vectors_title.queue.d", "chunk-1.bin")
			plant(t, filepath.Dir(chunk))
			require.NoError(t, os.WriteFile(chunk, []byte("x"), 0o600))
			require.NoError(t, os.WriteFile(chunk+".processed", nil, 0o600))

			entries, _, err := m.Open(t.Context(), schema, nil)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			assert.Equal(t, tt.kept, entries[0].StorageID)
			assert.Equal(t, "vectors_title", entries[0].QueueID)
			for _, path := range files(dir, tt.gone) {
				assert.NoDirExists(t, path)
			}
			for _, path := range files(dir, tt.kept) {
				assert.DirExists(t, path)
			}
			if tt.rewound {
				assert.NoFileExists(t, chunk+".processed")
			} else {
				assert.FileExists(t, chunk+".processed")
			}
			requireTasks(t, m, nil)
		})
	}
}

// The files a backup leaves out are those of the index the task names and the
// record does not: the candidate before the switch, the source after it.
func TestManifest_UnrecordedIndexFiles(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Manifest, dir string, r Rebuild)
		want    helpers.VectorIndexArtifacts
	}{
		{
			name:    "no rebuild",
			prepare: func(*testing.T, *Manifest, string, Rebuild) {},
		},
		{
			name: "during the build",
			prepare: func(t *testing.T, m *Manifest, dir string, r Rebuild) {
				begin(t, m, dir, r)
			},
			want: helpers.VectorIndexArtifactNamesForID("vectors_a-b"),
		},
		{
			name: "after the switch",
			prepare: func(t *testing.T, m *Manifest, dir string, r Rebuild) {
				begin(t, m, dir, r)
				require.NoError(t, m.SwitchRebuild("title", r))
			},
			want: helpers.VectorIndexArtifactNamesForID("vectors_title"),
		},
		{
			name: "after the finish",
			prepare: func(t *testing.T, m *Manifest, dir string, r Rebuild) {
				begin(t, m, dir, r)
				require.NoError(t, m.SwitchRebuild("title", r))
				require.NoError(t, m.FinishRebuild(t.Context(), "title", r))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m := loaded(t, dir, "title", "body")
			tt.prepare(t, m, dir, testRebuild())

			got, err := m.UnrecordedIndexFiles()
			require.NoError(t, err)
			assert.ElementsMatch(t, tt.want.LSMBuckets, got.LSMBuckets)
			assert.ElementsMatch(t, tt.want.ShardDirs, got.ShardDirs)
		})
	}
}
