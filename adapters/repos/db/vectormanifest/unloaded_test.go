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
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/dynamic"
	entlsmkv "github.com/weaviate/weaviate/entities/lsmkv"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// A cold shard's vectors are found through their records; a vector without
// one, or a shard without a mapping, is where the naming rule puts it.
func TestUnloadedStorageIDs(t *testing.T) {
	const generated = "3f2a9c1e-0b7d-4c1a-9e2f-5d6c7b8a9f00"
	names := []string{"", "title", "body"}
	defaults := map[string]string{"": "main", "title": "vectors_title", "body": "vectors_body"}

	writeMapping := func(t *testing.T, dir, version string, records map[string]string) {
		t.Helper()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		ns := db.Namespace(namespace)
		require.NoError(t, ns.Put([]byte(formatVersionKey), []byte(version)))
		for name, rec := range records {
			require.NoError(t, ns.Put([]byte(recordKey(name)), []byte(rec)))
		}
		require.NoError(t, db.Close())
	}

	t.Run("no metadata file", func(t *testing.T) {
		ids, locked, err := UnloadedStorageIDs(t.TempDir(), names)
		require.NoError(t, err)
		assert.False(t, locked)
		assert.Equal(t, defaults, ids)
	})

	t.Run("metadata file without a mapping", func(t *testing.T) {
		dir := t.TempDir()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		ids, locked, err := UnloadedStorageIDs(dir, names)
		require.NoError(t, err)
		assert.False(t, locked)
		assert.Equal(t, defaults, ids)
	})

	t.Run("records decide, a vector without one keeps the naming rule", func(t *testing.T) {
		dir := t.TempDir()
		writeMapping(t, dir, "1", map[string]string{
			"":      `{"physical_id":"main","index_type":"hnsw","state":"ready"}`,
			"title": `{"physical_id":"` + generated + `","index_type":"hnsw","state":"ready"}`,
		})
		ids, locked, err := UnloadedStorageIDs(dir, names)
		require.NoError(t, err)
		assert.False(t, locked)
		assert.Equal(t, map[string]string{"": "main", "title": "vectors_" + generated, "body": "vectors_body"}, ids)
	})

	t.Run("a load holding the file", func(t *testing.T) {
		dir := t.TempDir()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		ids, locked, err := UnloadedStorageIDs(dir, names)
		require.NoError(t, err)
		assert.True(t, locked)
		assert.Equal(t, defaults, ids)
	})

	t.Run("an invalid record of a vector that is not asked for", func(t *testing.T) {
		dir := t.TempDir()
		writeMapping(t, dir, "1", map[string]string{
			"title": `{"physical_id":"` + generated + `","index_type":"hnsw","state":"ready"}`,
			"other": `{"physical_id":"title","index_type":"hnsw","state":"ready"}`,
		})
		ids, locked, err := UnloadedStorageIDs(dir, names)
		require.NoError(t, err)
		assert.False(t, locked)
		assert.Equal(t, map[string]string{"": "main", "title": "vectors_" + generated, "body": "vectors_body"}, ids)
	})

	t.Run("no names, an invalid record", func(t *testing.T) {
		dir := t.TempDir()
		writeMapping(t, dir, "1", map[string]string{"other": `{"physical_id":"","index_type":"hnsw","state":"ready"}`})
		ids, locked, err := UnloadedStorageIDs(dir, nil)
		require.NoError(t, err)
		assert.False(t, locked)
		assert.Empty(t, ids)
	})

	t.Run("unsupported format version", func(t *testing.T) {
		dir := t.TempDir()
		writeMapping(t, dir, "2", nil)
		ids, _, err := UnloadedStorageIDs(dir, names)
		require.ErrorContains(t, err, "format version")
		assert.Equal(t, defaults, ids)
	})

	t.Run("records without a format version", func(t *testing.T) {
		dir := t.TempDir()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		require.NoError(t, db.Namespace(namespace).Put([]byte(recordKey("title")),
			[]byte(`{"physical_id":"`+generated+`","index_type":"hnsw","state":"ready"}`)))
		require.NoError(t, db.Close())
		ids, _, err := UnloadedStorageIDs(dir, names)
		require.ErrorContains(t, err, "records without a format version")
		assert.Equal(t, defaults, ids)
	})

	t.Run("invalid record", func(t *testing.T) {
		dir := t.TempDir()
		writeMapping(t, dir, "1", map[string]string{
			"":     `{"physical_id":"` + generated + `","index_type":"hnsw","state":"ready"}`,
			"body": `{"physical_id":"title","index_type":"hnsw","state":"ready"}`,
		})
		ids, _, err := UnloadedStorageIDs(dir, names)
		require.ErrorContains(t, err, `record "body": physical id`)
		assert.Equal(t, defaults, ids, "no ID read before the invalid record is kept")
	})
}

// The offline reader refuses what Load refuses: a deletion must not act on
// a record this binary cannot read.
func TestReadUnloaded(t *testing.T) {
	valid := `{"physical_id":"vectors_title","index_type":"hnsw","state":"ready"}`
	tests := []struct {
		name    string
		version string
		record  string
		wantErr string
	}{
		{name: "reads a record", version: "1", record: valid},
		{name: "unsupported format version", version: "2", record: valid, wantErr: "format version"},
		{name: "invalid record", version: "1", record: `{"physical_id":"","index_type":"hnsw","state":"ready"}`, wantErr: "physical id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
			require.NoError(t, err)
			ns := db.Namespace(namespace)
			require.NoError(t, ns.Put([]byte(formatVersionKey), []byte(tt.version)))
			require.NoError(t, ns.Put([]byte("title"), []byte(tt.record)))
			require.NoError(t, db.Close())

			records, initialized, err := readUnloaded(dir, nil)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.True(t, initialized)
			assert.Equal(t, map[string]record{"title": {PhysicalID: "vectors_title", IndexType: "hnsw", State: "ready"}}, records)
		})
	}
}

func TestReadUnloadedTasks(t *testing.T) {
	t.Run("reads every task", func(t *testing.T) {
		dir := t.TempDir()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		require.NoError(t, newRecordStore(db).Initialize(nil))
		tasks := newTaskStore(db)
		require.NoError(t, tasks.Put("title", testTask("vectors_title")))
		require.NoError(t, tasks.Put("body", testTask("vectors_body")))
		require.NoError(t, db.Close())

		got, err := readUnloadedTasks(dir)
		require.NoError(t, err)
		assert.Equal(t, map[string]rebuildTask{"title": testTask("vectors_title"), "body": testTask("vectors_body")}, got)
	})

	t.Run("refuses an invalid task", func(t *testing.T) {
		dir := t.TempDir()
		db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
		require.NoError(t, err)
		ns := db.Namespace(tasksNamespace)
		require.NoError(t, ns.Put([]byte(formatVersionKey), []byte("1")))
		require.NoError(t, ns.Put([]byte("title"), []byte(`{"task_id":"t"}`)))
		require.NoError(t, db.Close())

		_, err = readUnloadedTasks(dir)
		require.ErrorContains(t, err, `task "title": source`)
	})
}

// A drop during a rebuild deletes both indexes, the task and the record, with
// or without a record left.
func TestDropUnloaded_DuringARebuild(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded %v", recorded), func(t *testing.T) {
			dir := t.TempDir()
			m, db := openUnloaded(t, dir, "title", "body")
			require.NoError(t, m.tasks.Put("title", rebuildOf("vectors_title", "a-b")))
			if !recorded {
				require.NoError(t, m.records.Delete("title"))
			}
			for _, key := range []string{"upgraded_title", "upgraded_a-b", "upgraded_body"} {
				require.NoError(t, m.state.Put([]byte(key), []byte{1}))
			}
			require.NoError(t, db.Close())
			for _, id := range []string{"vectors_title", "vectors_a-b", "vectors_body"} {
				plant(t, files(dir, id)...)
			}
			queueDir := filepath.Join(dir, "vectors_title.queue.d")
			plant(t, queueDir)

			require.NoError(t, DropUnloaded(dir, "title", []string{"body"}))
			// without a record nothing names the queue, so it stays
			assert.Equal(t, !recorded, pathExists(queueDir))

			db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
			require.NoError(t, err)
			state := db.Namespace(dynamic.StateNamespace)
			for key, kept := range map[string]bool{"upgraded_title": false, "upgraded_a-b": false, "upgraded_body": true} {
				v, err := state.Get([]byte(key))
				require.NoError(t, err)
				assert.Equal(t, kept, v != nil, key)
			}
			require.NoError(t, db.Close())

			for _, path := range append(files(dir, "vectors_title"), files(dir, "vectors_a-b")...) {
				assert.NoDirExists(t, path)
			}
			for _, path := range files(dir, "vectors_body") {
				assert.DirExists(t, path)
			}
			records, _, err := readUnloaded(dir, nil)
			require.NoError(t, err)
			assert.Contains(t, records, "body")
			assert.NotContains(t, records, "title")
			tasks, err := readUnloadedTasks(dir)
			require.NoError(t, err)
			assert.Empty(t, tasks)
		})
	}
}

// An unreadable task section is refused before anything is deleted.
func TestDropUnloaded_RefusesAnUnreadableTaskSection(t *testing.T) {
	dir := t.TempDir()
	m, db := openUnloaded(t, dir, "title")
	require.NoError(t, m.tasks.ns.Put([]byte(formatVersionKey), []byte("2")))
	require.NoError(t, db.Close())
	plant(t, files(dir, "vectors_title")...)

	err := DropUnloaded(dir, "title", nil)
	require.ErrorContains(t, err, `unsupported format version "2"`)
	for _, path := range files(dir, "vectors_title") {
		assert.DirExists(t, path)
	}
	records, _, err := readUnloaded(dir, nil)
	require.NoError(t, err)
	assert.Contains(t, records, "title")
}

// A shard with tasks but no mapping is refused before anything is deleted.
func TestDropUnloaded_RefusesTasksWithoutAMapping(t *testing.T) {
	dir := t.TempDir()
	db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	putUncheckedTask(t, db, "title", rebuildOf("vectors_title", "a-b"))
	require.NoError(t, db.Close())
	plant(t, append(files(dir, "vectors_title"), files(dir, "vectors_a-b")...)...)

	err = DropUnloaded(dir, "title", nil)
	require.ErrorIs(t, err, errTasksWithoutMapping)
	for _, path := range append(files(dir, "vectors_title"), files(dir, "vectors_a-b")...) {
		assert.DirExists(t, path)
	}
}

// The drop refuses a task that names another vector's index.
func TestDropUnloaded_RefusesATaskNamingASibling(t *testing.T) {
	dir := t.TempDir()
	m, db := openUnloaded(t, dir, "title", "body")
	require.NoError(t, m.tasks.Put("title", rebuildOf("vectors_title", "vectors_body")))
	require.NoError(t, db.Close())
	plant(t, files(dir, "vectors_body")...)

	require.ErrorContains(t, DropUnloaded(dir, "title", []string{"body"}), `an index of vector "body"`)
	for _, path := range files(dir, "vectors_body") {
		assert.DirExists(t, path)
	}
}

// openUnloaded writes the records of names and returns the manifest and the DB
// to close before the shard counts as not loaded.
func openUnloaded(t *testing.T, dir string, names ...string) (*Manifest, *shardmeta.DB) {
	t.Helper()
	db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	logger, _ := test.NewNullLogger()
	m := New(Config{DB: db, ShardDir: dir, Logger: logger})
	records := map[string]record{}
	for _, name := range names {
		records[name] = recordFor(name, enthnsw.NewDefaultUserConfig(), stateReady)
	}
	require.NoError(t, m.records.Initialize(records))
	return m, db
}

// A vector the caller does not list as a sibling keeps its bucket and its
// queue when it has a record.
func TestDropUnloaded_SparesWhatEveryRecordOwns(t *testing.T) {
	dir := t.TempDir()
	db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	cfg := enthnsw.NewDefaultUserConfig()
	store := newRecordStore(db)
	require.NoError(t, store.Initialize(map[string]record{
		"foo":                recordFor("foo", cfg, stateReady),
		"foo_muvera_vectors": recordFor("foo_muvera_vectors", cfg, stateReady),
	}))
	require.NoError(t, db.Close())
	own := filepath.Join(dir, "lsm", "vectors_foo")
	shared := filepath.Join(dir, "lsm", "vectors_foo_muvera_vectors")
	plant(t, own, shared)

	require.NoError(t, DropUnloaded(dir, "foo", nil))
	assert.NoDirExists(t, own)
	assert.DirExists(t, shared)

	records, _, err := readUnloaded(dir, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"foo_muvera_vectors"}, slices.Collect(maps.Keys(records)))
}

// An unlisted vector that records the same queue refuses the drop.
func TestDropUnloaded_RefusesAQueueAnyRecordNames(t *testing.T) {
	dir := t.TempDir()
	db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	cfg := enthnsw.NewDefaultUserConfig()
	other := recordFor("bar", cfg, stateReady)
	other.QueueID = "vectors_foo"
	require.NoError(t, newRecordStore(db).Initialize(map[string]record{
		"foo": recordFor("foo", cfg, stateReady), "bar": other,
	}))
	require.NoError(t, db.Close())
	queueDir := filepath.Join(dir, "vectors_foo.queue.d")
	plant(t, queueDir)

	require.ErrorContains(t, DropUnloaded(dir, "foo", nil), `both record queue "vectors_foo"`)
	assert.DirExists(t, queueDir)
}

// A shard that is not loaded leaves out the same files as a loaded one: those
// of the indexes its task names and no record names.
func TestUnloadedUnrecordedIndexFiles(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(t *testing.T, m *Manifest)
		want    []string
	}{
		{
			name:    "no rebuild",
			prepare: func(*testing.T, *Manifest) {},
		},
		{
			name: "during the build",
			prepare: func(t *testing.T, m *Manifest) {
				require.NoError(t, m.tasks.Put("title", rebuildOf("vectors_title", "a-b")))
			},
			want: []string{"vectors_a-b"},
		},
		{
			name: "after the switch",
			prepare: func(t *testing.T, m *Manifest) {
				require.NoError(t, m.tasks.Put("title", rebuildOf("vectors_title", "a-b")))
				rec := recordFor("title", enthfresh.NewDefaultUserConfig(), stateReady)
				rec.PhysicalID = "a-b"
				rec.QueueID = "vectors_title"
				require.NoError(t, m.records.Put("title", rec))
			},
			want: []string{"vectors_title"},
		},
		{
			name: "a task without a record",
			prepare: func(t *testing.T, m *Manifest) {
				require.NoError(t, m.tasks.Put("title", rebuildOf("vectors_title", "a-b")))
				require.NoError(t, m.records.Delete("title"))
			},
			want: []string{"vectors_title", "vectors_a-b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			m, db := openUnloaded(t, dir, "title", "body")
			tt.prepare(t, m)
			require.NoError(t, db.Close())

			var want helpers.VectorIndexArtifacts
			for _, id := range tt.want {
				a := helpers.VectorIndexArtifactNamesForID(id)
				want.LSMBuckets = append(want.LSMBuckets, a.LSMBuckets...)
				want.ShardDirs = append(want.ShardDirs, a.ShardDirs...)
			}
			got, err := UnloadedUnrecordedIndexFiles(dir)
			require.NoError(t, err)
			assert.ElementsMatch(t, want.LSMBuckets, got.LSMBuckets)
			assert.ElementsMatch(t, want.ShardDirs, got.ShardDirs)
		})
	}
}

// Tasks in a shard without records are refused, as a drop refuses them.
func TestUnloadedUnrecordedIndexFiles_RefusesTasksWithoutAMapping(t *testing.T) {
	dir := t.TempDir()
	db, err := shardmeta.Open(dir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	putUncheckedTask(t, db, "title", rebuildOf("vectors_title", "a-b"))
	require.NoError(t, db.Close())

	_, err = UnloadedUnrecordedIndexFiles(dir)
	require.ErrorIs(t, err, errTasksWithoutMapping)
}

// A task naming another vector's index is refused, not read as unused: the
// copy would otherwise leave out files that vector uses.
func TestUnloadedUnrecordedIndexFiles_RefusesATaskNamingAnotherVector(t *testing.T) {
	dir := t.TempDir()
	_, db := openUnloaded(t, dir, "title", "body")
	putUncheckedTask(t, db, "title", rebuildOf("vectors_title", "vectors_body"))
	require.NoError(t, db.Close())

	_, err := UnloadedUnrecordedIndexFiles(dir)
	require.ErrorContains(t, err, `an index of vector "body"`)
}
