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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

const notAPathElement = "not a single path element"

// dirNamesFixture is a data root with files around it that no collection owns.
// Each invalid name used below resolves inside parent.
type dirNamesFixture struct {
	parent string
	root   string
}

func newDirNamesFixture(t *testing.T) *dirNamesFixture {
	t.Helper()
	parent := filepath.Join(t.TempDir(), "parent")
	f := &dirNamesFixture{parent: parent, root: filepath.Join(parent, "data")}
	// "victim" and "raft" look like index and shard directories to the drop paths
	for _, file := range []string{
		"victim/version", "victim/lsm/objects/segment-1.db", "victim/s1/version", "victim/s1/lsm/objects/segment-1.db",
		"data/raft/version", "data/raft/lsm/objects/segment-1.db", "data/raft/s1/version", "data/raft/s1/lsm/objects/segment-1.db",
		"data/other/s1/lsm/vectors_foo/segment-1.db", "data/other/s1/vectors_foo.hnsw.commitlog.d/1",
	} {
		path := filepath.Join(parent, file)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, nil, 0o644))
	}
	return f
}

// entries lists everything under parent except the contents of the "good" index.
func (f *dirNamesFixture) entries(t *testing.T) []string {
	t.Helper()
	var out []string
	require.NoError(t, filepath.WalkDir(f.parent, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == filepath.Join(f.root, "good") {
			return filepath.SkipDir
		}
		out = append(out, path)
		return nil
	}))
	return out
}

func localShards(statuses map[string]string) *sharding.State {
	state := &sharding.State{Physical: map[string]sharding.Physical{}, PartitioningEnabled: true}
	for name, status := range statuses {
		state.Physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{"node1"}, Status: status}
	}
	state.SetLocalName("node1")
	return state
}

func (f *dirNamesFixture) open(t *testing.T, state *sharding.State, classes ...*models.Class) (*DB, *Migrator) {
	t.Helper()
	repo := newRepoWithStoredClassesAt(t, f.root, state, classes)
	t.Cleanup(func() { repo.Shutdown(context.Background()) })
	m := NewMigrator(repo, repo.logger, "node1")
	m.SetNode("node1")
	m.SetCluster(&recordingProcessor{})
	m.cloud = fakeOffloadCloud{panicShard: "unused"} // its zero value panics on the name ""
	return repo, m
}

func TestInvalidClassName_TouchesNoFiles(t *testing.T) {
	const name = "../victim"
	f := newDirNamesFixture(t)
	state := singleShardState()
	repo, m := f.open(t, state)
	before := f.entries(t)
	ctx := context.Background()
	class := storedClassWithTargetVectors(name)

	require.ErrorContains(t, m.AddClass(ctx, class), notAPathElement)
	require.ErrorContains(t, m.UpdateIndex(ctx, class, state), notAPathElement)
	require.Nil(t, repo.GetIndex(schema.ClassName(name)))
	require.NoError(t, m.DropClass(ctx, name, false))
	require.ErrorContains(t, m.DropOrphanedClass(ctx, name, false), notAPathElement)

	require.Equal(t, before, f.entries(t))
}

func TestInvalidShardName_TouchesNoFiles(t *testing.T) {
	class := droppedClass("Good", "foo")
	update := func(status, suffix string) func(context.Context, *Migrator, *Index, string) error {
		return func(ctx context.Context, m *Migrator, _ *Index, name string) error {
			return m.UpdateTenants(ctx, class, []*schemaUC.UpdateTenantPayload{{Name: name + suffix, Status: status}}, false)
		}
	}
	for _, op := range []struct {
		name  string
		shard string
		run   func(ctx context.Context, m *Migrator, idx *Index, name string) error
	}{
		{name: "frozen", shard: "../other/s1", run: update(models.TenantActivityStatusFROZEN, "")},
		// Without a slash, ".." shows that the check sees the name without "#node2".
		{name: "unfreeze", shard: "..", run: update(types.TenantActivityStatusUNFREEZING, "#node2")},
		{name: "delete", shard: "../other/s1", run: func(ctx context.Context, m *Migrator, _ *Index, name string) error {
			return m.DeleteTenants(ctx, "Good", []*models.Tenant{{Name: name}})
		}},
		{name: "load on request", shard: "../other/s1", run: func(ctx context.Context, _ *Migrator, idx *Index, name string) error {
			_, release, err := idx.getOrInitShard(ctx, name)
			release()
			return err
		}},
		{name: "drop vector", shard: "../other/s1", run: func(_ context.Context, m *Migrator, _ *Index, name string) error {
			return m.db.EnsureDroppedVectorFilesRemoved("Good", name, []string{"foo"})
		}},
	} {
		t.Run(op.name, func(t *testing.T) {
			f := newDirNamesFixture(t)
			repo, m := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)
			before := f.entries(t)

			err := op.run(context.Background(), m, repo.GetIndex("Good"), op.shard)

			require.ErrorContains(t, err, "invalid shard name")
			require.Equal(t, before, f.entries(t))
			require.DirExists(t, filepath.Join(f.root, "good", "s1"))
		})
	}
}

// One invalid name in a batch does not stop the tenants next to it.
func TestInvalidShardName_BatchSiblingsStillApply(t *testing.T) {
	f := newDirNamesFixture(t)
	class := storedClassWithTargetVectors("Good")
	repo, m := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)
	idx := repo.GetIndex("Good")
	ctx := context.Background()

	err := m.UpdateTenants(ctx, class, []*schemaUC.UpdateTenantPayload{
		{Name: "../raft", Status: models.TenantActivityStatusHOT}, {Name: "s2", Status: models.TenantActivityStatusHOT},
	}, false)
	require.ErrorContains(t, err, notAPathElement)
	require.NotNil(t, idx.shards.Load("s2"))

	err = m.DeleteTenants(ctx, "Good", []*models.Tenant{{Name: "../raft"}, {Name: "s2"}})
	require.ErrorContains(t, err, notAPathElement)
	require.Nil(t, idx.shards.Load("s2"))
}

type downloadRecorder struct {
	fakeOffloadCloud
	downloaded *[]string
}

func (c downloadRecorder) Download(_ context.Context, _, shardName, nodeName string) error {
	*c.downloaded = append(*c.downloaded, shardName+" "+nodeName)
	return nil
}

func TestUnfreeze_StoredNameWithHash(t *testing.T) {
	f := newDirNamesFixture(t)
	class := storedClassWithTargetVectors("Good")
	_, m := f.open(t, localShards(map[string]string{
		"victim":       models.TenantActivityStatusFROZEN,
		"victim#node1": models.TenantActivityStatusFROZEN,
	}), class)
	var downloaded []string
	m.cloud = downloadRecorder{fakeOffloadCloud: fakeOffloadCloud{panicShard: "unused"}, downloaded: &downloaded}

	require.NoError(t, m.UpdateTenants(context.Background(), class, []*schemaUC.UpdateTenantPayload{
		{Name: "victim#node1#node2", Status: types.TenantActivityStatusUNFREEZING},
	}, false))

	require.Equal(t, []string{"victim#node1 node2"}, downloaded)
}

func TestStoredInvalidShardName_LeavesSiblingsOpen(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazy=%v", lazy), func(t *testing.T) {
			f := newDirNamesFixture(t)
			before := f.entries(t)
			ctx := context.Background()
			state := localShards(map[string]string{
				"s1": models.TenantActivityStatusHOT, "../new": models.TenantActivityStatusHOT,
				"../raft": models.TenantActivityStatusHOT, "../../victim": models.TenantActivityStatusCOLD,
				// inside the index, but the recovery folder of s1
				"s1.recovering": models.TenantActivityStatusHOT,
			})
			class := storedClassWithTargetVectors("Good")
			repo, m := f.open(t, state)
			repo.config.EnableLazyLoadShards = boolPtr(lazy)
			repo.schemaGetter.(*fakeSchemaGetter).schema.Objects.Classes = []*models.Class{class}
			require.NoError(t, m.UpdateIndex(ctx, class, state))
			idx := repo.GetIndex("Good")
			require.NotNil(t, idx)

			require.NoError(t, idx.ForEachShard(func(name string, _ ShardLike) error {
				require.Equal(t, "s1", name)
				return nil
			}))
			shard, release, err := idx.getOrInitShard(ctx, "s1")
			require.NoError(t, err)
			defer release()
			require.NotNil(t, underlyingShard(t, shard))
			require.Equal(t, before, f.entries(t))
			require.NoDirExists(t, filepath.Join(f.root, "good", "s1.recovering"))
		})
	}
}

func TestInvalidShardName_UsageReportWritesNoFile(t *testing.T) {
	f := newDirNamesFixture(t)
	ctx := context.Background()
	class := storedClassWithTargetVectors("Good")
	state := localShards(map[string]string{
		"s1": models.TenantActivityStatusHOT, "../raft": models.TenantActivityStatusCOLD,
		"s1.recovering": models.TenantActivityStatusCOLD,
	})
	repo, m := f.open(t, state, class)
	idx := repo.GetIndex("Good")
	shard, release, err := idx.getOrInitShard(ctx, "s1")
	require.NoError(t, err)
	underlyingShard(t, shard)
	release()
	require.NoError(t, m.UpdateTenants(ctx, class,
		[]*schemaUC.UpdateTenantPayload{{Name: "s1", Status: models.TenantActivityStatusCOLD}}, false))

	// The directory is a complete copy of s1, so only its name keeps it out of the report.
	raft := filepath.Join(f.root, "raft")
	require.NoError(t, os.RemoveAll(raft))
	require.NoError(t, os.CopyFS(raft, os.DirFS(filepath.Join(f.root, "good", "s1"))))
	before := f.entries(t)

	usage, err := idx.usageForCollection(ctx, semaphore.NewWeighted(1), true, class.VectorConfig)
	require.NoError(t, err)
	require.Len(t, usage.Shards, 1)
	require.Equal(t, "s1", usage.Shards[0].Name)
	require.Equal(t, before, f.entries(t))
}

func TestInvalidPropertyName_TouchesNoFiles(t *testing.T) {
	// lsm/property_<name> resolves to parent/victim
	invalid := &models.Property{
		Name:              "x/../../../../../victim",
		DataType:          schema.DataTypeInt.PropString(),
		IndexFilterable:   boolPtr(false),
		IndexSearchable:   boolPtr(false),
		IndexRangeFilters: boolPtr(false),
	}
	filterable := *invalid
	filterable.IndexFilterable = boolPtr(true)
	load := func(ctx context.Context, idx *Index) error {
		shard, release, err := idx.getOrInitShard(ctx, "s1")
		if err != nil {
			return err
		}
		defer release()
		lazy, ok := asLazyLoadShard(shard)
		if !ok {
			return nil
		}
		_, err = lazy.loadIfCold(ctx)
		return err
	}

	for _, tc := range []struct {
		name    string
		stored  *models.Property
		wantErr string
		run     func(ctx context.Context, m *Migrator, idx *Index) error
	}{
		// With its index off, loading the shard would delete the property's directory.
		{name: "stored, index off", stored: invalid, run: func(ctx context.Context, _ *Migrator, idx *Index) error { return load(ctx, idx) }},
		{name: "stored, index on", stored: &filterable, run: func(ctx context.Context, _ *Migrator, idx *Index) error { return load(ctx, idx) }},
		{name: "added", wantErr: notAPathElement, run: func(ctx context.Context, m *Migrator, idx *Index) error {
			if err := load(ctx, idx); err != nil {
				return err
			}
			return m.AddProperty(ctx, "Good", &filterable)
		}},
		{name: "updated", wantErr: notAPathElement, run: func(ctx context.Context, m *Migrator, idx *Index) error {
			if err := load(ctx, idx); err != nil {
				return err
			}
			return m.UpdateProperty(ctx, "Good", invalid)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDirNamesFixture(t)
			before := f.entries(t)
			class := storedClassWithTargetVectors("Good")
			if tc.stored != nil {
				class.Properties = append(class.Properties, tc.stored)
			}
			repo, m := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)

			err := tc.run(context.Background(), m, repo.GetIndex("Good"))
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
			require.Equal(t, before, f.entries(t))
		})
	}
}

// Only the index of the invalid property is missing. The objects, the other
// properties and the deletion of the collection are not affected.
func TestStoredInvalidPropertyName_CollectionStaysUsable(t *testing.T) {
	const invalid = "x/../../../../../victim"
	for _, lazy := range []bool{false, true} {
		t.Run(fmt.Sprintf("lazy=%v", lazy), func(t *testing.T) {
			f := newDirNamesFixture(t)
			before := f.entries(t)
			ctx := context.Background()
			state := localShards(map[string]string{"s1": ""})
			state.PartitioningEnabled = false
			class := storedClassWithTargetVectors("Good")
			class.Properties = append(class.Properties,
				&models.Property{Name: invalid, DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord},
				// a keyword search looks a name up only as far as its first dot, so it finds this one alone
				&models.Property{Name: "a/b", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord},
				&models.Property{Name: "after", DataType: schema.DataTypeInt.PropString()})
			repo, m := f.open(t, state)
			repo.config.EnableLazyLoadShards = boolPtr(lazy)
			repo.schemaGetter.(*fakeSchemaGetter).schema.Objects.Classes = []*models.Class{class}
			require.NoError(t, m.UpdateIndex(ctx, class, state))
			idx := repo.GetIndex("Good")

			shard, release, err := idx.getOrInitShard(ctx, "s1")
			require.NoError(t, err)
			for i, props := range []map[string]any{
				{"title": "word", "after": float64(1)}, {"title": "word", invalid: "word"},
			} {
				require.NoError(t, shard.PutObject(ctx, storobj.FromObject(&models.Object{
					Class: "Good", ID: strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i)), Properties: props,
				}, nil, nil, nil)))
			}
			release()
			found, _, err := idx.objectSearch(ctx, 10, nil, &searchparams.KeywordRanking{Type: "bm25", Query: "word"},
				nil, nil, additional.Properties{}, nil, "", 0, nil)
			require.NoError(t, err)
			require.Len(t, found, 2)

			require.Equal(t, before, f.entries(t))
			require.NoError(t, m.DropClass(ctx, "Good", false))
			require.NoDirExists(t, filepath.Join(f.root, "good"))
		})
	}
}

func TestInvalidPropertyName_SiblingsStillApply(t *testing.T) {
	invalid := &models.Property{Name: "a/b", DataType: schema.DataTypeInt.PropString()}
	valid := &models.Property{Name: "after", DataType: schema.DataTypeInt.PropString()}
	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, m *Migrator, state *sharding.State, class *models.Class) error
	}{
		{name: "added in one batch", run: func(ctx context.Context, m *Migrator, _ *sharding.State, _ *models.Class) error {
			return m.AddProperty(ctx, "Good", invalid, valid)
		}},
		{name: "reloaded", run: func(ctx context.Context, m *Migrator, state *sharding.State, class *models.Class) error {
			return m.UpdateIndex(ctx, class, state)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDirNamesFixture(t)
			ctx := context.Background()
			state := localShards(map[string]string{"s1": models.TenantActivityStatusHOT})
			class := storedClassWithTargetVectors("Good")
			repo, m := f.open(t, state, class)
			shard, release, err := repo.GetIndex("Good").getOrInitShard(ctx, "s1")
			require.NoError(t, err)
			defer release()

			updated := *class
			updated.Properties = append(slices.Clone(class.Properties), invalid, valid)
			require.ErrorContains(t, tc.run(ctx, m, state, &updated), notAPathElement)
			require.NotNil(t, underlyingShard(t, shard).Store().Bucket(helpers.BucketFromPropNameLSM("after")))
		})
	}
}

// A startup rebuild skips a stored shard with an invalid name and still completes.
func TestStoredInvalidShardName_StartupRecount(t *testing.T) {
	for _, status := range []string{models.TenantActivityStatusHOT, models.TenantActivityStatusCOLD} {
		t.Run(status, func(t *testing.T) {
			f := newDirNamesFixture(t)
			ctx := context.Background()
			class := storedClassWithTargetVectors("Good")
			repo, _ := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)
			shard, release, err := repo.GetIndex("Good").getOrInitShard(ctx, "s1")
			require.NoError(t, err)
			require.NoError(t, shard.PutObject(ctx, storobj.FromObject(&models.Object{
				Class: "Good", ID: "00000000-0000-0000-0000-000000000001", Properties: map[string]any{"title": "word"},
			}, nil, nil, nil)))
			release()
			require.NoError(t, repo.Shutdown(ctx))

			var lengths []string
			for _, dir := range []string{"foreign", "good/s1.recovering"} {
				require.NoError(t, os.CopyFS(filepath.Join(f.root, dir), os.DirFS(filepath.Join(f.root, "good", "s1"))))
				file := filepath.Join(f.root, dir, "proplengths")
				require.NoError(t, os.Remove(file)) // a recount writes it anew
				lengths = append(lengths, file)
			}

			state := localShards(map[string]string{
				"s1": models.TenantActivityStatusHOT, "../foreign": status, "s1.recovering": status,
			})
			repo, m := f.open(t, state)
			repo.config.EnableLazyLoadShards = boolPtr(false)
			repo.propLengthsRecount.enabled = true
			repo.schemaGetter.(*fakeSchemaGetter).schema.Objects.Classes = []*models.Class{class}
			require.NoError(t, m.UpdateIndex(ctx, class, state))

			require.NoError(t, m.ReportPropertyLengthsRecount(ctx))
			for _, file := range lengths {
				require.NoFileExists(t, file)
			}
		})
	}
}

func TestStoredInvalidShardName_RefusesBackup(t *testing.T) {
	f := newDirNamesFixture(t)
	class := storedClassWithTargetVectors("Good")
	repo, _ := f.open(t, localShards(map[string]string{
		"s1": models.TenantActivityStatusHOT, "../fresh": models.TenantActivityStatusHOT,
		"s1.recovering": models.TenantActivityStatusHOT,
	}), class)
	installNoLiveReindexLookup(repo)

	err := repo.Backupable(context.Background(), []string{"Good"})

	require.ErrorContains(t, err, "2 of 3 shards blocked (../fresh, s1.recovering)")
	require.ErrorContains(t, err, "invalid shard name")
}
