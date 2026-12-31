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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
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
	update := func(status, suffix string) func(context.Context, *Migrator, string) error {
		return func(ctx context.Context, m *Migrator, name string) error {
			return m.UpdateTenants(ctx, class, []*schemaUC.UpdateTenantPayload{{Name: name + suffix, Status: status}}, false)
		}
	}
	for _, op := range []struct {
		name  string
		shard string
		run   func(ctx context.Context, m *Migrator, name string) error
	}{
		{name: "frozen", shard: "../other/s1", run: update(models.TenantActivityStatusFROZEN, "")},
		// Without a slash, ".." shows that the check sees the name without "#node2".
		{name: "unfreeze", shard: "..", run: update(types.TenantActivityStatusUNFREEZING, "#node2")},
		{name: "delete", shard: "../other/s1", run: func(ctx context.Context, m *Migrator, name string) error {
			return m.DeleteTenants(ctx, "Good", []*models.Tenant{{Name: name}})
		}},
		{name: "drop vector", shard: "../other/s1", run: func(_ context.Context, m *Migrator, name string) error {
			return m.db.EnsureDroppedVectorFilesRemoved("Good", name, []string{"foo"})
		}},
	} {
		t.Run(op.name, func(t *testing.T) {
			f := newDirNamesFixture(t)
			_, m := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)
			before := f.entries(t)

			err := op.run(context.Background(), m, op.shard)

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

// The tenant "victim#node1" joined a collection that was already open. The download
// must not go to the tenant "victim".
func TestUnfreeze_TenantNameWithHash(t *testing.T) {
	f := newDirNamesFixture(t)
	class := storedClassWithTargetVectors("Good")
	_, m := f.open(t, localShards(map[string]string{"victim": models.TenantActivityStatusFROZEN}), class)
	var downloaded []string
	m.cloud = downloadRecorder{fakeOffloadCloud: fakeOffloadCloud{panicShard: "unused"}, downloaded: &downloaded}

	require.NoError(t, m.UpdateTenants(context.Background(), class, []*schemaUC.UpdateTenantPayload{
		{Name: "victim#node1#node2", Status: types.TenantActivityStatusUNFREEZING},
	}, false))

	require.Equal(t, []string{"victim#node1 node2"}, downloaded)
}

// The tenants joined a collection that was already open.
func TestInvalidShardName_UsageReportWritesNoFile(t *testing.T) {
	f := newDirNamesFixture(t)
	ctx := context.Background()
	class := storedClassWithTargetVectors("Good")
	state := localShards(map[string]string{"s1": models.TenantActivityStatusHOT})
	repo, m := f.open(t, state, class)
	idx := repo.GetIndex("Good")
	_, release, err := idx.getOrInitShard(ctx, "s1")
	require.NoError(t, err)
	release()
	require.NoError(t, m.UpdateTenants(ctx, class,
		[]*schemaUC.UpdateTenantPayload{{Name: "s1", Status: models.TenantActivityStatusCOLD}}, false))
	maps.Copy(state.Physical, localShards(map[string]string{
		"../raft": models.TenantActivityStatusCOLD, "s1.recovering": models.TenantActivityStatusCOLD,
	}).Physical)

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

// One invalid name keeps the whole collection closed. The first reload after the
// name is gone opens it.
func TestStoredInvalidName_KeepsCollectionClosed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		shard    string
		status   string
		property *models.Property
		wantErr  string
	}{
		{name: "active shard", shard: "../raft", status: models.TenantActivityStatusHOT, wantErr: "invalid shard name"},
		{name: "inactive shard", shard: "../../victim", status: models.TenantActivityStatusCOLD, wantErr: "invalid shard name"},
		{name: "frozen shard", shard: "../new", status: models.TenantActivityStatusFROZEN, wantErr: "invalid shard name"},
		// This name stays inside the index, but it is the recovery folder of s1.
		{name: "recovery folder", shard: "s1.recovering", status: models.TenantActivityStatusHOT, wantErr: "invalid shard name"},
		{name: "property", property: victimProperty(), wantErr: "invalid property name"},
	} {
		for _, lazy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, lazy=%v", tc.name, lazy), func(t *testing.T) {
				f := newDirNamesFixture(t)
				before := f.entries(t)
				ctx := context.Background()
				shards := map[string]string{"s1": models.TenantActivityStatusHOT}
				if tc.shard != "" {
					shards[tc.shard] = tc.status
				}
				state := localShards(shards)
				class := storedClassWithTargetVectors("Good")
				valid := class.Properties
				if tc.property != nil {
					class.Properties = append(slices.Clone(valid), tc.property)
				}
				repo, m := f.open(t, state)
				repo.config.EnableLazyLoadShards = boolPtr(lazy)
				repo.schemaGetter.(*fakeSchemaGetter).schema.Objects.Classes = []*models.Class{class}

				require.ErrorContains(t, m.UpdateIndex(ctx, class, state), tc.wantErr)
				require.Nil(t, repo.GetIndex("Good"))
				require.NoDirExists(t, filepath.Join(f.root, "good", "s1"))
				require.Equal(t, before, f.entries(t))

				delete(state.Physical, tc.shard)
				class.Properties = valid
				require.NoError(t, m.UpdateIndex(ctx, class, state))
				require.NotNil(t, repo.GetIndex("Good").shards.Load("s1"))
				require.Equal(t, before, f.entries(t))
			})
		}
	}
}

// victimProperty has no index. Without the name checks, loading a shard would
// delete the directories its name leads to. lsm/property_<name> resolves to
// parent/victim.
func victimProperty() *models.Property {
	return &models.Property{
		Name:              "x/../../../../../victim",
		DataType:          schema.DataTypeInt.PropString(),
		IndexFilterable:   boolPtr(false),
		IndexSearchable:   boolPtr(false),
		IndexRangeFilters: boolPtr(false),
	}
}

// A backup would archive the files the name leads to.
func TestInvalidShardName_RefusesBackup(t *testing.T) {
	const hot = models.TenantActivityStatusHOT
	for _, tc := range []struct {
		name     string
		key      string
		physical sharding.Physical // joins an open collection that holds the valid shard "s1"
	}{
		{name: "key on this node", key: "../far", physical: sharding.Physical{Name: "../far", BelongsToNodes: []string{"node1"}, Status: hot}},
		{name: "key on another node", key: "../far", physical: sharding.Physical{Name: "../far", BelongsToNodes: []string{"node2"}, Status: hot}},
		{name: "name under a valid key", key: "s2", physical: sharding.Physical{Name: "../far", BelongsToNodes: []string{"node1"}, Status: hot}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := localShards(map[string]string{"s1": hot})
			repo, _ := newDirNamesFixture(t).open(t, state, storedClassWithTargetVectors("Good"))
			installNoLiveReindexLookup(repo)
			state.Physical[tc.key] = tc.physical

			err := repo.Backupable(context.Background(), []string{"Good"})

			require.ErrorContains(t, err, `a restore would refuse class Good: shard "../far"`)
		})
	}
}

// The property reaches an index that is already open.
func TestInvalidPropertyName_TouchesNoFiles(t *testing.T) {
	load := func(ctx context.Context, idx *Index) error {
		_, release, err := idx.getOrInitShard(ctx, "s1")
		release()
		return err
	}
	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, m *Migrator, idx *Index, class *models.Class) error
	}{
		{name: "added", run: func(ctx context.Context, m *Migrator, idx *Index, _ *models.Class) error {
			if err := load(ctx, idx); err != nil {
				return err
			}
			filterable := victimProperty()
			filterable.IndexFilterable = boolPtr(true)
			return m.AddProperty(ctx, "Good", filterable)
		}},
		{name: "updated", run: func(ctx context.Context, m *Migrator, idx *Index, _ *models.Class) error {
			if err := load(ctx, idx); err != nil {
				return err
			}
			return m.UpdateProperty(ctx, "Good", victimProperty())
		}},
		{name: "in the class when a shard loads", run: func(ctx context.Context, _ *Migrator, idx *Index, class *models.Class) error {
			class.Properties = append(class.Properties, victimProperty())
			return load(ctx, idx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDirNamesFixture(t)
			before := f.entries(t)
			class := storedClassWithTargetVectors("Good")
			repo, m := f.open(t, localShards(map[string]string{"s1": models.TenantActivityStatusHOT}), class)

			err := tc.run(context.Background(), m, repo.GetIndex("Good"), class)

			require.ErrorContains(t, err, "invalid property name")
			require.Equal(t, before, f.entries(t))
		})
	}
}
