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
	"errors"
	"os"
	"path"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// errInjectedMemoryPressure is only reachable from inside LazyLoadShard.loadIfCold,
// so a test can assert on it to tell that a shard was force-loaded.
var errInjectedMemoryPressure = errors.New("memory pressure: injected")

// failingAllocChecker fails every mapping reservation, so LazyLoadShard.loadIfCold
// (and therefore mustLoad) fails for any shard that gets force-loaded.
type failingAllocChecker struct{}

func (failingAllocChecker) CheckAlloc(int64) error { return nil }

func (failingAllocChecker) CheckMappingAndReserve(int64, int) error {
	return errInjectedMemoryPressure
}

func (failingAllocChecker) Refresh(bool) {}

// addPropertyLazyFixture wires a lazy-load-enabled repo whose shards start cold.
//
// schemaClass is the class returned by getClass(); tests grow it to simulate a
// schema property-add. It is a distinct object from the class snapshot captured
// inside each LazyLoadShard, so a shard that reuses its frozen snapshot instead
// of re-reading the schema at load would miss the added property.
type addPropertyLazyFixture struct {
	migrator    *Migrator
	index       *Index
	schemaClass *models.Class
}

// newLazyLoadRepo wires a lazy-load-enabled repo whose shards start cold and
// stay cold, so a test decides when each one loads.
// It registers no Shutdown cleanup — callers own the repo's lifecycle.
func newLazyLoadRepo(t *testing.T, shardState *sharding.State, opts ...func(*Config)) (*DB, *Migrator, *fakeSchemaGetter) {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, shardState, true, -1, opts...)
	return repo, migrator, schemaGetter
}

// newLazyLoadRepoWithConfig wires a repo with EnableLazyLoadShards and
// LazyLoadShardWarmupMinObjects set as given, then applies opts, returning the
// log hook so a test can read what startup logged.
func newLazyLoadRepoWithConfig(t *testing.T, shardState *sharding.State,
	lazyLoad bool, warmupMinObjects int64, opts ...func(*Config),
) (*DB, *Migrator, *fakeSchemaGetter, *test.Hook) {
	t.Helper()
	ctx := testCtx()
	logger, hook := test.NewNullLogger()

	baseMetrics := monitoring.GetMetrics()
	metricsCopy := *baseMetrics
	metricsCopy.Registerer = monitoring.NoopRegisterer
	metrics := &metricsCopy

	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().LocalActiveShardsCount(mock.Anything).Return(len(shardState.AllPhysicalShards()), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		return readFunc(&models.Class{Class: className}, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().HasActiveSourceReplicationForShard(mock.Anything, mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().HasActiveTargetReplicationForShard(mock.Anything, mock.Anything, mock.Anything).Return(false).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()

	cfg := Config{
		RootPath:                      t.TempDir(),
		QueryMaximumResults:           10000,
		MaxImportGoroutinesFactor:     1,
		EnableLazyLoadShards:          boolPtr(lazyLoad),
		LazyLoadShardWarmupMinObjects: warmupMinObjects,
		MemtablesFlushDirtyAfter:      int(time.Hour.Seconds()),
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	repo, err := New(logger, "node1", cfg,
		&FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{},
		&FakeReplicationClient{}, metrics, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil,
	)
	require.NoError(t, err)
	repo.SetSchemaGetter(schemaGetter)
	// WaitForStartup without the resource scan: the scan ticks twice a second
	// against the real disk, so it would undo a resource transition a test makes
	// by hand. Tests that want one drive the scan themselves.
	require.NoError(t, repo.init(ctx))
	repo.startupComplete.Store(true)

	return repo, NewMigrator(repo, logger, "node1"), schemaGetter, hook
}

func newAddPropertyLazyFixture(t *testing.T, className string, shardState *sharding.State, opts ...func(*Config)) *addPropertyLazyFixture {
	t.Helper()
	return newClassLazyFixture(t, func() *models.Class { return newClassWithWarmProp(className) }, shardState, opts...)
}

// newClassLazyFixture is newAddPropertyLazyFixture for the class newClass returns on each call.
func newClassLazyFixture(t *testing.T, newClass func() *models.Class, shardState *sharding.State, opts ...func(*Config)) *addPropertyLazyFixture {
	t.Helper()
	ctx := testCtx()
	repo, migrator, schemaGetter := newLazyLoadRepo(t, shardState, opts...)
	t.Cleanup(func() { repo.Shutdown(context.Background()) })

	class := newClass()
	require.NoError(t, migrator.AddClass(ctx, class))
	// Serve a distinct class object from getClass() so that only the code path
	// that re-reads the schema at load sees a property added after AddClass.
	schemaClass := newClass()
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{schemaClass}}}

	index := repo.GetIndex(context.Background(), schema.ClassName(class.Class))
	require.NotNil(t, index)

	return &addPropertyLazyFixture{migrator: migrator, index: index, schemaClass: schemaClass}
}

// coldShards returns every shard as an unloaded LazyLoadShard, keyed by name,
// asserting none is loaded yet.
func (f *addPropertyLazyFixture) coldShards(t *testing.T) map[string]*LazyLoadShard {
	t.Helper()
	shards := map[string]*LazyLoadShard{}
	f.index.shards.Range(func(name string, shard ShardLike) error {
		lazyShard, ok := shard.(*LazyLoadShard)
		require.True(t, ok, "shard should be a LazyLoadShard")
		require.False(t, lazyShard.isLoaded(), "shard %q should start cold", name)
		shards[name] = lazyShard
		return nil
	})
	require.NotEmpty(t, shards)
	return shards
}

func newClassWithWarmProp(className string) *models.Class {
	return &models.Class{
		Class:               className,
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
		Properties:          []*models.Property{textProp("warm", true)},
	}
}

// textProp is a text property; indexed controls whether it carries an inverted
// index and therefore whether loading a shard must create a bucket for it.
func textProp(name string, indexed bool) *models.Property {
	return &models.Property{
		Name:            name,
		DataType:        schema.DataTypeText.PropString(),
		Tokenization:    models.PropertyTokenizationWhitespace,
		IndexFilterable: &indexed,
		IndexSearchable: &indexed,
	}
}

// Adding properties to a class whose shards are cold must not force-load those
// shards; each property is materialized the next time a shard loads, and only
// if it carries an inverted index.
func TestAddProperty_ColdShardMaterializesAtLoad(t *testing.T) {
	ctx := testCtx()

	cases := []struct {
		name        string
		props       []*models.Property
		wantBuckets map[string]bool // property name -> bucket expected after load
	}{
		{
			name:        "single indexed property",
			props:       []*models.Property{textProp("indexedA", true)},
			wantBuckets: map[string]bool{"indexedA": true},
		},
		{
			name:        "multiple indexed properties at once",
			props:       []*models.Property{textProp("indexedA", true), textProp("indexedB", true)},
			wantBuckets: map[string]bool{"indexedA": true, "indexedB": true},
		},
		{
			name:        "property without inverted index creates no bucket",
			props:       []*models.Property{textProp("noIndex", false)},
			wantBuckets: map[string]bool{"noIndex": false},
		},
		{
			name:        "mix of indexed and non-indexed properties",
			props:       []*models.Property{textProp("indexedA", true), textProp("noIndex", false)},
			wantBuckets: map[string]bool{"indexedA": true, "noIndex": false},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, "AddPropCold", singleShardState())
			cold := f.coldShards(t)

			// Mirror the real apply order: the schema carries the new properties
			// before the store update runs.
			f.schemaClass.Properties = append(f.schemaClass.Properties, tc.props...)
			require.NoError(t, f.migrator.AddProperty(ctx, f.schemaClass.Class, tc.props...))

			for name, shard := range cold {
				require.False(t, shard.isLoaded(), "shard %q must not be force-loaded by add-property", name)
			}

			for _, shard := range cold {
				_, _, err := shard.loadIfCold(ctx)
				require.NoError(t, err)
				for propName, want := range tc.wantBuckets {
					bucket := shard.Store().Bucket(helpers.BucketFromPropNameLSM(propName))
					if want {
						require.NotNil(t, bucket, "bucket for %q must exist after load", propName)
					} else {
						require.Nil(t, bucket, "bucket for %q must not be created", propName)
					}
				}
			}
		})
	}
}

// Loading a shard reflects schema changes made after it was created, not the
// snapshot captured at creation. Exercised here without any add-property call
// so it pins the load-time refresh on its own.
func TestLazyLoadShard_LoadReflectsSchemaChangedWhileCold(t *testing.T) {
	ctx := testCtx()
	f := newAddPropertyLazyFixture(t, "LoadRefresh", singleShardState())
	cold := f.coldShards(t)

	prop := textProp("addedWhileCold", true)
	f.schemaClass.Properties = append(f.schemaClass.Properties, prop)

	for _, shard := range cold {
		_, _, err := shard.loadIfCold(ctx)
		require.NoError(t, err)
		require.NotNil(t, shard.Store().Bucket(helpers.BucketFromPropNameLSM(prop.Name)),
			"load must reflect the property added while the shard was cold")
	}
}

// A loaded shard gets the new property's bucket immediately, while its cold
// siblings are left untouched and materialize the property only when they load.
func TestAddProperty_LoadedAndColdShardsMix(t *testing.T) {
	ctx := testCtx()
	f := newAddPropertyLazyFixture(t, "AddPropMix", multiShardState())
	shards := f.coldShards(t)
	require.Greater(t, len(shards), 1, "need multiple shards to exercise the mix")

	// Warm exactly one shard.
	var warmName string
	for name, shard := range shards {
		_, _, err := shard.loadIfCold(ctx)
		require.NoError(t, err)
		warmName = name
		break
	}

	prop := textProp("mixProp", true)
	f.schemaClass.Properties = append(f.schemaClass.Properties, prop)
	require.NoError(t, f.migrator.AddProperty(ctx, f.schemaClass.Class, prop))

	bucketName := helpers.BucketFromPropNameLSM(prop.Name)
	for name, shard := range shards {
		if name == warmName {
			require.NotNil(t, shard.Store().Bucket(bucketName),
				"loaded shard %q must get the bucket during add-property", name)
			continue
		}
		require.False(t, shard.isLoaded(), "cold shard %q must not be force-loaded", name)
		_, _, err := shard.loadIfCold(ctx)
		require.NoError(t, err)
		require.NotNil(t, shard.Store().Bucket(bucketName),
			"cold shard %q must materialize the bucket at load", name)
	}
}

// Adding a property must not panic (via mustLoad) when a cold shard's load would
// fail — the schema apply that carries the add must survive memory pressure.
func TestAddProperty_ColdShardLoadFailureDoesNotPanic(t *testing.T) {
	ctx := testCtx()
	f := newAddPropertyLazyFixture(t, "AddPropNoPanic", singleShardState())
	cold := f.coldShards(t)
	// Force any load attempt to fail: a force-load here would panic via mustLoad.
	for _, shard := range cold {
		shard.memMonitor = failingAllocChecker{}
	}

	prop := textProp("underPressure", true)
	f.schemaClass.Properties = append(f.schemaClass.Properties, prop)

	require.NotPanics(t, func() {
		require.NoError(t, f.migrator.AddProperty(ctx, f.schemaClass.Class, prop))
	})
	for name, shard := range cold {
		require.False(t, shard.isLoaded(), "cold shard %q must remain unloaded", name)
	}
}

// preventShutdown must return a callable release even when the load it triggers
// fails, so a caller can defer the release before checking the error.
func TestLazyLoadShard_PreventShutdownAlwaysReturnsRelease(t *testing.T) {
	cases := []struct {
		name      string
		loadFails bool
	}{
		{name: "load succeeds"},
		{name: "load fails", loadFails: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, "PreventShutdownRelease", singleShardState())

			for name, shard := range f.coldShards(t) {
				if tc.loadFails {
					shard.memMonitor = failingAllocChecker{}
				}

				release, err := shard.preventShutdown()
				require.NotNil(t, release, "release for shard %q must never be nil", name)
				if tc.loadFails {
					require.Error(t, err)
					require.False(t, shard.isLoaded(), "shard %q must remain unloaded", name)
				} else {
					require.NoError(t, err)
				}
				release()
			}
		})
	}
}

// A failed shard init must name the shard and the index: the errors raised
// while initializing carry no such context of their own, and the caller may be
// one branch of a multi-shard fan-out.
func TestGetOrInitShard_InitFailureNamesShard(t *testing.T) {
	f := newAddPropertyLazyFixture(t, "InitFailureContext", singleShardState())
	f.index.allocChecker = failingAllocChecker{}

	shard, release, err := f.index.getOrInitShard(testCtx(), "uninitialized-shard")
	require.NotNil(t, release)
	defer release()
	require.Nil(t, shard)

	require.ErrorContains(t, err, `init local shard "uninitialized-shard"`)
	require.ErrorContains(t, err, f.index.ID())
	require.ErrorContains(t, err, "memory pressure")
}

// awaitStartupWarmup waits out the background sweep that loads a lazy
// collection's shards one per second after startup, and shuts down whatever it
// loaded so every shard is cold again. The sweep walks each shard once, so
// nothing loads behind a test that waited for it here.
func (f *addPropertyLazyFixture) awaitStartupWarmup(t *testing.T) {
	t.Helper()
	require.Eventually(t, f.index.allShardsReady.Load, 30*time.Second, 20*time.Millisecond,
		"the startup sweep should finish")

	f.index.shards.Range(func(name string, shard ShardLike) error {
		lazyShard, ok := shard.(*LazyLoadShard)
		require.True(t, ok, "shard should be a LazyLoadShard")
		if lazyShard.isLoaded() {
			require.NoError(t, lazyShard.Shutdown(testCtx()), "shard %q should go cold again", name)
		}
		return nil
	})
}

// coldTestObject builds an object for the class newClassWithWarmProp defines.
func coldTestObject(className string) *storobj.Object {
	return &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:         strfmt.UUID(uuid.NewString()),
			Class:      className,
			Properties: map[string]interface{}{"warm": "object count fixture"},
		},
	}
}

// writeCountedObjects writes n objects and returns the shard cold with them in a
// segment a cold count can read: flushing while the shard runs writes each new
// segment's sidecar, and the count comes from those sidecars.
func writeCountedObjects(t *testing.T, shard *LazyLoadShard, className string, n int) {
	t.Helper()
	ctx := testCtx()
	_, _, err := shard.loadIfCold(ctx)
	require.NoError(t, err)
	for range n {
		require.NoError(t, shard.PutObject(ctx, coldTestObject(className)))
	}
	require.NoError(t, shard.Store().FlushMemtables(ctx))
	require.NoError(t, shard.Shutdown(ctx))
	require.False(t, shard.isLoaded(), "shard %q should be cold again", shard.Name())
}

// writeUncountedObjects writes n objects and returns the shard cold with them in
// a segment a cold count cannot read: the shutdown flush writes the segment but
// not the sidecar holding its object count, which the next load derives.
func writeUncountedObjects(t *testing.T, shard *LazyLoadShard, className string, n int) {
	t.Helper()
	ctx := testCtx()
	_, _, err := shard.loadIfCold(ctx)
	require.NoError(t, err)
	for range n {
		require.NoError(t, shard.PutObject(ctx, coldTestObject(className)))
	}
	require.NoError(t, shard.Shutdown(ctx))
	require.False(t, shard.isLoaded(), "shard %q should be cold again", shard.Name())
}

// A cold shard answers ObjectCountAsync by listing its objects directory and
// reading a sidecar per segment. nodeWideMetricsObserver asks every shard every
// 30 seconds, and a cold shard cannot move that number without loading first,
// so the answer is cached.
func TestLazyLoadShard_ObjectCountAsyncCachesColdCount(t *testing.T) {
	ctx := testCtx()
	const className = "ColdObjectCount"

	cases := []struct {
		name    string
		objects int
	}{
		{name: "empty shard"},
		{name: "single object", objects: 1},
		{name: "many objects", objects: 7},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, className, singleShardState())
			f.awaitStartupWarmup(t)

			for name, shard := range f.coldShards(t) {
				writeCountedObjects(t, shard, className, tc.objects)

				first, err := shard.ObjectCountAsync(ctx)
				require.NoError(t, err)
				require.EqualValues(t, tc.objects, first, "cold read must count what shard %q has on disk", name)

				// A second disk read cannot succeed once the objects directory is gone, so
				// any answer at all proves the count came from the cache.
				require.NoError(t, os.RemoveAll(path.Join(shard.pathLSM(), helpers.ObjectsBucketLSM)))

				second, err := shard.ObjectCountAsync(ctx)
				require.NoError(t, err, "shard %q re-read the objects directory", name)
				require.EqualValues(t, tc.objects, second)
			}
		})
	}
}

// breakProplenTracker makes the shard's next load fail after NewShard has
// already opened the objects bucket and written its segment sidecars, by
// putting a directory where initProplenTracker expects a file.
func breakProplenTracker(t *testing.T, shard *LazyLoadShard) {
	t.Helper()
	plPath := path.Join(path.Dir(shard.pathLSM()), "proplengths")
	require.NoError(t, os.RemoveAll(plPath))
	require.NoError(t, os.Mkdir(plPath, os.ModePerm))
}

// A load writes the segment sidecars a cold count reads, so the count cached
// before it is stale — even when the load fails partway and leaves the shard
// cold. A load that fails before reaching NewShard has touched nothing, so the
// cache still holds.
func TestLazyLoadShard_LoadInvalidatesCachedColdCount(t *testing.T) {
	ctx := testCtx()
	const (
		className = "ColdObjectCountInvalidation"
		counted   = 5 // objects a cold read counts, because their segment has its sidecar
		uncounted = 3 // objects whose segment gets its sidecar only at the next load
	)

	cases := []struct {
		name      string
		breakLoad func(t *testing.T, shard *LazyLoadShard)
		wantErr   bool
		// wantCached asserts the answer came from the cache, not from disk.
		wantCached bool
		wantCount  int64
	}{
		{
			name:      "load succeeds",
			breakLoad: func(*testing.T, *LazyLoadShard) {},
			wantCount: counted + uncounted,
		},
		{
			name:      "load fails after touching disk",
			breakLoad: breakProplenTracker,
			wantErr:   true,
			wantCount: counted + uncounted,
		},
		{
			name: "load fails before touching disk",
			breakLoad: func(_ *testing.T, shard *LazyLoadShard) {
				shard.memMonitor = failingAllocChecker{}
			},
			wantErr:    true,
			wantCached: true,
			wantCount:  counted,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, className, singleShardState())
			f.awaitStartupWarmup(t)

			for name, shard := range f.coldShards(t) {
				writeCountedObjects(t, shard, className, counted)
				writeUncountedObjects(t, shard, className, uncounted)

				cold, err := shard.ObjectCountAsync(ctx)
				require.NoError(t, err)
				require.EqualValues(t, counted, cold,
					"shard %q counts the segments whose sidecar is on disk", name)

				tc.breakLoad(t, shard)
				_, _, loadErr := shard.loadIfCold(ctx)
				if tc.wantErr {
					require.Error(t, loadErr)
				} else {
					require.NoError(t, loadErr)
				}

				// Go cold again, so the next count comes from the cold path rather than
				// from the loaded shard.
				require.NoError(t, shard.Shutdown(ctx))

				if tc.wantCached {
					// A disk read cannot succeed once the objects directory is gone, so
					// any answer at all proves the cache survived the failed load.
					require.NoError(t, os.RemoveAll(path.Join(shard.pathLSM(), helpers.ObjectsBucketLSM)))
				}

				count, err := shard.ObjectCountAsync(ctx)
				require.NoError(t, err)
				require.EqualValues(t, tc.wantCount, count,
					"cold count for shard %q after the load attempt", name)
			}
		})
	}
}

// background_warmup tells an operator whether this collection runs the startup
// sweep at all, and warmup_min_objects which shards it then loads. An eager
// collection runs no sweep, whatever LazyLoadShardWarmupMinObjects is set to.
func TestMigratorAddClass_LogsBackgroundWarmup(t *testing.T) {
	ctx := testCtx()

	cases := []struct {
		name             string
		lazyLoad         bool
		warmupMinObjects int64
		want             bool
	}{
		{name: "lazy loading with warmup", lazyLoad: true, want: true},
		{name: "lazy loading with a threshold", lazyLoad: true, warmupMinObjects: 1000, want: true},
		{name: "lazy loading with warmup turned off", lazyLoad: true, warmupMinObjects: -1},
		{name: "eager loading with warmup"},
		{name: "eager loading with warmup turned off", warmupMinObjects: -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo, migrator, _, hook := newLazyLoadRepoWithConfig(t, singleShardState(), tc.lazyLoad, tc.warmupMinObjects)
			t.Cleanup(func() { repo.Shutdown(context.Background()) })

			require.NoError(t, migrator.AddClass(ctx, newClassWithWarmProp("WarmupLogging")))

			// Warnings on the same action carry no background_warmup field.
			var logged []interface{}
			for _, entry := range hook.AllEntries() {
				warmup, ok := entry.Data["background_warmup"]
				if ok && entry.Data["action"] == "lazy_shard_auto_detection" {
					logged = append(logged, warmup)
				}
			}
			require.Equal(t, []interface{}{tc.want}, logged)
		})
	}
}

// noLoadReaders lists the LazyLoadShard readers that never load the shard, each
// with the answer it must return while the shard is cold.
var noLoadReaders = []struct {
	name  string
	check func(t *testing.T, l *LazyLoadShard)
}{
	{"isLoaded", func(t *testing.T, l *LazyLoadShard) {
		require.False(t, l.isLoaded())
	}},
	{"Activity", func(t *testing.T, l *LazyLoadShard) {
		read, write := l.Activity()
		require.Equal(t, [2]int32{0, 0}, [2]int32{read, write})
	}},
	{"GetStatus", func(t *testing.T, l *LazyLoadShard) {
		require.Equal(t, storagestate.StatusLazyLoading, l.GetStatus())
	}},
	{"GetStatusReason", func(t *testing.T, l *LazyLoadShard) {
		require.Equal(t, storagestate.StatusLazyLoading.String(), l.GetStatusReason())
	}},
	{"HashTreeRoot", func(t *testing.T, l *LazyLoadShard) {
		_, ok := l.HashTreeRoot()
		require.False(t, ok)
	}},
	{"HashTreeLevel", func(t *testing.T, l *LazyLoadShard) {
		_, err := l.HashTreeLevel(context.Background(), 0, nil)
		require.ErrorIs(t, err, errAsyncReplicationNotActive)
	}},
	{"AsyncCheckpointRoot", func(t *testing.T, l *LazyLoadShard) {
		_, _, _, ok := l.AsyncCheckpointRoot(context.Background())
		require.False(t, ok)
	}},
	{"IsAsyncCheckpointHostable", func(t *testing.T, l *LazyLoadShard) {
		require.False(t, l.IsAsyncCheckpointHostable())
	}},
	{"hasGeoIndexForProp", func(t *testing.T, l *LazyLoadShard) {
		require.False(t, l.hasGeoIndexForProp("location"))
	}},
	{"migrationRecordStore", func(t *testing.T, l *LazyLoadShard) {
		require.Nil(t, l.migrationRecordStore())
	}},
	{"DebugGetDocIdLockStatus", func(t *testing.T, l *LazyLoadShard) {
		_, err := l.DebugGetDocIdLockStatus()
		require.Error(t, err)
	}},
}

// A shard that was shut down is cold again, so each noLoadReaders entry must
// answer the same after a loadIfCold and Shutdown as before the first loadIfCold.
func TestLazyLoadShard_NoLoadReadersAfterShutdown(t *testing.T) {
	ctx := context.Background()
	repo, index := newReplConfigDeadlockFixture(t, "NoLoadReadersAfterShutdown")
	lazy := soleColdShard(t, index)

	for _, reader := range noLoadReaders {
		t.Run("cold/"+reader.name, func(t *testing.T) { reader.check(t, lazy) })
	}

	_, _, err := lazy.loadIfCold(ctx)
	require.NoError(t, err)
	require.True(t, lazy.isLoaded(), "precondition: the reads below happen after a real load")
	require.NoError(t, lazy.Shutdown(ctx))

	for _, reader := range noLoadReaders {
		t.Run("after shutdown/"+reader.name, func(t *testing.T) { reader.check(t, lazy) })
	}

	require.NoError(t, repo.Shutdown(context.Background()))
}

// The noLoadReaders run without l.mutex while the shard loads and shuts down.
// Each must read the shard pointer once, or a shutdown between its nil check and
// its use makes it dereference nil.
func TestLazyLoadShard_NoLoadReadersAcrossLoadAndShutdown(t *testing.T) {
	ctx := context.Background()
	repo, index := newReplConfigDeadlockFixture(t, "NoLoadReadersConcurrent")
	lazy := soleColdShard(t, index)

	stop := make(chan struct{})
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		for {
			select {
			case <-stop:
				return
			default:
			}
			// The answers depend on timing, so only the calls are under test.
			lazy.isLoaded()
			lazy.Activity()
			lazy.GetStatus()
			lazy.HashTreeRoot()
			lazy.AsyncCheckpointRoot(ctx)
			lazy.hasGeoIndexForProp("location")
			lazy.migrationRecordStore()
			lazy.DebugGetDocIdLockStatus()
		}
	}()

	for i := 0; i < 3; i++ {
		_, _, err := lazy.loadIfCold(ctx)
		require.NoError(t, err)
		require.True(t, lazy.isLoaded())
		require.NoError(t, lazy.Shutdown(ctx))
		require.False(t, lazy.isLoaded())
	}

	close(stop)
	<-reading
	require.NoError(t, repo.Shutdown(context.Background()))
}

// The shards status endpoint reports on cold shards without loading them,
// locally and for a remote node asking this one.
func TestShardsStatusEndpoint_DoesNotForceLoadColdShards(t *testing.T) {
	ctx := testCtx()
	const className = "ShardsStatusCold"
	f := newAddPropertyLazyFixture(t, className, multiShardState())
	cold := f.coldShards(t)

	perNode, statuses, err := f.migrator.GetShardsStorageStatus(ctx, className, "")
	require.NoError(t, err)
	sizes, err := f.migrator.GetShardsQueueSize(ctx, className, "")
	require.NoError(t, err)

	for name, shard := range cold {
		require.Equal(t, storagestate.StatusLazyLoading.String(), statuses[name])
		for node, status := range perNode[name] {
			require.Equal(t, storagestate.StatusLazyLoading.String(), status, "node %s", node)
		}
		require.Zero(t, sizes[name])

		status, err := f.index.IncomingGetShardStatus(ctx, name)
		require.NoError(t, err)
		require.Equal(t, storagestate.StatusLazyLoading.String(), status)
		size, err := f.index.IncomingGetShardQueueSize(ctx, name)
		require.NoError(t, err)
		require.Zero(t, size)

		require.False(t, shard.isLoaded(), "cold shard %q must not be force-loaded", name)
	}

	// a loaded shard still reports its own status, and once unloaded is not loaded again
	for name, shard := range cold {
		_, _, err := shard.loadIfCold(ctx)
		require.NoError(t, err)
		_, statuses, err := f.migrator.GetShardsStorageStatus(ctx, className, "")
		require.NoError(t, err)
		require.Equal(t, storagestate.StatusReady.String(), statuses[name])

		// a vector-index drop holds the lazy mutex of a loaded shard for the whole drop
		shard.mutex.Lock()
		var (
			listed   map[string]string
			incoming string
			size     int64
			errs     [3]error
		)
		done := make(chan struct{})
		logger, _ := test.NewNullLogger()
		enterrors.GoWrapper(func() {
			defer close(done)
			_, listed, errs[0] = f.migrator.GetShardsStorageStatus(ctx, className, "")
			incoming, errs[1] = f.index.IncomingGetShardStatus(ctx, name)
			size, errs[2] = f.index.IncomingGetShardQueueSize(ctx, name)
		}, logger)
		waited := false
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			waited = true
		}
		shard.mutex.Unlock()
		<-done
		require.False(t, waited, "a status read waited on the mutex of a loaded lazy shard")
		require.NoError(t, errors.Join(errs[:]...))
		require.Equal(t, storagestate.StatusReady.String(), listed[name])
		require.Equal(t, storagestate.StatusReady.String(), incoming)
		require.Zero(t, size)

		require.NoError(t, shard.Shutdown(ctx))
		_, statuses, err = f.migrator.GetShardsStorageStatus(ctx, className, "")
		require.NoError(t, err)
		require.Equal(t, storagestate.StatusLazyLoading.String(), statuses[name])
		require.False(t, shard.isLoaded(), "unloaded shard %q must not be loaded again", name)
		break
	}
}

// Activation is applied from the replicated log and that apply is serial, so a
// shard loaded here delays every entry behind it on every node.
func TestUpdateTenants_ActivationDoesNotForceLoadColdShards(t *testing.T) {
	ctx := testCtx()
	f := newAddPropertyLazyFixture(t, "TenantActivation", multiShardState())
	cold := f.coldShards(t)

	updates := make([]*schemaUC.UpdateTenantPayload, 0, len(cold))
	for name := range cold {
		updates = append(updates, &schemaUC.UpdateTenantPayload{
			Name:   name,
			Status: models.TenantActivityStatusHOT,
		})
	}

	require.NoError(t, f.migrator.UpdateTenants(ctx, f.schemaClass, updates, false))

	for name, shard := range cold {
		require.False(t, shard.isLoaded(),
			"activating tenant %q must not materialise its shard inside the apply", name)
	}

	// Still usable: the first touch loads it.
	for name, shard := range cold {
		_, _, err := shard.loadIfCold(ctx)
		require.NoError(t, err, "shard %q must load on demand", name)
		require.True(t, shard.isLoaded(), "shard %q should be loaded after use", name)
		break
	}
}

// With lazy loading off nothing defers the load, so activation must still open the
// shard rather than leave it registered with nobody to open it.
func TestUpdateTenants_ActivationStillLoadsWhenLazyLoadingIsOff(t *testing.T) {
	ctx := testCtx()
	f := newAddPropertyLazyFixture(t, "TenantActivationEager", multiShardState(),
		func(c *Config) { c.EnableLazyLoadShards = boolPtr(false) })

	names := []string{}
	f.index.shards.Range(func(name string, _ ShardLike) error {
		names = append(names, name)
		return nil
	})
	require.NotEmpty(t, names)

	updates := make([]*schemaUC.UpdateTenantPayload, 0, len(names))
	for _, name := range names {
		updates = append(updates, &schemaUC.UpdateTenantPayload{
			Name:   name,
			Status: models.TenantActivityStatusHOT,
		})
	}

	require.NoError(t, f.migrator.UpdateTenants(ctx, f.schemaClass, updates, false))

	for _, name := range names {
		shard := f.index.shards.Load(name)
		require.NotNil(t, shard, "shard %q should be registered", name)
		require.True(t, shardIsLoaded(shard),
			"with lazy loading off, activating tenant %q must open its shard", name)
	}
}

// The DB reload after startup catch-up runs from the apply too, so reconciling
// tenant status must not open every HOT shard it walks.
func TestUpdateIndex_TenantReconcileDoesNotForceLoadHotShards(t *testing.T) {
	ctx := testCtx()
	state := NewMultiTenantShardingStateBuilder().
		WithIndexName("TenantReconcile").
		AddTenant("t1", models.TenantActivityStatusHOT).
		AddTenant("t2", models.TenantActivityStatusHOT).
		Build()

	f := newAddPropertyLazyFixture(t, "TenantReconcile", state)
	cold := f.coldShards(t)

	require.NoError(t, f.migrator.UpdateIndex(ctx, f.schemaClass, state))

	for name, shard := range cold {
		require.False(t, shard.isLoaded(),
			"reconciling tenant %q must not open its shard inside the apply", name)
	}
}

func TestStartupSpecifiedIndexReindexNeverLoadsAnotherClassShard(t *testing.T) {
	tests := []struct {
		name string
		opts []func(*Config)
	}{
		{name: "collector off"},
		{name: "collector on", opts: []func(*Config){withShardUnloader(newFakeShardUnloader())}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newAddPropertyLazyFixture(t, "Unrelated", multiShardState(), tt.opts...)
			cold := f.coldShards(t)
			require.NoError(t, f.migrator.doInvertedReindex(testCtx(), map[string]any{
				"ShardInvertedReindexTask_SpecifiedIndex": map[string][]string{"Target": {"warm"}},
			}))
			for name, shard := range cold {
				require.False(t, shard.isLoaded(), "shard %q", name)
			}
		})
	}
}
