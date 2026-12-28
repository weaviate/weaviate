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
	"encoding/binary"
	"errors"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/cluster/schema/leader"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/loadlimiter"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	esync "github.com/weaviate/weaviate/entities/sync"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/replica"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// seedShardObjectCounter writes a non-zero index counter to disk for a shard so
// that at startup it reads as non-empty and is loaded as a raw *Shard rather than
// deferred as a *LazyLoadShard. Use it in multi-tenant tests that populate a tenant
// and then need the underlying *Shard, mirroring a tenant that already holds data.
func seedShardObjectCounter(t *testing.T, rootPath, className, shardName string) {
	t.Helper()
	dir := filepath.Join(rootPath, indexID(schema.ClassName(className)), shardName)
	require.NoError(t, os.MkdirAll(dir, os.ModePerm))
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], 1)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "indexcount"), buf[:], 0o644))
}

func parkingGaragesSchema() schema.Schema {
	return schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:               "MultiRefParkingGarage",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "location",
							DataType: []string{string(schema.DataTypeGeoCoordinates)},
						},
					},
				},
				{
					Class:               "MultiRefParkingLot",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
				{
					Class:               "MultiRefCar",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "parkedAt",
							DataType: []string{"MultiRefParkingGarage", "MultiRefParkingLot"},
						},
					},
				},
				{
					Class:               "MultiRefDriver",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "drives",
							DataType: []string{"MultiRefCar"},
						},
					},
				},
				{
					Class:               "MultiRefPerson",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "friendsWith",
							DataType: []string{"MultiRefDriver"},
						},
					},
				},
				{
					Class:               "MultiRefSociety",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
						{
							Name:     "hasMembers",
							DataType: []string{"MultiRefPerson"},
						},
					},
				},

				// for classifications test
				{
					Class:               "ExactCategory",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
				{
					Class:               "MainCategory",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{
							Name:         "name",
							DataType:     schema.DataTypeText.PropString(),
							Tokenization: models.PropertyTokenizationWhitespace,
						},
					},
				},
			},
		},
	}
}

func cityCountryAirportSchema() schema.Schema {
	return schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class:               "Country",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{Name: "name", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace},
					},
				},
				{
					Class:               "City",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{Name: "name", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace},
						{Name: "inCountry", DataType: []string{"Country"}},
						{Name: "population", DataType: []string{"int"}},
						{Name: "location", DataType: []string{"geoCoordinates"}},
					},
				},
				{
					Class:               "Airport",
					VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
					InvertedIndexConfig: invertedConfig(),
					Properties: []*models.Property{
						{Name: "code", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace},
						{Name: "phone", DataType: []string{"phoneNumber"}},
						{Name: "inCity", DataType: []string{"City"}},
					},
				},
			},
		},
	}
}

func testCtx() context.Context {
	//nolint:govet
	ctx, _ := context.WithTimeout(context.Background(), 30*time.Second)
	return ctx
}

func getRandomSeed() *rand.Rand {
	return rand.New(rand.NewSource(time.Now().UnixNano()))
}

// installNoLiveReindexLookup installs a ShardReindexActivityLookup
// that reports zero live reindex tasks. Used by test fixtures so
// Shard.HaltForTransfer / Index.refuseIfReindexInFlight do not trip
// the conservative pre-wire refusal during tests that do not
// exercise the gate. Tests that exercise the gate overwrite this
// with their own lookup.
func installNoLiveReindexLookup(db *DB) {
	db.SetShardReindexActivityLookup(func() (ShardReindexActivityLookup, error) {
		return func(string, string) bool { return false }, nil
	})
}

// stubDBWithNoLiveReindex returns a minimally initialized *DB that
// installs the no-live-reindex lookup. Useful for backup tests that
// build a bare &Index{} literal without going through New() or the
// shard fixtures.
func stubDBWithNoLiveReindex() *DB {
	db := &DB{localNodeName: "node1"}
	installNoLiveReindexLookup(db)
	return db
}

func testShard(t testing.TB, ctx context.Context, className string, indexOpts ...func(*Index)) (ShardLike, *Index) {
	return testShardWithSettings(t, ctx, &models.Class{Class: className}, enthnsw.UserConfig{Skip: true},
		false, false, indexOpts...)
}

func testShardMultiTenant(t testing.TB, ctx context.Context, className string, indexOpts ...func(*Index)) (ShardLike, *Index) {
	return testShardWithMultiTenantSettings(t, ctx, &models.Class{Class: className}, enthnsw.UserConfig{Skip: true},
		false, false, indexOpts...)
}

// emptySchemaReader is a local schema that holds no class, so a GetIndex miss
// returns at once.
func emptySchemaReader(t *testing.T) local.SchemaReader {
	sr := local.NewMockSchemaReader(t)
	sr.EXPECT().ReadOnlyVersionedClass(mock.Anything).Return(versioned.Class{}).Maybe()
	return sr
}

func createTestDatabaseWithClass(t *testing.T, metrics *monitoring.PrometheusMetrics, classes ...*models.Class) *DB {
	t.Helper()
	return createTestDatabaseWithNamespaces(t, metrics, nil, classes...)
}

// createTestDatabaseWithNamespaces is createTestDatabaseWithClass with a
// namespace lookup. Qualified class names need one: the shard guard refuses to
// create a shard for a namespaced class it cannot look up.
func createTestDatabaseWithNamespaces(t *testing.T, metrics *monitoring.PrometheusMetrics,
	namespacesExister namespaces.Exister, classes ...*models.Class,
) *DB {
	t.Helper()
	db := openTestDatabase(t, t.TempDir(), singleShardState(), metrics, nil, namespacesExister, classes...)
	t.Cleanup(func() {
		require.NoError(t, db.Shutdown(context.Background()))
	})
	return db
}

// openTestDatabase starts a db at dir. Reopen it with the same shardState, as that
// names the shards. configure, if set, changes the config before the db starts.
func openTestDatabase(t *testing.T, dir string, shardState *sharding.State, metrics *monitoring.PrometheusMetrics,
	configure func(*Config), namespacesExister namespaces.Exister, classes ...*models.Class,
) *DB {
	t.Helper()

	require.NotNil(t, metrics, "metrics parameter cannot be nil")
	metricsCopy := *metrics
	metricsCopy.Registerer = monitoring.NoopRegisterer

	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		for _, class := range classes {
			if className == class.Class {
				return readFunc(class, shardState)
			}
		}
		return nil
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().LocalShards(mock.Anything).Return([]string{"shard1"}, nil).Maybe()
	mockSchemaReader.EXPECT().LocalActiveShardsCount(mock.Anything).Return(1, nil).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
		func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockSchemaReader.EXPECT().ReadOnlyVersionedClass(mock.Anything).Return(versioned.Class{}).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	mockNodeSelector.EXPECT().ClusterHealthScore().Return(0).Maybe()
	config := Config{
		RootPath:                  dir,
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
		TrackVectorDimensions:     true,
		EnableLazyLoadShards:      boolPtr(true),
	}
	if configure != nil {
		configure(&config)
	}
	db, err := New(logrus.New(), "node1", config, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, &metricsCopy, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, namespacesExister)
	require.Nil(t, err)

	setTestSchema(db, &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: classes}},
		shardState: shardState,
	})

	// Default empty backup-gate activity lookup so the pre-wire
	// conservative refusal does not fire for fixtures that never
	// exercise the gate. See setupTestShardWithSettings for the
	// per-test counterpart.
	installNoLiveReindexLookup(db)

	require.Nil(t, db.WaitForStartup(t.Context()))
	return db
}

func publishVectorMetricsFromDB(t *testing.T, db *DB) {
	t.Helper()

	if !db.config.TrackVectorDimensions {
		t.Logf("Vector dimensions tracking is disabled, returning 0")
		return
	}
	// A throwaway observer, not db.metricsObserver: db.metricsObserver's own
	// goroutine keeps prune state between passes, and a second publisher
	// would race it.
	(&nodeWideMetricsObserver{db: db}).publishVectorMetrics(t.Context())
}

func getSingleShardNameFromRepo(repo *DB, className string) string {
	shardName := ""
	if !repo.config.TrackVectorDimensions {
		log.Printf("Vector dimensions tracking is disabled, returning 0")
		return shardName
	}
	index := repo.GetIndex(context.Background(), schema.ClassName(className))
	index.ForEachShard(func(name string, shard ShardLike) error {
		shardName = shard.Name()
		return nil
	})
	return shardName
}

// testSchemaReads answers class, alias and UUID lookups from the schema a test holds,
// and everything else from the mock the DB was built with.
type testSchemaReads struct {
	local.SchemaReader
	schema local.SchemaReader
}

func (r *testSchemaReads) ReadOnlySchema() models.Schema { return r.schema.ReadOnlySchema() }
func (r *testSchemaReads) ReadOnlyClass(name string) *models.Class {
	return r.schema.ReadOnlyClass(name)
}
func (r *testSchemaReads) ResolveAlias(alias string) string { return r.schema.ResolveAlias(alias) }
func (r *testSchemaReads) GetAliasesForClass(c string) []*models.Alias {
	return r.schema.GetAliasesForClass(c)
}

func (r *testSchemaReads) ShardFromUUID(class string, id []byte) string {
	return r.schema.ShardFromUUID(class, id)
}

// mockReader returns the mock behind the index's schema reader.
func mockReader(t testing.TB, i *Index) *local.MockSchemaReader {
	t.Helper()
	r := i.schemaReader
	if reads, ok := r.(*testSchemaReads); ok {
		r = reads.SchemaReader
	}
	m, ok := r.(*local.MockSchemaReader)
	require.True(t, ok, "schema reader is %T", r)
	return m
}

type testSchema interface {
	local.SchemaReader
	leader.SchemaReader
	schemaUC.TenantActivator
}

// setTestSchema wires the schema a test holds into every schema port of db.
func setTestSchema(db *DB, s testSchema) {
	db.SetLeaderSchema(s)
	db.SetTenantActivator(s)
	db.SetSchemaReader(&testSchemaReads{SchemaReader: db.schemaReader, schema: s})
}

func setupTestShardWithSettings(t testing.TB, ctx context.Context, class *models.Class,
	vic schemaConfig.VectorIndexConfig, withStopwords, multiTenant, withAsyncIndexingEnabled bool, indexOpts ...func(*Index),
) (ShardLike, *Index) {
	tmpDir := t.TempDir()
	logger, _ := test.NewNullLogger()
	maxResults := int64(10_000)

	var shardState *sharding.State
	if multiTenant {
		shardState = NewMultiTenantShardingStateBuilder().
			WithIndexName("multi-tenant-index").
			WithNodePrefix("node").
			WithReplicationFactor(1).
			WithTenant("foo-tenant", "HOT").
			Build()
	} else {
		shardState = singleShardState()
	}

	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlyClass(mock.Anything).RunAndReturn(func(name string) *models.Class {
		return &models.Class{Class: name}
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(
		func(_ string, uuid []byte) string { return shardState.Shard("", string(uuid)) }).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	// Shard.AnyActiveMovement (consulted on the scheduler goroutine when the
	// vector index is ready for compression) reads this. Without a stub the
	// unexpected call would FailNow → runtime.Goexit on the scheduler goroutine,
	// leaking the queue's scheduled gauge and hanging DiskQueue.Pause forever.
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	repo, err := New(logger, "node1", Config{
		MemtablesFlushDirtyAfter:  60,
		RootPath:                  tmpDir,
		QueryMaximumResults:       maxResults,
		MaxImportGoroutinesFactor: 1,
		EnableLazyLoadShards:      boolPtr(true),
		AsyncIndexingEnabled:      withAsyncIndexingEnabled,
		HaltForTransferTimeout:    config.DefaultHaltForTransferTimeout,
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	// Install a default empty backup-gate activity lookup so
	// Shard.HaltForTransfer / Index.refuseIfReindexInFlight do not
	// trip the conservative pre-wire refusal in tests that do not
	// install their own lookup. Tests that exercise the gate
	// (reindex_inflight_test.go) overwrite this with their fixture.
	installNoLiveReindexLookup(repo)
	sch := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{class},
		},
	}
	schemaGetter := &fakeSchemaGetter{shardState: shardState, schema: sch}

	iic := schema.InvertedIndexConfig{}
	if class.InvertedIndexConfig != nil {
		iic = inverted.ConfigFromModel(class.InvertedIndexConfig)
	}
	var sd *stopwords.Detector
	if withStopwords {
		sd, err = stopwords.NewDetectorFromConfig(iic.Stopwords)
		require.NoError(t, err)
	}

	metrics, err := NewMetrics(logger, nil, class.Class, "")
	require.NoError(t, err)

	localNodeName := "node1"

	mockRouter := types.NewMockRouter(t)
	mockRouter.EXPECT().GetWriteReplicasLocation(class.Class, mock.Anything, mock.Anything).Return(
		types.WriteReplicaSet{
			Replicas: []types.Replica{{NodeName: localNodeName, ShardName: "shard1", HostAddr: "127.0.0.1"}},
		}, nil,
	).Maybe()
	mockRouter.EXPECT().GetReadReplicasLocation(class.Class, mock.Anything, mock.Anything).Return(
		types.ReadReplicaSet{
			Replicas: []types.Replica{{NodeName: localNodeName, ShardName: "shard1", HostAddr: "127.0.0.1"}},
		}, nil,
	).Maybe()
	mockRouter.EXPECT().
		BuildRoutingPlanOptions(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(tenant, shard string, cl types.ConsistencyLevel, direct string) types.RoutingPlanBuildOptions {
			return types.RoutingPlanBuildOptions{Shard: shard, Tenant: tenant, ConsistencyLevel: cl}
		}).
		Maybe()
	mockRouter.EXPECT().
		BuildReadRoutingPlan(mock.Anything).
		Return(types.ReadRoutingPlan{
			LocalHostname: "127.0.0.1",
			ReplicaSet: types.ReadReplicaSet{
				Replicas: []types.Replica{{NodeName: localNodeName, ShardName: "shard1", HostAddr: "127.0.0.1"}},
			},
		}, nil).
		Maybe()

	nodeResolver := cluster.NewMockNodeResolver(t)
	nodeResolver.EXPECT().NodeHostname(mock.Anything).Return("127.0.0.1", true).Maybe()

	getDeletionStrategy := func() string {
		return models.ReplicationConfigDeletionStrategyNoAutomatedResolution
	}
	repClient := &FakeReplicationClient{}
	replicator, err := replica.NewReplicator(
		class.Class,
		mockRouter,
		nodeResolver,
		localNodeName,
		getDeletionStrategy,
		repClient,
		nil,
		monitoring.GetMetrics(),
		logger,
	)
	require.NoError(t, err)

	idx := &Index{
		Config: IndexConfig{
			NodeName:               "node1",
			EnableLazyLoadShards:   true,
			RootPath:               tmpDir,
			ClassName:              schema.ClassName(class.Class),
			QueryMaximumResults:    maxResults,
			ReplicationFactor:      1,
			HaltForTransferTimeout: config.DefaultHaltForTransferTimeout,
		},
		metrics:                metrics,
		partitioningEnabled:    shardState.PartitioningEnabled,
		invertedIndexConfig:    iic,
		vectorIndexUserConfig:  vic,
		vectorIndexUserConfigs: map[string]schemaConfig.VectorIndexConfig{},
		logger:                 logger,
		leaderSchema:           schemaGetter,
		tenants:                schemaGetter,
		schemaReader:           &testSchemaReads{SchemaReader: mockSchemaReader, schema: schemaGetter},
		centralJobQueue:        repo.jobQueueCh,
		stopwords:              sd,
		allocChecker:           memwatch.NewDummyMonitor(),
		shardCreateLocks:       esync.NewKeyRWLocker(),
		backupLock:             esync.NewKeyRWLocker(),
		scheduler:              repo.scheduler,
		shardLoadLimiter:       loadlimiter.NewLoadLimiter(monitoring.NoopRegisterer, "dummy", 1),
		shardReindexer:         NewShardReindexerV3Noop(),
		bitmapBufPool:          roaringset.NewBitmapBufPoolNoop(),
		replicator:             replicator,
		router:                 mockRouter,
		db:                     repo,
	}
	{
		var presetDetectors map[string]*stopwords.Detector
		if class.InvertedIndexConfig != nil {
			var err error
			presetDetectors, err = stopwords.BuildPresetDetectors(iic.StopwordPresets)
			require.NoError(t, err)
		}
		idx.stopwordProvider.Store(stopwords.NewProvider(sd, presetDetectors))
	}
	idx.closingCtx, idx.closingCancel = context.WithCancel(context.Background())
	idx.closeRequestedCtx, idx.signalCloseRequested = context.WithCancelCause(context.Background())
	idx.initCycleCallbacksNoop()
	for _, opt := range indexOpts {
		opt(idx)
	}
	idx.AsyncIndexingEnabled = withAsyncIndexingEnabled

	shardName := shardState.AllPhysicalShards()[0]

	shard, err := idx.initShard(ctx, shardName, class, nil, idx.Config.EnableLazyLoadShards, true)
	require.NoError(t, err)

	idx.shards.Store(shardName, shard)

	return idx.shards.Load(shardName), idx
}

// Simplified functions that delegate to the common helper
func testShardWithMultiTenantSettings(t testing.TB, ctx context.Context, class *models.Class,
	vic schemaConfig.VectorIndexConfig, withStopwords, withAsyncIndexingEnabled bool, indexOpts ...func(*Index),
) (ShardLike, *Index) {
	return setupTestShardWithSettings(t, ctx, class, vic, withStopwords, true, withAsyncIndexingEnabled, indexOpts...)
}

func testShardWithSettings(t testing.TB, ctx context.Context, class *models.Class,
	vic schemaConfig.VectorIndexConfig, withStopwords, withAsyncIndexingEnabled bool, indexOpts ...func(*Index),
) (ShardLike, *Index) {
	return setupTestShardWithSettings(t, ctx, class, vic, withStopwords, false, withAsyncIndexingEnabled, indexOpts...)
}

// openDescriptorCount returns how many of this process's file descriptors
// refer to the file at filePath, matched by device and inode.
func openDescriptorCount(t *testing.T, filePath string) int {
	t.Helper()

	info, err := os.Stat(filePath)
	require.NoError(t, err)
	want := info.Sys().(*syscall.Stat_t)

	count := 0
	for _, name := range openDescriptorNames(t) {
		fd, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		var got syscall.Stat_t
		// the descriptor /dev/fd was listed through is closed by now, so Fstat fails on it
		if err := syscall.Fstat(fd, &got); err != nil {
			continue
		}
		if got.Dev == want.Dev && got.Ino == want.Ino {
			count++
		}
	}
	return count
}

// openDescriptorNames lists /dev/fd; os.ReadDir fails there on darwin.
func openDescriptorNames(t *testing.T) []string {
	t.Helper()

	dir, err := os.Open("/dev/fd")
	require.NoError(t, err)
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	require.NoError(t, err)
	return names
}

func testObject(className string) *storobj.Object {
	return &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:    strfmt.UUID(uuid.NewString()),
			Class: className,
		},
	}
}

func createRandomObjects(r *rand.Rand, className string, numObj int, vectorDim int) []*storobj.Object {
	obj := make([]*storobj.Object, numObj)

	for i := 0; i < numObj; i++ {
		obj[i] = &storobj.Object{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:    strfmt.UUID(uuid.NewString()),
				Class: className,
			},
			Vector: make([]float32, vectorDim),
		}

		for d := 0; d < vectorDim; d++ {
			obj[i].Vector[d] = r.Float32()
		}
	}
	return obj
}

func createRandomMultiVectorObjects(r *rand.Rand, className string, numObj int, numTokens int, vectorDim int) []*storobj.Object {
	obj := make([]*storobj.Object, numObj)

	for i := 0; i < numObj; i++ {
		obj[i] = &storobj.Object{
			MarshallerVersion: 1,
			Object: models.Object{
				ID:    strfmt.UUID(uuid.NewString()),
				Class: className,
			},
			MultiVectors: make(map[string][][]float32),
		}

		for t := 0; t < numTokens; t++ {
			obj[i].MultiVectors["default"] = make([][]float32, vectorDim)
			for d := 0; d < vectorDim; d++ {
				obj[i].MultiVectors["default"][d] = make([]float32, vectorDim)
				for d2 := 0; d2 < vectorDim; d2++ {
					obj[i].MultiVectors["default"][d][d2] = r.Float32()
				}
			}
		}
	}
	return obj
}

func invertedConfig() *models.InvertedIndexConfig {
	return &models.InvertedIndexConfig{
		CleanupIntervalSeconds: 60,
		Stopwords: &models.StopwordConfig{
			Preset: "none",
		},
		IndexNullState:      true,
		IndexPropertyLength: true,
		UsingBlockMaxWAND:   config.DefaultUsingBlockMaxWAND,
	}
}

// newTestIndex builds an index holding the given shards, ready to be scanned or
// shut down. The live closingCtx keeps ForEachShard from short-circuiting.
func newTestIndex(t *testing.T, logger logrus.FieldLogger, className string,
	reader local.SchemaReader, shards map[string]ShardLike,
) *Index {
	t.Helper()

	closingCtx, closingCancel := context.WithCancel(context.Background())
	t.Cleanup(closingCancel)

	idx := &Index{
		Config:        IndexConfig{NodeName: "node1", ClassName: schema.ClassName(className)},
		logger:        logger,
		schemaReader:  reader,
		closingCtx:    closingCtx,
		closingCancel: closingCancel,
	}
	idx.closeRequestedCtx, idx.signalCloseRequested = context.WithCancelCause(context.Background())
	for name, shard := range shards {
		idx.shards.Store(name, shard)
	}
	return idx
}

// shutdownIndexOnCleanup stops the index's cycle goroutines before t.TempDir's RemoveAll; tolerates a mid-test shutdown.
func shutdownIndexOnCleanup(t *testing.T, index *Index) {
	t.Helper()
	t.Cleanup(func() {
		if err := index.Shutdown(context.Background()); err != nil && !errors.Is(err, errAlreadyShutdown) {
			t.Errorf("shutdown index: %v", err)
		}
	})
}

// slowestEntries splits a slowest_indexes or slowest_shards value into its
// name=duration entries.
func slowestEntries(field any) []string {
	return strings.Split(field.(string), ",")
}
