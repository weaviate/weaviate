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
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"
	logrusTest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
	shardingConfig "github.com/weaviate/weaviate/usecases/sharding/config"
)

// isolationSchema serves one sharding state per class. While hidden, both
// the schema getter and the schema reader report an empty schema, as they do
// when the DB is opened before raft restores the schema.
type isolationSchema struct {
	*fakeSchemaGetter
	mu     sync.Mutex
	states map[string]*sharding.State
	order  []*models.Class
	hidden bool
}

func newIsolationSchema() *isolationSchema {
	return &isolationSchema{fakeSchemaGetter: &fakeSchemaGetter{}, states: map[string]*sharding.State{}}
}

func (p *isolationSchema) readOnlySchema() models.Schema {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hidden || p.schema.Objects == nil {
		return models.Schema{}
	}
	return *p.schema.Objects
}

func (p *isolationSchema) GetSchemaSkipAuth() schema.Schema {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.hidden {
		return schema.Schema{}
	}
	return p.schema
}

func (p *isolationSchema) state(class string) *sharding.State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.states[class]
}

func (p *isolationSchema) CopyShardingState(c string) *sharding.State { return p.state(c) }

func (p *isolationSchema) ShardFromUUID(c string, u []byte) string {
	return p.state(c).Shard("", string(u))
}

func (p *isolationSchema) ShardOwner(string, string) (string, error) { return "node1", nil }

func (p *isolationSchema) ShardReplicas(string, string) ([]string, error) {
	return []string{"node1"}, nil
}

func (p *isolationSchema) add(t *testing.T, c *models.Class, multiTenant bool) *sharding.State {
	if multiTenant {
		c.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
	}
	cfg, err := shardingConfig.ParseConfig(nil, 1)
	require.NoError(t, err)
	st, err := sharding.InitState(c.Class, cfg, "node1", []string{"node1"}, 1, multiTenant)
	require.NoError(t, err)
	st.SetLocalName("node1")
	p.mu.Lock()
	p.states[c.Class] = st
	p.order = append(p.order, c)
	p.schema = schema.Schema{Objects: &models.Schema{Classes: append([]*models.Class(nil), p.order...)}}
	p.mu.Unlock()
	return st
}

func (p *isolationSchema) addTenant(t *testing.T, class, tenant string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.states[class].AddPartition(tenant, []string{"node1"}, models.TenantActivityStatusHOT)
	require.NoError(t, err)
}

func (p *isolationSchema) updateRequests() []api.UpdateClassRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	reqs := make([]api.UpdateClassRequest, 0, len(p.order))
	for _, c := range p.order {
		reqs = append(reqs, api.UpdateClassRequest{Class: c, State: p.states[c.Class]})
	}
	return reqs
}

func openIsolationDB(t *testing.T, root string, p *isolationSchema, logs *logrusTest.Hook) (*DB, *Migrator) {
	logger := logrus.New()
	logger.AddHook(logs)
	logger.SetLevel(logrus.InfoLevel)
	sr := schemaUC.NewMockSchemaReader(t)
	sr.EXPECT().Shards(mock.Anything).RunAndReturn(func(c string) ([]string, error) {
		if s := p.state(c); s != nil {
			return s.AllPhysicalShards(), nil
		}
		return nil, nil
	}).Maybe()
	sr.EXPECT().LocalShards(mock.Anything).RunAndReturn(func(c string) ([]string, error) {
		return p.state(c).AllLocalPhysicalShards(), nil
	}).Maybe()
	sr.EXPECT().LocalActiveShardsCount(mock.Anything).RunAndReturn(func(c string) (int, error) {
		return len(p.state(c).AllPhysicalShards()), nil
	}).Maybe()
	sr.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(c string, _ bool, f func(*models.Class, *sharding.State) error) error {
			return f(p.ReadOnlyClass(c), p.state(c))
		},
	).Maybe()
	sr.EXPECT().ReadOnlySchema().RunAndReturn(func() models.Schema { return p.readOnlySchema() }).Maybe()
	sr.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	sr.EXPECT().ReadOnlyVersionedClass(mock.Anything).Return(versioned.Class{}).Maybe()
	sr.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	fsm := replicationTypes.NewMockReplicationFSMReader(t)
	fsm.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	fsm.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	fsm.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	ns := cluster.NewMockNodeSelector(t)
	ns.EXPECT().LocalName().Return("node1").Maybe()
	ns.EXPECT().ClusterHealthScore().Return(0).Maybe()
	ns.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	db, err := New(logger, "node1", Config{
		MemtablesFlushDirtyAfter: 60, RootPath: root, QueryMaximumResults: 10000, MaxImportGoroutinesFactor: 1,
	}, &FakeRemoteClient{}, ns, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, memwatch.NewDummyMonitor(),
		ns, sr, fsm, nil)
	require.NoError(t, err)
	db.SetSchemaGetter(p)
	require.NoError(t, db.WaitForStartup(context.Background()))
	return db, NewMigrator(db, logger, "node1")
}

type isolationEnv struct {
	t    *testing.T
	root string
	p    *isolationSchema
	logs *logrusTest.Hook
	db   *DB
	mig  *Migrator
	ex   interface {
		AddClass(api.AddClassRequest) error
		ReloadLocalDB(context.Context, []api.UpdateClassRequest) error
	}
}

func newIsolationEnv(t *testing.T) *isolationEnv {
	e := &isolationEnv{t: t, root: t.TempDir(), p: newIsolationSchema(), logs: &logrusTest.Hook{}}
	e.open(false)
	return e
}

// open starts a fresh DB on the same root. With reload set, the classes are
// loaded the way a node restart does, after the DB itself is already open.
func (e *isolationEnv) open(reload bool) {
	e.p.hidden = reload
	e.db, e.mig = openIsolationDB(e.t, e.root, e.p, e.logs)
	e.p.hidden = false
	e.ex = schemaUC.NewExecutor(e.mig, nil, logrus.New(), nil)
	if reload {
		require.NoError(e.t, e.ex.ReloadLocalDB(context.Background(), e.p.updateRequests()))
	}
}

func (e *isolationEnv) restart() {
	require.NoError(e.t, e.db.Shutdown(context.Background()))
	e.open(true)
}

func (e *isolationEnv) addClass(name string, multiTenant bool) (*models.Class, error) {
	c := isolationClass(name)
	st := e.p.add(e.t, c, multiTenant)
	return c, e.ex.AddClass(api.AddClassRequest{Class: c, State: st})
}

func (e *isolationEnv) mustAddClass(name string, multiTenant bool) *sharding.State {
	_, err := e.addClass(name, multiTenant)
	require.NoError(e.t, err, "AddClass(%s)", name)
	return e.p.state(name)
}

func (e *isolationEnv) addTenant(c *models.Class, tenant string) {
	e.p.addTenant(e.t, c.Class, tenant)
	require.NoError(e.t, e.mig.NewTenants(context.Background(), c, []*schemaUC.CreateTenantPayload{
		{Name: tenant, Status: models.TenantActivityStatusHOT},
	}))
}

func (e *isolationEnv) put(class, tenant string, i int) error {
	return e.db.PutObject(context.Background(), &models.Object{
		Class: class, ID: isolationID(i), Tenant: tenant,
		Properties: map[string]interface{}{"n": int64(i)},
	}, []float32{1, float32(i), 0.5}, nil, nil, nil, 0)
}

func (e *isolationEnv) putN(class, tenant string, n int) {
	for i := 0; i < n; i++ {
		require.NoError(e.t, e.put(class, tenant, i), "put %s/%d", class, i)
	}
}

// ids returns the IDs found by a list query, and those found by a get-by-id
// probe of the first probe IDs.
func (e *isolationEnv) ids(class, tenant string, probe int) (listed, byID []strfmt.UUID) {
	ctx := context.Background()
	res, err := e.db.Search(ctx, dto.GetParams{
		ClassName: class, Tenant: tenant, Pagination: &filters.Pagination{Limit: 1000},
		Filters: &filters.LocalFilter{Root: &filters.Clause{
			Operator: filters.OperatorLessThan,
			On:       &filters.Path{Class: schema.ClassName(class), Property: "n"},
			Value:    &filters.Value{Value: 1 << 30, Type: schema.DataTypeInt},
		}},
	})
	require.NoError(e.t, err, "list %s", class)
	for _, r := range res {
		listed = append(listed, r.ID)
	}
	for i := 0; i < probe; i++ {
		o, err := e.db.Object(ctx, class, isolationID(i), nil, additional.Properties{}, nil, tenant)
		require.NoError(e.t, err, "get %s/%d", class, i)
		if o != nil {
			byID = append(byID, isolationID(i))
		}
	}
	return listed, byID
}

func (e *isolationEnv) requireObjects(class, tenant string, want int) {
	listed, byID := e.ids(class, tenant, want+5)
	require.Len(e.t, listed, want, "%s: listed objects", class)
	require.Len(e.t, byID, want, "%s: objects found by id", class)
}

func (e *isolationEnv) flush(class string) error {
	return e.db.GetIndex(schema.ClassName(class)).ForEachShard(func(_ string, s ShardLike) error {
		return s.Store().FlushMemtables(context.Background())
	})
}

func (e *isolationEnv) rootEntries() []string {
	es, err := os.ReadDir(e.root)
	require.NoError(e.t, err)
	names := make([]string, 0, len(es))
	for _, en := range es {
		names = append(names, en.Name())
	}
	sort.Strings(names)
	return names
}

func isolationClass(name string) *models.Class {
	return &models.Class{
		Class:               name,
		Vectorizer:          "none",
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
		Properties:          []*models.Property{{Name: "n", DataType: schema.DataTypeInt.PropString()}},
	}
}

func isolationID(i int) strfmt.UUID {
	return strfmt.UUID(fmt.Sprintf("00000000-0000-4000-8000-%012d", i))
}

func TestIndexDirIsolation_ExistingPrefixOwner(t *testing.T) {
	const n = 10
	e := newIsolationEnv(t)
	baseline := e.rootEntries()
	classes := []string{"Orders", "Orders_singleRegion", "ORDERS_SINGLE_SINGLEq"}
	for _, c := range classes {
		e.mustAddClass(c, false)
	}
	e.putN("Orders_singleRegion", "", n)
	require.NoError(t, e.flush("Orders_singleRegion"))

	wantRoot := append([]string(nil), baseline...)
	for _, c := range classes {
		wantRoot = append(wantRoot, strings.ToLower(c))
	}
	sort.Strings(wantRoot)

	for round := 1; round <= 2; round++ {
		e.restart()
		t.Run(fmt.Sprintf("restart %d", round), func(t *testing.T) {
			require.Equal(t, wantRoot, e.rootEntries())
			e.requireObjects("Orders_singleRegion", "", n)
			require.NotNil(t, e.db.GetIndex("Orders"), "Orders must be loaded")
			require.NoError(t, e.put("Orders", "", 1000+round))
		})
	}
	require.NoError(t, e.db.Shutdown(context.Background()))
}

func TestIndexDirIsolation_PrefixOwnerCreatedLast(t *testing.T) {
	const n = 10
	e := newIsolationEnv(t)
	e.mustAddClass("Foo_singleData", false)
	e.putN("Foo_singleData", "", n)
	e.mustAddClass("Foo_single_singleA", false)
	e.mustAddClass("Foo", false)

	require.NoError(t, e.put("Foo_singleData", "", n))
	require.NoError(t, e.flush("Foo_singleData"))
	require.NoError(t, e.db.Shutdown(context.Background()))

	e.open(true)
	e.requireObjects("Foo_singleData", "", n+1)
	require.NoError(t, e.db.Shutdown(context.Background()))
}

func TestIndexDirIsolation_TenantCannotReachOtherCollection(t *testing.T) {
	const n = 10
	ctx := context.Background()
	e := newIsolationEnv(t)
	victimShard := e.mustAddClass("Foo_singleData", false).AllPhysicalShards()[0]
	e.putN("Foo_singleData", "", n)
	e.mustAddClass("Foo_single_singleA", false)

	foo := isolationClass("Foo")
	fooState := e.p.add(t, foo, true)
	require.NoError(t, e.ex.AddClass(api.AddClassRequest{Class: foo, State: fooState}), "AddClass(Foo) multi-tenant")
	e.addTenant(foo, "t")
	e.restart()
	e.requireObjects("Foo_singleData", "", n)

	adopter := isolationClass("Foo_tdata")
	adopterState := e.p.add(t, adopter, true)
	require.NoError(t, e.ex.AddClass(api.AddClassRequest{Class: adopter, State: adopterState}))
	e.addTenant(adopter, victimShard)

	listed, byID := e.ids("Foo_tdata", victimShard, n)
	require.Empty(t, listed, "tenant %q of Foo_tdata lists another collection's objects", victimShard)
	require.Empty(t, byID, "tenant %q of Foo_tdata reads another collection's objects", victimShard)
	e.requireObjects("Foo_singleData", "", n)
	require.NoError(t, e.db.Shutdown(ctx))
}

// A directory an old release renamed by name prefix (foo_singledata ->
// foo_<shard>data) is no collection's; the reload must say so.
func TestIndexDirIsolation_WarnsAboutStrandedDirectory(t *testing.T) {
	e := newIsolationEnv(t)
	st := e.mustAddClass("Foo_singleData", false)
	e.putN("Foo_singleData", "", 3)
	require.NoError(t, e.flush("Foo_singleData"))
	shard := st.AllPhysicalShards()[0]
	require.NoError(t, e.db.Shutdown(context.Background()))

	stranded := "foo_" + strings.ToLower(shard) + "data"
	require.NoError(t, os.Rename(filepath.Join(e.root, "foo_singledata"), filepath.Join(e.root, stranded)))

	e.logs.Reset()
	e.restart()
	e.mig.WarnUnownedIndexDirs(context.Background(), []string{"Foo_singleData"})

	var warned []string
	for _, entry := range e.logs.AllEntries() {
		if entry.Level == logrus.WarnLevel && entry.Data["directory"] != nil {
			warned = append(warned, entry.Data["directory"].(string))
		}
	}
	require.Equal(t, []string{stranded}, warned)
	require.NoError(t, e.db.Shutdown(context.Background()))
}
