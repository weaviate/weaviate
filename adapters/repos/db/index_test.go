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
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	resolver "github.com/weaviate/weaviate/adapters/repos/db/sharding"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/router"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storagestate"
	"github.com/weaviate/weaviate/entities/storobj"
	esync "github.com/weaviate/weaviate/entities/sync"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster"
	clusterMocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
)

func TestIndex_aggregateCount(t *testing.T) {
	logger, _ := test.NewNullLogger()
	metrics, err := NewMetrics(logger, monitoring.GetMetrics(), "Abc", "n/a")
	require.NoError(t, err, "create index metrics")

	replicaMetrics, err := replica.NewMetrics(monitoring.GetMetrics())
	require.NoError(t, err, "create replica metrics")

	shardRegex := regexp.MustCompile(`\/shards\/([^\/]*)`)
	addReplicas := func(t *testing.T, id int, shards map[string]int) []types.Replica {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			groups := shardRegex.FindStringSubmatch(r.URL.Path)
			count := shards[groups[1]]
			if count < 0 { // sentinel: this replica cannot serve that shard
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			io.WriteString(w, strconv.Itoa(count))
		}))
		t.Cleanup(srv.Close)

		var replicas []types.Replica
		for name := range shards {
			replicas = append(replicas, types.Replica{
				NodeName:  fmt.Sprintf("node-%d", id),
				HostAddr:  srv.URL[7:],
				ShardName: name,
			})
		}
		return replicas
	}

	// Each test case will spin up N test HTTP servers, where N=len(counts).
	// Each server mocks a replica and reports its counts[i].
	// To simplify the setup, we assume the test collection "Abc" is
	// fully contained within a single shard "abc" if tt.nodes is nil.
	// Otherwise [tt.nodes] defines the counts for each shard and [tt.shards]
	// defines all shards belonging to "Abc".
	// The aggregation requests satisfies [aggregate.IsCountStar], so we expect
	// each of the replicas to be queried and their results "averaged".
	for _, tt := range []struct {
		name   string // Test case name
		counts []int  // Counts reported by each replica.

		nodes  []map[string]int // Per-shard count in each node.
		shards []string         // Complete list of shards in collection.
		tenant string

		planErr error         // Error the collection-wide routing plan build fails with.
		timeout time.Duration // Caller deadline; zero for none.

		want    int    // Expected aggregated count
		wantErr string // Substring the aggregation must fail with; empty if it must succeed
	}{
		{
			name:   "consistent count",
			counts: []int{92, 92, 92},
			want:   92,
		},
		{
			name:   "mode (2/3 replicas agree)",
			counts: []int{92, 13, 92},
			want:   92,
		},
		{
			name:   "median (3 replicas disagree)",
			counts: []int{80085, 33, 92},
			want:   92,
		},
		{
			name:   "shifted median (4 replicas disagree)",
			counts: []int{1, 2, 3, 4},
			want:   3,
		},
		{
			name:   "multiple shards",
			shards: []string{"abc", "xyz"},
			nodes: []map[string]int{
				{
					"abc": 1,
					"xyz": 2,
				},
				{
					"abc": 1,
					"xyz": 2,
				},
			},
			want: 3,
		},
		{
			name: "counts above MaxInt32",
			nodes: []map[string]int{
				{"abc": 1200000000, "xyz": 1000000000},
				{"abc": 1200000000, "xyz": 1000000000},
			},
			want: 2200000000,
		},
		{
			name: "a failing routing plan",
			nodes: []map[string]int{
				{"abc": 1, "xyz": 2},
				{"abc": 1, "xyz": 2},
			},
			planErr: errors.New("no read replica found"),
			wantErr: "no read replica found",
		},
		{
			// ShardPlans exists to resolve a level per shard, which a
			// collection-wide plan of unequal width cannot carry.
			name:   "shards with different replica counts",
			shards: []string{"abc", "xyz"},
			nodes: []map[string]int{
				{"abc": 1, "xyz": 2},
				{"xyz": 2},
				{"xyz": 2},
			},
			want: 3,
		},
		{
			// The reachable shard must not be reported on its own: a count is
			// either complete or an error.
			name:   "a shard no replica can count",
			shards: []string{"abc", "xyz"},
			nodes: []map[string]int{
				{"abc": 1, "xyz": -1},
				{"abc": 1, "xyz": -1},
			},
			timeout: time.Second,
			wantErr: `shard "xyz"`,
		},
		{
			name:   "one tenant",
			shards: []string{"john_doe", "jane_doe"},
			nodes: []map[string]int{
				{
					"john_doe": 1,
					"jane_doe": 2,
				},
				{
					"john_doe": 1,
					"jane_doe": 2,
				},
			},
			tenant: "john_doe",
			want:   1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			if tt.shards == nil {
				tt.shards = append(tt.shards, "abc")
			}

			var replicas []types.Replica
			for i, totalCount := range tt.counts {
				replicas = append(replicas, addReplicas(t, i, map[string]int{"abc": totalCount})...)
			}
			for i, shards := range tt.nodes {
				replicas = append(replicas, addReplicas(t, i, shards)...)
			}
			slices.SortFunc(replicas, func(r1, r2 types.Replica) int {
				return strings.Compare(r1.ShardName, r2.ShardName)
			})

			router := &fakeRouter{
				planErr: tt.planErr,
				readPlan: types.ReadRoutingPlan{
					IntConsistencyLevel: len(tt.counts) + len(tt.nodes),
					ConsistencyLevel:    types.ConsistencyLevelAll,
					ReplicaSet: types.ReadReplicaSet{
						Replicas: replicas,
					},
				},
			}
			index := Index{
				router: router,
				replicator: &replica.Replicator{
					Finder: replica.NewFinder(
						"Abc",
						router,
						cluster.NewMockNodeResolver(t),
						"node-1",
						func() replica.Client {
							c, err := clients.NewReplicationClient(&http.Client{})
							require.NoError(t, err)
							return c
						}(),
						nil,
						replicaMetrics,
						logger,
						func() string { return "Delete" }),
				},
				shardCreateLocks: esync.NewKeyRWLocker(),
				Config:           IndexConfig{NodeName: "node1", ClassName: schema.ClassName("Abc")},
				metrics:          metrics,
				logger:           logger,
			}

			// Act
			ctx := t.Context()
			if tt.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.timeout)
				defer cancel()
			}
			start := time.Now()
			res, err := index.aggregate(ctx, nil, aggregation.Params{
				IncludeMetaCount: true,
				Tenant:           tt.tenant,
			}, nil)

			// Assert
			if tt.timeout > 0 {
				// CountObjects retries a failing replica for a minute of its own;
				// the caller's deadline has to cut that short.
				require.Less(t, time.Since(start), 5*time.Second, "aggregate outlived the caller deadline")
			}
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr, "aggregate")
			} else {
				require.NoError(t, err, "aggregate")
				require.Len(t, res.Groups, 1, "number of groups")
				require.Equal(t, tt.want, res.Groups[0].Count, "object count")
			}
		})
	}
}

func TestIndex_aggregateCount_UnreachableReplicas(t *testing.T) {
	const (
		className     = "Abc"
		shardName     = "abc"
		downShardName = "xyz"
	)

	logger, _ := test.NewNullLogger()
	metrics, err := NewMetrics(logger, monitoring.GetMetrics(), className, "n/a")
	require.NoError(t, err, "create index metrics")

	replicaMetrics, err := replica.NewMetrics(monitoring.GetMetrics())
	require.NoError(t, err, "create replica metrics")

	// startReplica starts a replica server reporting count and returns its address,
	// which is also its node name.
	startReplica := func(t *testing.T, count int) string {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, strconv.Itoa(count))
		}))
		t.Cleanup(srv.Close)
		return srv.URL[7:]
	}

	for _, tt := range []struct {
		name         string
		counts       []int    // Counts reported by each reachable replica.
		unreachable  []string // Replicas of the shard that the node selector does not know.
		downReplicas []string // Replicas of a second shard, all unknown to the node selector; nil means no second shard.
		want         int
		wantErr      error
	}{
		{
			name:        "rf3_one_unreachable",
			counts:      []int{92, 92},
			unreachable: []string{"down-1"},
			want:        92,
		},
		{
			name:        "rf3_two_unreachable",
			counts:      []int{92},
			unreachable: []string{"down-1", "down-2"},
			want:        92,
		},
		{
			name:        "rf2_one_unreachable",
			counts:      []int{92},
			unreachable: []string{"down-1"},
			want:        92,
		},
		{
			name:         "second_shard_all_unreachable",
			counts:       []int{92, 92, 92},
			downReplicas: []string{"down-1", "down-2", "down-3"},
			wantErr:      replicaerrors.ErrReplicas,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			var reachable []string
			for _, count := range tt.counts {
				reachable = append(reachable, startReplica(t, count))
			}
			replicas := append(slices.Clone(reachable), tt.unreachable...)

			state := &sharding.State{Physical: map[string]sharding.Physical{
				shardName: {Name: shardName, BelongsToNodes: replicas},
			}}
			shards := []string{shardName}
			schemaReader := local.NewMockSchemaReader(t)
			fsmReader := replicationTypes.NewMockReplicationFSMReader(t)
			if tt.downReplicas != nil {
				state.Physical[downShardName] = sharding.Physical{Name: downShardName, BelongsToNodes: tt.downReplicas}
				shards = append(shards, downShardName)
				schemaReader.EXPECT().ShardReplicas(className, downShardName).Return(tt.downReplicas, nil)
				fsmReader.EXPECT().FilterOneShardReplicasRead(className, downShardName, tt.downReplicas).Return(tt.downReplicas)
			}
			schemaReader.EXPECT().Shards(className).Return(shards, nil)
			// Only the per-shard counts read the sharding state. A rejected plan never runs them.
			schemaReader.EXPECT().Read(className, mock.Anything, mock.Anything).RunAndReturn(
				func(className string, _ bool, readFunc func(*models.Class, *sharding.State) error) error {
					return readFunc(&models.Class{Class: className}, state)
				}).Maybe()
			schemaReader.EXPECT().ShardReplicas(className, shardName).Return(replicas, nil)
			fsmReader.EXPECT().FilterOneShardReplicasRead(className, shardName, replicas).Return(replicas)

			indexRouter := router.NewBuilder(className, false, clusterMocks.NewMockNodeSelector(reachable...),
				schemaUC.NewMockSchemaGetter(t), schemaReader, fsmReader).Build()

			index := Index{
				router: indexRouter,
				replicator: &replica.Replicator{
					Finder: replica.NewFinder(
						className,
						indexRouter,
						cluster.NewMockNodeResolver(t),
						"node-1",
						func() replica.Client {
							c, err := clients.NewReplicationClient(&http.Client{})
							require.NoError(t, err)
							return c
						}(),
						nil,
						replicaMetrics,
						logger,
						func() string { return "Delete" }),
				},
				shardCreateLocks: esync.NewKeyRWLocker(),
				Config:           IndexConfig{ClassName: schema.ClassName(className)},
				metrics:          metrics,
				logger:           logger,
			}

			// Act
			res, err := index.aggregate(t.Context(), nil, aggregation.Params{IncludeMetaCount: true}, nil)

			// Assert
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr, "aggregate")
				return
			}
			require.NoError(t, err, "aggregate")
			require.Len(t, res.Groups, 1, "number of groups")
			require.Equal(t, tt.want, res.Groups[0].Count, "object count")
		})
	}
}

// unreachableShardFixture is the shared arrange for tests that drive one shard
// through the real router while some of its replicas are missing from the node
// selector. Callers add the expectations their path needs on the mocks.
type unreachableShardFixture struct {
	schemaGetter *schemaUC.MockSchemaGetter
	schemaReader *local.MockSchemaReader
	fsmReader    *replicationTypes.MockReplicationFSMReader
	router       types.Router
}

func newUnreachableShardFixture(t *testing.T, className, shardName string,
	replicas []string, nodeSelector cluster.NodeSelector,
) *unreachableShardFixture {
	schemaGetter := schemaUC.NewMockSchemaGetter(t)
	schemaReader := local.NewMockSchemaReader(t)
	schemaReader.EXPECT().Read(className, mock.Anything, mock.Anything).RunAndReturn(
		func(className string, _ bool, readFunc func(*models.Class, *sharding.State) error) error {
			return readFunc(&models.Class{Class: className}, &sharding.State{Physical: map[string]sharding.Physical{
				shardName: {Name: shardName, BelongsToNodes: replicas},
			}})
		})
	schemaReader.EXPECT().ShardReplicas(className, shardName).Return(replicas, nil)
	fsmReader := replicationTypes.NewMockReplicationFSMReader(t)
	fsmReader.EXPECT().FilterOneShardReplicasRead(className, shardName, replicas).Return(replicas)

	return &unreachableShardFixture{
		schemaGetter: schemaGetter,
		schemaReader: schemaReader,
		fsmReader:    fsmReader,
		router:       router.NewBuilder(className, false, nodeSelector, schemaGetter, schemaReader, fsmReader).Build(),
	}
}

func TestIndex_objectSearch_UnreachableReplicas(t *testing.T) {
	const (
		className = "Abc"
		shardName = "abc"
		objectID  = strfmt.UUID("6ae8f8e1-39b4-4a5c-a8a1-91d5b01c5a7e")
	)
	// The coordinator holds no replica, so the search reaches node1 remotely.
	replicas := []string{"node1", "node2", "node3"}
	nodeSelector := clusterMocks.NewMockNodeSelector("coordinator", "node1")

	replicaMetrics, err := replica.NewMetrics(monitoring.GetMetrics())
	require.NoError(t, err, "create replica metrics")

	for _, level := range []types.ConsistencyLevel{types.ConsistencyLevelQuorum, types.ConsistencyLevelAll} {
		t.Run(string(level), func(t *testing.T) {
			// Arrange
			logger, hook := test.NewNullLogger()
			f := newUnreachableShardFixture(t, className, shardName, replicas, nodeSelector)
			f.schemaReader.EXPECT().Shards(className).Return([]string{shardName}, nil)

			index := Index{
				router: f.router,
				remote: remote.NewIndex(className, fakeShardReplicas(replicas), nil, nodeSelector,
					&searchRemoteClient{objects: []*storobj.Object{
						storobj.FromObject(&models.Object{Class: className, ID: objectID}, nil, nil, nil),
					}}),
				replicator: &replica.Replicator{
					Finder: replica.NewFinder(className, f.router, cluster.NewMockNodeResolver(t), "coordinator",
						nil,
						nil, replicaMetrics, logger, func() string { return "Delete" }),
				},
				Config: IndexConfig{ClassName: schema.ClassName(className), ReplicationFactor: 3},
				logger: logger,
			}

			// Act
			objs, _, err := index.objectSearch(t.Context(), 10, nil, nil, nil, nil, additional.Properties{},
				&additional.ReplicationProperties{ConsistencyLevel: string(level)}, "", 0, nil)

			// Assert
			require.NoError(t, err, "object search")
			require.Len(t, objs, 1, "number of objects")
			require.Equal(t, objectID, objs[0].ID(), "object id")
			require.False(t, objs[0].IsConsistent, "object marked consistent")

			var readRepairLogged bool
			for _, entry := range hook.AllEntries() {
				if entry.Level == logrus.ErrorLevel && strings.Contains(entry.Message, "failed to check consistency of search results") {
					require.Contains(t, entry.Message, "cannot reach enough replicas", "read repair error")
					readRepairLogged = true
				}
			}
			require.True(t, readRepairLogged, "read repair failure is logged")
		})
	}
}

// TestIndex_objectByID runs the near-object source lookup through the real router
// with a majority of the shard's replicas missing from the node selector.
func TestIndex_objectByID(t *testing.T) {
	const (
		className = "Abc"
		shardName = "abc"
		objectID  = strfmt.UUID("6ae8f8e1-39b4-4a5c-a8a1-91d5b01c5a7e")
	)
	one := &additional.ReplicationProperties{ConsistencyLevel: string(types.ConsistencyLevelOne)}

	logger, _ := test.NewNullLogger()
	replicaMetrics, err := replica.NewMetrics(monitoring.GetMetrics())
	require.NoError(t, err, "create replica metrics")

	for _, tt := range []struct {
		name     string
		replicas []string // Only node1 is known to the node selector.
		repl     *additional.ReplicationProperties
		wantErr  error
	}{
		{
			name:     "rf3 with two unreachable replicas reads at ONE",
			replicas: []string{"node1", "down-1", "down-2"},
			repl:     one,
		},
		{
			name:     "rf2 with one unreachable replica reads at ONE",
			replicas: []string{"node1", "down-1"},
			repl:     one,
		},
		{
			name:     "rf3 with two unreachable replicas rejects the QUORUM default",
			replicas: []string{"node1", "down-1", "down-2"},
			wantErr:  replicaerrors.ErrReplicas,
		},
		{
			name:     "rf2 with one unreachable replica rejects the QUORUM default",
			replicas: []string{"node1", "down-1"},
			wantErr:  replicaerrors.ErrReplicas,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Arrange
			f := newUnreachableShardFixture(t, className, shardName, tt.replicas, clusterMocks.NewMockNodeSelector("node1"))
			f.schemaGetter.EXPECT().ShardFromUUID(className, mock.Anything).Return(shardName)

			index := Index{
				router:        f.router,
				shardResolver: resolver.NewShardResolver(className, false, f.schemaGetter),
				replicator: &replica.Replicator{
					Finder: replica.NewFinder(className, f.router, cluster.NewMockNodeResolver(t), "node1",
						&objectReplicaClient{obj: storobj.FromObject(&models.Object{Class: className, ID: objectID}, nil, nil, nil)},
						nil,
						replicaMetrics, logger, func() string { return "Delete" }),
				},
				Config: IndexConfig{ClassName: schema.ClassName(className), ReplicationFactor: int64(len(tt.replicas))},
				logger: logger,
			}

			// Act
			obj, err := index.objectByID(t.Context(), objectID, nil, additional.Properties{}, tt.repl, "")

			// Assert
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr, "object by id")
				return
			}
			require.NoError(t, err, "object by id")
			require.NotNil(t, obj, "object")
			require.Equal(t, objectID, obj.ID(), "object id")
		})
	}
}

// objectReplicaClient answers every replica fetch with obj.
type objectReplicaClient struct {
	FakeReplicationClient
	obj *storobj.Object
}

func (c *objectReplicaClient) FetchObject(ctx context.Context, hostName, indexName,
	shardName string, id strfmt.UUID, props search.SelectProperties,
	additional additional.Properties, numRetries int,
	_ uint64,
) (replica.Replica, error) {
	return replica.Replica{ID: c.obj.ID(), Object: c.obj, LastUpdateTimeUnixMilli: c.obj.LastUpdateTimeUnix()}, nil
}

type fakeShardReplicas []string

func (f fakeShardReplicas) ShardOwner(class, shard string) (string, error) {
	return f[0], nil
}

func (f fakeShardReplicas) ShardReplicas(class, shard string) ([]string, error) {
	return f, nil
}

// searchRemoteClient answers every remote shard search with objects.
type searchRemoteClient struct {
	FakeRemoteClient
	objects []*storobj.Object
}

func (c *searchRemoteClient) SearchShard(ctx context.Context, hostName, indexName,
	shardName string, vector []models.Vector, targetVector []string, distance float32, limit int,
	filters *filters.LocalFilter, _ *searchparams.KeywordRanking, sort []filters.Sort,
	cursor *filters.Cursor, groupBy *searchparams.GroupBy, additional additional.Properties, targetCombination *dto.TargetCombination,
	properties []string,
	_ *searchparams.VectorIndexParams, _ uint64, _ bool,
) ([]*storobj.Object, []float32, []helpers.ShardQueryProfile, error) {
	return c.objects, make([]float32, len(c.objects)), nil, nil
}

type fakeRouter struct {
	hostnames map[string]string
	options   types.RoutingPlanBuildOptions
	readPlan  types.ReadRoutingPlan
	writePlan types.WriteRoutingPlan
	readSet   types.ReadReplicaSet
	writeSet  types.WriteReplicaSet
	planErr   error
}

// AllHostnames implements [types.Router].
func (f *fakeRouter) AllHostnames() []string {
	return slices.Collect(maps.Values(f.hostnames))
}

var _ types.Router = (*fakeRouter)(nil)

func (f *fakeRouter) BuildReadRoutingPlan(opt types.RoutingPlanBuildOptions) (types.ReadRoutingPlan, error) {
	if f.planErr != nil {
		return types.ReadRoutingPlan{}, f.planErr
	}

	readPlan := f.readPlan
	readPlan.Shard = opt.Shard
	readPlan.Tenant = opt.Tenant

	if opt.Tenant != "" {
		var filtered []types.Replica
		for _, r := range readPlan.ReplicaSet.Replicas {
			if r.ShardName == opt.Tenant {
				filtered = append(filtered, r)
			}
		}
		readPlan.ReplicaSet.Replicas = filtered
	}
	return readPlan, nil
}

func (f *fakeRouter) BuildRoutingPlanOptions(tenant, shard string, cl types.ConsistencyLevel, directCandidate string) types.RoutingPlanBuildOptions {
	opt := f.options
	opt.Shard = shard
	return opt
}

func (f *fakeRouter) BuildWriteRoutingPlan(params types.RoutingPlanBuildOptions) (types.WriteRoutingPlan, error) {
	return f.writePlan, nil
}

func (f *fakeRouter) GetReadReplicasLocation(collection, tenant, shard string) (types.ReadReplicaSet, error) {
	return f.readSet, nil
}

func (f *fakeRouter) GetReadWriteReplicasLocation(collection, tenant, shard string) (types.ReadReplicaSet, types.WriteReplicaSet, error) {
	return f.readSet, f.writeSet, nil
}

func (f *fakeRouter) GetWriteReplicasLocation(collection, tenant, shard string) (types.WriteReplicaSet, error) {
	panic("unimplemented")
}

func (f *fakeRouter) NodeHostname(nodeName string) (string, bool) {
	host, ok := f.hostnames[nodeName]
	return host, ok
}

func TestIndex_getShardsStorageStatus(t *testing.T) {
	logger, _ := test.NewNullLogger()
	clusterNodes := []string{"node-0", "node-1", "node-2"}
	targetNode := clusterNodes[0]
	shardReplicas := map[string][]string{
		"shard_local":             clusterNodes,
		"shard_not_local":         clusterNodes[1:],
		"remote_not_reachable":    clusterNodes,
		"local_not_reachable":     clusterNodes,
		"no_local_none_reachable": clusterNodes[1:],
	}
	shardStatus := map[string]map[string]string{
		"shard_local": {
			"node-0": storagestate.StatusReady.String(),
			"node-1": storagestate.StatusLazyLoading.String(),
			"node-2": storagestate.StatusIndexing.String(),
		},
		"shard_not_local": {
			"node-1": storagestate.StatusIndexing.String(),
			"node-2": storagestate.StatusIndexing.String(),
		},
		"remote_not_reachable": {
			"node-0": storagestate.StatusReady.String(),
			"node-1": storagestate.StatusReady.String(),
			"node-2": NodeUnresponsive, // Remote replica failed to report status.
		},
		"local_not_reachable": {
			"node-0": NodeUnresponsive, // Local replica failed to report status.
			"node-2": storagestate.StatusReady.String(),
			"node-1": storagestate.StatusReady.String(),
		},
		"no_local_none_reachable": {
			"node-1": NodeUnresponsive, // Remote replica failed to report status.
			"node-2": storagestate.StatusReady.String(),
		},
	}

	// NodeUnresponsive should not be in the final response.
	want := maps.Clone(shardStatus)
	want["remote_not_reachable"] = maps.Clone(want["remote_not_reachable"])
	want["remote_not_reachable"]["node-2"] = storagestate.StatusUnavailable.String()

	want["local_not_reachable"] = maps.Clone(want["local_not_reachable"])
	want["local_not_reachable"]["node-0"] = storagestate.StatusUnavailable.String()

	want["no_local_none_reachable"] = maps.Clone(want["no_local_none_reachable"])
	want["no_local_none_reachable"]["node-1"] = storagestate.StatusUnavailable.String()

	wantLegacy := map[string]string{
		"shard_local":             storagestate.StatusReady.String(),
		"shard_not_local":         storagestate.StatusIndexing.String(),
		"remote_not_reachable":    storagestate.StatusReady.String(),
		"local_not_reachable":     storagestate.StatusUnavailable.String(),
		"no_local_none_reachable": storagestate.StatusUnavailable.String(),
	}

	var replicas []types.Replica
	for shard, nodes := range shardReplicas {
		for _, node := range nodes {
			replicas = append(replicas, types.Replica{
				ShardName: shard,
				NodeName:  node,
				HostAddr:  node,
			})
		}
	}

	router := &fakeRouter{
		readSet: types.ReadReplicaSet{
			Replicas: replicas,
		},
	}

	replicator := &replica.Replicator{
		Finder: replica.NewFinder(
			"Songs", nil, nil,
			targetNode, nil,
			nil, nil,
			logger, nil,
		),
	}

	// Arrange
	schemaReader := local.NewMockSchemaReader(t)
	schemaReader.EXPECT().
		Shards("Songs").
		RunAndReturn(func(collectionName string) (shards []string, _ error) {
			for s := range shardReplicas {
				shards = append(shards, s)
			}
			return
		}).Maybe()
	schemaReader.EXPECT().
		ShardReplicas("Songs", mock.Anything).
		RunAndReturn(func(collectionName, shardName string) ([]string, error) {
			assert.Contains(t, shardReplicas, shardName)
			return shardReplicas[shardName], nil
		}).Maybe()

	nodeResolver := cluster.NewMockNodeResolver(t)
	nodeResolver.EXPECT().
		NodeHostname(mock.Anything).
		RunAndReturn(func(s string) (string, bool) { return s, true }).Maybe()

	index := Index{
		Config:           IndexConfig{NodeName: targetNode, ClassName: schema.ClassName("Songs")},
		getSchema:        &fakeSchemaGetter{nodeName: targetNode},
		schemaReader:     schemaReader,
		shardCreateLocks: esync.NewKeyRWLocker(),
		router:           router,
		replicator:       replicator,
		logger:           logger,
	}

	index.remote = remote.NewIndex(
		"Songs",
		index.getSchema,
		nil,
		nodeResolver,
		&FakeRemoteClient{shardStatus: shardStatus},
	)

	for shardName, statusByNode := range shardStatus {
		mockShard := NewMockShardLike(t)
		mockShard.EXPECT().
			preventShutdown().
			RunAndReturn(func() (func(), error) {
				if statusByNode[targetNode] == NodeUnresponsive {
					return func() {}, errors.New(NodeUnresponsive)
				}
				return func() {}, nil
			}).Maybe()
		mockShard.EXPECT().
			Name().
			Return(shardName).Maybe()
		mockShard.EXPECT().
			GetStatus().
			Return(storagestate.Status(statusByNode[targetNode])).Maybe()
		index.shards.Store(shardName, mockShard)
	}

	// Act
	got, gotLegacy, err := index.getShardsStorageStatus(t.Context(), "")

	// Assert
	assert.NoError(t, err)
	assert.Equal(t, want, got, "shard statuses")
	assert.Equal(t, wantLegacy, gotLegacy, "legacy statuses")
}

// TestIndex_ShardHasMultipleReplicasWrite_RoutesThroughReplicatorDuringMovement pins the
// rf=1 scale-out lost-write fix: while a replica movement is active for the shard, a write
// must be routed through the replicator (so it registers in the in-flight fence and the
// source's change-capture log cannot be sealed over it), even at replicationFactor=1 with a
// single-node write-set. Without the fix the "active movement, single replica" row returns
// false — the write would take the direct-local path that bypasses the fence.
func TestIndex_ShardHasMultipleReplicasWrite_RoutesThroughReplicatorDuringMovement(t *testing.T) {
	const (
		className = "MoveClass"
		shardName = "shard1"
		tenant    = ""
	)

	tests := []struct {
		name           string
		replicationF   int64
		movementActive bool
		// writeReplicas is the router's write-set node names. nil means the router must NOT
		// be consulted (the call should short-circuit before GetWriteReplicasLocation).
		writeReplicas []string
		want          bool
	}{
		{
			name:           "rf=1, no movement, single replica -> direct-local",
			replicationF:   1,
			movementActive: false,
			writeReplicas:  []string{"node-A"},
			want:           false,
		},
		{
			name:           "rf=1, ACTIVE movement, single replica -> replicator (regression pin)",
			replicationF:   1,
			movementActive: true,
			writeReplicas:  nil, // movement short-circuits before the router is consulted
			want:           true,
		},
		{
			name:           "rf=1, no movement, two replicas -> replicator",
			replicationF:   1,
			movementActive: false,
			writeReplicas:  []string{"node-A", "node-B"},
			want:           true,
		},
		{
			name:           "rf>1 -> replicator (short-circuit, FSM+router untouched)",
			replicationF:   3,
			movementActive: false,
			writeReplicas:  nil,
			want:           true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsm := &fakeFSMReader{active: tt.movementActive}

			mockRouter := types.NewMockRouter(t)
			if tt.writeReplicas != nil {
				replicas := make([]types.Replica, 0, len(tt.writeReplicas))
				for _, n := range tt.writeReplicas {
					replicas = append(replicas, types.Replica{NodeName: n, ShardName: shardName})
				}
				mockRouter.EXPECT().
					GetWriteReplicasLocation(className, tenant, shardName).
					Return(types.WriteReplicaSet{Replicas: replicas}, nil).
					Once()
			}
			// When writeReplicas is nil we set no expectation, so any router call fails the
			// test — proving the call short-circuited before consulting the router.

			idx := &Index{
				Config: IndexConfig{NodeName: "node1", ClassName: schema.ClassName(className), ReplicationFactor: tt.replicationF},
				router: mockRouter,
			}
			idx.SetReplicationFSMReader(fsm)

			got := idx.shardHasMultipleReplicasWrite(tenant, shardName)
			require.Equal(t, tt.want, got)

			if tt.replicationF > 1 {
				require.Zero(t, fsm.callCount, "rf>1 must short-circuit before consulting the replication FSM")
			}
			if tt.movementActive {
				require.Equal(t, className, fsm.gotColl)
				require.Equal(t, shardName, fsm.gotShard)
			}
		})
	}
}

// newDropLocalShardTestIndex builds a bare Index that is just wired enough to exercise
// dropShards' unloaded-shard branch (os.RemoveAll fallback) without a full DB.
func newDropLocalShardTestIndex(t *testing.T, logger logrus.FieldLogger) *Index {
	t.Helper()
	idx := &Index{
		Config:           IndexConfig{NodeName: "node1", RootPath: t.TempDir(), ClassName: schema.ClassName("DropTestClass")},
		logger:           logger,
		backupLock:       esync.NewKeyRWLocker(),
		shardCreateLocks: esync.NewKeyRWLocker(),
	}
	require.NoError(t, os.MkdirAll(idx.path(), 0o755))
	return idx
}

// TestIndexDropLocalShard covers the local drop primitive that backs the
// cancelled-op target teardown, including the nil-deref pin in dropShards'
// unloaded-shard error branch.
func TestIndexDropLocalShard(t *testing.T) {
	t.Run("absent shard is an idempotent no-op", func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		idx := newDropLocalShardTestIndex(t, logger)

		require.NoError(t, idx.DropLocalShard("never-existed"))
	})

	t.Run("unloaded shard files are actually removed", func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		idx := newDropLocalShardTestIndex(t, logger)

		shardDir := shardPath(idx.path(), "shard1")
		require.NoError(t, os.MkdirAll(shardDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(shardDir, "store.db"), []byte("data"), 0o644))

		require.NoError(t, idx.DropLocalShard("shard1"))

		_, statErr := os.Stat(shardDir)
		require.True(t, os.IsNotExist(statErr), "target shard dir must be gone after drop, stat err: %v", statErr)
	})

	t.Run("unloaded shard drop error logs the name, does not panic", func(t *testing.T) {
		if os.Getuid() == 0 {
			t.Skip("chmod-based permission denial is a no-op for root")
		}
		logger, hook := test.NewNullLogger()
		idx := newDropLocalShardTestIndex(t, logger)

		shardDir := shardPath(idx.path(), "shard1")
		require.NoError(t, os.MkdirAll(shardDir, 0o755))

		// Deny write/traverse on the index dir so os.RemoveAll(shardDir) fails.
		require.NoError(t, os.Chmod(idx.path(), 0o000))
		t.Cleanup(func() { _ = os.Chmod(idx.path(), 0o755) })

		err := idx.DropLocalShard("shard1")
		require.Error(t, err, "drop must surface the os.RemoveAll failure")

		var sawNamedDropLog bool
		for _, e := range hook.AllEntries() {
			require.NotContains(t, e.Message, "Recovered from panic",
				"dropShards must not panic on the unloaded-shard error branch")
			if e.Data["action"] == "drop_shard" {
				require.Equal(t, "shard1", e.Data["shard"],
					"drop error must be logged against the requested name, not a nil shard")
				sawNamedDropLog = true
			}
		}
		require.True(t, sawNamedDropLog, "expected a drop_shard error log naming the shard")
	})
}

// addProperty and updateProperty only schedule the bucket work onto an error
// group, so the pins must outlive the walk and drop after eg.Wait().
//
// Two shards because shardMap.Range is sequential: the second callback firing
// proves the first returned, which is when a per-shard release would happen.
func TestPropertyWorkPinsShardAgainstTeardown(t *testing.T) {
	prop := &models.Property{
		Name:         "pinned",
		DataType:     schema.DataTypeText.PropString(),
		Tokenization: models.PropertyTokenizationWord,
	}

	const shardCount = 2

	tests := []struct {
		name   string
		expect func(shard *MockShardLike, schedule func(*enterrors.ErrorGroupWrapper))
		run    func(idx *Index) error
	}{
		{
			name: "addProperty",
			expect: func(shard *MockShardLike, schedule func(*enterrors.ErrorGroupWrapper)) {
				shard.EXPECT().initPropertyBuckets(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Run(func(_ context.Context, eg *enterrors.ErrorGroupWrapper, _ bool, _ ...*models.Property) {
						schedule(eg)
					})
			},
			run: func(idx *Index) error { return idx.addProperty(context.Background(), prop) },
		},
		{
			name: "updateProperty",
			expect: func(shard *MockShardLike, schedule func(*enterrors.ErrorGroupWrapper)) {
				shard.EXPECT().updatePropertyBuckets(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Run(func(_ context.Context, eg *enterrors.ErrorGroupWrapper, _ *models.Property, _ *migrationSweepCounts) {
						schedule(eg)
					})
			},
			run: func(idx *Index) error { return idx.updateProperty(context.Background(), prop) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx, _ := newDropTestIndex(t)

			var (
				activePins atomic.Int32
				remaining  atomic.Int32
				allWalked  = make(chan struct{})
			)
			remaining.Store(shardCount)

			schedule := func(eg *enterrors.ErrorGroupWrapper) {
				eg.Go(func() error {
					<-allWalked
					if pins := activePins.Load(); pins != shardCount {
						return fmt.Errorf("%d of %d pins released before the scheduled bucket work ran",
							shardCount-pins, shardCount)
					}
					return nil
				})
			}

			for i := range shardCount {
				shard := NewMockShardLike(t)
				shard.EXPECT().preventShutdown().RunAndReturn(func() (func(), error) {
					activePins.Add(1)
					return func() { activePins.Add(-1) }, nil
				})
				tt.expect(shard, func(eg *enterrors.ErrorGroupWrapper) {
					schedule(eg)
					if remaining.Add(-1) == 0 {
						close(allWalked)
					}
				})
				idx.shards.Store(fmt.Sprintf("t%d", i), shard)
			}

			require.NoError(t, tt.run(idx))
			require.Zero(t, activePins.Load(), "%s leaked a pin", tt.name)
		})
	}
}

// sweepDoneMessage is what the startup sweep logs once it has walked every shard.
const sweepDoneMessage = "finished loading all shards"

// requireSweepTally asserts how many shards the startup sweep reported under
// each outcome, waiting for it to finish. An outcome absent from want must have
// counted nothing.
func requireSweepTally(t *testing.T, hook *test.Hook, want map[monitoring.WarmupOutcome]int) {
	t.Helper()

	var tally logrus.Fields
	require.Eventually(t, func() bool {
		for _, entry := range hook.AllEntries() {
			if entry.Message != sweepDoneMessage {
				continue
			}
			tally = entry.Data
			return true
		}
		return false
	}, 30*time.Second, 50*time.Millisecond, "the sweep should log what it did with every shard")

	for _, outcome := range []monitoring.WarmupOutcome{
		monitoring.WarmupLoaded,
		monitoring.WarmupFailed,
		monitoring.WarmupSkippedShardGone,
		monitoring.WarmupSkippedAlreadyLoaded,
		monitoring.WarmupSkippedEmpty,
		monitoring.WarmupSkippedBelowThreshold,
		monitoring.WarmupSkippedNamespaceUnknown,
		monitoring.WarmupSkippedRecovering,
	} {
		require.Equal(t, want[outcome], tally[string(outcome)], "shards reported as %q", outcome)
	}
}

// updateVectorIndexConfig leaves alone a shard that fails its pin, because the
// shard is shutting down or its index has closed. It holds every other shard's
// pin while it updates that shard, so an unload finds the shard in use.
func TestUpdateVectorIndexConfigPinsEachShard(t *testing.T) {
	tests := []struct {
		name   string
		pinErr error
	}{
		{name: "pin fails", pinErr: errShutdownInProgress},
		{name: "pin held during update"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx, _ := newDropTestIndex(t)
			var activePins atomic.Int32
			shard := NewMockShardLike(t)
			shard.EXPECT().preventShutdown().RunAndReturn(func() (func(), error) {
				if tt.pinErr != nil {
					return func() {}, tt.pinErr
				}
				activePins.Add(1)
				return func() { activePins.Add(-1) }, nil
			})
			if tt.pinErr == nil {
				shard.EXPECT().UpdateVectorIndexConfig(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, schemaConfig.VectorIndexConfig) error {
						if pins := activePins.Load(); pins != 1 {
							return fmt.Errorf("updated the shard holding %d pins", pins)
						}
						return nil
					})
			}
			idx.shards.Store("t0", shard)

			require.NoError(t, idx.updateVectorIndexConfig(context.Background(), enthnsw.NewDefaultUserConfig()))
			require.Zero(t, activePins.Load(), "the walk leaked a pin")
		})
	}
}

func TestIndexConfigFilterableUsesPread(t *testing.T) {
	tests := []struct {
		name      string
		avoidMMap bool
		props     []string
		want      map[string]bool
	}{
		{
			name: "mmap everywhere leaves nothing on pread",
			want: map[string]bool{"price": false, "weight": false},
		},
		{
			name:      "pread everywhere when nothing is configured",
			avoidMMap: true,
			want:      map[string]bool{"price": true, "weight": true},
		},
		{
			name:      "a named property, and only that one",
			avoidMMap: true,
			props:     []string{"price"},
			want:      map[string]bool{"price": false, "weight": true},
		},
		{
			name:      "every property of the collection",
			avoidMMap: true,
			props:     []string{config.AllProperties},
			want:      map[string]bool{"price": false, "weight": false},
		},
		{
			name:      "a name differing in case does not match",
			avoidMMap: true,
			props:     []string{"price"},
			want:      map[string]bool{"Price": true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := IndexConfig{AvoidMMap: tt.avoidMMap, IndexFilterableMMapProps: tt.props}
			for propName, want := range tt.want {
				require.Equal(t, want, cfg.filterableUsesPread(propName), propName)
			}
		})
	}
}

// Each local shard must see the mark when it searches, so setting it after the
// searches finish fails here too.
func TestIndex_SearchFanOutSharesContainsHashes(t *testing.T) {
	const className = "ContainsKeysFanOut"
	nodeResolver := cluster.NewMockNodeResolver(t)
	nodeResolver.EXPECT().NodeHostname(mock.Anything).Return("remote-host", true).Maybe()
	_, idx := testShardWithSettings(t, t.Context(), &models.Class{Class: className},
		enthnsw.NewDefaultUserConfig(), false, false, func(i *Index) {
			i.shardResolver = resolver.NewShardResolver(className, false, i.getSchema)
			i.remote = remote.NewIndex(className, i.getSchema, nil, nodeResolver, &FakeRemoteClient{})
		})
	// The helper's router answers with a fixed plan, so this test installs its own.
	router := types.NewMockRouter(t)
	idx.router = router
	localNode := idx.replicator.LocalNodeName()

	var (
		mu   sync.Mutex
		seen []bool
		plan types.ReadRoutingPlan
	)
	recordMark := func(filter *filters.LocalFilter) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, filter.Root.Value.ContainsHashesShared())
	}
	router.EXPECT().BuildReadRoutingPlan(mock.Anything).RunAndReturn(
		func(types.RoutingPlanBuildOptions) (types.ReadRoutingPlan, error) { return plan, nil }).Maybe()
	router.EXPECT().GetReadReplicasLocation(mock.Anything, mock.Anything, mock.Anything).Return(
		types.ReadReplicaSet{Replicas: []types.Replica{{NodeName: localNode}}}, nil).Maybe()

	for _, name := range []string{"local1", "local2"} {
		shard := NewMockShardLike(t)
		shard.On("preventShutdown").Return(func() {}, nil).Maybe()
		shard.On("ID").Return(name).Maybe()
		shard.On("GetStatus").Return(storagestate.StatusReady).Maybe()
		shard.On("ObjectSearch", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
			mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) { recordMark(args.Get(2).(*filters.LocalFilter)) }).
			Return(nil, nil, nil).Maybe()
		shard.On("ObjectVectorSearch", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
			mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) { recordMark(args.Get(5).(*filters.LocalFilter)) }).
			Return(nil, nil, nil).Maybe()
		idx.shards.Store(name, shard)
		t.Cleanup(func() { idx.shards.LoadAndDelete(name) })
	}

	searches := []struct {
		name string
		run  func(t *testing.T, filter *filters.LocalFilter) error
	}{
		{"objectSearchByShard", func(t *testing.T, filter *filters.LocalFilter) error {
			_, _, err := idx.objectSearchByShard(t.Context(), 10, filter, nil, nil, nil,
				additional.Properties{}, "", plan, nil)
			return err
		}},
		{"objectVectorSearch", func(t *testing.T, filter *filters.LocalFilter) error {
			_, _, err := idx.objectVectorSearch(t.Context(), []models.Vector{[]float32{1, 2, 3}},
				[]string{""}, 0, 10, filter, nil, nil, additional.Properties{}, nil, "", nil, nil, nil)
			return err
		}},
	}
	local := func(shard string) types.Replica { return types.Replica{ShardName: shard, NodeName: localNode} }
	remote := func(shard string) types.Replica {
		return types.Replica{ShardName: shard, NodeName: "other-node", HostAddr: "remote-host"}
	}
	plans := []struct {
		name       string
		replicas   []types.Replica
		wantShared bool
		wantLocal  int
		// The remote shards exist in no schema, so their searches fail. The group has no
		// context and Wait returns after every goroutine, so every local shard still runs.
		wantRemoteErr bool
	}{
		{"two local shards", []types.Replica{local("local1"), local("local2")}, true, 2, false},
		{"one local shard", []types.Replica{local("local1")}, false, 1, false},
		{"one local and one remote shard", []types.Replica{local("local1"), remote("remote1")}, false, 1, true},
		{"remote shards only", []types.Replica{remote("remote1"), remote("remote2")}, false, 0, true},
	}

	for _, search := range searches {
		for _, tt := range plans {
			t.Run(search.name+"/"+tt.name, func(t *testing.T) {
				plan = types.ReadRoutingPlan{
					LocalHostname: localNode,
					ReplicaSet:    types.ReadReplicaSet{Replicas: tt.replicas},
				}
				seen = nil
				value := &filters.Value{}
				err := search.run(t, &filters.LocalFilter{Root: &filters.Clause{Value: value}})
				if tt.wantRemoteErr {
					require.ErrorContains(t, err, "no physical shard")
				} else {
					require.NoError(t, err)
				}

				require.Equal(t, tt.wantShared, value.ContainsHashesShared())
				require.Len(t, seen, tt.wantLocal)
				for _, shared := range seen {
					require.Equal(t, tt.wantShared, shared, "a local shard searched with the wrong mark")
				}
			})
		}
	}
}

// A tenant shard reads as never written only with a zero index counter and an
// objects bucket without data: the counter is not synced, so a power loss can
// zero it next to synced segments.
func TestIndex_UnloadedShardIsEmpty(t *testing.T) {
	const name = "tenant"
	counter := func(n uint64) []byte { return binary.LittleEndian.AppendUint64(nil, n) }
	for _, tc := range []struct {
		name    string
		counter []byte // nil: no indexcount file
		objects map[string][]byte
		// unlisted: a file where the objects bucket's folder belongs
		unlisted bool
		empty    bool
	}{
		{name: "no folder", empty: true},
		{name: "zero counter, no objects bucket", counter: counter(0), empty: true},
		{name: "zero counter, objects bucket without files", counter: counter(0), objects: map[string][]byte{}, empty: true},
		{name: "zero counter, empty WAL", counter: counter(0), objects: map[string][]byte{"segment-1.wal": {}}, empty: true},
		{name: "counter set", counter: counter(3), empty: false},
		{name: "empty counter, a segment", counter: []byte{}, objects: map[string][]byte{"segment-1.db": {1}}, empty: false},
		{name: "no counter, a written WAL", objects: map[string][]byte{"segment-1.wal": {1}}, empty: false},
		{name: "zero counter, a segment", counter: counter(0), objects: map[string][]byte{"segment-1.db": {1}}, empty: false},
		{name: "zero counter, a compaction's segment", counter: counter(0), objects: map[string][]byte{"segment-1_2.db.tmp": {1}}, empty: false},
		{name: "zero counter, sidecar temp files", counter: counter(0), objects: map[string][]byte{"segment-1.cna.tmp": {1}, "segment-1.bloom.tmp": {1}, "segment-1.secondary.0.bloom.tmp": {1}}, empty: true},
		{name: "zero counter, objects that cannot be listed", counter: counter(0), unlisted: true, empty: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := &Index{Config: IndexConfig{RootPath: t.TempDir(), ClassName: "Empty"}}
			if tc.counter != nil {
				require.NoError(t, os.MkdirAll(shardPath(idx.path(), name), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(shardPath(idx.path(), name), "indexcount"), tc.counter, 0o644))
			}
			if tc.objects != nil {
				dir := filepath.Join(shardPathLSM(idx.path(), name), helpers.ObjectsBucketLSM)
				require.NoError(t, os.MkdirAll(dir, 0o755))
				for file, content := range tc.objects {
					require.NoError(t, os.WriteFile(filepath.Join(dir, file), content, 0o644))
				}
			}
			if tc.unlisted {
				require.NoError(t, os.MkdirAll(shardPathLSM(idx.path(), name), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(shardPathLSM(idx.path(), name), helpers.ObjectsBucketLSM), []byte{1}, 0o644))
			}
			require.Equal(t, tc.empty, idx.unloadedShardIsEmpty(name))
		})
	}
}
