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
	stderrors "errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router"
	routerTypes "github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	clusterMocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/objects"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

type listedObject struct {
	class string
	id    int
	name  any
}

var sortByName = []filters.Sort{{Path: []string{"name"}, Order: "asc"}}

func listClass(name string, nameType schema.DataType) *models.Class {
	return &models.Class{
		Class:               name,
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
		Properties:          []*models.Property{{Name: "name", DataType: nameType.PropString()}},
	}
}

func listID(id int) strfmt.UUID {
	return strfmt.UUID(fmt.Sprintf("00000000-0000-0000-0000-%012d", id))
}

func listObjectsDB(t *testing.T, shards *sharding.State, classes []*models.Class, objs []listedObject) *DB {
	t.Helper()
	db := openTestDatabase(t, t.TempDir(), shards, monitoring.GetMetrics(), nil, nil, classes...)
	t.Cleanup(func() { require.NoError(t, db.Shutdown(context.Background())) })
	for _, o := range objs {
		require.NoError(t, db.PutObject(t.Context(), &models.Object{
			Class: o.class, ID: listID(o.id), Properties: map[string]any{"name": o.name},
		}, []float32{1, 2, 3}, nil, nil, nil, 0))
	}
	return db
}

func listedIDs(res search.Results) []strfmt.UUID {
	ids := make([]strfmt.UUID, len(res))
	for i, r := range res {
		ids[i] = r.ID
	}
	return ids
}

// hookedShard runs before ahead of each search, which fails with its error, and
// after once the search answered.
type hookedShard struct {
	ShardLike
	before func() error
	after  func()
}

func hookShards(t *testing.T, idx *Index, before func() error, after func()) {
	wrapShards(t, idx, func(s ShardLike) ShardLike { return &hookedShard{ShardLike: s, before: before, after: after} })
}

func (s *hookedShard) ObjectSearch(ctx context.Context, limit int, filters *filters.LocalFilter,
	keywordRanking *searchparams.KeywordRanking, sort []filters.Sort, cursor *filters.Cursor,
	addl additional.Properties, properties []string,
) ([]*storobj.Object, []float32, error) {
	if err := s.before(); err != nil {
		return nil, nil, err
	}
	defer s.after()
	return s.ShardLike.ObjectSearch(ctx, limit, filters, keywordRanking, sort, cursor, addl, properties)
}

func (s *hookedShard) ObjectVectorSearch(ctx context.Context, searchVectors []models.Vector, targetVectors []string,
	targetDist float32, limit int, filters *filters.LocalFilter, sort []filters.Sort, groupBy *searchparams.GroupBy,
	addl additional.Properties, targetCombination *dto.TargetCombination, properties []string,
	indexParams *searchparams.VectorIndexParams,
) ([]*storobj.Object, []float32, error) {
	defer s.after()
	return s.ShardLike.ObjectVectorSearch(ctx, searchVectors, targetVectors, targetDist, limit, filters, sort, groupBy,
		addl, targetCombination, properties, indexParams)
}

func TestObjectSearchWithoutClass(t *testing.T) {
	errSearch := stderrors.New("search failed")
	classes := []*models.Class{
		listClass("A", schema.DataTypeText), listClass("B", schema.DataTypeText),
		listClass("C", schema.DataTypeText), listClass("D", schema.DataTypeText),
	}
	objs := []listedObject{{"A", 2, "m"}, {"A", 1, "z"}, {"B", 3, "n"}, {"C", 4, "b"}, {"D", 5, "a"}}
	numbers := []*models.Class{listClass("Int", schema.DataTypeInt), listClass("Number", schema.DataTypeNumber)}
	desc := []filters.Sort{{Path: []string{"name"}, Order: "desc"}}

	cases := []struct {
		name          string
		classes       []*models.Class // default classes, holding objs
		objs          []listedObject
		sort          []filters.Sort
		offset, limit int
		failC         bool
		routerC       routerTypes.Router
		want          []int
		wantReads     int64
		wantErr       error
	}{
		{name: "in name order, each in id order", limit: 10, want: []int{1, 2, 3, 4, 5}, wantReads: 4},
		{name: "one search when the first collection fills the page", limit: 2, want: []int{1, 2}, wantReads: 1},
		{name: "ascending across collections", sort: sortByName, limit: 3, want: []int{5, 4, 2}, wantReads: 4},
		{name: "descending across collections", sort: desc, offset: 1, limit: 2, want: []int{3, 2}, wantReads: 4},
		{name: "limit 0 reads nothing", sort: sortByName, offset: 2, want: []int{}},
		{
			name: "int and number sort together", classes: numbers, objs: []listedObject{{"Int", 1, 7}, {"Number", 2, 2.5}, {"Int", 3, 1}},
			sort: sortByName, limit: 3, want: []int{3, 2, 1}, wantReads: 2,
		},
		{name: "a failed search", failC: true, limit: 10, wantErr: errSearch},
		{name: "a search that panics", routerC: panickingRouter{}, limit: 10, wantErr: errRouterPanicked},
		{name: "a failed search the page did not need", failC: true, limit: 3, want: []int{1, 2, 3}, wantReads: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration run disables it
			if tc.classes == nil {
				tc.classes, tc.objs = classes, objs
			}
			db := listObjectsDB(t, singleShardState(), tc.classes, tc.objs)
			var reads atomic.Int64
			for _, c := range tc.classes {
				idx := db.GetIndex(t.Context(), schema.ClassName(c.Class))
				if c.Class == "C" && tc.routerC != nil {
					idx.router = tc.routerC
				}
				hookShards(t, idx, func() error {
					reads.Add(1)
					if c.Class == "C" && tc.failC {
						return errSearch
					}
					return nil
				}, func() {})
			}

			res, err := db.ObjectSearch(t.Context(), tc.offset, tc.limit, nil, tc.sort, additional.Properties{}, "")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			want := make([]strfmt.UUID, len(tc.want))
			for i, id := range tc.want {
				want[i] = listID(id)
			}
			assert.Equal(t, want, listedIDs(res))
			assert.Equal(t, tc.wantReads, reads.Load(), "collections searched")
		})
	}
}

func TestValidateSortAcrossCollections(t *testing.T) {
	text, integer, number := schema.DataTypeText, schema.DataTypeInt, schema.DataTypeNumber
	for _, tc := range []struct {
		name  string
		types []schema.DataType // of the property "name", one per collection
		sort  string
		valid bool
	}{
		{"one type", []schema.DataType{text, text}, "name", true},
		{"int and number compare alike", []schema.DataType{integer, number}, "name", true},
		{"types that differ", []schema.DataType{number, text}, "name", false},
		{"an internal property", []schema.DataType{number, text}, filters.InternalPropCreationTimeUnix, true},
		{"a missing property", []schema.DataType{text}, "missing", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var listed []listedCollection
			for i, dataType := range tc.types {
				class := listClass(fmt.Sprintf("C%d", i), dataType)
				listed = append(listed, listedCollection{
					index: &Index{Config: IndexConfig{ClassName: schema.ClassName(class.Class)}}, class: class,
				})
			}
			err := validateSort(listed, []filters.Sort{{Path: []string{tc.sort}}})
			if tc.valid {
				require.NoError(t, err)
				return
			}
			require.ErrorAs(t, err, &objects.ErrInvalidUserInput{})
		})
	}
}

var errRouterPanicked = stderrors.New("router panicked")

type panickingRouter struct{ routerTypes.Router }

func (panickingRouter) BuildReadRoutingPlan(routerTypes.RoutingPlanBuildOptions) (routerTypes.ReadRoutingPlan, error) {
	panic(errRouterPanicked)
}

// Shards answer in any order, yet a page boundary inside a run of equal sort
// values must not move between offsets.
func TestObjectSearchPagesStably(t *testing.T) {
	const n = 24
	classes := []*models.Class{listClass("A", schema.DataTypeText), listClass("B", schema.DataTypeText)}
	var objs []listedObject
	for id := range n {
		objs = append(objs, listedObject{class: classes[id%2].Class, id: id, name: "same"})
	}
	db := listObjectsDB(t, multiShardState(), classes, objs)
	for _, c := range classes {
		hookShards(t, db.GetIndex(t.Context(), schema.ClassName(c.Class)), func() error { return nil },
			func() { time.Sleep(time.Duration(rand.IntN(5)) * time.Millisecond) })
	}

	for name, sort := range map[string][]filters.Sort{"unsorted": nil, "sorted": sortByName} {
		t.Run(name, func(t *testing.T) {
			all, err := db.ObjectSearch(t.Context(), 0, n, nil, sort, additional.Properties{}, "")
			require.NoError(t, err)
			require.Len(t, all, n)
			for range 10 {
				var paged []strfmt.UUID
				for offset := 0; offset < n; offset += 5 {
					res, err := db.ObjectSearch(t.Context(), offset, 5, nil, sort, additional.Properties{}, "")
					require.NoError(t, err)
					paged = append(paged, listedIDs(res)...)
				}
				require.Equal(t, listedIDs(all), paged)
			}
		})
	}

	t.Run("sorted vector search", func(t *testing.T) {
		var first []*storobj.Object
		for range 10 {
			res, _, err := db.GetIndex(t.Context(), "A").objectVectorSearch(t.Context(), []models.Vector{[]float32{1, 2, 3}},
				[]string{""}, 0, n, nil, sortByName, nil, additional.Properties{}, nil, "", nil, nil, nil)
			require.NoError(t, err)
			require.Len(t, res, n/2)
			if first == nil {
				first = res
			}
			for i := range res {
				require.Equal(t, first[i].ID(), res[i].ID(), "the same query changed its order")
			}
		}
	})
}

// A sort is not validated against collections lacking the tenant, and a failed
// lookup fails the list: this node may be behind on the schema.
func TestObjectSearchWithoutClassTenancy(t *testing.T) {
	classes := []*models.Class{
		listClass("Plain", schema.DataTypeInt), listClass("Payroll", schema.DataTypeInt), listClass("Staff", schema.DataTypeText),
	}
	for _, c := range classes[1:] {
		c.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
	}
	shards := singleShardState()
	tenant := shards.AllPhysicalShards()[0]
	errLeader := stderrors.New("no leader")

	cases := []struct {
		name   string
		tenant string
		holder string // the collection holding the tenant
		err    error
		want   []strfmt.UUID
	}{
		{name: "without a tenant", want: []strfmt.UUID{listID(1)}},
		{name: "a tenant one collection holds", tenant: tenant, holder: "Staff", want: []strfmt.UUID{listID(2)}},
		{name: "a tenant no collection holds", tenant: tenant, want: []strfmt.UUID{}},
		{name: "a failed tenant lookup", tenant: tenant, err: errLeader},
	}
	for _, tc := range cases {
		for _, sort := range [][]filters.Sort{nil, sortByName} {
			t.Run(fmt.Sprintf("%s, sorted=%t", tc.name, sort != nil), func(t *testing.T) {
				db := listObjectsDB(t, shards, classes, []listedObject{{"Plain", 1, 1}})
				staff := &models.Object{Class: "Staff", ID: listID(2), Properties: map[string]any{"name": "a"}}
				require.NoError(t, db.GetIndex(t.Context(), "Staff").shards.Load(tenant).
					PutObject(t.Context(), storobj.FromObject(staff, []float32{1, 2, 3}, nil, nil)))
				for _, name := range []string{"Payroll", "Staff"} {
					idx := db.GetIndex(t.Context(), schema.ClassName(name))
					idx.getSchema = leaderTenants{SchemaGetter: idx.getSchema, holder: tc.holder, err: tc.err}
					idx.router = router.NewBuilder(name, true, clusterMocks.NewMockNodeSelector("node1"),
						idx.getSchema, db.schemaReader, db.replicationFSM).Build()
				}

				res, err := db.ObjectSearch(t.Context(), 0, 10, nil, sort, additional.Properties{}, tc.tenant)
				require.ErrorIs(t, err, tc.err)
				if tc.err == nil {
					assert.Equal(t, tc.want, listedIDs(res))
				}
			})
		}
	}
}

// leaderTenants answers tenant lookups as the RAFT leader does.
type leaderTenants struct {
	schemaUC.SchemaGetter
	holder string
	err    error
}

func (l leaderTenants) OptimisticTenantStatus(_ context.Context, class, tenant string, _ bool) (map[string]string, error) {
	if l.err != nil || class != l.holder {
		return nil, l.err
	}
	return map[string]string{tenant: models.TenantActivityStatusHOT}, nil
}

// Local reads ignore the context, so the walk itself must stop, with an error
// even when the page is full.
func TestObjectSearchWithoutClassCancelled(t *testing.T) {
	classes := []*models.Class{listClass("A", schema.DataTypeText), listClass("B", schema.DataTypeText), listClass("C", schema.DataTypeText)}
	db := listObjectsDB(t, singleShardState(), classes, []listedObject{{"A", 1, "a"}})
	for _, sort := range [][]filters.Sort{nil, sortByName} {
		for _, limit := range []int{1, 5} {
			t.Run(fmt.Sprintf("sorted=%t, limit=%d", sort != nil, limit), func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var reads atomic.Int64
				for _, c := range classes {
					hookShards(t, db.GetIndex(t.Context(), schema.ClassName(c.Class)),
						func() error { reads.Add(1); return nil }, cancel)
				}
				_, err := db.ObjectSearch(ctx, 0, limit, nil, sort, additional.Properties{}, "")
				require.ErrorIs(t, err, context.Canceled)
				assert.Equal(t, int64(1), reads.Load())
			})
		}
	}
}

// A delete takes the class out of the schema before it signals the drop. When
// that lands while a sorted search merges its shards, the collection is left out.
func TestObjectSearchWithoutClassSortDuringADelete(t *testing.T) {
	classes := []*models.Class{listClass("A", schema.DataTypeText), listClass("B", schema.DataTypeText)}
	db := listObjectsDB(t, multiShardState(), classes,
		[]listedObject{{"A", 1, "b"}, {"A", 2, "a"}, {"B", 3, "c"}, {"B", 4, "d"}, {"B", 5, "e"}, {"B", 6, "f"}})
	idx := db.GetIndex(t.Context(), "B")
	var unread atomic.Int32
	require.NoError(t, idx.ForEachShard(func(string, ShardLike) error { unread.Add(1); return nil }))
	idx.getSchema = classGoneOnceRead{SchemaGetter: idx.getSchema, unread: &unread}
	hookShards(t, idx, func() error { return nil }, func() { unread.Add(-1) })

	res, err := db.ObjectSearch(t.Context(), 0, 10, nil, sortByName, additional.Properties{}, "")
	require.NoError(t, err)
	assert.Equal(t, []strfmt.UUID{listID(2), listID(1)}, listedIDs(res))
}

type classGoneOnceRead struct {
	schemaUC.SchemaGetter
	unread *atomic.Int32 // shards still to answer
}

func (g classGoneOnceRead) ReadOnlyClass(name string) *models.Class {
	if g.unread.Load() == 0 {
		return nil
	}
	return g.SchemaGetter.ReadOnlyClass(name)
}
