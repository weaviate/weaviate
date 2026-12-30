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
	"math/rand"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthfresh "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// TestVectorSearchPaginationTieOrder pins that paging a vector search with
// offset never returns an object twice or skips one when two objects of the
// same shard sit at exactly the same distance from the query. Every page is a
// separate request for offset+limit hits, so the order of tied hits has to be
// the same whatever the requested depth, in the shard and in the cross-shard
// merge alike.
func TestVectorSearchPaginationTieOrder(t *testing.T) {
	indexTypes := []struct {
		name string
		cfg  schemaConfig.VectorIndexConfig
	}{
		{name: "hnsw", cfg: enthnsw.NewDefaultUserConfig()},
		{name: "flat", cfg: entflat.NewDefaultUserConfig()},
		{name: "hfresh", cfg: enthfresh.NewDefaultUserConfig()},
	}
	shardStates := []struct {
		name  string
		state func() *sharding.State
	}{
		{name: "one shard", state: singleShardState},
		{name: "three shards", state: multiShardState},
	}
	// whether the object with the lexicographically higher uuid is written
	// first, so it gets the lower doc id
	insertOrders := []struct {
		name        string
		higherFirst bool
	}{
		{name: "higher uuid first", higherFirst: true},
		{name: "lower uuid first", higherFirst: false},
	}
	pageSizes := []int{1, 2}

	for _, it := range indexTypes {
		for _, ss := range shardStates {
			for _, order := range insertOrders {
				name := fmt.Sprintf("%s/%s/%s", it.name, ss.name, order.name)
				t.Run(name, func(t *testing.T) {
					className := "PaginationTie"
					state := ss.state()
					repo := setupPaginationTieRepo(t, state, &models.Class{
						Class:               className,
						Vectorizer:          "none",
						VectorIndexType:     it.name,
						VectorIndexConfig:   it.cfg,
						InvertedIndexConfig: invertedConfig(),
					})
					defer repo.Shutdown(context.Background())

					tiedLow, tiedHigh, far := paginationTieUUIDs(t, state)
					tiedVec := []float32{1, 0, 0}
					farVec := []float32{0, 1, 0}

					first, second := tiedHigh, tiedLow
					if !order.higherFirst {
						first, second = tiedLow, tiedHigh
					}
					for _, o := range []struct {
						id  strfmt.UUID
						vec []float32
					}{{first, tiedVec}, {second, tiedVec}, {far, farVec}} {
						obj := &models.Object{Class: className, ID: o.id, Vector: o.vec}
						require.NoError(t, repo.PutObject(context.Background(), obj, o.vec, nil, nil, nil, 0))
					}
					want := map[strfmt.UUID]struct{}{tiedLow: {}, tiedHigh: {}, far: {}}

					for _, pageSize := range pageSizes {
						t.Run(fmt.Sprintf("page size %d", pageSize), func(t *testing.T) {
							for run := 0; run < 10; run++ {
								seen := map[strfmt.UUID]int{}
								var pages [][]strfmt.UUID
								for offset := 0; offset < len(want); offset += pageSize {
									res, err := repo.VectorSearch(context.Background(), dto.GetParams{
										ClassName:  className,
										Pagination: &filters.Pagination{Offset: offset, Limit: pageSize},
									}, []string{""}, []models.Vector{tiedVec})
									require.NoError(t, err)
									var page []strfmt.UUID
									for _, r := range res {
										page = append(page, r.ID)
										seen[r.ID]++
									}
									pages = append(pages, page)
								}
								for id := range want {
									require.Equalf(t, 1, seen[id], "run %d: object %s seen %d times across pages %v (tied pair %s, %s; far %s)",
										run, id, seen[id], pages, tiedLow, tiedHigh, far)
								}
							}
						})
					}
				})
			}
		}
	}
}

// TestVectorSearchPaginationLargeTieGroup pages through a tie group much
// larger than the page, so a shard has to read past limit+1 to complete it.
func TestVectorSearchPaginationLargeTieGroup(t *testing.T) {
	indexTypes := []struct {
		name string
		cfg  schemaConfig.VectorIndexConfig
	}{
		{name: "hnsw", cfg: enthnsw.NewDefaultUserConfig()},
		{name: "flat", cfg: entflat.NewDefaultUserConfig()},
		{name: "hfresh", cfg: enthfresh.NewDefaultUserConfig()},
	}
	shardStates := []struct {
		name  string
		state func() *sharding.State
	}{
		{name: "one shard", state: singleShardState},
		{name: "three shards", state: multiShardState},
	}
	const tied, far, pageSize = 60, 5, 10

	for _, it := range indexTypes {
		for _, ss := range shardStates {
			t.Run(it.name+"/"+ss.name, func(t *testing.T) {
				className := "PaginationLargeTie"
				state := ss.state()
				repo := setupPaginationTieRepo(t, state, &models.Class{
					Class:               className,
					Vectorizer:          "none",
					VectorIndexType:     it.name,
					VectorIndexConfig:   it.cfg,
					InvertedIndexConfig: invertedConfig(),
				})
				defer repo.Shutdown(context.Background())

				r := rand.New(rand.NewSource(7))
				tiedVec := []float32{1, 0, 0}
				farVec := []float32{0, 1, 0}
				want := map[strfmt.UUID]struct{}{}
				for i := 0; i < tied+far; i++ {
					var b [16]byte
					r.Read(b[:])
					id, err := uuid.FromBytes(b[:])
					require.NoError(t, err)
					vec := tiedVec
					if i >= tied {
						vec = farVec
					}
					obj := &models.Object{Class: className, ID: strfmt.UUID(id.String()), Vector: vec}
					require.NoError(t, repo.PutObject(context.Background(), obj, vec, nil, nil, nil, 0))
					want[obj.ID] = struct{}{}
				}

				for run := 0; run < 3; run++ {
					seen := map[strfmt.UUID]int{}
					for offset := 0; offset < len(want); offset += pageSize {
						res, err := repo.VectorSearch(context.Background(), dto.GetParams{
							ClassName:  className,
							Pagination: &filters.Pagination{Offset: offset, Limit: pageSize},
						}, []string{""}, []models.Vector{tiedVec})
						require.NoError(t, err)
						require.Len(t, res, min(pageSize, len(want)-offset), "run %d offset %d", run, offset)
						for _, r := range res {
							seen[r.ID]++
						}
					}
					repeated, missing := 0, 0
					for id := range want {
						switch seen[id] {
						case 1:
						case 0:
							missing++
						default:
							repeated++
						}
					}
					require.Zerof(t, repeated+missing, "run %d: %d objects repeated and %d missing across pages", run, repeated, missing)
				}
			})
		}
	}
}

// paginationTieUUIDs returns two uuids that route to the same shard, the
// lexicographically lower one first, and a third uuid that routes to another
// shard when the state has more than one.
func paginationTieUUIDs(t *testing.T, state *sharding.State) (strfmt.UUID, strfmt.UUID, strfmt.UUID) {
	r := rand.New(rand.NewSource(42))
	gen := func() strfmt.UUID {
		var b [16]byte
		r.Read(b[:])
		id, err := uuid.FromBytes(b[:])
		require.NoError(t, err)
		return strfmt.UUID(id.String())
	}
	// writes route on the raw uuid bytes, see byUUIDShardResolver.ResolveShard
	shardOf := func(id strfmt.UUID) string {
		raw, err := uuid.MustParse(id.String()).MarshalBinary()
		require.NoError(t, err)
		return state.PhysicalShard(raw)
	}

	a := gen()
	var b, far strfmt.UUID
	for b == "" || far == "" {
		c := gen()
		switch {
		case b == "" && shardOf(c) == shardOf(a):
			b = c
		case far == "" && (shardOf(c) != shardOf(a) || len(state.Physical) == 1):
			far = c
		}
	}
	if a > b {
		a, b = b, a
	}
	return a, b, far
}

func setupPaginationTieRepo(t *testing.T, shardState *sharding.State, class *models.Class) *DB {
	logger, _ := test.NewNullLogger()
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		return readFunc(&models.Class{Class: className}, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: []*models.Class{class}}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().AllNames().Return([]string{"node1"}).Maybe()
	mockNodeSelector.EXPECT().ClusterHealthScore().Return(0).Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()

	repo, err := New(logger, "node1", Config{
		MemtablesFlushDirtyAfter:  60,
		RootPath:                  t.TempDir(),
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, nil,
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.NoError(t, err)
	repo.SetSchemaGetter(schemaGetter)
	require.NoError(t, repo.WaitForStartup(testCtx()))

	migrator := NewMigrator(repo, logger, "node1")
	require.NoError(t, migrator.AddClass(context.Background(), class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
	return repo
}
