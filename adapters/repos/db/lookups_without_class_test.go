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
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

// TestLookupsWithoutClass pins that a lookup naming no collection searches
// every collection, and refuses with NAMESPACES_ENABLED.
func TestLookupsWithoutClass(t *testing.T) {
	id := strfmt.UUID("0f6a3c1e-2b4d-4e8f-9a1b-3c5d7e9f1a2b")
	vector := []float32{1, 0, 0}
	newClass := func(name string) *models.Class {
		return &models.Class{
			Class:               name,
			VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
			InvertedIndexConfig: invertedConfig(),
		}
	}

	plainDB := createTestDatabaseWithClass(t, monitoring.GetMetrics(), newClass("Plain"))
	require.NoError(t, plainDB.PutObject(t.Context(), &models.Object{Class: "Plain", ID: id}, vector, nil, nil, nil, 0))

	exister := namespaces.NewMockExister(t)
	exister.EXPECT().GetNamespace(mock.Anything).Return(api.Namespace{
		HomeNodes: []string{"node1"},
		State:     api.NamespaceStateActive,
	}, true).Maybe()
	nsDB := openTestDatabase(t, t.TempDir(), singleShardState(), monitoring.GetMetrics(),
		func(cfg *Config) { cfg.NamespacesEnabled = true }, exister, newClass("ns1:Plain"))
	t.Cleanup(func() { require.NoError(t, nsDB.Shutdown(context.Background())) })
	require.NoError(t, nsDB.PutObject(t.Context(), &models.Object{Class: "ns1:Plain", ID: id}, vector, nil, nil, nil, 0))

	resultIDs := func(results []search.Result, err error) ([]strfmt.UUID, error) {
		var ids []strfmt.UUID
		for _, res := range results {
			ids = append(ids, res.ID)
		}
		return ids, err
	}
	cases := []struct {
		name   string
		lookup func(t *testing.T, db *DB) ([]strfmt.UUID, error) // the ids the lookup finds
	}{
		{
			name: "Exists without a class",
			lookup: func(t *testing.T, db *DB) ([]strfmt.UUID, error) {
				ok, err := db.Exists(t.Context(), "", id, nil, "")
				if !ok {
					return nil, err
				}
				return []strfmt.UUID{id}, err
			},
		},
		{
			name: "ObjectSearch",
			lookup: func(t *testing.T, db *DB) ([]strfmt.UUID, error) {
				return resultIDs(db.ObjectSearch(t.Context(), 0, 10, nil, nil, additional.Properties{}, ""))
			},
		},
		{
			name: "CrossClassVectorSearch",
			lookup: func(t *testing.T, db *DB) ([]strfmt.UUID, error) {
				return resultIDs(db.CrossClassVectorSearch(t.Context(), vector, "", 0, 10, nil))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			found, err := tc.lookup(t, plainDB)
			require.NoError(t, err)
			assert.Equal(t, []strfmt.UUID{id}, found)

			found, err = tc.lookup(t, nsDB)
			require.ErrorIs(t, err, errLookupWithoutClass)
			assert.Empty(t, found)
		})
	}
}

// listTestDB holds one object in each of the given collections.
func listTestDB(t *testing.T, classes ...string) *DB {
	t.Helper()
	var classModels []*models.Class
	for _, name := range classes {
		classModels = append(classModels, &models.Class{
			Class:               name,
			VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
			InvertedIndexConfig: invertedConfig(),
		})
	}
	db := createTestDatabaseWithClass(t, monitoring.GetMetrics(), classModels...)
	for _, name := range classes {
		require.NoError(t, db.PutObject(t.Context(), &models.Object{Class: name, ID: strfmt.UUID(uuid.NewString())},
			[]float32{1, 0, 0}, nil, nil, nil, 0))
	}
	return db
}

// wrapShards replaces every shard of the collection with wrap(shard).
func wrapShards(t *testing.T, idx *Index, wrap func(ShardLike) ShardLike) {
	t.Helper()
	var names []string
	require.NoError(t, idx.ForEachShard(func(name string, _ ShardLike) error {
		names = append(names, name)
		return nil
	}))
	for _, name := range names {
		idx.shards.Store(name, wrap(idx.shards.Load(name)))
	}
}

// A remote read can wait on a lagging peer, so the list must not hold indexLock.
func TestObjectSearchWithoutClassRunsOutsideIndexLock(t *testing.T) {
	classes := []string{"First", "Second", "Third"}
	db := listTestDB(t, classes...)
	probe := &indexLockProbe{t: t, db: db}
	for _, idx := range db.copyIndices() {
		wrapShards(t, idx, func(s ShardLike) ShardLike { return lockProbeShard{ShardLike: s, probe: probe} })
	}

	results, err := db.ObjectSearch(t.Context(), 0, 10, nil, nil, additional.Properties{}, "")
	require.NoError(t, err)
	assert.Len(t, results, len(classes))
	assert.Equal(t, int64(len(classes)), probe.reads.Load())
}

// TestObjectSearchWithoutClassDuringADelete pins that the list, sorted or not,
// which walks a copy of the index map, leaves out a collection whose delete
// has begun.
func TestObjectSearchWithoutClassDuringADelete(t *testing.T) {
	unreadable := func(t *testing.T, idx *Index) {
		wrapShards(t, idx, func(s ShardLike) ShardLike { return unreadableShard{s} })
	}
	cases := []struct {
		name   string
		second func(t *testing.T, idx *Index)
		// leftNodeSchema also takes Second out of the DB's schema
		leftNodeSchema bool
		want           []string
		wantErr        error
	}{
		{
			name: "every collection is listed",
			want: []string{"First", "Second"},
		},
		{
			name: "a collection being dropped is left out",
			second: func(t *testing.T, idx *Index) {
				unreadable(t, idx)
				idx.signalCloseRequested(errIndexDropped)
			},
			want: []string{"First"},
		},
		{
			name:   "a collection whose class left the schema is left out",
			second: func(_ *testing.T, idx *Index) { idx.schemaReader = withoutClass{idx.schemaReader} },
			want:   []string{"First"},
		},
		{
			// the sort was validated against the node's schema, not the collection's
			name:           "a collection whose class left the node's schema too is left out",
			second:         func(_ *testing.T, idx *Index) { idx.schemaReader = withoutClass{idx.schemaReader} },
			leftNodeSchema: true,
			want:           []string{"First"},
		},
		{
			name:    "a collection that cannot be read fails the list",
			second:  unreadable,
			wantErr: errAlreadyShutdown,
		},
	}
	sorts := map[string][]filters.Sort{
		"unsorted":       nil,
		"sorted by time": {{Path: []string{filters.InternalPropCreationTimeUnix}, Order: "asc"}},
	}
	for sortName, sort := range sorts {
		for _, tc := range cases {
			t.Run(sortName+"/"+tc.name, func(t *testing.T) {
				db := listTestDB(t, "First", "Second")
				if tc.second != nil {
					tc.second(t, db.indices[indexID("Second")])
				}
				if tc.leftNodeSchema {
					db.schemaReader = withoutClassNamed{SchemaReader: db.schemaReader, name: "Second"}
				}

				results, err := db.ObjectSearch(t.Context(), 0, 10, nil, sort, additional.Properties{}, "")
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				var got []string
				for _, res := range results {
					got = append(got, res.ClassName)
				}
				assert.ElementsMatch(t, tc.want, got)
			})
		}
	}
}

// withoutClassNamed is a schema that no longer holds the class name.
type withoutClassNamed struct {
	local.SchemaReader
	name string
}

func (s withoutClassNamed) ReadOnlyClass(name string) *models.Class {
	if name == s.name {
		return nil
	}
	return s.SchemaReader.ReadOnlyClass(name)
}

type unreadableShard struct{ ShardLike }

func (unreadableShard) ObjectSearch(context.Context, int, *filters.LocalFilter, *searchparams.KeywordRanking,
	[]filters.Sort, *filters.Cursor, additional.Properties, []string,
) ([]*storobj.Object, []float32, error) {
	return nil, nil, errAlreadyShutdown
}
