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
	"encoding/json"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	localschema "github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// A classification merge reaches a remote node or replica as JSON, which turns
// its typed values into untyped ones.
func TestClassificationMerge_AfterJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	logger := logrus.New()
	shardState := singleShardState()
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := localschema.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()
	repo, err := New(logger, "node1", Config{
		MemtablesFlushDirtyAfter:  60,
		RootPath:                  t.TempDir(),
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
	}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	repo.SetSchemaGetter(schemaGetter)
	require.Nil(t, repo.WaitForStartup(testCtx()))
	defer repo.Shutdown(context.Background())
	migrator := NewMigrator(repo, logger, "node1")

	for _, class := range classificationTestSchema() {
		require.Nil(t, migrator.AddClass(ctx, class))
	}
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: classificationTestSchema()}}

	id := strfmt.UUID("c0ffee00-0000-4000-8000-000000000001")
	vector := []float32{0.3, 0.3, 0.3}
	require.Nil(t, repo.PutObject(ctx, &models.Object{
		ID:    id,
		Class: "Article",
		Properties: map[string]interface{}{
			"description": "classify me",
			"name":        "original name",
		},
	}, vector, nil, nil, nil, 0))

	unclassified := func() []strfmt.UUID {
		res, err := repo.GetUnclassified(ctx, "Article",
			[]string{"exactCategory", "mainCategory"}, []string{"description"}, nil)
		require.Nil(t, err)
		ids := make([]strfmt.UUID, len(res))
		for i := range res {
			ids[i] = res[i].ID
		}
		return ids
	}
	require.Contains(t, unclassified(), id)

	started := time.Now().UnixMilli()
	local := objects.MergeDocument{
		Class: "Article",
		ID:    id,
		PrimitiveSchema: map[string]interface{}{
			"exactCategory": models.MultipleRef{{
				Beacon: beaconRef(idCategoryPolitics).Beacon,
				Classification: &models.ReferenceMetaClassification{
					WinningCount:           1,
					OverallCount:           1,
					MeanWinningDistance:    0.25,
					ClosestWinningDistance: 0.25,
					ClosestOverallDistance: 0.25,
				},
			}},
			"mainCategory": models.MultipleRef{{
				Beacon:         beaconRef(idMainCategoryPoliticsAndSociety).Beacon,
				Classification: &models.ReferenceMetaClassification{WinningCount: 1, OverallCount: 1},
			}},
		},
		AdditionalProperties: models.AdditionalProperties{
			"classification": additional.Classification{
				ID:               "d5a4bf1d-1b5a-4b8e-9a8e-0f4a1f6b7c01",
				Scope:            []string{"exactCategory", "mainCategory"},
				ClassifiedFields: []string{"exactCategory", "mainCategory"},
				Completed:        strfmt.DateTime(time.Now()),
			},
		},
		UpdateTime: started,
	}

	payload, err := json.Marshal(local)
	require.Nil(t, err)
	var remote objects.MergeDocument
	require.Nil(t, json.Unmarshal(payload, &remote))

	require.Nil(t, repo.Merge(ctx, remote, nil, "", 0))

	got, err := repo.Object(ctx, "Article", id, nil,
		additional.Properties{Classification: true, RefMeta: true, Vector: true}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, got)
	props := got.Schema.(map[string]interface{})

	assert.Equal(t, "classify me", props["description"])
	assert.Equal(t, "original name", props["name"])
	assert.Equal(t, vector, got.Vector)

	for name, want := range map[string]*models.ReferenceMetaClassification{
		"exactCategory": local.PrimitiveSchema["exactCategory"].(models.MultipleRef)[0].Classification,
		"mainCategory":  local.PrimitiveSchema["mainCategory"].(models.MultipleRef)[0].Classification,
	} {
		refs, ok := props[name].(models.MultipleRef)
		require.True(t, ok, "%s is %T", name, props[name])
		require.Len(t, refs, 1)
		got := refs[0].Classification
		require.NotNil(t, got, name)
		assert.Equal(t, want.WinningCount, got.WinningCount, name)
		assert.Equal(t, want.OverallCount, got.OverallCount, name)
		assert.Equal(t, want.MeanWinningDistance, got.MeanWinningDistance, name)
		assert.Equal(t, want.ClosestWinningDistance, got.ClosestWinningDistance, name)
		assert.Equal(t, want.ClosestOverallDistance, got.ClosestOverallDistance, name)
	}
	assert.Equal(t, beaconRef(idCategoryPolitics).Beacon, props["exactCategory"].(models.MultipleRef)[0].Beacon)

	meta, ok := got.AdditionalProperties["classification"].(*additional.Classification)
	require.True(t, ok, "object-level classification is %T", got.AdditionalProperties["classification"])
	want := local.AdditionalProperties["classification"].(additional.Classification)
	assert.Equal(t, want.ID, meta.ID)
	assert.Equal(t, want.Scope, meta.Scope)
	assert.Equal(t, want.ClassifiedFields, meta.ClassifiedFields)
	assert.GreaterOrEqual(t, got.Updated, started)

	assert.NotContains(t, unclassified(), id)
}
