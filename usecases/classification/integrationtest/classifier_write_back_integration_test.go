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

package classification_integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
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

	"github.com/weaviate/weaviate/adapters/repos/db"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/classification"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// hookedRepo runs afterLoad once GetUnclassified has returned: the run holds
// its copies and has written nothing yet. beforeSearch runs at the start of
// every kNN search, beforeMerge at the start of every Merge the run issues.
type hookedRepo struct {
	*db.DB
	afterLoad    func(loaded []search.Result)
	beforeSearch func(vector []float32)
	beforeMerge  func(doc objects.MergeDocument)
}

func (h *hookedRepo) Merge(ctx context.Context, merge objects.MergeDocument,
	repl *additional.ReplicationProperties, tenant string, schemaVersion uint64,
) error {
	if h.beforeMerge != nil {
		h.beforeMerge(merge)
	}
	return h.DB.Merge(ctx, merge, repl, tenant, schemaVersion)
}

func (h *hookedRepo) AggregateNeighbors(ctx context.Context, vector []float32,
	class string, properties []string, k int, filter *filters.LocalFilter,
) ([]classification.NeighborRef, error) {
	if h.beforeSearch != nil {
		h.beforeSearch(vector)
	}
	return h.DB.AggregateNeighbors(ctx, vector, class, properties, k, filter)
}

func (h *hookedRepo) GetUnclassified(ctx context.Context, class string,
	properties []string, propertiesToReturn []string, filter *filters.LocalFilter,
) ([]search.Result, error) {
	res, err := h.DB.GetUnclassified(ctx, class, properties, propertiesToReturn, filter)
	if err == nil && h.afterLoad != nil {
		h.afterLoad(res)
	}
	return res, err
}

// vanishingSchema lets a test hide the class from the classifier while the
// database keeps serving it.
type vanishingSchema struct {
	*fakeSchemaGetter
	gone     atomic.Bool
	polled   chan struct{}
	pollOnce sync.Once
}

func newVanishingSchema(sg *fakeSchemaGetter) *vanishingSchema {
	return &vanishingSchema{fakeSchemaGetter: sg, polled: make(chan struct{})}
}

func (v *vanishingSchema) ReadOnlyClass(name string) *models.Class {
	if v.gone.Load() {
		v.pollOnce.Do(func() { close(v.polled) })
		return nil
	}
	return v.fakeSchemaGetter.ReadOnlyClass(name)
}

type writeBackFixture struct {
	repo     *hookedRepo
	sg       *fakeSchemaGetter
	migrator *db.Migrator
	// classifierSchema overrides what the classifier sees; the DB keeps sg.
	classifierSchema local.ClassReader
	logger           logrus.FieldLogger
	ids              []strfmt.UUID
}

const (
	writeBackObjects = 6
	idExactCategory  = "1b204f16-7da6-44fd-bbd2-8cc4a7414bc3"
)

func writeBackVector(i int) []float32 {
	return []float32{0.9, 0.01 * float32(i+1), 0.02}
}

func newWriteBackFixture(t *testing.T) *writeBackFixture {
	t.Helper()
	logger, _ := test.NewNullLogger()

	shardState := singleShardState()
	sg := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}

	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().ReadOnlyVersionedClass(mock.Anything).Return(versioned.Class{}).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		class := &models.Class{Class: className}
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().RunAndReturn(sg.ReadOnlySchema).Maybe()
	mockSchemaReader.EXPECT().ReadOnlyClass(mock.Anything).RunAndReturn(sg.ReadOnlyClass).Maybe()
	mockSchemaReader.EXPECT().ShardFromUUID(mock.Anything, mock.Anything).RunAndReturn(sg.ShardFromUUID).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	mockSchemaReader.EXPECT().LocalShards(mock.Anything).Return([]string{"shard1"}, nil).Maybe()
	mockSchemaReader.EXPECT().LocalActiveShardsCount(mock.Anything).Return(1, nil).Maybe()
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return("node1").Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()

	vrepo, err := db.New(logger, "node1", db.Config{
		MemtablesFlushDirtyAfter:  60,
		RootPath:                  t.TempDir(),
		QueryMaximumResults:       10000,
		MaxImportGoroutinesFactor: 1,
	}, &fakeRemoteClient{}, mockNodeSelector, &fakeRemoteNodeClient{}, &fakeReplicationClient{}, nil, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
	require.Nil(t, err)
	vrepo.SetLeaderSchema(sg)
	vrepo.SetTenantActivator(sg)
	require.Nil(t, vrepo.WaitForStartup(context.Background()))
	t.Cleanup(func() { vrepo.Shutdown(context.Background()) })

	migrator := db.NewMigrator(vrepo, logger, "node1")
	for _, c := range testSchema().Objects.Classes {
		require.Nil(t, migrator.AddClass(context.Background(), c))
	}
	sg.schema = testSchema()

	f := &writeBackFixture{repo: &hookedRepo{DB: vrepo}, sg: sg, migrator: migrator, logger: logger}

	for _, elem := range testDataAlreadyClassified() {
		require.Nil(t, vrepo.PutObject(context.Background(), elem.Object(), elem.Vector, nil, nil, nil, 0))
	}
	for i := 0; i < writeBackObjects; i++ {
		id := mustUUID()
		f.ids = append(f.ids, id)
		require.Nil(t, vrepo.PutObject(context.Background(), f.original(i, id), writeBackVector(i), nil, nil, nil, 0))
	}

	return f
}

// original is an object with properties the run neither reads nor classifies.
func (f *writeBackFixture) original(i int, id strfmt.UUID) *models.Object {
	return &models.Object{
		ID:    id,
		Class: "Article",
		Properties: map[string]interface{}{
			"description": fmt.Sprintf("classify me %d", i),
			"name":        fmt.Sprintf("name %d", i),
			"categories":  models.MultipleRef{beaconRef(idExactCategory)},
		},
	}
}

func (f *writeBackFixture) run(t *testing.T) models.Classification {
	t.Helper()
	repo := newFakeClassificationRepo()
	var classifierSchema local.ClassReader = f.sg
	if f.classifierSchema != nil {
		classifierSchema = f.classifierSchema
	}
	classifier := classification.New(classifierSchema, repo, f.repo, mocks.NewMockAuthorizer(), f.logger, nil)

	class, err := classifier.Schedule(context.Background(), nil, models.Classification{
		Class:              "Article",
		BasedOnProperties:  []string{"description"},
		ClassifyProperties: []string{"exactCategory", "mainCategory"},
		Settings:           map[string]interface{}{"k": json.Number("1")},
	})
	require.Nil(t, err)
	waitForStatusToNoLongerBeRunning(t, classifier, class.ID)

	done, err := classifier.Get(context.Background(), nil, class.ID)
	require.Nil(t, err)
	return *done
}

func (f *writeBackFixture) get(t *testing.T, id strfmt.UUID) *search.Result {
	t.Helper()
	res, err := f.repo.Object(context.Background(), "Article", id, nil,
		additional.Properties{Classification: true, RefMeta: true, Vector: true}, nil, "")
	require.Nil(t, err)
	return res
}

func (f *writeBackFixture) unclassifiedIDs(t *testing.T) []strfmt.UUID {
	t.Helper()
	res, err := f.repo.GetUnclassified(context.Background(), "Article",
		[]string{"exactCategory", "mainCategory"}, []string{"description"}, nil)
	require.Nil(t, err)
	ids := make([]strfmt.UUID, len(res))
	for i := range res {
		ids[i] = res[i].ID
	}
	return ids
}

func singleRef(t *testing.T, props map[string]interface{}, name string) *models.SingleRef {
	t.Helper()
	refs, ok := props[name].(models.MultipleRef)
	require.True(t, ok, "property %q is %T", name, props[name])
	require.Len(t, refs, 1)
	return refs[0]
}

func Test_Classifier_WriteBack_PreservesConcurrentState(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		// during runs right after the run has loaded its copies; target is the
		// first loaded object.
		during func(f *writeBackFixture, target strfmt.UUID, i int) error
		// wantName is the expected "name" of the target; empty means deleted.
		wantName func(i int) string
	}{
		{
			name:     "no concurrent change keeps unselected properties",
			during:   func(*writeBackFixture, strfmt.UUID, int) error { return nil },
			wantName: func(i int) string { return fmt.Sprintf("name %d", i) },
		},
		{
			name: "merge during the run is kept",
			during: func(f *writeBackFixture, target strfmt.UUID, i int) error {
				return f.repo.Merge(ctx, objects.MergeDocument{
					Class:           "Article",
					ID:              target,
					PrimitiveSchema: map[string]interface{}{"name": "patched"},
					UpdateTime:      time.Now().UnixMilli(),
				}, nil, "", 0)
			},
			wantName: func(int) string { return "patched" },
		},
		{
			name: "put during the run is kept",
			during: func(f *writeBackFixture, target strfmt.UUID, i int) error {
				obj := f.original(i, target)
				obj.Properties.(map[string]interface{})["name"] = "replaced"
				return f.repo.PutObject(ctx, obj, writeBackVector(i), nil, nil, nil, 0)
			},
			wantName: func(int) string { return "replaced" },
		},
		{
			name: "delete during the run stays deleted",
			during: func(f *writeBackFixture, target strfmt.UUID, _ int) error {
				return f.repo.DeleteObject(ctx, "Article", target, time.Now(), nil, "", 0)
			},
			wantName: func(int) string { return "" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newWriteBackFixture(t)
			index := map[strfmt.UUID]int{}
			for i, id := range f.ids {
				index[id] = i
			}

			var target strfmt.UUID
			var duringErr error
			f.repo.afterLoad = func(loaded []search.Result) {
				if len(loaded) == 0 {
					duringErr = fmt.Errorf("nothing loaded")
					return
				}
				target = loaded[0].ID
				duringErr = tt.during(f, target, index[target])
			}

			done := f.run(t)
			require.Nil(t, duringErr)
			require.Equal(t, models.ClassificationStatusCompleted, done.Status, done.Error)
			require.NotEmpty(t, target)

			for i, id := range f.ids {
				wantName := fmt.Sprintf("name %d", i)
				if id == target {
					wantName = tt.wantName(i)
				}

				if wantName == "" {
					exists, err := f.repo.Exists(ctx, "Article", id, nil, "")
					require.Nil(t, err)
					assert.False(t, exists, "deleted object must not be recreated")
					continue
				}

				got := f.get(t, id)
				require.NotNil(t, got)
				props := got.Schema.(map[string]interface{})
				assert.Equal(t, wantName, props["name"])
				assert.Equal(t, fmt.Sprintf("classify me %d", i), props["description"])
				assert.Equal(t, strfmt.URI(beaconRef(idExactCategory).Beacon),
					singleRef(t, props, "categories").Beacon, "unselected reference")
				assert.NotEmpty(t, singleRef(t, props, "exactCategory").Beacon, "classification must land")
				assert.NotEmpty(t, singleRef(t, props, "mainCategory").Beacon, "classification must land")
				assert.Equal(t, writeBackVector(i), got.Vector, "vector")
			}
		})
	}
}

func Test_Classifier_WriteBack_StoredShape(t *testing.T) {
	f := newWriteBackFixture(t)
	started := time.Now().UnixMilli()

	done := f.run(t)
	require.Equal(t, models.ClassificationStatusCompleted, done.Status, done.Error)
	assert.Equal(t, int64(writeBackObjects), done.Meta.CountSucceeded)
	assert.Zero(t, done.Meta.CountFailed)

	for _, id := range f.ids {
		got := f.get(t, id)
		require.NotNil(t, got)
		props := got.Schema.(map[string]interface{})

		for _, name := range []string{"exactCategory", "mainCategory"} {
			ref := singleRef(t, props, name)
			require.NotNil(t, ref.Classification, "per-reference classification meta, %s", name)
			assert.Equal(t, int64(1), ref.Classification.WinningCount)
			assert.Equal(t, int64(1), ref.Classification.OverallCount)
		}

		meta, ok := got.AdditionalProperties["classification"].(*additional.Classification)
		require.True(t, ok, "object-level classification is %T", got.AdditionalProperties["classification"])
		assert.Equal(t, done.ID, meta.ID)
		assert.ElementsMatch(t, []string{"exactCategory", "mainCategory"}, meta.Scope)
		assert.ElementsMatch(t, []string{"exactCategory", "mainCategory"}, meta.ClassifiedFields)

		assert.GreaterOrEqual(t, got.Updated, started)
	}

	assert.Empty(t, f.unclassifiedIDs(t), "ref-count index must reflect the classification")
}

// A queued object edited before the batch is written keeps an update time no
// older than the edit.
func Test_Classifier_WriteBack_KeepsUpdateTimeOfQueuedEdit(t *testing.T) {
	f := newWriteBackFixture(t)

	var (
		mu        sync.Mutex
		targetSet bool
		edited    strfmt.UUID
		once      sync.Once
		editTime  int64
		hookError error
	)
	f.repo.beforeSearch = func(vector []float32) {
		mu.Lock()
		if !targetSet {
			targetSet = true
			for i := range f.ids {
				if slices.Equal(vector, writeBackVector(i)) {
					edited = f.ids[i]
				}
			}
			mu.Unlock()
			return
		}
		target := edited
		mu.Unlock()

		once.Do(func() {
			// lets the first object reach the writer's buffer
			time.Sleep(50 * time.Millisecond)
			editTime = time.Now().UnixMilli()
			hookError = f.repo.Merge(context.Background(), objects.MergeDocument{
				Class:           "Article",
				ID:              target,
				PrimitiveSchema: map[string]interface{}{"name": "patched"},
				UpdateTime:      editTime,
			}, nil, "", 0)
		})
	}

	done := f.run(t)
	require.Equal(t, models.ClassificationStatusCompleted, done.Status, done.Error)
	require.Nil(t, hookError)
	require.NotEmpty(t, edited)

	got := f.get(t, edited)
	require.NotNil(t, got)
	props := got.Schema.(map[string]interface{})
	assert.Equal(t, "patched", props["name"])
	assert.NotEmpty(t, singleRef(t, props, "exactCategory").Beacon, "classification must land")
	assert.GreaterOrEqual(t, got.Updated, editTime)
}

func Test_Classifier_WriteBack_WritesNothingAfterTheRunEnded(t *testing.T) {
	f := newWriteBackFixture(t)
	vs := newVanishingSchema(f.sg)
	f.classifierSchema = vs

	var (
		mu    sync.Mutex
		calls int
	)
	f.repo.beforeSearch = func([]float32) {
		mu.Lock()
		calls++
		last := calls == writeBackObjects
		mu.Unlock()
		if !last {
			return
		}
		vs.gone.Store(true)
		select {
		case <-vs.polled:
		case <-time.After(10 * time.Second):
			t.Error("the run monitor never polled the schema")
		}
		// the monitor cancels the run right after that poll
		time.Sleep(20 * time.Millisecond)
	}

	done := f.run(t)

	assert.Equal(t, models.ClassificationStatusFailed, done.Status, done.Error)
	require.NotNil(t, done.Meta)
	assert.Equal(t, int64(writeBackObjects), done.Meta.Count)
	assert.Equal(t, int64(0), done.Meta.CountSucceeded)
	assert.Equal(t, int64(writeBackObjects), done.Meta.CountFailed)
	for _, id := range f.ids {
		got := f.get(t, id)
		require.NotNil(t, got)
		props := got.Schema.(map[string]interface{})
		assert.Nil(t, props["exactCategory"], "object %s must not be classified", id)
	}
	assert.ElementsMatch(t, f.ids, f.unclassifiedIDs(t))
}

func Test_Classifier_WriteBack_FailsWhenTheCollectionIsDroppedDuringTheFlush(t *testing.T) {
	f := newWriteBackFixture(t)
	vs := newVanishingSchema(f.sg)
	f.classifierSchema = vs

	var once sync.Once
	var dropErr error
	f.repo.beforeMerge = func(objects.MergeDocument) {
		once.Do(func() {
			vs.gone.Store(true)
			dropErr = f.migrator.DropClass(context.Background(), "Article", false)
		})
	}

	done := f.run(t)

	require.Nil(t, dropErr)
	assert.Equal(t, models.ClassificationStatusFailed, done.Status, done.Error)
	assert.NotEmpty(t, done.Error)
	require.NotNil(t, done.Meta)
	assert.Equal(t, int64(writeBackObjects), done.Meta.Count)
	assert.Equal(t, int64(0), done.Meta.CountSucceeded)
	assert.Equal(t, int64(writeBackObjects), done.Meta.CountFailed)
}
