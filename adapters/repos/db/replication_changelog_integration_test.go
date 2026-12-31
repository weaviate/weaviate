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
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	localschema "github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// setupReplayShard spins up a single-shard repo/index for replay tests.
// Mirrors the bootstrap pattern used by TestOverwriteObjects.
func setupReplayShard(t *testing.T) (repo *DB, idx *Index, shard string, class *models.Class) {
	t.Helper()
	return setupReplayShardWith(t, "ReplayClass", nil, false)
}

// setupReplayShardForClass is setupReplayShard for className. A
// namespace-qualified className needs an exister that knows its namespace.
func setupReplayShardForClass(t *testing.T, className string, exister namespaces.Exister) (repo *DB, idx *Index, shard string, class *models.Class) {
	t.Helper()
	return setupReplayShardWith(t, className, exister, false)
}

// setupReplayShardSkipClassName is setupReplayShard with
// LSMSkipWriteClassNameEnabled set to skipClassName.
func setupReplayShardSkipClassName(t *testing.T, skipClassName bool) (repo *DB, idx *Index, shard string, class *models.Class) {
	t.Helper()
	return setupReplayShardWith(t, "ReplayClass", nil, skipClassName)
}

// setupReplayShardWith is setupReplayShardForClass with
// LSMSkipWriteClassNameEnabled set to skipClassName.
func setupReplayShardWith(t *testing.T, className string, exister namespaces.Exister, skipClassName bool) (repo *DB, idx *Index, shard string, class *models.Class) {
	t.Helper()
	return setupReplayRepo(t, replayRepo{className: className, exister: exister, skipClassName: skipClassName})
}

// replayRepo configures setupReplayRepo. Without replicas the shard has the
// one replica node1.
type replayRepo struct {
	className     string
	exister       namespaces.Exister
	skipClassName bool
	node          string
	replicas      []string
	// copyTargets are the nodes COPYs of the shard are integrating into.
	copyTargets []string
	client      replica.Client
	extraProps  []*models.Property
	// shardState, when set, is copied so that two repos share the shard name.
	shardState *sharding.State
}

func setupReplayRepo(t *testing.T, cfg replayRepo) (repo *DB, idx *Index, shard string, class *models.Class) {
	t.Helper()
	if cfg.node == "" {
		cfg.node, cfg.replicas = "node1", []string{"node1"}
	}
	if cfg.client == nil {
		cfg.client = &FakeReplicationClient{}
	}

	dirName := t.TempDir()
	logger, _ := test.NewNullLogger()
	class = &models.Class{
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
		Class:               cfg.className,
		Properties: append([]*models.Property{
			{
				Name:         "stringProp",
				DataType:     schema.DataTypeText.PropString(),
				Tokenization: models.PropertyTokenizationWhitespace,
			},
		}, cfg.extraProps...),
	}

	if cfg.shardState == nil {
		cfg.shardState = singleShardState()
	}
	copied := cfg.shardState.DeepCopy()
	shardState := &copied
	for name, physical := range shardState.Physical {
		physical.BelongsToNodes = cfg.replicas
		shardState.Physical[name] = physical
	}
	shardState.SetLocalName(cfg.node)
	schemaGetter := &fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: nil}},
		shardState: shardState,
	}
	mockSchemaReader := localschema.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).Return(shardState.AllPhysicalShards(), nil).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		return readFunc(class, shardState)
	}).Maybe()
	mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{Classes: nil}).Maybe()
	mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return(cfg.replicas, nil).Maybe()
	mockSchemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).Return(nil).Maybe()

	moving := len(cfg.copyTargets) > 0
	mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
	mockReplicationFSMReader.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(moving).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return(cfg.replicas).Maybe()
	mockReplicationFSMReader.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return(cfg.replicas).Maybe()
	if moving {
		mockReplicationFSMReader.EXPECT().HasActiveTargetReplicationForShard(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_, _, node string) bool { return slices.Contains(cfg.copyTargets, node) }).Maybe()
	}

	mockNodeSelector := cluster.NewMockNodeSelector(t)
	mockNodeSelector.EXPECT().LocalName().Return(cfg.node).Maybe()
	mockNodeSelector.EXPECT().NodeHostname(mock.Anything).RunAndReturn(func(node string) (string, bool) { return node, true }).Maybe()

	var err error
	repo, err = New(logger, cfg.node, Config{
		MemtablesFlushDirtyAfter:     60,
		RootPath:                     dirName,
		QueryMaximumResults:          10,
		MaxImportGoroutinesFactor:    1,
		LSMSkipWriteClassNameEnabled: cfg.skipClassName,
	}, &FakeRemoteClient{}, &FakeNodeResolver{},
		&FakeRemoteNodeClient{}, cfg.client, nil, memwatch.NewDummyMonitor(),
		mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, cfg.exister)
	require.Nil(t, err)
	repo.SetSchemaGetter(schemaGetter)
	require.Nil(t, repo.WaitForStartup(testCtx()))
	t.Cleanup(func() { repo.Shutdown(context.Background()) })

	migrator := NewMigrator(repo, logger, cfg.node)
	require.Nil(t, migrator.AddClass(context.Background(), class))
	schemaGetter.schema = schema.Schema{
		Objects: &models.Schema{Classes: []*models.Class{class}},
	}

	idx = repo.GetIndex(context.Background(), schema.ClassName(class.Class))
	shard, err = idx.shardResolver.ResolveShardByObjectID(context.Background(), strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e"), "")
	require.Nil(t, err)
	return repo, idx, shard, class
}

// mustMarshalPayload produces storobj bytes with the class name written, the
// same bytes MarshalBinaryDisk(false) produces.
func mustMarshalPayload(t *testing.T, obj *models.Object, vector []float32) []byte {
	t.Helper()
	so := storobj.FromObject(obj, vector, nil, nil)
	payload, err := so.MarshalBinary()
	require.Nil(t, err)
	return payload
}

// TestOverwriteObjectsFromChangeLog_SkipsWhenLocalNewer guards the LWW skip
// gate on both verbs: neither a PUT nor a DELETE with a stale timestamp must
// mutate the local object.
func TestOverwriteObjectsFromChangeLog_SkipsWhenLocalNewer(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	now := time.Now()
	earlier := now.Add(-time.Hour)
	later := now.Add(time.Hour)
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")

	local := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   later.UnixMilli(),
		LastUpdateTimeUnix: later.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "local wins"},
		Vector:             []float32{1, 2, 3},
		VectorWeights:      (map[string]string)(nil),
		Additional:         models.AdditionalProperties{},
	}
	require.Nil(t, repo.PutObject(context.Background(), local, local.Vector, nil, nil, nil, 0))

	stalePut := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   earlier.UnixMilli(),
		LastUpdateTimeUnix: earlier.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "should be ignored"},
		Vector:             []float32{9, 9, 9},
		VectorWeights:      (map[string]string)(nil),
		Additional:         models.AdditionalProperties{},
	}
	putEntry := ChangeLogReplayEntry{
		ID:                      id,
		LastUpdateTimeUnixMilli: earlier.UnixMilli(),
		IsDelete:                false,
		Payload:                 mustMarshalPayload(t, stalePut, stalePut.Vector),
	}
	deleteEntry := ChangeLogReplayEntry{
		ID:                      id,
		LastUpdateTimeUnixMilli: earlier.UnixMilli(),
		IsDelete:                true,
	}

	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, []ChangeLogReplayEntry{putEntry, deleteEntry}))

	found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, found, "local object must still exist")
	assert.EqualValues(t, local, found.Object())
}

// TestOverwriteObjectsFromChangeLog_AppliesWhenLocalOlder covers the PUT
// round-trip: obj.MarshalBinary → storobj.FromBinary → PutObjectBatch.
func TestOverwriteObjectsFromChangeLog_AppliesWhenLocalOlder(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	now := time.Now()
	later := now.Add(time.Hour)
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")

	local := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   now.UnixMilli(),
		LastUpdateTimeUnix: now.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "old"},
		Vector:             []float32{1, 2, 3},
		VectorWeights:      (map[string]string)(nil),
		Additional:         models.AdditionalProperties{},
	}
	require.Nil(t, repo.PutObject(context.Background(), local, local.Vector, nil, nil, nil, 0))

	fresh := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   now.UnixMilli(),
		LastUpdateTimeUnix: later.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "new"},
		Vector:             []float32{4, 5, 6},
		VectorWeights:      (map[string]string)(nil),
		Additional:         models.AdditionalProperties{},
	}
	entry := ChangeLogReplayEntry{
		ID:                      id,
		LastUpdateTimeUnixMilli: later.UnixMilli(),
		IsDelete:                false,
		Payload:                 mustMarshalPayload(t, fresh, fresh.Vector),
	}

	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, []ChangeLogReplayEntry{entry}))

	found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, found)
	assert.EqualValues(t, fresh, found.Object())
}

// TestOverwriteObjectsFromChangeLog_DeletesAndTombstoneWinsOverOlderPut guards
// the lsmkv.Deleted branch that pulls currUpdateTime from the tombstone's
// deletion time — without this, a subsequent older PUT would resurrect the
// object.
func TestOverwriteObjectsFromChangeLog_DeletesAndTombstoneWinsOverOlderPut(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	now := time.Now()
	earliest := now.Add(-2 * time.Hour)
	later := now.Add(time.Hour)
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")

	local := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   now.UnixMilli(),
		LastUpdateTimeUnix: now.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "to be deleted"},
		Vector:             []float32{1, 2, 3},
	}
	require.Nil(t, repo.PutObject(context.Background(), local, local.Vector, nil, nil, nil, 0))

	deleteEntry := ChangeLogReplayEntry{
		ID:                      id,
		LastUpdateTimeUnixMilli: later.UnixMilli(),
		IsDelete:                true,
	}
	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, []ChangeLogReplayEntry{deleteEntry}))

	found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.Nil(t, found, "object must be gone after delete replay")

	stalePut := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   earliest.UnixMilli(),
		LastUpdateTimeUnix: earliest.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "should not resurrect"},
		Vector:             []float32{9, 9, 9},
	}
	putEntry := ChangeLogReplayEntry{
		ID:                      id,
		LastUpdateTimeUnixMilli: earliest.UnixMilli(),
		IsDelete:                false,
		Payload:                 mustMarshalPayload(t, stalePut, stalePut.Vector),
	}
	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, []ChangeLogReplayEntry{putEntry}))

	found, err = repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	assert.Nil(t, found, "tombstone must win over older PUT")
}

// TestOverwriteObjectsFromChangeLog_InOrderPutThenDelete firewalls the
// strict-in-order contract: a future refactor that defers PUTs (the
// OverwriteObjects pattern) would flip the end state from deleted to present.
func TestOverwriteObjectsFromChangeLog_InOrderPutThenDelete(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	t10 := int64(10)
	t15 := int64(15)

	putObj := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   t10,
		LastUpdateTimeUnix: t10,
		Properties:         map[string]interface{}{"stringProp": "put-then-delete"},
		Vector:             []float32{1, 2, 3},
	}
	batch := []ChangeLogReplayEntry{
		{
			ID:                      id,
			LastUpdateTimeUnixMilli: t10,
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, putObj, putObj.Vector),
		},
		{
			ID:                      id,
			LastUpdateTimeUnixMilli: t15,
			IsDelete:                true,
		},
	}

	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, batch))

	found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	assert.Nil(t, found, "end state after [PUT@10, DELETE@15] must be deleted")
}

// TestOverwriteObjectsFromChangeLog_BatchesContiguousPuts is the correctness
// firewall for the batched PUT path; the perf signal lives in the acceptance
// test wall-clock.
func TestOverwriteObjectsFromChangeLog_BatchesContiguousPuts(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	now := time.Now()
	const N = 50
	objs := make([]*models.Object, N)
	entries := make([]ChangeLogReplayEntry, N)
	for i := 0; i < N; i++ {
		id := strfmt.UUID(uuid.NewString())
		objs[i] = &models.Object{
			ID:                 id,
			Class:              class.Class,
			CreationTimeUnix:   now.UnixMilli(),
			LastUpdateTimeUnix: now.UnixMilli(),
			Properties:         map[string]interface{}{"stringProp": fmt.Sprintf("contig-%d", i)},
			Vector:             []float32{float32(i), float32(i + 1), float32(i + 2)},
		}
		entries[i] = ChangeLogReplayEntry{
			ID:                      id,
			LastUpdateTimeUnixMilli: now.UnixMilli(),
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, objs[i], objs[i].Vector),
		}
	}

	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, entries))

	for i := 0; i < N; i++ {
		found, err := repo.Object(context.Background(), class.Class, objs[i].ID, nil, additional.Properties{}, nil, "")
		require.Nilf(t, err, "object %d", i)
		require.NotNilf(t, found, "object %d must exist after batched replay", i)
	}
}

// TestOverwriteObjectsFromChangeLog_PutsThenDeleteThenPutsRoundTrip guards
// flush-on-DELETE: a buffered same-UUID PUT must land before the DELETE, and
// a post-DELETE PUT must still flush at end-of-input.
func TestOverwriteObjectsFromChangeLog_PutsThenDeleteThenPutsRoundTrip(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	t10 := int64(10)
	t15 := int64(15)
	idA := strfmt.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	idB := strfmt.UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	idC := strfmt.UUID("cccccccc-cccc-cccc-cccc-cccccccccccc")

	mk := func(id strfmt.UUID, ts int64, prop string) (*models.Object, ChangeLogReplayEntry) {
		obj := &models.Object{
			ID:                 id,
			Class:              class.Class,
			CreationTimeUnix:   ts,
			LastUpdateTimeUnix: ts,
			Properties:         map[string]interface{}{"stringProp": prop},
			Vector:             []float32{1, 2, 3},
		}
		return obj, ChangeLogReplayEntry{
			ID:                      id,
			LastUpdateTimeUnixMilli: ts,
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, obj, obj.Vector),
		}
	}

	_, putA := mk(idA, t10, "A")
	_, putB := mk(idB, t10, "B")
	delA := ChangeLogReplayEntry{ID: idA, LastUpdateTimeUnixMilli: t15, IsDelete: true}
	_, putC := mk(idC, t10, "C")

	batch := []ChangeLogReplayEntry{putA, putB, delA, putC}
	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, batch))

	foundA, err := repo.Object(context.Background(), class.Class, idA, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	assert.Nil(t, foundA, "A must be deleted (PUT@10 flushed before DELETE@15)")

	foundB, err := repo.Object(context.Background(), class.Class, idB, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, foundB, "B must survive the DELETE-flush of A")

	foundC, err := repo.Object(context.Background(), class.Class, idC, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, foundC, "C must land in the post-DELETE batch")
}

// TestOverwriteObjectsFromChangeLog_NonMonotonicTimestampSameUUIDKeepsMax
// guards the buffer's max-time dedupe — without it, clock-skewed clients could
// resurrect an older PUT over a newer one in the same drain chunk.
func TestOverwriteObjectsFromChangeLog_NonMonotonicTimestampSameUUIDKeepsMax(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	t10 := int64(10)
	t8 := int64(8)

	objHigh := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   t10,
		LastUpdateTimeUnix: t10,
		Properties:         map[string]interface{}{"stringProp": "winner-t10"},
		Vector:             []float32{1, 2, 3},
	}
	objLow := &models.Object{
		ID:                 id,
		Class:              class.Class,
		CreationTimeUnix:   t8,
		LastUpdateTimeUnix: t8,
		Properties:         map[string]interface{}{"stringProp": "loser-t8"},
		Vector:             []float32{4, 5, 6},
	}

	batch := []ChangeLogReplayEntry{
		{
			ID:                      id,
			LastUpdateTimeUnixMilli: t10,
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, objHigh, objHigh.Vector),
		},
		{
			ID:                      id,
			LastUpdateTimeUnixMilli: t8,
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, objLow, objLow.Vector),
		},
	}

	require.Nil(t, idx.OverwriteObjectsFromChangeLog(context.Background(), shard, batch))

	found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, found)
	assert.EqualValues(t, t10, found.Object().LastUpdateTimeUnix, "max-time entry must win within-buffer dedupe")
	assert.EqualValues(t, "winner-t10", found.Object().Properties.(map[string]interface{})["stringProp"])
}

// TestOverwriteObjectsFromChangeLog_ReplayResolvesByUpdateTime pins the scale-out
// stale-win race: a replayed entry older than local state must lose, decided
// atomically under the docIdLock. Each case seeds local state, then replays one
// stale entry against it.
func TestOverwriteObjectsFromChangeLog_ReplayResolvesByUpdateTime(t *testing.T) {
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	const t5, t10, t20 = int64(5), int64(10), int64(20)

	putLocal := func(t *testing.T, repo *DB, class string, ts int64, prop string) {
		obj := &models.Object{
			ID: id, Class: class, CreationTimeUnix: ts, LastUpdateTimeUnix: ts,
			Properties: map[string]interface{}{"stringProp": prop}, Vector: []float32{1, 2, 3},
		}
		require.Nil(t, repo.PutObject(context.Background(), obj, obj.Vector, nil, nil, nil, 0))
	}
	putEntry := func(t *testing.T, class string, ts int64, prop string) ChangeLogReplayEntry {
		obj := &models.Object{
			ID: id, Class: class, CreationTimeUnix: ts, LastUpdateTimeUnix: ts,
			Properties: map[string]interface{}{"stringProp": prop}, Vector: []float32{4, 5, 6},
		}
		return ChangeLogReplayEntry{ID: id, LastUpdateTimeUnixMilli: ts, Payload: mustMarshalPayload(t, obj, obj.Vector)}
	}

	tests := []struct {
		name     string
		seed     func(t *testing.T, repo *DB, class string)
		entry    func(t *testing.T, class string) ChangeLogReplayEntry
		wantProp string // "" => object must be absent
	}{
		{
			name:     "replayed PUT must not clobber a newer local write",
			seed:     func(t *testing.T, repo *DB, class string) { putLocal(t, repo, class, t20, "newest") },
			entry:    func(t *testing.T, class string) ChangeLogReplayEntry { return putEntry(t, class, t10, "captured") },
			wantProp: "newest",
		},
		{
			name: "replayed PUT must not resurrect a newer delete",
			seed: func(t *testing.T, repo *DB, class string) {
				putLocal(t, repo, class, t5, "seed")
				require.Nil(t, repo.DeleteObject(context.Background(), class, id, time.UnixMilli(t20), nil, "", 0))
			},
			entry:    func(t *testing.T, class string) ChangeLogReplayEntry { return putEntry(t, class, t10, "captured") },
			wantProp: "",
		},
		{
			name: "replayed DELETE must not remove a newer local write",
			seed: func(t *testing.T, repo *DB, class string) { putLocal(t, repo, class, t20, "newest") },
			entry: func(t *testing.T, class string) ChangeLogReplayEntry {
				return ChangeLogReplayEntry{ID: id, LastUpdateTimeUnixMilli: t10, IsDelete: true}
			},
			wantProp: "newest",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo, idx, shard, class := setupReplayShard(t)
			tc.seed(t, repo, class.Class)

			require.Nil(t, idx.OverwriteObjectsFromChangeLog(
				context.Background(), shard, []ChangeLogReplayEntry{tc.entry(t, class.Class)}))

			found, err := repo.Object(context.Background(), class.Class, id, nil, additional.Properties{}, nil, "")
			require.Nil(t, err)
			if tc.wantProp == "" {
				assert.Nil(t, found)
				return
			}
			require.NotNil(t, found)
			assert.Equal(t, tc.wantProp, found.Object().Properties.(map[string]interface{})["stringProp"])
		})
	}
}

// TestOverwriteObjectsFromChangeLog_DecodeErrorAborts guards the
// abort-on-first-error contract Phase 5 relies on: a mid-batch decode failure
// must stop replay, and a following well-formed entry must NOT be applied.
func TestOverwriteObjectsFromChangeLog_DecodeErrorAborts(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)

	id1 := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	id2 := strfmt.UUID("11111111-2222-3333-4444-555555555555")
	id3 := strfmt.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	now := time.Now()

	obj1 := &models.Object{
		ID:                 id1,
		Class:              class.Class,
		CreationTimeUnix:   now.UnixMilli(),
		LastUpdateTimeUnix: now.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "valid-before-error"},
		Vector:             []float32{1, 2, 3},
	}
	obj3 := &models.Object{
		ID:                 id3,
		Class:              class.Class,
		CreationTimeUnix:   now.UnixMilli(),
		LastUpdateTimeUnix: now.UnixMilli(),
		Properties:         map[string]interface{}{"stringProp": "must-not-be-applied"},
		Vector:             []float32{4, 5, 6},
	}

	batch := []ChangeLogReplayEntry{
		{
			ID:                      id1,
			LastUpdateTimeUnixMilli: now.UnixMilli(),
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, obj1, obj1.Vector),
		},
		{
			ID:                      id2,
			LastUpdateTimeUnixMilli: now.UnixMilli(),
			IsDelete:                false,
			Payload:                 []byte{0xFF}, // unsupported marshaller version → clean decode error
		},
		{
			ID:                      id3,
			LastUpdateTimeUnixMilli: now.UnixMilli(),
			IsDelete:                false,
			Payload:                 mustMarshalPayload(t, obj3, obj3.Vector),
		},
	}

	err := idx.OverwriteObjectsFromChangeLog(context.Background(), shard, batch)
	require.Error(t, err, "replay must abort on decode error")
	assert.Contains(t, err.Error(), id2.String(), "error must identify the failing entry")

	// Entry 1 landed (before the error), entry 3 must not have.
	found1, err := repo.Object(context.Background(), class.Class, id1, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	require.NotNil(t, found1, "entry 1 (before the error) must have been applied")

	found3, err := repo.Object(context.Background(), class.Class, id3, nil, additional.Properties{}, nil, "")
	require.Nil(t, err)
	assert.Nil(t, found3, "entry 3 (after the error) must NOT have been applied")
}

// A promoted but undrained SELF_RECOVERY shard can already be a COPY/MOVE source; its later drain must reach that movement's log.
func TestOverwriteObjectsFromChangeLog_TeesIntoActiveMovementLog(t *testing.T) {
	repo, idx, shard, class := setupReplayShard(t)
	ctx := context.Background()

	deletedID := strfmt.UUID("11111111-67f3-4e6e-a988-c53eaefbd58e")
	putID := strfmt.UUID("22222222-67f3-4e6e-a988-c53eaefbd58e")
	stale := &models.Object{
		ID: deletedID, Class: class.Class, CreationTimeUnix: 10, LastUpdateTimeUnix: 10,
		Properties: map[string]interface{}{"stringProp": "deleted in the copy window"}, Vector: []float32{1, 2, 3},
	}
	require.Nil(t, repo.PutObject(ctx, stale, stale.Vector, nil, nil, nil, 0))

	require.NoError(t, idx.IncomingStartChangeCapture(ctx, shard, "movement-from-here"))

	fresh := &models.Object{
		ID: putID, Class: class.Class, CreationTimeUnix: 20, LastUpdateTimeUnix: 20,
		Properties: map[string]interface{}{"stringProp": "written in the copy window"}, Vector: []float32{4, 5, 6},
	}
	require.Nil(t, idx.OverwriteObjectsFromChangeLog(ctx, shard, []ChangeLogReplayEntry{
		{ID: putID, LastUpdateTimeUnixMilli: 20, Payload: mustMarshalPayload(t, fresh, fresh.Vector)},
		{ID: deletedID, LastUpdateTimeUnixMilli: 30, IsDelete: true},
	}))

	lsn, err := idx.IncomingSnapshotChangeLogLSN(ctx, shard, "movement-from-here")
	require.NoError(t, err)
	tailer, err := idx.IncomingGetChangeLog(ctx, shard, "movement-from-here", lsn)
	require.NoError(t, err)
	defer tailer.Close()

	var puts, deletes []strfmt.UUID
	for {
		e, err := tailer.Next(ctx)
		if err != nil {
			break
		}
		id := strfmt.UUID(uuid.UUID(e.UUID).String())
		if e.IsDelete {
			deletes = append(deletes, id)
		} else {
			puts = append(puts, id)
		}
	}
	require.Equal(t, []strfmt.UUID{putID}, puts)
	require.Equal(t, []strfmt.UUID{deletedID}, deletes)
	require.NoError(t, idx.IncomingStopChangeCapture(ctx, shard, "movement-from-here"))
}

// A movement replays the change log its source shard captured. With
// LSMSkipWriteClassNameEnabled the captured PUT and merge bytes carry no class
// name, and the target must still apply them.
func TestOverwriteObjectsFromChangeLog_ReplaysCapturedWritesWithoutClassName(t *testing.T) {
	const opID = "movement"
	ctx := context.Background()
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	source, sourceIdx, sourceShard, class := setupReplayShardSkipClassName(t, true)
	target, targetIdx, targetShard, _ := setupReplayShardSkipClassName(t, true)

	require.NoError(t, sourceIdx.IncomingStartChangeCapture(ctx, sourceShard, opID))
	obj := &models.Object{
		ID: id, Class: class.Class, CreationTimeUnix: 10, LastUpdateTimeUnix: 10,
		Properties: map[string]interface{}{"stringProp": "put"}, Vector: []float32{1, 2, 3},
	}
	require.NoError(t, source.PutObject(ctx, obj, obj.Vector, nil, nil, nil, 0))
	require.NoError(t, source.Merge(ctx, objects.MergeDocument{
		Class: class.Class, ID: id, UpdateTime: 20,
		PrimitiveSchema: map[string]interface{}{"stringProp": "merged"},
	}, nil, "", 0))

	replay := readChangeLog(t, sourceIdx, sourceShard, opID)
	require.Len(t, replay, 2, "the PUT and the merge")

	require.NoError(t, targetIdx.OverwriteObjectsFromChangeLog(ctx, targetShard, replay))

	want, err := source.Object(ctx, class.Class, id, nil, additional.Properties{}, nil, "")
	require.NoError(t, err)
	got, err := target.Object(ctx, class.Class, id, nil, additional.Properties{}, nil, "")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, want.Object(), got.Object())
}

// readChangeLog reads opID's change log on idx's shard up to its current LSN,
// as the target's consumer streams it.
func readChangeLog(t *testing.T, idx *Index, shard, opID string) []ChangeLogReplayEntry {
	t.Helper()
	ctx := context.Background()
	lsn, err := idx.IncomingSnapshotChangeLogLSN(ctx, shard, opID)
	require.NoError(t, err)
	tailer, err := idx.IncomingGetChangeLog(ctx, shard, opID, lsn)
	require.NoError(t, err)
	defer tailer.Close()
	var replay []ChangeLogReplayEntry
	for {
		e, err := tailer.Next(ctx)
		if errors.Is(err, io.EOF) {
			return replay
		}
		require.NoError(t, err)
		replay = append(replay, ChangeLogReplayEntry{
			ID:                      strfmt.UUID(uuid.UUID(e.UUID).String()),
			LastUpdateTimeUnixMilli: e.UpdateTimeMillis,
			IsDelete:                e.IsDelete,
			Payload:                 e.Payload,
		})
	}
}

// localObject reads id from idx's own replica of shard, bypassing replication.
func localObject(t require.TestingT, idx *Index, shard string, id strfmt.UUID) *storobj.Object {
	s, release, err := idx.GetShard(context.Background(), shard)
	require.NoError(t, err)
	defer release()
	obj, err := s.ObjectByID(context.Background(), id, nil, additional.Properties{})
	require.NoError(t, err)
	return obj
}

// setupIntegratingCopy returns the source (node1) and the targets (node2 on)
// of COPYs at INTEGRATING: node1 captures changes into opID's log and routes
// writes to every replica, and no target has replayed the log yet.
func setupIntegratingCopy(t *testing.T, opID string, targets int) (src *DB, srcIdx *Index, tgtIdx []*Index, shard string, class *models.Class) {
	t.Helper()
	cfg := replayRepo{
		className:  "ReplayClass",
		replicas:   []string{"node1"},
		shardState: singleShardState(),
		extraProps: []*models.Property{
			{Name: "otherProp", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace},
			{Name: "ref", DataType: []string{"ReplayClass"}},
		},
	}
	for i := range targets {
		cfg.copyTargets = append(cfg.copyTargets, fmt.Sprintf("node%d", i+2))
	}
	cfg.replicas = append(cfg.replicas, cfg.copyTargets...)
	var client replica.Client = &FakeReplicationClient{}
	for _, node := range cfg.copyTargets {
		cfg.node = node
		tgt, idx, _, _ := setupReplayRepo(t, cfg)
		tgtIdx = append(tgtIdx, idx)
		client = newRoutingReplicationClient(client, tgt, &FakeNodeResolver{}, node)
	}
	cfg.node, cfg.client = "node1", client
	src, srcIdx, shard, class = setupReplayRepo(t, cfg)
	require.NoError(t, srcIdx.IncomingStartChangeCapture(context.Background(), shard, opID))
	return src, srcIdx, tgtIdx, shard, class
}

// TestIntegratingCopy_WriteBeforeReplay covers writes routed to COPY targets at
// INTEGRATING before the change-log replay delivered the object they act on.
// The source applies the write and logs the result, so the write must succeed
// and the replay must bring the targets in line. A write the source cannot
// apply must not be acknowledged unless it holds on the targets after the
// replay, and a write to a deleted object must fail without resurrecting it.
func TestIntegratingCopy_WriteBeforeReplay(t *testing.T) {
	const opID = "scale-out"
	id := strfmt.UUID("981c09f9-67f3-4e6e-a988-c53eaefbd58e")
	refTo := strfmt.UUID("11111111-67f3-4e6e-a988-c53eaefbd58e")
	now := time.Now().UnixMilli()

	type write func(ctx context.Context, src *DB, class string, repl *additional.ReplicationProperties) error
	merge := func(ctx context.Context, src *DB, class string, repl *additional.ReplicationProperties) error {
		return src.Merge(ctx, objects.MergeDocument{
			Class: class, ID: id, UpdateTime: now,
			PrimitiveSchema: map[string]interface{}{"stringProp": "merged"},
		}, repl, "", 0)
	}
	addReference := func(ctx context.Context, src *DB, class string, repl *additional.ReplicationProperties) error {
		return src.AddReference(ctx, crossref.NewSource(schema.ClassName(class), "ref", id),
			crossref.New("localhost", class, refTo), repl, "", 0)
	}
	addBatchReference := func(ctx context.Context, src *DB, class string, repl *additional.ReplicationProperties) error {
		res, err := src.AddBatchReferences(ctx, objects.BatchReferences{{
			From: crossref.NewSource(schema.ClassName(class), "ref", id),
			To:   crossref.New("localhost", class, refTo),
		}}, repl, 0)
		if err != nil {
			return err
		}
		return res[0].Err
	}
	deleteObject := func(ctx context.Context, src *DB, class string, repl *additional.ReplicationProperties) error {
		return src.DeleteObject(ctx, class, id, time.UnixMilli(now), repl, "", 0)
	}
	merged := func(c assert.TestingT, obj *storobj.Object) {
		assert.Equal(c, "merged", obj.Properties().(map[string]interface{})["stringProp"])
	}
	referenced := func(c assert.TestingT, obj *storobj.Object) {
		refs, _ := obj.Properties().(map[string]interface{})["ref"].(models.MultipleRef)
		if assert.Len(c, refs, 1) {
			assert.Equal(c, crossref.New("localhost", "ReplayClass", refTo).SingleRef().Beacon, refs[0].Beacon)
		}
	}

	type outcome int
	const (
		succeeds outcome = iota
		fails
		// eitherWay: an acknowledged write must hold on every target.
		eitherWay
	)
	topologies := []struct {
		name    string
		targets int
		cl      string
	}{
		{name: "one target at ALL", targets: 1, cl: "ALL"},
		{name: "two targets at QUORUM", targets: 2, cl: "QUORUM"},
	}
	tests := []struct {
		name  string
		write write
		// stale: the targets replayed the create but not the update after it.
		stale bool
		// deleted: the source deleted the object before the write.
		deleted bool
		// readOnly: the source refuses the write.
		readOnly bool
		outcome  outcome
		// want checks the object after the replay; nil wants it absent.
		want func(assert.TestingT, *storobj.Object)
	}{
		{name: "merge", write: merge, want: merged},
		{name: "add reference", write: addReference, want: referenced},
		{name: "batch add reference", write: addBatchReference, want: referenced},
		{name: "delete", write: deleteObject},
		{name: "merge on a stale target", write: merge, stale: true, want: func(c assert.TestingT, obj *storobj.Object) {
			merged(c, obj)
			assert.Equal(c, "updated", obj.Properties().(map[string]interface{})["otherProp"])
		}},
		{name: "merge of a deleted object", write: merge, deleted: true, outcome: fails},
		{name: "add reference to a deleted object", write: addReference, deleted: true, outcome: fails},
		{name: "batch add reference to a deleted object", write: addBatchReference, deleted: true, outcome: fails},
		{name: "merge the source refuses", write: merge, readOnly: true, outcome: eitherWay, want: merged},
		{name: "delete the source refuses", write: deleteObject, readOnly: true, outcome: eitherWay},
	}
	for _, topo := range topologies {
		for _, tt := range tests {
			t.Run(topo.name+"/"+tt.name, func(t *testing.T) {
				ctx := context.Background()
				src, srcIdx, tgtIdx, shard, class := setupIntegratingCopy(t, opID, topo.targets)
				srcShard, release, err := srcIdx.GetShard(ctx, shard)
				require.NoError(t, err)
				defer release()
				replay := func() {
					entries := readChangeLog(t, srcIdx, shard, opID)
					for _, idx := range tgtIdx {
						require.NoError(t, idx.OverwriteObjectsFromChangeLog(ctx, shard, entries))
					}
				}

				created := &models.Object{
					ID: id, Class: class.Class, CreationTimeUnix: now - 3000, LastUpdateTimeUnix: now - 3000,
					Properties: map[string]interface{}{"stringProp": "created"}, Vector: []float32{1, 2, 3},
				}
				require.NoError(t, srcShard.PutObject(ctx, storobj.FromObject(created, created.Vector, nil, nil)))
				if tt.stale {
					replay()
					updated := *created
					updated.LastUpdateTimeUnix = now - 2000
					updated.Properties = map[string]interface{}{"stringProp": "created", "otherProp": "updated"}
					require.NoError(t, srcShard.PutObject(ctx, storobj.FromObject(&updated, updated.Vector, nil, nil)))
				}
				if tt.deleted {
					require.NoError(t, srcShard.DeleteObject(ctx, id, time.UnixMilli(now-1000)))
				}
				if tt.readOnly {
					require.NoError(t, srcShard.SetStatusReadonly(statusReasonResourcePressure))
				}

				holds := func(c require.TestingT, idx *Index) {
					obj := localObject(c, idx, shard, id)
					if tt.want == nil {
						assert.Nil(c, obj)
					} else if assert.NotNil(c, obj) {
						tt.want(c, obj)
					}
				}

				err = tt.write(ctx, src, class.Class, &additional.ReplicationProperties{ConsistencyLevel: topo.cl})
				switch tt.outcome {
				case succeeds:
					assert.NoError(t, err, "the source applied the write and logged it for the targets")
				case fails:
					assert.Error(t, err)
				case eitherWay:
					if err != nil {
						return
					}
				}
				replicas := tgtIdx
				if !tt.readOnly {
					// A quorum of targets can ack before the source commits.
					require.EventuallyWithT(t, func(c *assert.CollectT) { holds(c, srcIdx) }, 5*time.Second, 10*time.Millisecond)
					replicas = append([]*Index{srcIdx}, tgtIdx...)
				}

				replay()
				for _, idx := range replicas {
					holds(t, idx)
				}
			})
		}
	}
}
