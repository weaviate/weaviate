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
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	"github.com/weaviate/weaviate/entities/additional"
	entlsmkv "github.com/weaviate/weaviate/entities/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/objects"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

const dropVecClassName = "DropVectorWriteRejectClass"

// setupDropVectorShard builds a shard with named vectors "foo" (hnsw) and "mv"
// (multivector) plus a "label" property. The returned *models.Class is the live
// schema object the shard reads via getClass(), so markDropped simulates the
// drop marker applying before queue teardown has happened.
func setupDropVectorShard(t *testing.T, ctx context.Context) (*Shard, *models.Class) {
	t.Helper()
	class := &models.Class{
		Class: dropVecClassName,
		InvertedIndexConfig: &models.InvertedIndexConfig{
			UsingBlockMaxWAND: config.DefaultUsingBlockMaxWAND,
		},
		Properties: []*models.Property{
			{
				Name:         "label",
				DataType:     schema.DataTypeText.PropString(),
				Tokenization: models.PropertyTokenizationWord,
			},
		},
		VectorConfig: map[string]models.VectorConfig{
			"foo": {VectorIndexType: hnsw.NewDefaultUserConfig().IndexType(), VectorIndexConfig: hnsw.NewDefaultUserConfig()},
			"mv":  {VectorIndexType: hnsw.NewDefaultMultiVectorUserConfig().IndexType(), VectorIndexConfig: hnsw.NewDefaultMultiVectorUserConfig()},
		},
	}
	vic := hnsw.UserConfig{Distance: common.DefaultDistanceMetric}
	shardLike, _ := testShardWithSettings(t, ctx, class, vic, false, false, func(i *Index) {
		i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
			"foo": hnsw.NewDefaultUserConfig(),
			"mv":  hnsw.NewDefaultMultiVectorUserConfig(),
		}
	})

	switch s := shardLike.(type) {
	case *Shard:
		return s, class
	case *LazyLoadShard:
		shard, _, err := s.loadIfCold(ctx)
		require.NoError(t, err)
		return shard, class
	default:
		t.Fatalf("unexpected shard type %T", shardLike)
		return nil, nil
	}
}

func dropVecObject(t *testing.T, label string, withFoo bool) *storobj.Object {
	t.Helper()
	obj := &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:         strfmt.UUID(uuid.NewString()),
			Class:      dropVecClassName,
			Properties: map[string]interface{}{"label": label},
		},
	}
	if withFoo {
		obj.Vectors = map[string][]float32{"foo": {1, 2, 3}}
	}
	return obj
}

func dropVecMultiObject(t *testing.T, label string) *storobj.Object {
	t.Helper()
	return &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:         strfmt.UUID(uuid.NewString()),
			Class:      dropVecClassName,
			Properties: map[string]interface{}{"label": label},
		},
		MultiVectors: map[string][][]float32{"mv": {{1, 2}, {3, 4}}},
	}
}

func markDropped(class *models.Class, targetVector string) {
	class.VectorConfig[targetVector] = models.VectorConfig{VectorIndexType: modelsext.VectorIndexTypeNone}
}

// TestDropVectorIndex_PutRejected covers the put path (PutObject -> putOne),
// including the window where the marker is visible but the queue is still live.
func TestDropVectorIndex_PutRejected(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)

	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "a", true)))

	// Drop the marker but leave the queue alive (the race window).
	markDropped(class, "foo")

	err := shard.PutObject(ctx, dropVecObject(t, "b", true))
	require.Error(t, err)
	require.Contains(t, err.Error(), "vector index not found")
	require.Contains(t, err.Error(), "foo")

	// A write not carrying the dropped vector still succeeds.
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "c", false)))
}

// TestDropVectorIndex_MergeRejected pins both halves of the merge contract: a
// client explicitly supplying the dropped vector is rejected, while a
// property-only merge on an object that still carries the dropped vector
// (carried over by mergeProps) succeeds — the carried-over vector is skipped,
// not errored. The latter is a regression guard for the pre-existing bug where
// such merges failed with "vector index not found" after a partial write.
func TestDropVectorIndex_MergeRejected(t *testing.T) {
	ctx := testCtx()

	t.Run("client-supplied dropped vector is rejected", func(t *testing.T) {
		shard, class := setupDropVectorShard(t, ctx)
		obj := dropVecObject(t, "a", true)
		require.NoError(t, shard.PutObject(ctx, obj))

		markDropped(class, "foo")

		err := shard.MergeObject(ctx, objects.MergeDocument{
			ID:              obj.ID(),
			Class:           dropVecClassName,
			PrimitiveSchema: map[string]interface{}{"label": "b"},
			Vectors:         models.Vectors{"foo": []float32{4, 5, 6}},
			UpdateTime:      2_000,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "vector index not found")
		require.Contains(t, err.Error(), "foo")
	})

	t.Run("property-only merge carrying a dropped vector succeeds", func(t *testing.T) {
		shard, class := setupDropVectorShard(t, ctx)
		obj := dropVecObject(t, "a", true)
		require.NoError(t, shard.PutObject(ctx, obj))

		markDropped(class, "foo")
		// Tear the queue down too, for the real post-drop state: the stored
		// object still carries foo, but mergeProps copies it forward and the
		// re-index loop must skip it rather than error on the missing queue.
		require.NoError(t, shard.DropVectorIndex(ctx, "foo"))

		require.NoError(t, shard.MergeObject(ctx, objects.MergeDocument{
			ID:              obj.ID(),
			Class:           dropVecClassName,
			PrimitiveSchema: map[string]interface{}{"label": "b"},
			UpdateTime:      2_000,
		}))

		retrieved, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		require.NotNil(t, retrieved)
		require.Equal(t, "b", retrieved.Object.Properties.(map[string]interface{})["label"])
	})

	t.Run("client-supplied dropped multivector is rejected", func(t *testing.T) {
		shard, class := setupDropVectorShard(t, ctx)
		obj := dropVecMultiObject(t, "a")
		require.NoError(t, shard.PutObject(ctx, obj))

		markDropped(class, "mv")

		err := shard.MergeObject(ctx, objects.MergeDocument{
			ID:              obj.ID(),
			Class:           dropVecClassName,
			PrimitiveSchema: map[string]interface{}{"label": "b"},
			Vectors:         models.Vectors{"mv": [][]float32{{5, 6}, {7, 8}}},
			UpdateTime:      2_000,
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "vector index not found")
		require.Contains(t, err.Error(), "mv")
	})

	t.Run("property-only merge carrying a dropped multivector succeeds", func(t *testing.T) {
		shard, class := setupDropVectorShard(t, ctx)
		obj := dropVecMultiObject(t, "a")
		require.NoError(t, shard.PutObject(ctx, obj))

		markDropped(class, "mv")
		require.NoError(t, shard.DropVectorIndex(ctx, "mv"))

		// mergeProps copies MultiVectors forward too; the re-index loop must skip
		// the carried-over dropped multivector instead of erroring.
		require.NoError(t, shard.MergeObject(ctx, objects.MergeDocument{
			ID:              obj.ID(),
			Class:           dropVecClassName,
			PrimitiveSchema: map[string]interface{}{"label": "b"},
			UpdateTime:      2_000,
		}))

		retrieved, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		require.NotNil(t, retrieved)
		require.Equal(t, "b", retrieved.Object.Properties.(map[string]interface{})["label"])
	})
}

// TestDropVectorIndex_BatchRejected covers the batch path
// (storeObjectOfBatchInLSM): only the item carrying the dropped vector fails.
func TestDropVectorIndex_BatchRejected(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)

	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "warmup", true)))

	markDropped(class, "foo")

	withFoo := dropVecObject(t, "withfoo", true)
	withoutFoo := dropVecObject(t, "withoutfoo", false)

	errs := shard.PutObjectBatch(ctx, []*storobj.Object{withFoo, withoutFoo})
	require.Len(t, errs, 2)
	require.Error(t, errs[0])
	require.Contains(t, errs[0].Error(), "vector index not found")
	require.Contains(t, errs[0].Error(), "foo")
	require.NoError(t, errs[1])
}

// The completion sweep on a loaded shard re-runs the shard's drop: it finishes
// a drop that failed part-way, which left its record dropping and its files
// in place, and never opens index.db against the shard's lock.
func TestDropVectorIndex_CompletionSweepRetriesThroughLoadedShard(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
	markDropped(class, "foo")

	// what a drop that failed after its record write leaves behind
	_, ok, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	require.True(t, ok)
	_, err = shard.manifest.BeginDrop("foo")
	require.NoError(t, err)
	require.NotEmpty(t, entriesNamed(t, shard, "foo"))

	db := &DB{localNodeName: "node1", logger: shard.index.logger, indices: map[string]*Index{shard.index.ID(): shard.index}}
	start := time.Now()
	require.NoError(t, db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"}))
	// the offline route waits a second per target on this shard's lock
	assert.Less(t, time.Since(start), time.Second)

	assert.Empty(t, entriesNamed(t, shard, "foo"), "the sweep finished the drop")
	_, ok, err = recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.False(t, ok)

	// the sibling vector is untouched
	found, err := shard.WithVectorIndex("mv", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	assert.True(t, found)
}

// A loaded drop removes the vector's record and leaves the siblings'.
func TestDropVectorIndex_DeletesTheMappingRecord(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)

	// the first load recorded every vector; the drop takes only foo's record
	markDropped(class, "foo")
	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))

	records, initialized, err := recordsOf(shard).Load()
	require.NoError(t, err)
	assert.True(t, initialized)
	assert.Equal(t, map[string]manifestRecord{
		"":   recorded(shard, "", "main", "ready"),
		"mv": recorded(shard, "mv", "vectors_mv", "ready"),
	}, records)

	// a retried drop still succeeds
	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))
}

// A drop of a vector without a record removes its slot and touches no
// files: the mapping is the only source of what a vector owns.
func TestDropVectorIndex_UninitializedMapping(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	wipeMapping(t, shard)

	markDropped(class, "foo")
	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))

	records, initialized, err := recordsOf(shard).Load()
	require.NoError(t, err)
	assert.False(t, initialized)
	assert.Empty(t, records)
	found, err := shard.WithVectorIndex("foo", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	assert.False(t, found)
}

// wipeMapping removes every key of the shard's mapping namespace, the way an
// older backup restores it.
func wipeMapping(t *testing.T, shard *Shard) {
	t.Helper()
	ns := shard.metadataDB.Namespace(manifestNamespace)
	var keys [][]byte
	require.NoError(t, ns.ForEach(func(key, _ []byte) error {
		keys = append(keys, key)
		return nil
	}))
	for _, key := range keys {
		require.NoError(t, ns.Delete(key))
	}
}

// The completion sweep errors on a shard shutting down instead of going
// offline: the shard still holds index.db locked while its references drain.
func TestDropVectorIndex_CompletionSweepRefusesAShardShuttingDown(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	foo := recorded(shard, "foo", "vectors_foo", "ready")
	markDropped(class, "foo")

	shard.shutdownRequested.Store(true)
	defer shard.shutdownRequested.Store(false)

	db := &DB{localNodeName: "node1", logger: shard.index.logger, indices: map[string]*Index{shard.index.ID(): shard.index}}
	err := db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"})
	require.ErrorIs(t, err, errShutdownInProgress)

	records, _, err := recordsOf(shard).Load()
	require.NoError(t, err)
	assert.Equal(t, foo, records["foo"], "nothing was swept, so the record stays for the retry")
}

// An unload has left the map but not yet shut down: the sweep waits on the
// create lock instead of deleting offline against the lock the shard holds.
// The shard stays alive past both offline timeouts (two seconds), which is
// when an unsynchronized sweep reports a false success.
func TestDropVectorIndex_CompletionSweepWaitsForAnUnload(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	markDropped(class, "foo")
	idx := shard.index

	// what an unload does first
	idx.shardCreateLocks.Lock(shard.name)
	_, ok := idx.shards.LoadAndDelete(shard.name)
	require.True(t, ok)

	db := &DB{localNodeName: "node1", logger: idx.logger, indices: map[string]*Index{idx.ID(): idx}}
	done := make(chan error, 1)
	go func() {
		done <- db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"})
	}()

	// an offline sweep would have reported success by now
	select {
	case err := <-done:
		t.Fatalf("the sweep did not wait for the unload: %v", err)
	case <-time.After(2500 * time.Millisecond):
	}

	// the unload finishes
	require.NoError(t, shard.Shutdown(ctx))
	idx.shardCreateLocks.Unlock(shard.name)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the sweep did not run after the unload")
	}

	// foo's record was deleted offline, the others stay
	records, initialized, err := reopenMapping(t, shard.path())
	require.NoError(t, err)
	assert.True(t, initialized)
	_, hasFoo := records["foo"]
	assert.False(t, hasFoo)
	assert.Len(t, records, 2)
}

// reopenMapping reads a shut-down shard's mapping through a fresh handle.
func reopenMapping(t *testing.T, shardDir string) (map[string]manifestRecord, bool, error) {
	t.Helper()
	db, err := shardmeta.Open(shardDir, entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	defer db.Close()
	return newManifestRecords(db).Load()
}

// entriesNamed lists every entry under the shard directory and its lsm
// directory whose name contains the vector's physical id.
func entriesNamed(t *testing.T, shard *Shard, name string) []string {
	t.Helper()
	return entriesWithID(t, shard, helpers.VectorIndexIDForTarget(name))
}

// entriesWithID is entriesNamed by physical id.
func entriesWithID(t *testing.T, shard *Shard, id string) []string {
	t.Helper()
	var out []string
	for _, dir := range []string{shard.path(), shard.pathLSM()} {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, e := range entries {
			if strings.Contains(e.Name(), id) {
				out = append(out, filepath.Join(dir, e.Name()))
			}
		}
	}
	return out
}

// A drop leaves nothing of the vector behind: no slot, no file, no record,
// and the sibling untouched.
func TestDropVectorIndex_LeavesNothingBehind(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
	require.NotEmpty(t, entriesNamed(t, shard, "foo"))
	markDropped(class, "foo")

	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))

	found, err := shard.WithVectorIndex("foo", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	assert.False(t, found)
	assert.Empty(t, entriesNamed(t, shard, "foo"), "no file of foo under the shard")
	_, ok, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.False(t, ok)
	found, err = shard.WithVectorIndex("mv", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	assert.True(t, found, "the sibling is untouched")
}

// The record is dropping from before the teardown, so a crash mid-drop is
// finished at the next load.
func TestDropVectorIndex_MarksTheRecordDroppingFirst(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	markDropped(class, "foo")

	// a held lease keeps the drop in its drain, after the record write
	shard.vectors.drainTimeout = time.Second
	slot, ok := shard.vectors.Acquire("foo")
	require.True(t, ok)
	dropErr := make(chan error, 1)
	go func() { dropErr <- shard.DropVectorIndex(ctx, "foo") }()
	require.Eventually(t, func() bool {
		rec, ok, err := recordsOf(shard).Get("foo")
		require.NoError(t, err)
		return ok && rec.State == "dropping"
	}, time.Second, 10*time.Millisecond)

	slot.release()
	require.NoError(t, <-dropErr)
	_, ok, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.False(t, ok, "the record goes with the files")
}

// A drop that would take what another vector uses is refused before the index
// and its queue are torn down.
func TestDropVectorIndex_RefusesSharedFilesBeforeTheTeardown(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
	foo := recorded(shard, "foo", "vectors_foo", "ready")
	shared := foo
	shared.QueueID = "vectors_mv"
	require.NoError(t, recordsOf(shard).Put("foo", shared))
	markDropped(class, "foo")

	before := entriesNamed(t, shard, "foo")
	require.ErrorContains(t, shard.DropVectorIndex(ctx, "foo"), `both record queue "vectors_mv"`)

	assert.Equal(t, before, entriesNamed(t, shard, "foo"), "every file stays")
	found, err := shard.WithVectorIndex("foo", func(index VectorIndex) error {
		assert.True(t, index.ContainsDoc(0))
		return nil
	})
	require.NoError(t, err)
	assert.True(t, found, "the index is still open")
	rec, _, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.Equal(t, shared, rec)
	require.NoError(t, recordsOf(shard).Put("foo", foo))
}

// remapFoo reloads the shard with foo recorded at vectors_foo_v2, writes an
// object so the index has files there, and plants a decoy at the naming
// rule's path that no drop of foo may touch.
func remapFoo(t *testing.T, ctx context.Context, shard *Shard, class *models.Class) (*Shard, string) {
	t.Helper()
	remapped := manifestRecord{PhysicalID: "vectors_foo_v2", IndexType: "hnsw", State: "ready"}
	shard = reloadAfter(t, ctx, shard, class, func() {
		withOfflineMapping(t, shard.path(), func(m *manifestRecords, _ *shardmeta.Namespace) {
			require.NoError(t, m.Put("foo", remapped))
		})
	})
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
	require.NotEmpty(t, entriesWithID(t, shard, "vectors_foo_v2"), "built at the recorded id")

	decoy := filepath.Join(shard.path(), helpers.GetHNSWCommitLogDirName("foo"), "somebody-elses")
	require.NoError(t, os.MkdirAll(filepath.Dir(decoy), 0o755))
	require.NoError(t, os.WriteFile(decoy, []byte("x"), 0o600))
	return shard, decoy
}

// A drop deletes the files at the record's physical ID, not at the naming
// rule's, and a retry after it deletes nothing at all.
func TestDropVectorIndex_DeletesAtTheRecordedID(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	shard, decoy := remapFoo(t, ctx, shard, class)

	markDropped(class, "foo")
	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))
	assert.Empty(t, entriesWithID(t, shard, "vectors_foo_v2"))
	_, err := os.Stat(decoy)
	assert.NoError(t, err, "the naming rule's paths were not touched")
	_, ok, err := recordsOf(shard).Get("foo")
	require.NoError(t, err)
	assert.False(t, ok)

	// the retry finds no record and no slot: an already completed drop
	require.NoError(t, shard.DropVectorIndex(ctx, "foo"))
	_, err = os.Stat(decoy)
	assert.NoError(t, err, "a retry has nothing to derive an id from and deletes nothing")
}

// newColdLazyShard replaces a shut-down shard's map entry with the lazy
// loader the index holds for a tenant before its first use.
func newColdLazyShard(ctx context.Context, shard *Shard, class *models.Class) *LazyLoadShard {
	idx := shard.index
	lazy := NewLazyLoadShard(ctx, nil, shard.name, idx, class, idx.centralJobQueue,
		idx.allocChecker, idx.shardLoadLimiter, idx.shardReindexer, false, idx.bitmapBufPool)
	idx.shards.Store(shard.name, lazy)
	return lazy
}

// A cold tenant is swept under its loader's mutex, so no load can start
// while the offline cleanup runs. The cleanup is made to dwell: the mapping
// file is held open as a loaded shard holds it, and the offline read waits
// a second on the file lock. During that second the mutex must be held
// without a gap; the cold check alone holds it for microseconds.
func TestDropVectorIndex_CompletionSweepHoldsTheLoaderDuringOfflineCleanup(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	markDropped(class, "foo")
	idx := shard.index
	require.NoError(t, shard.Shutdown(ctx))
	lazy := newColdLazyShard(ctx, shard, class)

	held, err := shardmeta.Open(shard.path(), entlsmkv.BoltFlockTimeout)
	require.NoError(t, err)
	db := &DB{logger: idx.logger, indices: map[string]*Index{idx.ID(): idx}}
	done := make(chan error, 1)
	go func() {
		done <- db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"})
	}()

	// the mutex stays taken for 200 ms in a row while the sweep waits on the file
	deadline := time.Now().Add(500 * time.Millisecond)
	var heldSince time.Time
	for time.Now().Before(deadline) {
		if lazy.mutex.TryLock() {
			lazy.mutex.Unlock()
			heldSince = time.Time{}
		} else if heldSince.IsZero() {
			heldSince = time.Now()
		} else if time.Since(heldSince) >= 200*time.Millisecond {
			break
		}
		time.Sleep(time.Millisecond)
	}
	assert.False(t, heldSince.IsZero() || time.Since(heldSince) < 200*time.Millisecond,
		"the sweep released the loader's mutex during the offline cleanup")

	// the read timed out on the file: the sweep skips, as for a load that slipped in
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the sweep did not return after the file lock timeout")
	}
	assert.False(t, lazy.isLoaded(), "the sweep loaded the tenant")
	assert.NotEmpty(t, entriesNamed(t, shard, "foo"), "nothing removed under a held file")

	// with the file free the same sweep removes foo offline and keeps the others
	require.NoError(t, held.Close())
	require.NoError(t, db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"}))
	records, initialized, err := reopenMapping(t, shard.path())
	require.NoError(t, err)
	assert.True(t, initialized)
	_, hasFoo := records["foo"]
	assert.False(t, hasFoo)
	assert.Len(t, records, 2)
	assert.Empty(t, entriesNamed(t, shard, "foo"))
}

// The completion sweep leaves a vector in place when this node's schema does not
// mark it dropped, whichever route the shard's state picks.
func TestDropVectorIndex_CompletionSweepSparesVectorsNotMarkedDropped(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(t *testing.T, ctx context.Context, shard *Shard, class *models.Class) *Shard
	}{
		{
			name: "loaded shard",
			arrange: func(t *testing.T, ctx context.Context, shard *Shard, _ *models.Class) *Shard {
				return shard
			},
		},
		{
			name: "loaded lazy shard",
			arrange: func(t *testing.T, ctx context.Context, shard *Shard, class *models.Class) *Shard {
				require.NoError(t, shard.Shutdown(ctx))
				lazy := newColdLazyShard(ctx, shard, class)
				loaded, _, err := lazy.loadIfCold(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { _ = loaded.Shutdown(ctx) })
				return loaded
			},
		},
		{
			name: "cold lazy shard",
			arrange: func(t *testing.T, ctx context.Context, shard *Shard, class *models.Class) *Shard {
				require.NoError(t, shard.Shutdown(ctx))
				newColdLazyShard(ctx, shard, class)
				return shard
			},
		},
		{
			name: "shard not in the map",
			arrange: func(t *testing.T, ctx context.Context, shard *Shard, _ *models.Class) *Shard {
				require.NoError(t, shard.Shutdown(ctx))
				shard.index.shards.LoadAndDelete(shard.name)
				return shard
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			shard, class := setupDropVectorShard(t, ctx)
			require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
			idx := shard.index
			shard = tt.arrange(t, ctx, shard, class)
			require.NotEmpty(t, entriesNamed(t, shard, "foo"), "precondition: foo has index files")

			db := &DB{logger: idx.logger, indices: map[string]*Index{idx.ID(): idx}}
			require.NoError(t, db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo", "mv"}))

			assert.NotEmpty(t, entriesNamed(t, shard, "foo"), "the sweep removed a vector the local schema does not mark dropped")
			assert.NotEmpty(t, entriesNamed(t, shard, "mv"), "the sweep removed the live sibling")
		})
	}
}

// A loaded lazy tenant is swept through its shard's own drop, never offline.
func TestDropVectorIndex_CompletionSweepRetriesThroughLoadedLazyShard(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	idx := shard.index
	require.NoError(t, shard.Shutdown(ctx))
	lazy := newColdLazyShard(ctx, shard, class)
	loaded, _, err := lazy.loadIfCold(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = loaded.Shutdown(ctx) })

	// what a drop that failed after its record write leaves behind
	require.NoError(t, loaded.PutObject(ctx, dropVecObject(t, "one", true)))
	markDropped(class, "foo")
	_, ok, err := recordsOf(loaded).Get("foo")
	require.NoError(t, err)
	require.True(t, ok)
	_, err = loaded.manifest.BeginDrop("foo")
	require.NoError(t, err)

	db := &DB{logger: idx.logger, indices: map[string]*Index{idx.ID(): idx}}
	require.NoError(t, db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"}))
	// the offline route would have skipped on the loaded shard's lock, leaving
	// the record and the files; the shard's own drop finishes them
	assert.Empty(t, entriesNamed(t, loaded, "foo"), "the sweep finished the drop")
	_, ok, err = recordsOf(loaded).Get("foo")
	require.NoError(t, err)
	assert.False(t, ok)
}

// liveCreate rebuilds the index of targetVector from its mapping record,
// as an index that was unpublished without a teardown.
func liveCreate(ctx context.Context, shard *Shard, targetVector string) error {
	rec, ok, err := recordsOf(shard).Get(targetVector)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("no mapping record for %q", targetVector)
	}
	cfg := shard.index.GetVectorIndexConfig(targetVector)
	return shard.createVectorIndex(ctx, targetVector, rec.PhysicalID, rec.queueID(), cfg, false)
}

// searchIDs returns the IDs the index of targetVector finds for vector.
func searchIDs(t *testing.T, ctx context.Context, shard *Shard, targetVector string, vector []float32) []strfmt.UUID {
	t.Helper()
	objs, _, err := shard.ObjectVectorSearch(ctx, []models.Vector{vector}, []string{targetVector}, 0, 10, nil, nil, nil, additional.Properties{}, nil, nil, nil)
	require.NoError(t, err)
	ids := make([]strfmt.UUID, 0, len(objs))
	for _, obj := range objs {
		ids = append(ids, obj.ID())
	}
	return ids
}

func noTeardown(VectorIndex, *VectorIndexQueue) error { return nil }

// A write whose vector index is missing fails before anything is stored,
// and an identical retry once the index exists is indexed: an object
// stored and then failed would be skipped as unchanged on the retry.
func TestPutObject_FailsOnAMissingVectorIndexBeforeStoring(t *testing.T) {
	ctx := testCtx()
	shard, _ := setupDropVectorShard(t, ctx)
	require.NoError(t, shard.vectors.Remove(ctx, "foo", shard.index.logger, noTeardown))

	obj := dropVecObject(t, "one", true)
	err := shard.PutObject(ctx, obj)
	require.ErrorContains(t, err, "vector index not found")
	got, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
	require.NoError(t, err)
	assert.Nil(t, got, "nothing stored without the index")

	require.NoError(t, liveCreate(ctx, shard, "foo"))
	require.NoError(t, shard.PutObject(ctx, obj))
	assert.Equal(t, []strfmt.UUID{obj.ID()}, searchIDs(t, ctx, shard, "foo", obj.Vectors["foo"]))
}

// The legacy vector's index is required by the schema, not by its presence.
func TestPutObject_LegacyIndexRequiredBySchema(t *testing.T) {
	ctx := testCtx()
	shd, _ := testShardWithSettings(t, ctx, &models.Class{Class: "PutLegacy"}, hnsw.NewDefaultUserConfig(), false, false)
	shard := underlyingShard(t, shd)
	require.NoError(t, shard.vectors.Remove(ctx, "", shard.index.logger, noTeardown))

	obj := &storobj.Object{
		MarshallerVersion: 1,
		Object:            models.Object{ID: strfmt.UUID(uuid.NewString()), Class: "PutLegacy"},
		Vector:            []float32{1, 2, 3},
	}
	err := shard.PutObject(ctx, obj)
	require.ErrorContains(t, err, `vector index not found for ""`)
	got, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
	require.NoError(t, err)
	assert.Nil(t, got)
}

// A batch fails the object whose index is missing, stores nothing for it,
// and keeps the others. Both entry points share the store step.
func TestPutObjectBatch_FailsOnAMissingVectorIndexBeforeStoring(t *testing.T) {
	ctx := testCtx()
	shard, _ := setupDropVectorShard(t, ctx)
	require.NoError(t, shard.vectors.Remove(ctx, "foo", shard.index.logger, noTeardown))

	withFoo := dropVecObject(t, "one", true)
	withoutFoo := dropVecObject(t, "two", false)
	withMV := dropVecMultiObject(t, "three")
	errs := shard.PutObjectBatch(ctx, []*storobj.Object{withFoo, withoutFoo, withMV})
	require.Len(t, errs, 3)
	require.ErrorContains(t, errs[0], "vector index not found")
	require.NoError(t, errs[1])
	require.NoError(t, errs[2])
	got, err := shard.ObjectByID(ctx, withFoo.ID(), nil, additional.Properties{})
	require.NoError(t, err)
	assert.Nil(t, got)
	for _, stored := range []*storobj.Object{withoutFoo, withMV} {
		got, err = shard.ObjectByID(ctx, stored.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		assert.NotNil(t, got)
	}
}

// A merge carries the stored version's vectors into the new version: when
// one of their indexes is missing, the merge fails before it stores. A
// vector whose index was dropped is stripped first, so a property-only
// merge after a drop still succeeds.
func TestMergeObject_FailsOnAMissingIndexOfACarriedOverVector(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	obj := dropVecObject(t, "one", true)
	require.NoError(t, shard.PutObject(ctx, obj))
	require.NoError(t, shard.vectors.Remove(ctx, "foo", shard.index.logger, noTeardown))

	propertyOnly := func(label string) objects.MergeDocument {
		return objects.MergeDocument{
			ID: obj.ID(), Class: dropVecClassName, UpdateTime: time.Now().UnixMilli(),
			PrimitiveSchema: map[string]interface{}{"label": label},
		}
	}
	label := func() string {
		got, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		require.NotNil(t, got)
		return got.Object.Properties.(map[string]interface{})["label"].(string)
	}
	err := shard.MergeObject(ctx, propertyOnly("renamed"))
	require.ErrorContains(t, err, "vector index not found")
	assert.Equal(t, "one", label(), "unchanged")

	// the same merge after a drop: the carried-over vector is stripped
	markDropped(class, "foo")
	require.NoError(t, shard.MergeObject(ctx, propertyOnly("renamed")))
	assert.Equal(t, "renamed", label())
	got, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
	require.NoError(t, err)
	assert.Empty(t, got.Vectors)
}

// classGetter serves the collection's class through read.
type classGetter struct {
	schemaUC.SchemaGetter
	read func() *models.Class
}

func (g *classGetter) ReadOnlyClass(string) *models.Class {
	return g.read()
}

// withDropMarker is class with target marked dropped, class itself unchanged.
func withDropMarker(class *models.Class, target string) *models.Class {
	marked := *class
	marked.VectorConfig = maps.Clone(class.VectorConfig)
	markDropped(&marked, target)
	return &marked
}

// A drop that lands while a lazy shard loads waits for the load. Whichever of
// the load's class reads it lands on, the vector is gone once both are done:
// the load deletes it, or leaves it recorded for the drop to delete.
func TestDropVectorIndex_DuringALazyLoad(t *testing.T) {
	// the loader's read, then the one that follows the vector configs
	for _, landsOn := range []int32{1, 2} {
		t.Run(fmt.Sprintf("on class read %d", landsOn), func(t *testing.T) {
			ctx := testCtx()
			shard, class := setupDropVectorShard(t, ctx)
			idx := shard.index
			require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
			require.NoError(t, shard.Shutdown(ctx))
			simulateProcessRestartBucketCleanup(t, shard.pathLSM())
			require.NotEmpty(t, entriesNamed(t, shard, "foo"))
			lazy := newColdLazyShard(ctx, shard, class)

			var current atomic.Pointer[models.Class]
			current.Store(class)
			var reads atomic.Int32
			dropErr := make(chan error, 1)
			idx.getSchema = &classGetter{SchemaGetter: idx.getSchema, read: func() *models.Class {
				read := current.Load()
				if reads.Add(1) == landsOn {
					// as a RAFT apply does: the schema, then the store
					current.Store(withDropMarker(class, "foo"))
					go func() { dropErr <- idx.dropVectorIndex(ctx, "foo") }()
					require.Eventually(t, func() bool {
						_, ok := idx.getTargetVectorIndexConfigs()["foo"]
						return !ok
					}, 5*time.Second, time.Millisecond)
				}
				return read
			}}

			loaded, _, err := lazy.loadIfCold(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = loaded.Shutdown(ctx) })
			require.GreaterOrEqual(t, reads.Load(), landsOn)
			require.NoError(t, <-dropErr)

			assert.Empty(t, entriesNamed(t, loaded, "foo"))
			assert.NotEmpty(t, entriesNamed(t, loaded, "mv"), "the sibling stays")
			_, ok, err := recordsOf(loaded).Get("foo")
			require.NoError(t, err)
			assert.False(t, ok)
		})
	}
}

// A shard that loaded before the marker and was published after the drop walked
// the shards still serves the vector. The drop's completion sweep deletes it.
func TestDropVectorIndex_SweepDropsFromAShardTheDropDidNotSee(t *testing.T) {
	ctx := testCtx()
	shard, class := setupDropVectorShard(t, ctx)
	idx := shard.index
	require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))

	idx.shards.LoadAndDelete(shard.name)
	// as a RAFT apply does: the schema, then the store
	markDropped(class, "foo")
	require.NoError(t, idx.dropVectorIndex(ctx, "foo"))
	idx.shards.Store(shard.name, shard)
	found, err := shard.WithVectorIndex("foo", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	require.True(t, found, "precondition: the drop did not see the shard")

	db := &DB{logger: idx.logger, indices: map[string]*Index{idx.ID(): idx}}
	require.NoError(t, db.EnsureDroppedVectorFilesRemoved(class.Class, shard.name, []string{"foo"}))
	assert.Empty(t, entriesNamed(t, shard, "foo"))
	assert.NotEmpty(t, entriesNamed(t, shard, "mv"), "the sibling stays")
	found, err = shard.WithVectorIndex("foo", func(VectorIndex) error { return nil })
	require.NoError(t, err)
	assert.False(t, found)
}

// A load that started from a class older than the drop, for a shard the drop
// did not see, deletes the vector too, so the name starts clean once it is
// free again. The drop's delete of the config may not have happened yet.
func TestDropVectorIndex_LoadWithAClassOlderThanTheDrop(t *testing.T) {
	tests := []struct {
		name      string
		recorded  bool
		hasConfig bool
	}{
		{name: "recorded", recorded: true},
		{name: "not recorded"},
		{name: "recorded, its config still there", recorded: true, hasConfig: true},
		{name: "not recorded, its config still there", hasConfig: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			shard, class := setupDropVectorShard(t, ctx)
			idx := shard.index
			require.NoError(t, shard.PutObject(ctx, dropVecObject(t, "one", true)))
			if !tt.recorded {
				wipeMapping(t, shard)
			}
			if !tt.hasConfig {
				idx.vectorIndexUserConfigLock.Lock()
				delete(idx.vectorIndexUserConfigs, "foo")
				idx.vectorIndexUserConfigLock.Unlock()
			}
			getSchema := idx.getSchema
			idx.getSchema = &classGetter{SchemaGetter: getSchema, read: func() *models.Class {
				return withDropMarker(class, "foo")
			}}

			shard = reload(t, ctx, shard, class)
			assert.Empty(t, entriesNamed(t, shard, "foo"))
			assert.NotEmpty(t, entriesNamed(t, shard, "mv"), "the sibling stays")
			found, err := shard.WithVectorIndex("foo", func(VectorIndex) error { return nil })
			require.NoError(t, err)
			assert.False(t, found)
			require.NoError(t, idx.dropVectorIndex(ctx, "foo"), "the drop finds nothing left to do")

			idx.getSchema = &classGetter{SchemaGetter: getSchema, read: func() *models.Class { return class }}
			require.NoError(t, idx.updateVectorIndexConfigs(ctx, map[string]schemaConfig.VectorIndexConfig{"foo": hnsw.NewDefaultUserConfig()}))
			found, err = shard.WithVectorIndex("foo", func(index VectorIndex) error {
				assert.False(t, index.ContainsDoc(0), "the new index does not open the old one's files")
				return nil
			})
			require.NoError(t, err)
			assert.True(t, found)
		})
	}
}

// An update that leaves out a vector whose index is being dropped doesn't delete from
// that index. The drop marker applies before the queue is torn down, and a merge
// strips the vector it would otherwise carry over.
func TestUpdateLeavesAnIndexBeingDroppedAlone(t *testing.T) {
	ctx := testCtx()

	updates := []struct {
		name  string
		write func(t *testing.T, shard *Shard, obj *storobj.Object) error
	}{
		{"put", func(t *testing.T, shard *Shard, obj *storobj.Object) error {
			next := dropVecMultiObject(t, "b")
			next.Object.ID = obj.ID()
			return shard.PutObject(ctx, next)
		}},
		{"merge", func(t *testing.T, shard *Shard, obj *storobj.Object) error {
			return shard.MergeObject(ctx, objects.MergeDocument{
				ID: obj.ID(), Class: dropVecClassName, UpdateTime: 2_000,
				PrimitiveSchema: map[string]interface{}{"label": "b"},
			})
		}},
	}

	for _, update := range updates {
		t.Run(update.name, func(t *testing.T) {
			shard, class := setupDropVectorShard(t, ctx)
			obj := dropVecMultiObject(t, "a")
			obj.Vectors = map[string][]float32{"foo": {1, 2, 3}}
			require.NoError(t, shard.PutObject(ctx, obj))
			before, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)

			markDropped(class, "foo")
			require.NoError(t, update.write(t, shard, obj))

			after, err := shard.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
			require.NoError(t, err)
			require.NotEqual(t, before.DocID, after.DocID)
			requireDocInIndex(t, shard, "foo", before.DocID, true)
		})
	}
}
