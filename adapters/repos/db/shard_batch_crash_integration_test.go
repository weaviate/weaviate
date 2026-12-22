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
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/geo"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	dynamicent "github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	hnswent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// heldVectorIndex is a vector index that takes no vector until it has been
// flushed once, or until it has waited that long for the flush. It stands
// between the queue of a shard and its index for one batch, and has the
// workers of the batch get to the index after the batch has flushed, which
// nothing in the batch keeps them from: they are the shared workers of the
// node, and take the vectors of a batch when they get to them.
type heldVectorIndex struct {
	VectorIndex
	wait time.Duration

	once sync.Once
	open chan struct{}
	// flushedFirst tells that the flush came before any vector went in.
	flushedFirst atomic.Bool
}

func newHeldVectorIndex(index VectorIndex, wait time.Duration) *heldVectorIndex {
	return &heldVectorIndex{VectorIndex: index, wait: wait, open: make(chan struct{})}
}

func (h *heldVectorIndex) Flush() error {
	err := h.VectorIndex.Flush()
	h.once.Do(func() {
		h.flushedFirst.Store(true)
		close(h.open)
	})
	return err
}

// hold returns once the index was flushed. A batch that flushes after its
// vectors are in never flushes before them: every vector then goes in when
// the first of them has waited long enough.
func (h *heldVectorIndex) hold() {
	select {
	case <-h.open:
	case <-time.After(h.wait):
		h.once.Do(func() { close(h.open) })
	}
}

func (h *heldVectorIndex) Add(ctx context.Context, id uint64, vector []float32) error {
	h.hold()
	return h.VectorIndex.Add(ctx, id, vector)
}

func (h *heldVectorIndex) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	h.hold()
	return h.VectorIndex.AddBatch(ctx, ids, vectors)
}

// holdJobs stands between a shard and the shared workers of the node: a job
// the shard hands over reaches them once gate was flushed, or has waited that
// long for it. It is for what a worker writes without going through a queue
// of the shard, which an index held in a queue cannot keep from the flush:
// the coordinates of an object go from the worker to their index itself
// (updatePropertySpecificIndices, addToGeoIndex), and only the flush of the
// batch goes through the queue of that index. The function it returns puts
// the shard back on the workers.
func holdJobs(t *testing.T, shard *Shard, gate *heldVectorIndex) (stop func()) {
	t.Helper()
	workers := shard.centralJobQueue
	// Room for more jobs than a batch of these tests has: the batch hands
	// them all over before it flushes, and must not wait for room.
	heldJobs := make(chan job, 1024)
	shard.centralJobQueue = heldJobs
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		for j := range heldJobs {
			gate.hold()
			workers <- j
		}
	}, shard.index.logger)
	var once sync.Once
	stop = func() {
		once.Do(func() {
			shard.centralJobQueue = workers
			close(heldJobs)
			<-done
		})
	}
	t.Cleanup(stop)
	return stop
}

// waitForQueue waits for the workers of a queue to have taken everything in
// it.
func waitForQueue(t *testing.T, ctx context.Context, q *VectorIndexQueue) {
	t.Helper()
	require.Eventually(t, func() bool { return q.Size() == 0 }, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, q.Wait(ctx))
}

// filesAsACrashLeavesThem reads every file of a shard as it is on disk now.
// What the process still holds in a buffer is not in them, and is what a
// process that dies now loses.
func filesAsACrashLeavesThem(t *testing.T, shard *Shard) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	require.NoError(t, filepath.WalkDir(shard.path(), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(shard.path(), path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[rel] = data
		return nil
	}))
	return files
}

// restartOn has the node restart on the files a crash left: it shuts the
// shard down, puts its directory back to those files, and opens it again.
func restartOn(t *testing.T, ctx context.Context, idx *Index, shard *Shard, files map[string][]byte) *Shard {
	t.Helper()
	dir := shard.path()
	require.NoError(t, shard.Shutdown(ctx))
	require.NoError(t, os.RemoveAll(dir))
	for rel, data := range files {
		path := filepath.Join(dir, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, data, 0o644))
	}
	restoredLike, err := idx.initShard(ctx, shard.name, idx.getClass(), nil, true, true)
	require.NoError(t, err)
	idx.shards.Store(shard.name, restoredLike)
	return underlyingShard(t, restoredLike)
}

// vectorBack tells what an index has of an object: its doc, and whether a
// search for its vector over k results returns it.
func vectorBack(t *testing.T, ctx context.Context, index VectorIndex, vector []float32, docID uint64, k int,
) (has, found bool) {
	t.Helper()
	ids, _, err := index.SearchByVector(ctx, vector, k, nil)
	require.NoError(t, err)
	return index.ContainsDoc(docID), slices.Contains(ids, docID)
}

// batchCrash is a row of TestShard_CrashAfterABatchWasAcknowledged: the
// indexes of the class, and what the batch does.
type batchCrash struct {
	name string
	// vic is the index of the vector without a name. A class with named
	// vectors only has none.
	vic schemaConfig.VectorIndexConfig
	// named are the indexes of the named vectors of the class.
	named map[string]schemaConfig.VectorIndexConfig
	// geo gives the class a property of coordinates, which has an index of
	// its own, and every object a value for it.
	geo bool
	// async is asynchronous indexing.
	async bool
	// upgraded has the batch wait for a dynamic index to have become an hnsw
	// one with the objects of before it.
	upgraded bool
	// updates has the batch change objects of before it too: their vectors,
	// and their coordinates in a class that has them.
	updates bool
}

// A batch stores its objects in the store, hands their vectors to the shared
// workers of the node, has the store write its buffered logs and flushes the
// vector index, and only then waits for the workers (putBatch:
// objectsBatcher.Objects, with storeAdditionalStorageWithWorkers and
// flushWALs, then batcher.wg.Wait). What the workers write of the vectors
// after that flush, in the log of the index or in the buckets it keeps in the
// store, is still in a buffer of the process when the batch returns, and
// nothing of the batch hands it to the system. A process that dies then
// leaves the objects the batch answered for on disk and not their vectors: no
// search by vector finds them, and nothing after the restart puts them back
// in the index. An object that changed its vector is worse off: the delete
// of its old vector was flushed, its new vector was not.
//
// Every object a batch answered for without an error should come back after
// the restart with its vector.
//
// A named vector has an index and a queue of its own, and the same worker
// fills them one after the other: every one of them is in this. So is the
// index of a property of coordinates, which the worker fills last, and which
// the batch flushes through the queue of that index: an object the batch
// answered for should come back to a filter by range on its coordinates too.
//
// With asynchronous indexing the batch flushes the queue after it put the
// vectors in it (putBatchAsync), and does not leave this: its rows are here
// to tell the two apart. A dynamic index has no other rows: it only exists
// with asynchronous indexing (dynamic.Config.Validate), so the workers of a
// batch never fill one.
func TestShard_CrashAfterABatchWasAcknowledged(t *testing.T) {
	twoNamed := func() map[string]schemaConfig.VectorIndexConfig {
		return map[string]schemaConfig.VectorIndexConfig{
			"body":  hnswent.NewDefaultUserConfig(),
			"title": hnswent.NewDefaultUserConfig(),
		}
	}
	// A dynamic index is a flat one until it holds more vectors than its
	// threshold. The threshold of this one is under the count of the objects
	// of before the batch.
	pastThreshold := dynamicent.NewDefaultUserConfig()
	pastThreshold.Threshold = 8

	for _, tt := range []batchCrash{
		{name: "hnsw", vic: hnswent.NewDefaultUserConfig()},
		{name: "hnsw, a batch that changes vectors too", vic: hnswent.NewDefaultUserConfig(), updates: true},
		{name: "flat", vic: flatent.NewDefaultUserConfig()},
		{name: "hnsw, asynchronous indexing", vic: hnswent.NewDefaultUserConfig(), async: true},
		{name: "two named vectors, both hnsw", named: twoNamed()},
		{name: "two named vectors, both hnsw, a batch that changes vectors too", named: twoNamed(), updates: true},
		{name: "hnsw and coordinates", vic: hnswent.NewDefaultUserConfig(), geo: true},
		{
			name: "hnsw and coordinates, a batch that changes both too",
			vic:  hnswent.NewDefaultUserConfig(), geo: true, updates: true,
		},
		{
			name: "hnsw and coordinates, asynchronous indexing",
			vic:  hnswent.NewDefaultUserConfig(), geo: true, async: true,
		},
		{name: "dynamic, asynchronous indexing", vic: dynamicent.NewDefaultUserConfig(), async: true},
		{
			name: "dynamic that became hnsw before the batch, asynchronous indexing",
			vic:  pastThreshold, async: true, upgraded: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.async {
				t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "100ms")
			}
			crashAfterABatchWasAcknowledged(t, tt)
		})
	}
}

func crashAfterABatchWasAcknowledged(t *testing.T, tt batchCrash) {
	const (
		class = "BatchCrash"
		// location is the property of coordinates of a class that has one.
		location = "location"
		dims     = 16
		base     = 24
		n        = 24
		// changed is how many objects of the batch are objects of before it
		// with other vectors, in a batch that updates.
		changed = 16
		// held is how long a vector of the batch waits for the flush of the
		// batch before it goes in without it.
		held = 2 * time.Second
	)
	ctx := context.Background()

	// The vectors of the class, the one without a name first.
	var targets []string
	if tt.vic != nil {
		targets = append(targets, "")
	}
	for name := range tt.named {
		targets = append(targets, name)
	}
	slices.Sort(targets)

	cls := &models.Class{Class: class}
	if tt.geo {
		cls.Properties = []*models.Property{geoProp(location)}
	}
	shd, idx := testShardWithSettings(t, ctx, cls, tt.vic, false, tt.async, func(i *Index) {
		for name, cfg := range tt.named {
			i.vectorIndexUserConfigs[name] = cfg
		}
	})
	shard := underlyingShard(t, shd)
	r := rand.New(rand.NewSource(13))

	// newObjects makes objects with a vector for every vector of the class,
	// and, in a class with coordinates, with coordinates less than a degree
	// away from each other.
	newObjects := func(count int) []*storobj.Object {
		objs := createRandomObjects(r, class, count, dims)
		for _, obj := range objs {
			if tt.vic == nil {
				obj.Vector = nil
			}
			for _, target := range targets {
				if target == "" {
					continue
				}
				vector := make([]float32, dims)
				for d := range vector {
					vector[d] = r.Float32()
				}
				if obj.Vectors == nil {
					obj.Vectors = map[string][]float32{}
				}
				obj.Vectors[target] = vector
			}
			if tt.geo {
				obj.Object.Properties = map[string]interface{}{
					location: geoAt(48+r.Float32(), 11+r.Float32()),
				}
			}
		}
		return objs
	}
	vectorOf := func(obj *storobj.Object, target string) []float32 {
		if target == "" {
			return obj.Vector
		}
		return obj.Vectors[target]
	}

	before := newObjects(base)
	for _, err := range shard.PutObjectBatch(ctx, before) {
		require.NoError(t, err)
	}
	indexes := make([]VectorIndex, len(targets))
	queues := make([]*VectorIndexQueue, len(targets))
	for i, target := range targets {
		indexes[i], queues[i] = getVectorIndexAndQueue(t, shard, target)
		if tt.async {
			waitForQueue(t, ctx, queues[i])
		}
	}
	var (
		geoIndex *geo.Index
		geoQueue *VectorIndexQueue
	)
	if tt.geo {
		geoIndex, geoQueue = geoIndexAndQueue(t, shard, location)
		require.NotNil(t, geoQueue, "the index of the coordinates has no queue")
		if tt.async {
			waitForQueue(t, ctx, geoQueue)
		}
	}
	if tt.upgraded {
		// The scheduler of the queue has a dynamic index past its threshold
		// become an hnsw one: it pauses the queue for that, and resumes it
		// when it is done.
		upgradable, ok := indexes[0].(interface{ IsUpgraded() bool })
		require.True(t, ok, "the index of the row is not one that upgrades")
		require.Eventually(t, func() bool {
			return upgradable.IsUpgraded() && !shard.scheduler.IsQueuePaused(queues[0].ID())
		}, 30*time.Second, 50*time.Millisecond, "the dynamic index did not become an hnsw one")
	}
	// Everything so far is on disk, as after any later request: the logs of
	// the store, and what the indexes logged.
	require.NoError(t, shard.store.WriteWALs())
	for _, index := range indexes {
		require.NoError(t, index.Flush())
	}
	if tt.geo {
		require.NoError(t, geoIndex.Flush())
	}

	// The batch: new objects, and in a batch that updates, objects of before
	// it with other vectors and coordinates.
	batch := newObjects(n)
	untouched := before
	if tt.updates {
		for i := range changed {
			batch[i].Object.ID = before[i].Object.ID
		}
		untouched = before[changed:]
	}
	var (
		holds   []*heldVectorIndex
		geoHold *heldVectorIndex
	)
	release := func() {}
	if tt.async {
		// The workers of the queues do not get to the batch before the crash.
		for _, q := range queues {
			require.NoError(t, q.Pause(ctx))
		}
		if tt.geo {
			require.NoError(t, geoQueue.Pause(ctx))
		}
	} else {
		holds = make([]*heldVectorIndex, len(targets))
		for i := range targets {
			holds[i] = newHeldVectorIndex(indexes[i], held)
			queues[i].ResetWith(holds[i])
		}
		if tt.geo {
			// The index in the queue of the coordinates only tells when the
			// batch flushed it: the jobs of the batch wait for that on their
			// way to the workers.
			geoHold = newHeldVectorIndex(geoQueue.vectorIndex, held)
			geoQueue.ResetWith(geoHold)
			release = holdJobs(t, shard, geoHold)
		}
	}

	// The batch returns, and the files as a crash then leaves them.
	errs := shard.PutObjectBatch(ctx, batch)
	files := filesAsACrashLeavesThem(t, shard)
	release()
	require.Len(t, errs, n)
	for i, err := range errs {
		require.NoError(t, err, "object %d of the batch", i)
	}
	for i, hold := range holds {
		t.Logf("the batch flushed the index of the vector %q before its vectors went in: %v",
			targets[i], hold.flushedFirst.Load())
	}
	if geoHold != nil {
		t.Logf("the batch flushed the index of the coordinates before its jobs reached the workers: %v",
			geoHold.flushedFirst.Load())
	}

	// The node restarts on those files.
	restored := restartOn(t, ctx, idx, shard, files)
	restoredIndexes := make([]VectorIndex, len(targets))
	for i, target := range targets {
		var q *VectorIndexQueue
		restoredIndexes[i], q = getVectorIndexAndQueue(t, restored, target)
		if tt.async {
			waitForQueue(t, ctx, q)
		}
	}
	// inRange are the objects a filter by range on the coordinates returns,
	// over a range that holds the coordinates of every object of the test.
	var inRange []strfmt.UUID
	if tt.geo {
		if tt.async {
			_, q := geoIndexAndQueue(t, restored, location)
			require.NotNil(t, q, "the index of the coordinates has no queue after the restart")
			waitForQueue(t, ctx, q)
		}
		var err error
		inRange, err = restored.FindUUIDs(ctx, &filters.LocalFilter{Root: &filters.Clause{
			Operator: filters.OperatorWithinGeoRange,
			On:       &filters.Path{Class: schema.ClassName(class), Property: schema.PropertyName(location)},
			Value: &filters.Value{
				Value: filters.GeoRange{GeoCoordinates: geoAt(48.5, 11.5), Distance: 200_000},
				Type:  schema.DataTypeGeoCoordinates,
			},
		}}, 0)
		require.NoError(t, err)
	}

	// back tells what came back of an object: the object; its doc in the
	// index of every vector of the class; whether a search for each of its
	// vectors, over everything the index can hold, returns it; and, in a
	// class with coordinates, whether the filter by range returns it.
	back := func(obj *storobj.Object) (object, vector, found, ranged bool) {
		got, err := restored.ObjectByID(ctx, obj.ID(), nil, additional.Properties{})
		require.NoError(t, err)
		vector, found = true, true
		for i, target := range targets {
			has, returned := vectorBack(t, ctx, restoredIndexes[i], vectorOf(obj, target), obj.DocID, base+n)
			vector = vector && has
			found = found && returned
		}
		return got != nil, vector, found, !tt.geo || slices.Contains(inRange, obj.ID())
	}

	// What was on disk before the batch is back whole: the restart of the
	// test is a restart.
	for i, obj := range untouched {
		object, vector, found, ranged := back(obj)
		require.True(t, object && vector && found && ranged,
			"object %d of before the batch, doc %d: its object is back: %v; its vectors: %v; a search for each of "+
				"its vectors finds it: %v; a filter by range on its coordinates, if it has any, finds it: %v. It was "+
				"all on disk before the batch", i, obj.DocID, object, vector, found, ranged)
	}

	var noObject, noVector, vectorAlone, notFound, notInRange []uint64
	for _, obj := range batch {
		object, vector, found, ranged := back(obj)
		switch {
		case !object && vector:
			vectorAlone = append(vectorAlone, obj.DocID)
		case !object:
			noObject = append(noObject, obj.DocID)
		case !vector:
			noVector = append(noVector, obj.DocID)
		}
		if !found {
			notFound = append(notFound, obj.DocID)
		}
		if !ranged {
			notInRange = append(notInRange, obj.DocID)
		}
	}
	t.Logf("after the crash, of the %d objects the batch answered for: %d are not back, %d are back without one of "+
		"their vectors, %d vectors are back without their object, %d are not found by a search for one of their "+
		"vectors, %d are not found by a filter by range on their coordinates",
		n, len(noObject)+len(vectorAlone), len(noVector), len(vectorAlone), len(notFound), len(notInRange))
	assert.Empty(t, noObject, "docs %v: the batch answered for them without an error, and they are not there", noObject)
	assert.Empty(t, notFound,
		"docs %v: the batch answered for them without an error, and a search for their own vector does not find them",
		notFound)
	assert.Empty(t, noVector, "docs %v: the object came back and one of its vectors did not", noVector)
	assert.Empty(t, vectorAlone, "docs %v: the vector came back and its object did not", vectorAlone)
	assert.Empty(t, notInRange,
		"docs %v: the batch answered for them without an error, and a filter by range on their own coordinates "+
			"does not find them", notInRange)
}
