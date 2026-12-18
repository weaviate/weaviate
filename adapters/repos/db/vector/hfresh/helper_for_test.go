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

package hfresh

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"testing"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

type muveraTestStore struct {
	multiVectors map[uint64][][]float32
}

// testVectorStore backs VectorForIDThunk in tests: splitPosting and
// doReassign require every posting entry's full-precision vector to be
// fetchable. Test helpers that create vectors record them here.
type testVectorStore struct {
	mu sync.RWMutex
	m  map[uint64][]float32
}

func (s *testVectorStore) put(id uint64, v []float32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[id] = v
}

// remove drops a vector as deleting its object does.
func (s *testVectorStore) remove(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, id)
}

func (s *testVectorStore) get(_ context.Context, id uint64) ([]float32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.m[id]; ok {
		return v, nil
	}
	return nil, fmt.Errorf("vector %d not stored in this test", id)
}

type TestHFresh struct {
	Index   *HFresh
	Logs    *test.Hook
	mvStore *muveraTestStore
	Vectors *testVectorStore
}

func newMuveraTestStore() *muveraTestStore {
	return &muveraTestStore{
		multiVectors: make(map[uint64][][]float32),
	}
}

func (s *muveraTestStore) storeMultiVector(id uint64, vecs [][]float32) {
	s.multiVectors[id] = vecs
}

func (s *muveraTestStore) getMultiVector(id uint64) ([][]float32, error) {
	vecs, ok := s.multiVectors[id]
	if !ok {
		return nil, errors.Errorf("multi-vector not found for id %d", id)
	}
	return vecs, nil
}

// waitForMaintenance blocks until all HFresh background queues are drained.
// Callers must stop issuing foreground writes before calling it.
func (h *HFresh) waitForMaintenance(t testing.TB) {
	t.Helper()

	queues := []*queue.DiskQueue{
		h.taskQueue.analyzeQueue.DiskQueue,
		h.taskQueue.splitQueue,
		h.taskQueue.mergeQueue,
		h.taskQueue.reassignQueue,
	}

	for {
		require.NoError(t, h.taskQueue.Flush())
		h.scheduler.Schedule(t.Context())

		for _, q := range queues {
			require.NoError(t, q.Wait(t.Context()))
		}
		if h.taskQueue.Size() == 0 {
			return
		}
	}
}

// testIndexOption mutates the index config before the index is created.
// The default distance provider is L2; cosine-sensitive behavior (token
// normalization, cosine-dot semantics) is only exercised when tests opt in
// via withDistanceProvider, so prefer testing both where distance matters.
type testIndexOption func(*Config)

// withDistanceProvider sets the distance provider for both the index itself
// and its centroid HNSW, keeping the two consistent like production wiring
// does (shard_init_vector.go uses the same provider for both).
func withDistanceProvider(provider distancer.Provider) testIndexOption {
	return func(cfg *Config) {
		cfg.DistanceProvider = provider
		cfg.Centroids.HNSWConfig.DistanceProvider = provider
	}
}

// setSinglePostingLimit keeps indexes created by the test in single-posting
// mode until their posting exceeds n vectors; 0 builds the graph up front.
func setSinglePostingLimit(t testing.TB, n uint32) {
	t.Setenv(singlePostingMaxSizeEnv, strconv.FormatUint(singlePostingSize(n), 10))
}

// singlePostingSize is the byte budget that holds n vectors of
// singlePostingDims dimensions.
func singlePostingSize(n uint32) uint64 {
	return uint64(float64(n) * postingEntryBytes(singlePostingDims))
}

// newTestIndex is the single index constructor behind every test fixture in
// this package: it wires an HFresh index on top of a dummy LSM store and a
// noop-bucket centroid HNSW. Pass a non-nil mvStore to wire the
// multi-vector-for-id thunk (muvera indexes need it for the MaxSim rescore).
func newTestIndex(t *testing.T, uc ent.UserConfig, mvStore *muveraTestStore, opts ...testIndexOption) TestHFresh {
	t.Helper()

	logger, hook := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)

	cfg := DefaultConfig()

	scheduler := queue.NewScheduler(
		queue.SchedulerOptions{
			Logger:           logger,
			ScheduleInterval: testScheduleInterval,
		},
	)
	cfg.Scheduler = scheduler
	cfg.RootPath = t.TempDir()

	cfg.Centroids.HNSWConfig = &hnsw.Config{
		RootPath:              t.TempDir(),
		ID:                    "hfresh",
		MakeCommitLoggerThunk: makeNoopCommitLogger,
		DistanceProvider:      distancer.NewCosineDistanceProvider(),
		MakeBucketOptions:     lsmkv.MakeNoopBucketOptions,
		AllocChecker:          memwatch.NewDummyMonitor(),
		GetViewThunk:          func() common.BucketView { return &noopBucketView{} },
	}

	cfg.TombstoneCallbacks = cyclemanager.NewCallbackGroupNoop()
	cfg.Logger = logger
	if mvStore != nil {
		cfg.MultiVectorForIDThunk = func(ctx context.Context, id uint64) ([][]float32, error) {
			return mvStore.getMultiVector(id)
		}
	}

	for _, opt := range opts {
		opt(cfg)
	}

	scheduler.Start()
	t.Cleanup(func() {
		scheduler.Close(t.Context())
	})

	setDelegatingTempThunk(cfg)
	vectors := &testVectorStore{m: make(map[uint64][]float32)}
	cfg.VectorForIDThunk = vectors.get

	store := testinghelpers.NewDummyStore(t)
	createObjectsBucket(t, store)

	index, err := New(cfg, uc, store)
	require.NoError(t, err)
	if mvStore != nil {
		index.multiVectorForID = cfg.MultiVectorForIDThunk
	}

	return TestHFresh{
		Index:   index,
		Logs:    hook,
		mvStore: mvStore,
		Vectors: vectors,
	}
}

// muveraUserConfig returns a user config with muvera enabled using the
// default multivector parameters.
func muveraUserConfig() ent.UserConfig {
	uc := ent.NewDefaultUserConfig()
	uc.Multivector.Enabled = true
	uc.Multivector.MuveraConfig.Enabled = true
	uc.Multivector.MuveraConfig.KSim = enthnsw.DefaultMultivectorKSim
	uc.Multivector.MuveraConfig.DProjections = enthnsw.DefaultMultivectorDProjections
	uc.Multivector.MuveraConfig.Repetitions = enthnsw.DefaultMultivectorRepetitions
	return uc
}

func createHFreshIndex(t *testing.T, opts ...testIndexOption) TestHFresh {
	t.Helper()
	return newTestIndex(t, ent.NewDefaultUserConfig(), nil, opts...)
}

// createTestVectors creates a set of test vectors with the specified dimensions
func createTestVectors(dims int, count int) [][]float32 {
	vectors := make([][]float32, count)
	for i := 0; i < count; i++ {
		vec := make([]float32, dims)
		for j := 0; j < dims; j++ {
			vec[j] = float32(i*dims + j)
		}
		vectors[i] = vec
	}
	return vectors
}

// addVectorToIndex initializes dimensions if needed and adds a vector to the index
func addVectorToIndex(t *testing.T, tf *TestHFresh, vectorID uint64, vector []float32) {
	t.Helper()
	tf.Vectors.put(vectorID, vector)
	err := tf.Index.Add(t.Context(), vectorID, vector)
	require.NoError(t, err)
}

// initializeDimensions initializes the index dimensions without adding a vector
// (adding a vector via Add() would create a centroid as a side effect)
func initializeDimensions(t *testing.T, tf *TestHFresh, vector []float32) {
	t.Helper()
	tf.Index.initMu.Lock()
	defer tf.Index.initMu.Unlock()
	if tf.Index.initDone {
		return
	}
	size := uint32(len(vector))
	tf.Index.dims = size
	err := tf.Index.setMaxPostingSize(size)
	require.NoError(t, err)
	quantizer, err := compressionhelpers.NewBinaryRotationalQuantizer(int(tf.Index.dims), 42, tf.Index.config.DistanceProvider)
	require.NoError(t, err)
	tf.Index.quantizer = quantizer
	tf.Index.distancer = NewDistancer(tf.Index.quantizer, tf.Index.config.DistanceProvider)
	tf.Index.initDone = true
}

// createPostingWithVectors creates a posting with the given vectors
func createPostingWithVectors(t *testing.T, tf *TestHFresh, vectors [][]float32, startID uint64) (uint64, Posting) {
	t.Helper()

	// Initialize dimensions without adding a vector to the index
	if len(vectors) > 0 {
		initializeDimensions(t, tf, vectors[0])
	}

	postingID, err := tf.Index.IDs.Next()
	require.NoError(t, err)

	posting := Posting{}
	for i, vec := range vectors {
		vectorID := startID + uint64(i)
		version := VectorVersion(1)

		tf.Vectors.put(vectorID, vec)
		err := tf.Index.VersionMap.store.Set(t.Context(), vectorID, version)
		require.NoError(t, err)

		compressed := tf.Index.quantizer.CompressedBytes(tf.Index.quantizer.Encode(vec))
		v := NewVector(vectorID, version, compressed)
		posting = posting.AddVector(v)
	}

	return postingID, posting
}

func createMuveraHFreshIndex(t *testing.T, opts ...testIndexOption) TestHFresh {
	t.Helper()
	return newTestIndex(t, muveraUserConfig(), newMuveraTestStore(), opts...)
}

// createMuveraHFreshIndexWithConfig creates a muvera index with explicit
// search budgets, using L2 for both the index and its centroid HNSW.
func createMuveraHFreshIndexWithConfig(t *testing.T, searchProbe, rescoreLimit int) TestHFresh {
	t.Helper()
	uc := muveraUserConfig()
	uc.SearchProbe = uint32(searchProbe)
	uc.RQ.RescoreLimit = rescoreLimit
	return newTestIndex(t, uc, newMuveraTestStore(),
		withDistanceProvider(distancer.NewL2SquaredProvider()))
}

// createHFreshIndexWithVectorStore creates a non-muvera index whose
// VectorForIDThunk serves the provided vectors, as the shard does in
// production.
func createHFreshIndexWithVectorStore(t *testing.T, vectors [][]float32) TestHFresh {
	t.Helper()
	return createHFreshIndex(t, func(cfg *Config) {
		cfg.VectorForIDThunk = hnsw.NewVectorForIDThunk("",
			func(ctx context.Context, indexID uint64, targetVector string) ([]float32, error) {
				if int(indexID) < len(vectors) {
					return vectors[indexID], nil
				}
				return nil, nil
			})
	})
}

func addMultiVectorToIndex(t *testing.T, tf *TestHFresh, docID uint64, vectors [][]float32) {
	t.Helper()
	if tf.mvStore != nil {
		tf.mvStore.storeMultiVector(docID, vectors)
	}
	err := tf.Index.AddMulti(t.Context(), docID, vectors)
	require.NoError(t, err)
}

// filledVectors are the original vectors populateRandomSingleVectorIndex
// serves through VectorForIDThunk: the test fills them one vector at a time,
// and from the first one on the workers of the index read them next to it (a
// split or a reassign that the fill itself sets off reads the vectors of the
// postings it moves). An id that was not put has no vector, and no error.
type filledVectors struct {
	mu sync.RWMutex
	m  map[uint64][]float32
}

func newFilledVectors(n int) *filledVectors {
	return &filledVectors{m: make(map[uint64][]float32, n)}
}

func (s *filledVectors) put(id uint64, v []float32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[id] = v
}

func (s *filledVectors) get(_ context.Context, id uint64) ([]float32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m[id], nil
}

// populateRandomSingleVectorIndex creates a non-muvera index, fills it with
// nDocs seeded random vectors, wires vectorForID to serve them (the rescore
// step reads originals from the shard in production), and returns a probe
// vector drawn from the same stream.
func populateRandomSingleVectorIndex(t *testing.T, nDocs, dim int, seed int64) (TestHFresh, []float32) {
	t.Helper()
	tf := createHFreshIndex(t)
	stored := newFilledVectors(nDocs)
	// Assign via the config so the delegating temp thunk (the pooled
	// with-view read path used by search rescore) sees it at call time, and
	// mirror it onto the plain field for paths that still use it directly.
	tf.Index.config.VectorForIDThunk = stored.get
	tf.Index.vectorForID = tf.Index.config.VectorForIDThunk
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < nDocs; i++ {
		vec := make([]float32, dim)
		for j := range vec {
			vec[j] = rng.Float32()
		}
		stored.put(uint64(i), vec)
		addVectorToIndex(t, &tf, uint64(i), vec)
	}
	probe := make([]float32, dim)
	for j := range probe {
		probe[j] = rng.Float32()
	}
	return tf, probe
}
