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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/usecases/queryadmission"
)

func NewPostingStoreTest(store *lsmkv.Store, metrics *Metrics, id string, cfg StoreConfig) (*PostingStore, error) {
	bucket, err := NewSharedBucket(store, id, cfg)
	if err != nil {
		return nil, err
	}

	return NewPostingStore(store, bucket, metrics, id, cfg)
}

func TestStore(t *testing.T) {
	ctx := t.Context()
	t.Run("get", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		})
		require.NoError(t, err)

		// unknown posting
		p, err := s.Get(ctx, 1)
		require.Nil(t, err)
		require.Equal(t, len(p), 0)

		// create a posting
		var posting Posting
		posting = posting.AddVector(NewVector(1, 1, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}))
		err = s.Put(ctx, 1, posting)
		require.NoError(t, err)

		// get the posting
		p, err = s.Get(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, posting, p)

		// get a different posting
		p, err = s.Get(ctx, 2)
		require.Nil(t, err)
		require.Equal(t, len(p), 0)
	})

	t.Run("multi-get", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		})
		require.NoError(t, err)

		// nil
		ps, err := s.MultiGet(ctx, nil)
		require.NoError(t, err)
		require.Len(t, ps, 0)

		// unknown postings
		ps, err = s.MultiGet(ctx, []uint64{1, 2, 3})
		require.Nil(t, err)
		require.Equal(t, len(ps[0]), 0)
		require.Equal(t, len(ps[1]), 0)
		require.Equal(t, len(ps[2]), 0)

		var postings []Posting
		// create a few postings
		for i := range 5 {
			var posting Posting
			posting = posting.AddVector(NewVector(uint64(i), 1, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}))
			postings = append(postings, posting)
			err = s.Put(ctx, uint64(i), posting)
			require.NoError(t, err)
		}

		// get some postings
		ps, err = s.MultiGet(ctx, []uint64{1, 2, 4})
		require.NoError(t, err)
		require.Len(t, ps, 3)
		require.Equal(t, postings[1], ps[0])
		require.Equal(t, postings[2], ps[1])
		require.Equal(t, postings[4], ps[2])
	})

	t.Run("put", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		})
		require.NoError(t, err)

		// nil posting
		err = s.Put(ctx, 1, nil)
		require.Error(t, err)

		// empty posting
		err = s.Put(ctx, 1, Posting{})
		require.NoError(t, err)

		version, err := s.versions.Get(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, uint8(1), version)

		err = s.Put(ctx, 1, Posting{})
		require.NoError(t, err)

		version, err = s.versions.Get(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, uint8(2), version)
	})

	t.Run("append", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
			MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
		})
		require.NoError(t, err)

		v := NewVector(1, 1, []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})

		// append to non-existing posting
		err = s.Append(ctx, 1, v)
		require.NoError(t, err)

		p, err := s.Get(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, 1, len(p))
		require.Equal(t, v, p[0])

		// append to existing posting
		v2 := NewVector(1, 1, []byte{11, 12, 13, 14, 15, 16, 17, 18, 19, 20})
		err = s.Append(ctx, 1, v2)
		require.NoError(t, err)

		p, err = s.Get(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, 2, len(p))
		require.Equal(t, v, p[0])
		require.Equal(t, v2, p[1])
	})
}

// The tests below cover what HFresh does when the buckets under it are torn
// down: the resolve step for a bucket that is already gone, and the pins that
// keep a teardown from landing in the middle of an operation.

// Every operation must report a bucket that is already gone rather than
// working on a stale pointer. This covers the resolve step only — teardown
// completes before the operation starts. The concurrent case, which the
// resolve alone cannot catch, is covered by the pin tests below.
func TestHFreshStoresOnTornDownStore(t *testing.T) {
	ctx := context.Background()

	newStores := func(t *testing.T) (*lsmkv.Store, bucketRef, *PostingStore) {
		t.Helper()

		store := testinghelpers.NewDummyStore(t)
		cfg := StoreConfig{MakeBucketOptions: lsmkv.MakeNoopBucketOptions}
		shared, err := NewSharedBucket(store, "torn", cfg)
		require.NoError(t, err)
		postings, err := NewPostingStore(store, shared, NewMetrics(nil, "n/a", "n/a"), "torn", cfg)
		require.NoError(t, err)

		// One real write before the teardown. It leaves data a stale read
		// could return, and it caches posting 1's version, so the operations
		// below reach the postings bucket instead of stopping at the version
		// lookup that precedes it.
		var posting Posting
		posting = posting.AddVector(NewVector(1, 1, []byte{1, 2, 3, 4, 5, 6, 7, 8}))
		require.NoError(t, postings.Put(ctx, 1, posting))

		return store, shared, postings
	}

	tests := []struct {
		name string
		op   func(shared bucketRef, postings *PostingStore) error
	}{
		{
			name: "posting get",
			op: func(_ bucketRef, p *PostingStore) error {
				_, err := p.Get(ctx, 1)
				return err
			},
		},
		{
			name: "posting put",
			op: func(_ bucketRef, p *PostingStore) error {
				var posting Posting
				posting = posting.AddVector(NewVector(1, 1, []byte{1, 2, 3, 4, 5, 6, 7, 8}))
				return p.Put(ctx, 1, posting)
			},
		},
		{
			name: "posting append",
			op: func(_ bucketRef, p *PostingStore) error {
				return p.Append(ctx, 1, NewVector(2, 1, []byte{1, 2, 3, 4, 5, 6, 7, 8}))
			},
		},
		{
			name: "posting version get",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewPostingVersionsStore(shared).Get(ctx, 7)
				return err
			},
		},
		{
			name: "posting version set",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingVersionsStore(shared).Set(ctx, 7, 3)
			},
		},
		{
			name: "vector version get",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewVersionStore(shared).Get(ctx, 7)
				return err
			},
		},
		{
			name: "vector version set",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewVersionStore(shared).Set(ctx, 7, 2)
			},
		},
		{
			name: "vector version iterate",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewVersionStore(shared).IterateAll(func(uint64, VectorVersion) bool { return true })
			},
		},
		{
			name: "posting map get",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewPostingMapStore(shared, postingMapBucketPrefixV2).Get(ctx, 7)
				return err
			},
		},
		{
			name: "posting map set",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingMapStore(shared, postingMapBucketPrefixV2).Set(ctx, 7, PackedPostingMetadata{})
			},
		},
		{
			name: "posting map delete",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingMapStore(shared, postingMapBucketPrefixV2).Delete(ctx, 7)
			},
		},
		{
			name: "posting map iterate",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingMapStore(shared, postingMapBucketPrefixV2).
					Iter(ctx, func(uint64, PackedPostingMetadata) error { return nil })
			},
		},
		{
			name: "posting size get",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewPostingSizesStore(shared, postingSizesBucketPrefix).Get(ctx, 7)
				return err
			},
		},
		{
			name: "posting size set",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingSizesStore(shared, postingSizesBucketPrefix).Set(ctx, 7, 3)
			},
		},
		{
			name: "posting size iterate",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewPostingSizesStore(shared, postingSizesBucketPrefix).
					Iter(ctx, func(uint64, uint32) error { return nil })
			},
		},
		{
			name: "index metadata get dimensions",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewIndexMetadataStore(shared).GetDimensions()
				return err
			},
		},
		{
			name: "index metadata set dimensions",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewIndexMetadataStore(shared).SetDimensions(64)
			},
		},
		{
			name: "id sequence load",
			op: func(shared bucketRef, _ *PostingStore) error {
				_, err := NewBucketStore(shared).Load()
				return err
			},
		},
		{
			name: "id sequence store",
			op: func(shared bucketRef, _ *PostingStore) error {
				return NewBucketStore(shared).Store(42)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, shared, postings := newStores(t)
			require.NoError(t, store.Shutdown(ctx))

			require.ErrorIs(t, test.op(shared, postings), lsmkv.ErrBucketNotFound)
		})
	}
}

// A warm cache must not paper over a torn-down bucket. The version read backs
// a subsequent postings read, so answering from cache while the store no
// longer holds the bucket makes the same call succeed or fail depending only
// on what happens to be cached.
func TestPostingVersionsGetOnTornDownStoreWithWarmCache(t *testing.T) {
	ctx := context.Background()

	store := testinghelpers.NewDummyStore(t)
	cfg := StoreConfig{MakeBucketOptions: lsmkv.MakeNoopBucketOptions}
	shared, err := NewSharedBucket(store, "torn", cfg)
	require.NoError(t, err)

	versions := NewPostingVersionsStore(shared)
	// Set populates the cache, so the Get below never reaches its loader.
	require.NoError(t, versions.Set(ctx, 7, 3))

	require.NoError(t, store.Shutdown(ctx))

	_, err = versions.Get(ctx, 7)
	require.ErrorIs(t, err, lsmkv.ErrBucketNotFound)
}

// Resolving a bucket by name is not enough: teardown deregisters the bucket
// and then frees its mmap'd segments, waiting only for pins taken via
// [lsmkv.Store.AcquireBucketForRead]. An operation holding an unpinned pointer
// reads through freed memory. acquire must pin, so a concurrent teardown
// blocks until the operation releases.
// A zero bucketRef has no store behind it, so acquiring through it would
// dereference nil. Using one is a wiring bug, but it has to surface as an
// error rather than take the process down — and not as ErrBucketNotFound,
// which the compaction callback deliberately swallows.
// awaitTeardownStarted blocks until the store has deregistered the bucket,
// which Store.Shutdown does before it drains read pins. The assertions that
// follow it would otherwise also hold when the shutdown goroutine had simply
// not been scheduled yet, and would stop pinning the regression.
func awaitTeardownStarted(t *testing.T, store *lsmkv.Store, name string) {
	t.Helper()

	require.Eventually(t, func() bool {
		return store.Bucket(name) == nil
	}, 10*time.Second, time.Millisecond,
		"store never deregistered bucket %q: shutdown did not start", name)
}

func TestZeroBucketRefAcquireReportsUninitialized(t *testing.T) {
	var ref bucketRef

	_, _, err := ref.acquire()
	require.ErrorIs(t, err, errUninitializedBucketRef)
	require.NotErrorIs(t, err, lsmkv.ErrBucketNotFound)
}

func TestBucketRefAcquirePinsAgainstShutdown(t *testing.T) {
	ctx := context.Background()

	store := testinghelpers.NewDummyStore(t)
	cfg := StoreConfig{MakeBucketOptions: lsmkv.MakeNoopBucketOptions}
	shared, err := NewSharedBucket(store, "pin", cfg)
	require.NoError(t, err)

	bucket, rawRelease, err := shared.acquire()
	require.NoError(t, err)
	require.NotNil(t, bucket)

	// Release exactly once on every exit path, or a parked drain wedges the test.
	var once sync.Once
	release := func() { once.Do(rawRelease) }
	defer release()

	var done atomic.Bool
	errCh := make(chan error, 1)
	go func() {
		errCh <- store.Shutdown(ctx)
		done.Store(true)
	}()

	awaitTeardownStarted(t, store, shared.name)

	// Teardown is now past the registry and into the drain. Give a shutdown
	// that is NOT held by a pin room to run to completion, so a missing pin
	// fails here instead of passing on timing.
	time.Sleep(100 * time.Millisecond)
	require.False(t, done.Load(),
		"store shutdown completed while an acquired bucket was still in use: the bucket was not pinned")

	release()

	select {
	case err := <-errCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("store shutdown did not complete after the pin was released")
	}
}

// The pin must span the whole operation, cursor iteration included: a cursor
// walks the segment list, so a teardown that frees segments mid-iteration is
// exactly the use-after-free the pin exists to prevent.
func TestHFreshIterationPinsBucketForItsWholeDuration(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name string
		seed func(t *testing.T, shared bucketRef)
		iter func(shared bucketRef, onEntry func()) error
	}{
		{
			name: "posting map iterate",
			seed: func(t *testing.T, shared bucketRef) {
				store := NewPostingMapStore(shared, postingMapBucketPrefixV2)
				for id := range uint64(3) {
					require.NoError(t, store.Set(ctx, id, NewPackedPostingMetadata([]uint64{id})))
				}
			},
			iter: func(shared bucketRef, onEntry func()) error {
				return NewPostingMapStore(shared, postingMapBucketPrefixV2).
					Iter(ctx, func(uint64, PackedPostingMetadata) error {
						onEntry()
						return nil
					})
			},
		},
		{
			name: "posting size iterate",
			seed: func(t *testing.T, shared bucketRef) {
				store := NewPostingSizesStore(shared, postingSizesBucketPrefix)
				for id := range uint64(3) {
					require.NoError(t, store.Set(ctx, id, 1))
				}
			},
			iter: func(shared bucketRef, onEntry func()) error {
				return NewPostingSizesStore(shared, postingSizesBucketPrefix).
					Iter(ctx, func(uint64, uint32) error {
						onEntry()
						return nil
					})
			},
		},
		{
			name: "vector version iterate",
			seed: func(t *testing.T, shared bucketRef) {
				store := NewVersionStore(shared)
				for id := range uint64(3) {
					require.NoError(t, store.Set(ctx, id, 1))
				}
			},
			iter: func(shared bucketRef, onEntry func()) error {
				return NewVersionStore(shared).IterateAll(func(uint64, VectorVersion) bool {
					onEntry()
					return true
				})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := testinghelpers.NewDummyStore(t)
			cfg := StoreConfig{MakeBucketOptions: lsmkv.MakeNoopBucketOptions}
			shared, err := NewSharedBucket(store, "pin", cfg)
			require.NoError(t, err)
			test.seed(t, shared)

			// Park the iteration inside its callback, mid-cursor.
			entered := make(chan struct{})
			unblock := make(chan struct{})
			var enteredOnce sync.Once
			iterErrCh := make(chan error, 1)
			go func() {
				iterErrCh <- test.iter(shared, func() {
					enteredOnce.Do(func() {
						close(entered)
						<-unblock
					})
				})
			}()

			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("iteration never reached its callback")
			}

			var done atomic.Bool
			shutdownErrCh := make(chan error, 1)
			go func() {
				shutdownErrCh <- store.Shutdown(ctx)
				done.Store(true)
			}()

			awaitTeardownStarted(t, store, shared.name)

			// As above: the drain has begun, so an unpinned shutdown gets to
			// finish within this window and trips the assertion below.
			time.Sleep(100 * time.Millisecond)
			shutdownRaced := done.Load()
			close(unblock)

			require.NoError(t, <-iterErrCh)
			select {
			case err := <-shutdownErrCh:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("store shutdown did not complete after iteration finished")
			}

			require.False(t, shutdownRaced,
				"store shutdown freed segments while a cursor was still iterating them")
		})
	}
}

// A teardown deregisters the objects bucket while queries are still in flight,
// and Store.Bucket then returns nil by design. Taking a view straight off that
// nil pointer dereferences it and takes the node down, so every path that
// needs the objects bucket has to report it missing instead.
func TestObjectsBucketViewReportsMissingBucket(t *testing.T) {
	ctx := context.Background()

	vectors, _ := testinghelpers.RandomVecs(64, 1, 32)
	index := newSearchTestIndex(t, vectors, nil)

	require.NoError(t, index.store.ShutdownBucket(ctx, helpers.ObjectsBucketLSM))

	_, _, err := index.objectsBucketView()
	require.ErrorIs(t, err, lsmkv.ErrBucketNotFound)
}

func TestSearchReportsMissingObjectsBucket(t *testing.T) {
	ctx := context.Background()

	vectors, queries := testinghelpers.RandomVecs(64, 1, 32)
	index := newSearchTestIndex(t, vectors, nil)

	require.NoError(t, index.store.ShutdownBucket(ctx, helpers.ObjectsBucketLSM))

	_, _, err := index.SearchByVector(ctx, queries[0], 10, nil, nil)
	require.ErrorIs(t, err, lsmkv.ErrBucketNotFound)
}

// A search fans MultiGet out over every selected centroid, so this is where
// per-access bucket pinning is felt: the pin is taken against a store-wide
// lock shared by every bucket on the shard. Run with -cpu to see it under
// concurrency, which is how it is actually reached.
func BenchmarkPostingStoreMultiGet(b *testing.B) {
	ctx := context.Background()

	const (
		postingCount    = 64
		vectorsPerPost  = 32
		vectorDimension = 8
	)

	store := testinghelpers.NewDummyStore(b)
	cfg := StoreConfig{MakeBucketOptions: lsmkv.MakeNoopBucketOptions}
	shared, err := NewSharedBucket(store, "bench", cfg)
	if err != nil {
		b.Fatal(err)
	}
	postings, err := NewPostingStore(store, shared, NewMetrics(nil, "n/a", "n/a"), "bench", cfg)
	if err != nil {
		b.Fatal(err)
	}

	ids := make([]uint64, 0, postingCount)
	for postingID := range uint64(postingCount) {
		var posting Posting
		for v := range uint64(vectorsPerPost) {
			posting = posting.AddVector(NewVector(postingID*vectorsPerPost+v, 1,
				make([]byte, vectorDimension)))
		}
		if err := postings.Put(ctx, postingID, posting); err != nil {
			b.Fatal(err)
		}
		ids = append(ids, postingID)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := postings.MultiGet(ctx, ids); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// The reads MultiGet has in flight are the budget of the query in its context,
// never more than the postings it reads, and one at a time without a budget.
func TestMultiGetWorkers(t *testing.T) {
	limiter := queryadmission.New(prometheus.NewRegistry(), queryadmission.Config{})
	admitted, release, err := limiter.Admit(t.Context(), concurrency.TimesGOMAXPROCS(2))
	require.NoError(t, err)
	defer release()
	granted := concurrency.BudgetFromCtx(admitted, 0)
	require.Positive(t, granted, "a query alone is granted a budget by the limiter")

	tests := []struct {
		name     string
		ctx      context.Context
		postings int
		want     int
	}{
		{name: "no budget, no postings", ctx: t.Context(), postings: 0, want: 0},
		{name: "no budget", ctx: t.Context(), postings: 50, want: 1},
		{name: "a budget of 1", ctx: concurrency.CtxWithBudget(t.Context(), 1), postings: 50, want: 1},
		{name: "a budget of 8", ctx: concurrency.CtxWithBudget(t.Context(), 8), postings: 50, want: 8},
		{name: "fewer postings than the budget", ctx: concurrency.CtxWithBudget(t.Context(), 8), postings: 3, want: 3},
		{name: "the budget the limiter grants", ctx: admitted, postings: 500, want: min(granted, 500)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, multiGetWorkers(tt.ctx, tt.postings))
		})
	}
}

// With several reads in flight MultiGet returns what it returns reading one
// posting after another: the same postings, in the order of their ids, and an
// empty one for an id with no posting.
func TestStoreMultiGetInParallel(t *testing.T) {
	ctx := t.Context()
	store := testinghelpers.NewDummyStore(t)
	s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	})
	require.NoError(t, err)

	// Postings of several sizes, with ids that are not in a row.
	const postings = 60
	for i := range postings {
		var posting Posting
		for v := range 1 + i%7 {
			posting = posting.AddVector(NewVector(uint64(1000*i+v), 1, []byte{byte(i), byte(v), 3, 4, 5, 6, 7, 8, 9, 10}))
		}
		require.NoError(t, s.Put(ctx, uint64(3*i), posting))
	}

	tests := []struct {
		name string
		ids  []uint64
	}{
		{name: "none"},
		{name: "one", ids: []uint64{9}},
		{name: "one that does not exist", ids: []uint64{10}},
		{name: "two", ids: []uint64{177, 0}},
		{name: "some, out of order, with gaps and one twice", ids: []uint64{30, 3, 1, 90, 30, 2, 174, 60, 5}},
		{name: "all of them and what lies between", ids: func() []uint64 {
			ids := make([]uint64, 0, 3*postings)
			for id := 3*postings - 1; id >= 0; id-- {
				ids = append(ids, uint64(id))
			}
			return ids
		}()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := s.MultiGet(ctx, tt.ids)
			require.NoError(t, err)
			require.Len(t, want, len(tt.ids))
			for _, budget := range []int{1, 2, 8, 64, 1000} {
				got, err := s.MultiGet(concurrency.CtxWithBudget(ctx, budget), tt.ids)
				require.NoError(t, err)
				require.Len(t, got, len(tt.ids))
				for i := range want {
					require.Equalf(t, len(want[i]), len(got[i]), "posting %d with a budget of %d", tt.ids[i], budget)
					for v := range want[i] {
						require.Equalf(t, []byte(want[i][v]), []byte(got[i][v]), "posting %d with a budget of %d",
							tt.ids[i], budget)
					}
				}
			}
		})
	}

	// A cancelled context stops the parallel read with its error.
	cancelled, cancel := context.WithCancel(concurrency.CtxWithBudget(ctx, 8))
	cancel()
	_, err = s.MultiGet(cancelled, []uint64{0, 3, 6, 9})
	require.ErrorIs(t, err, context.Canceled)
}

// Postings written while a parallel MultiGet reads them: every read returns
// either the posting as it was or as it is, never a torn one, which -race
// checks along with the reads themselves.
func TestStoreMultiGetInParallelWithWrites(t *testing.T) {
	ctx := t.Context()
	store := testinghelpers.NewDummyStore(t)
	s, err := NewPostingStoreTest(store, NewMetrics(nil, "n/a", "n/a"), "test_bucket", StoreConfig{
		MakeBucketOptions: lsmkv.MakeNoopBucketOptions,
	})
	require.NoError(t, err)

	const postings, vectors = 32, 4
	write := func(id uint64, round byte) error {
		var posting Posting
		for v := range vectors {
			posting = posting.AddVector(NewVector(uint64(100*id)+uint64(v), 1, []byte{round, round, round, round}))
		}
		return s.Put(ctx, id, posting)
	}
	ids := make([]uint64, postings)
	for i := range ids {
		ids[i] = uint64(i)
		require.NoError(t, write(ids[i], 0))
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := byte(1); ; round++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, id := range ids {
				if err := write(id, round); err != nil {
					t.Errorf("write posting %d: %v", id, err)
					return
				}
			}
		}
	}()
	for range 200 {
		got, err := s.MultiGet(concurrency.CtxWithBudget(ctx, 8), ids)
		require.NoError(t, err)
		require.Len(t, got, postings)
		for i, posting := range got {
			require.NotEmptyf(t, posting, "posting %d", ids[i])
		}
	}
	close(stop)
	wg.Wait()
}
