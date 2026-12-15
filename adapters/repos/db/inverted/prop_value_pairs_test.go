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

package inverted

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	invnested "github.com/weaviate/weaviate/adapters/repos/db/inverted/nested"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/filters"
	filnested "github.com/weaviate/weaviate/entities/filters/nested"
	"github.com/weaviate/weaviate/entities/models"
)

// Pins a merge panic returning an empty result as success and blocking the senders of the bitmaps after it.
func TestStartMerge_PanicFailsMergeAndKeepsReceiving(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	logger, _ := test.NewNullLogger()
	const maxN = 32
	dbmCh := make(chan *docBitmap, maxN)
	wait := startMerge(maxN, filters.OperatorAnd, dbmCh, 1, logger)

	released := map[string]int{}
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		dbmCh <- countedDocBitmap(released, "first")
		dbmCh <- panicsMergeDocBitmap(released, "panics")
		for range 4 * maxN {
			dbm := newDocBitmap()
			dbmCh <- &dbm
		}
		close(dbmCh)
	}()

	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "sender blocked on dbmCh after the merge panicked")
	}

	result, err := wait(nil)
	require.ErrorContains(t, err, "panic")
	assert.Nil(t, result)
}

// Pins a failed nested AND/OR returning the merged bitmap unreleased, or the merge panic instead of its error.
func TestStartMerge_WaitJoinsResolveError(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	logger, _ := test.NewNullLogger()
	resolveErr := errors.New("child failed")

	testCases := []struct {
		name         string
		mergePanics  bool
		resolveErr   error
		wantErr      string
		wantReleased bool
	}{
		{name: "both succeed", wantReleased: false},
		{name: "resolve error releases the merged bitmap", resolveErr: resolveErr, wantErr: "child failed", wantReleased: true},
		{name: "resolve error outranks a merge panic", mergePanics: true, resolveErr: resolveErr, wantErr: "child failed"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbmCh := make(chan *docBitmap, 2)
			wait := startMerge(32, filters.OperatorAnd, dbmCh, 1, logger)

			released := map[string]int{}
			dbmCh <- countedDocBitmap(released, "first")
			if tc.mergePanics {
				dbmCh <- panicsMergeDocBitmap(released, "panics")
			}
			close(dbmCh)

			result, err := wait(tc.resolveErr)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, result)
			}
			if !tc.mergePanics {
				assert.Equal(t, tc.wantReleased, released["first"] == 1)
			}
		})
	}
}

// Pins a merge panic releasing an operand sroar workers may still use, or leaving a bitmap outside that merge unreleased.
func TestStartMerge_PanicReleasesOnlyBitmapsOutsideTheMerge(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	logger, _ := test.NewNullLogger()

	testCases := []struct {
		name         string
		maxN         int
		order        []string // "P" panics the AND merge
		wantReleased map[string]int
	}{
		{
			name: "first merge, operands swapped", maxN: 32, order: []string{"X", "P"},
			wantReleased: map[string]int{"X": 0, "P": 0},
		},
		{
			name: "first merge, operands not swapped", maxN: 32, order: []string{"P", "X"},
			wantReleased: map[string]int{"X": 0, "P": 0},
		},
		{
			name: "mid-batch, with an unmerged bitmap after it", maxN: 32, order: []string{"X", "Y", "P", "Z"},
			wantReleased: map[string]int{"X": 0, "Y": 1, "P": 0, "Z": 1}, // X is the accumulator
		},
		{
			name: "after a full batch, with a bitmap still in the channel", maxN: 2, order: []string{"X", "Y", "P", "Z"},
			wantReleased: map[string]int{"X": 0, "Y": 1, "P": 0, "Z": 1},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbmCh := make(chan *docBitmap, len(tc.order))
			wait := startMerge(tc.maxN, filters.OperatorAnd, dbmCh, 1, logger)

			released := map[string]int{}
			for _, name := range tc.order {
				if name == "P" {
					dbmCh <- panicsMergeDocBitmap(released, name)
				} else {
					dbmCh <- countedDocBitmap(released, name)
				}
			}
			close(dbmCh)

			result, err := wait(nil)
			require.ErrorContains(t, err, "panic")
			assert.Nil(t, result)
			for name, want := range tc.wantReleased {
				assert.Equal(t, want, released[name], "releases of %s", name)
			}
		})
	}
}

// Pins a successful merge releasing the bitmap it returns.
func TestStartMerge_SuccessReleasesAllButResult(t *testing.T) {
	logger, _ := test.NewNullLogger()
	dbmCh := make(chan *docBitmap, 3)
	wait := startMerge(32, filters.OperatorOr, dbmCh, 1, logger)

	released := map[string]int{}
	byName := map[string]*docBitmap{}
	for _, name := range []string{"X", "Y", "Z"} {
		byName[name] = countedDocBitmap(released, name)
		dbmCh <- byName[name]
	}
	close(dbmCh)

	result, err := wait(nil)
	require.NoError(t, err)
	for name, dbm := range byName {
		want := 1
		if dbm == result {
			want = 0
		}
		assert.Equal(t, want, released[name], "releases of %s", name)
	}
}

// Pins a panicking merge releasing an operand, which callers holding both then release again.
func TestMergeBitmapsAndOrWithDenyList_PanicReleasesNeither(t *testing.T) {
	testCases := []struct {
		name          string
		panicsAsFirst bool
	}{
		{name: "operands swapped", panicsAsFirst: false},
		{name: "operands not swapped", panicsAsFirst: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			released := map[string]int{}
			a, b := countedDocBitmap(released, "X"), panicsMergeDocBitmap(released, "P")
			if tc.panicsAsFirst {
				a, b = b, a
			}

			require.Panics(t, func() { mergeBitmapsAndOrWithDenyList(a, b, filters.OperatorAnd, 1) })
			assert.Empty(t, released)
		})
	}
}

// Pins restrictByNestedIdx releasing an operand of a panicked merge, which sroar workers may still use.
func TestRestrictByNestedIdx_MergePanicReleasesNeither(t *testing.T) {
	ctx := context.Background()
	store, pool := newPooledRoaringSetStore(t)
	bucketName := helpers.BucketNestedMetaFromPropNameLSM("cars")
	require.NoError(t, store.CreateOrLoadBucket(ctx, bucketName,
		lsmkv.WithStrategy(lsmkv.StrategyRoaringSet), lsmkv.WithBitmapBufPool(pool)))
	require.NoError(t, store.Bucket(bucketName).RoaringSetAddList(invnested.IdxKey("", 0), []uint64{1, 2, 3}))
	require.NoError(t, store.Bucket(bucketName).FlushAndSwitch()) // segment reads lease from the pool

	logger, _ := test.NewNullLogger()
	pv := &propValuePair{prop: "cars"}
	pv.nested.arrayIndices = []filnested.ArrayIndex{{RelPath: "", Index: 0}}
	released := map[string]int{}

	require.Panics(t, func() {
		_, _ = pv.restrictByNestedIdx(ctx, &Searcher{store: store, logger: logger}, panicsMergeDocBitmap(released, "positions"))
	})
	assert.Zero(t, released["positions"], "accumulator released")
	assert.Equal(t, int64(1), pool.Outstanding(), "index bitmap released")
}

// Pins a child panicking on the resolving goroutine escaping as a panic, leaking the merge goroutine or the merged bitmap.
func TestResolveDocIDsAndOr_SequentialChildPanicFailsFilter(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	store, pool := newPooledRoaringSetStore(t)
	bucketName := helpers.BucketFromPropNameLSM("name")
	require.NoError(t, store.CreateOrLoadBucket(ctx, bucketName,
		lsmkv.WithStrategy(lsmkv.StrategyRoaringSet), lsmkv.WithBitmapBufPool(pool)))
	require.NoError(t, store.Bucket(bucketName).RoaringSetAddList([]byte("a"), []uint64{1, 2, 3}))
	require.NoError(t, store.Bucket(bucketName).FlushAndSwitch()) // segment reads lease from the pool

	s := &Searcher{store: store, logger: logger}
	class := &models.Class{Class: "C", InvertedIndexConfig: &models.InvertedIndexConfig{}}
	good := &propValuePair{operator: filters.OperatorEqual, prop: "name", value: []byte("a"), hasFilterableIndex: true, Class: class}
	panicking := &propValuePair{operator: filters.OperatorEqual, prop: "name" + filters.InternalPropertyLength} // nil Class

	testCases := []struct {
		name     string
		children []*propValuePair
	}{
		{name: "only child panics", children: []*propValuePair{panicking}},
		{name: "child panics after a sibling succeeded", children: []*propValuePair{good, panicking}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pv := &propValuePair{operator: filters.OperatorOr, children: tc.children}
			cctx := concurrency.CtxWithBudget(ctx, 1) // children resolve on the calling goroutine

			type outcome struct {
				result *docBitmap
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := pv.resolveDocIDsAndOr(cctx, s)
				done <- outcome{result, err}
			}()
			var got outcome
			select {
			case got = <-done:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "merge goroutine never finished after the child panicked")
			}

			require.ErrorContains(t, got.err, "panic occurred")
			assert.Nil(t, got.result)
			assert.Zero(t, pool.Outstanding(), "merged bitmap not released")
		})
	}
}

// Pins a failing child of a nested AND/OR returning the partial merge as success.
func TestResolveDocIDsAndOr_ChildErrorFailsFilter(t *testing.T) {
	logger, _ := test.NewNullLogger()
	errChild := &propValuePair{operator: filters.OperatorAnd} // no children, so resolving it errors
	pv := &propValuePair{operator: filters.OperatorOr, children: []*propValuePair{errChild, errChild}}
	ctx := concurrency.CtxWithBudget(context.Background(), 1)

	result, err := pv.resolveDocIDsAndOr(ctx, &Searcher{logger: logger})
	require.ErrorContains(t, err, "no children")
	assert.Nil(t, result)
}

// countedDocBitmap returns a non-empty allowlist whose releases are counted under name.
func countedDocBitmap(released map[string]int, name string) *docBitmap {
	return &docBitmap{docIDs: roaringset.NewBitmap(1, 2, 3), release: func() { released[name]++ }}
}

// panicsMergeDocBitmap returns a bitmap whose AND merge with a non-empty bitmap panics.
func panicsMergeDocBitmap(released map[string]int, name string) *docBitmap {
	return &docBitmap{release: func() { released[name]++ }}
}

// newPooledRoaringSetStore returns a store and a pool that tracks the buffers leased from it.
func newPooledRoaringSetStore(t *testing.T) (*lsmkv.Store, *roaringset.BitmapBufPoolTrackingForTests) {
	logger, _ := test.NewNullLogger()
	store, err := lsmkv.New(t.TempDir(), t.TempDir(), logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	t.Cleanup(func() { store.Shutdown(context.Background()) })
	return store, roaringset.NewBitmapBufPoolTrackingForTests()
}
