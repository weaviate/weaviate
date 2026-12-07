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

package sorter

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestQueryPlanner(t *testing.T) {
	type testCase struct {
		name                 string
		objectCount          int
		inMemtable           int // objects written after the flush
		matchCount           int
		nilBitmap            bool
		limit                int
		sort                 []filters.Sort
		shouldChooseInverted bool
		disabled             bool
		unsupportedType      bool
	}

	testCases := []testCase{
		{
			name:        "fewer matches than limit",
			objectCount: 1000,
			matchCount:  50,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"int"},
					Order: "asc",
				},
			},
			// with fewer than limit matches, we need to read every object from the
			// object store anyway. cheaper to sort using the object store
			shouldChooseInverted: false,
		},
		{
			name:        "high match ratio",
			objectCount: 1000,
			matchCount:  800,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"int"},
					Order: "asc",
				},
			},
			shouldChooseInverted: true,
		},
		{
			// class creation stores IndexFilterable explicitly true
			name:                 "high match ratio, explicitly filterable",
			objectCount:          1000,
			matchCount:           800,
			limit:                100,
			sort:                 sort1("date", "asc"),
			shouldChooseInverted: true,
		},
		{
			name:        "low match ratio, but high absolute count",
			objectCount: 10000,
			matchCount:  800,
			limit:       10,
			sort: []filters.Sort{
				{
					Path:  []string{"int"},
					Order: "asc",
				},
			},
			shouldChooseInverted: true,
		},
		{
			name:        "prop is not indexed",
			objectCount: 1000,
			matchCount:  800,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"int_not_indexed"},
					Order: "asc",
				},
			},
			shouldChooseInverted: false,
		},
		{
			name:        "prop is indexed, but missing",
			objectCount: 1000,
			matchCount:  800,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"int_corrupt_index"},
					Order: "asc",
				},
			},
			// possibly corrupt inverted index, fall back to objects bucket strategy
			shouldChooseInverted: false,
		},
		{
			name:                 "multiple sort args, first one eligible",
			objectCount:          1000,
			matchCount:           800,
			limit:                100,
			sort:                 sort2("int", "desc", "text", "asc"),
			shouldChooseInverted: true,
		},
		{
			name:                 "single sort arg, cheaper than objects bucket",
			objectCount:          50,
			matchCount:           14,
			limit:                10,
			sort:                 sort1("int", "asc"),
			shouldChooseInverted: true,
		},
		{
			// the same query, but reading the candidates from the objects bucket
			// tips it over
			name:                 "multiple sort args, candidate reads make it costlier than objects bucket",
			objectCount:          50,
			matchCount:           14,
			limit:                10,
			sort:                 sort2("int", "asc", "number", "asc"),
			shouldChooseInverted: false,
		},
		{
			// candidates past the full-scan share make the executor fall back anyway
			name:                 "unfiltered multiple sort args, limit near the object count",
			objectCount:          110,
			nilBitmap:            true,
			limit:                100,
			sort:                 sort2("int", "asc", "number", "asc"),
			shouldChooseInverted: false,
		},
		{
			// the full-scan share counts the memtable's objects too
			name:                 "unfiltered multiple sort args, limit within the share only with the memtable",
			objectCount:          1000,
			inMemtable:           500,
			nilBitmap:            true,
			limit:                250,
			sort:                 sort2("int", "asc", "number", "asc"),
			shouldChooseInverted: true,
		},
		{
			// an enable-filterable reindex creates the bucket empty before the schema flips
			name:                 "bucket present, but property not filterable",
			objectCount:          1000,
			matchCount:           800,
			limit:                100,
			sort:                 sort1("int_reindexing", "asc"),
			shouldChooseInverted: false,
		},
		{
			name:        "prop is not a supported type",
			objectCount: 1000,
			matchCount:  800,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"text"},
					Order: "asc",
				},
			},
			shouldChooseInverted: false,
			unsupportedType:      true,
		},
		{
			name:        "nil bitmap, i.e. unfiltered search",
			objectCount: 1000,
			nilBitmap:   true,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"int"},
					Order: "asc",
				},
			},
			shouldChooseInverted: true,
		},
		{
			name:        "nil bitmap, i.e. unfiltered search - unsupported prop",
			objectCount: 1000,
			nilBitmap:   true,
			limit:       100,
			sort: []filters.Sort{
				{
					Path:  []string{"text"},
					Order: "asc",
				},
			},
			shouldChooseInverted: false,
			unsupportedType:      true,
		},
		{
			name:        "high match ratio, but globally disabled",
			objectCount: 1000,
			matchCount:  800,
			limit:       100,
			disabled:    true,
			sort: []filters.Sort{
				{
					Path:  []string{"int"},
					Order: "asc",
				},
			},
			shouldChooseInverted: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				dirName   = t.TempDir()
				logger, _ = test.NewNullLogger()
				ctx       = helpers.InitSlowQueryDetails(context.Background())
			)
			store, err := lsmkv.New(dirName, dirName, logger, nil, nil,
				cyclemanager.NewCallbackGroupNoop(),
				cyclemanager.NewCallbackGroupNoop(),
				cyclemanager.NewCallbackGroupNoop())
			require.Nil(t, err)
			defer store.Shutdown(ctx)

			err = store.CreateOrLoadBucket(ctx, helpers.ObjectsBucketLSM, lsmkv.WithCalcCountNetAdditions(true), lsmkv.WithStrategy(lsmkv.StrategyReplace))
			require.Nil(t, err)

			objectsB := store.Bucket(helpers.ObjectsBucketLSM)
			for i := 0; i < tc.objectCount; i++ {
				objBytes, docID := createDummyObject(t, i)
				require.NoError(t, objectsB.Put([]byte(fmt.Sprintf("%08d", docID)), objBytes))
			}

			for _, propName := range []string{"int", "number", "date", "int_reindexing"} {
				err = store.CreateOrLoadBucket(ctx, helpers.BucketFromPropNameLSM(propName),
					lsmkv.WithStrategy(lsmkv.StrategyRoaringSet))
				require.Nil(t, err)
			}

			require.Nil(t, objectsB.FlushAndSwitch())
			for i := tc.objectCount; i < tc.objectCount+tc.inMemtable; i++ {
				objBytes, docID := createDummyObject(t, i)
				require.NoError(t, objectsB.Put([]byte(fmt.Sprintf("%08d", docID)), objBytes))
			}

			var bm helpers.AllowList
			if !tc.nilBitmap {
				bm = allowlistWithExactMatchCount(t, tc.matchCount)
			}
			var disabled *runtime.DynamicValue[bool]
			if tc.disabled {
				disabled = runtime.NewDynamicValue[bool](true)
			}
			qp := NewQueryPlanner(store, newDataTypesHelper(dummyClass()), disabled)
			shouldUseInverted := planSort(ctx, qp, bm, tc.limit, tc.sort)
			assert.Equal(t, tc.shouldChooseInverted, shouldUseInverted)
			plannerLog := fmt.Sprint(helpers.ExtractSlowQueryDetails(ctx)["sort_query_planner"])
			assert.Equal(t, !tc.unsupportedType, strings.Contains(plannerLog, "estimated costs"),
				"an unsupported type must skip the cost estimate: %s", plannerLog)
		})
	}
}

// planSort runs qp.Do with a sortIndexReader it closes before returning.
func planSort(ctx context.Context, qp *queryPlanner, ids helpers.AllowList, limit int, sort []filters.Sort) bool {
	reader := newSortIndexReader(ctx, qp.store, sort[0].Path[0])
	defer reader.Close()
	return qp.Do(ctx, ids, limit, sort, reader)
}

// sampleEmptyWalkIDs runs emptyWalkIDs on its own cursor over bucket.
func sampleEmptyWalkIDs(bucket *lsmkv.Bucket, ids helpers.AllowList, totalObjects int, desc bool) float64 {
	cursor := bucket.CursorRoaringSet()
	defer cursor.Close()
	return emptyWalkIDs(bucket.QuantileKeys(correlationSampleSlices), cursor, ids, totalObjects, desc)
}

func allowlistWithExactMatchCount(t *testing.T, count int) helpers.AllowList {
	ids := make([]uint64, 0, count)
	for i := 0; i < count; i++ {
		ids = append(ids, uint64(i))
	}
	return helpers.NewAllowList(ids...)
}

func TestQueryPlannerSampledMatchPositions(t *testing.T) {
	const objectCount = 2000
	idsWhere := func(keep func(i int) bool) helpers.AllowList {
		var ids []uint64
		for i := 0; i < objectCount; i++ {
			if keep(i) {
				ids = append(ids, uint64(i))
			}
		}
		return helpers.NewAllowList(ids...)
	}
	// each set holds 4% of the objects, at the top or bottom of the index or
	// every 25th
	top := idsWhere(func(i int) bool { return i >= objectCount-80 })
	bottom := idsWhere(func(i int) bool { return i < 80 })
	spread := idsWhere(func(i int) bool { return i%25 == 0 })

	newestPerRow := idsWhere(func(i int) bool { return i%100 >= 96 })
	topThird := idsWhere(func(i int) bool { return i >= objectCount*2/3 })
	middle := idsWhere(func(i int) bool { return i >= objectCount/2 && i < objectCount/2+250 })
	newestPerRowUpperRows := idsWhere(func(i int) bool { return i >= objectCount*7/10 && i%100 >= 80 })
	midBand := idsWhere(func(i int) bool { return i >= 1200 && i < 1700 })
	keysetTail := idsWhere(func(i int) bool { return i >= objectCount*92/100 })

	tests := []struct {
		name                 string
		ids                  helpers.AllowList
		idsPerRow            int
		sort                 []filters.Sort
		limit                int // 0 means 10
		shouldChooseInverted bool
		skipsSampling        bool
	}{
		{
			name: "matches spread through the index", ids: spread, idsPerRow: 1,
			sort: sort1("int", "asc"), shouldChooseInverted: true,
		},
		{
			// the match ratio alone predicts a 250-entry walk
			name: "asc, matches at the far end of the walk", ids: top, idsPerRow: 1,
			sort: sort1("int", "asc"), shouldChooseInverted: false,
		},
		{
			name: "desc, matches at the far end of the walk", ids: bottom, idsPerRow: 1,
			sort: sort1("int", "desc"), shouldChooseInverted: false,
		},
		{
			name: "desc, matches at the start of the walk", ids: topThird, idsPerRow: 1,
			sort: sort1("int", "desc"), shouldChooseInverted: true,
		},
		{
			// a row's oldest IDs miss, so only a whole-row check sees its matches
			name: "matches only among the newest IDs of each row", ids: newestPerRow, idsPerRow: 100,
			sort: sort1("int", "asc"), shouldChooseInverted: true,
		},
		{
			// the lower rows' oldest IDs miss too, so only a whole-row check finds the IDs before the first match
			name: "matches only among the newest IDs of the upper rows", ids: newestPerRowUpperRows, idsPerRow: 100,
			sort: sort1("int", "asc"), shouldChooseInverted: false,
		},
		{
			// the sampled walk alone costs less than the objects bucket, its candidate reads tip it
			name: "two keys, candidate reads make the sampled walk costlier", ids: midBand, idsPerRow: 1,
			sort: sort2("int", "asc", "text", "asc"), limit: 250, shouldChooseInverted: false,
		},
		{
			// half of the 92% before the tail still costs more than looking up 8% of the objects
			name: "two keys, keyset tail of 8%", ids: keysetTail, idsPerRow: 1,
			sort: sort2("int", "asc", "text", "asc"), shouldChooseInverted: false,
		},
		{
			// the IDs sampled before the first match lengthen the walk, but not past the objects bucket
			name: "asc, matches halfway into the walk", ids: middle, idsPerRow: 1,
			sort: sort1("int", "asc"), shouldChooseInverted: true,
		},
		{
			// a walk over the whole index still beats reading a third of the objects
			name: "asc, many matches at the far end of the walk", ids: topThird, idsPerRow: 1,
			sort: sort1("int", "asc"), shouldChooseInverted: true, skipsSampling: true,
		},
	}

	stores := map[int]*lsmkv.Store{}
	var s *lsmSorter
	for _, idsPerRow := range []int{1, 100} {
		var store *lsmkv.Store
		s, store = newCandidateTestSorter(t)
		for _, r := range sortRows(objectCount, groupedRow(idsPerRow)) {
			putSortRow(t, store, r)
		}
		flushSortBuckets(t, store)
		stores[idsPerRow] = store
	}

	for _, tc := range tests {
		allowLists := map[string]helpers.AllowList{
			"bitmap allow list": tc.ids,
			"other allow list":  tc.ids.WrapOnWrite(),
		}
		for alName, ids := range allowLists {
			t.Run(tc.name+", "+alName, func(t *testing.T) {
				ctx := helpers.InitSlowQueryDetails(context.Background())
				qp := NewQueryPlanner(stores[tc.idsPerRow], s.dataTypesHelper, nil)
				limit := tc.limit
				if limit == 0 {
					limit = 10
				}
				shouldUseInverted := planSort(ctx, qp, ids, limit, tc.sort)
				assert.Equal(t, tc.shouldChooseInverted, shouldUseInverted)
				plannerLog := fmt.Sprint(helpers.ExtractSlowQueryDetails(ctx)["sort_query_planner"])
				assert.Equal(t, tc.skipsSampling, strings.Contains(plannerLog, "skipping sampling"), plannerLog)
			})
		}
	}

	t.Run("half the stretch before the first hit", func(t *testing.T) {
		bucket := stores[1].Bucket(helpers.BucketFromPropNameLSM("int"))
		assert.InDelta(t, objectCount*0.46, sampleEmptyWalkIDs(bucket, top, objectCount, false), objectCount*0.04)
		assert.Zero(t, sampleEmptyWalkIDs(bucket, bottom, objectCount, false))

		// a descending walk passes the hit slice's unsampled high end first
		qks := bucket.QuantileKeys(correlationSampleSlices)
		slice := float64(objectCount) / float64(len(qks)+1)
		cursor := bucket.CursorRoaringSet()
		_, row := cursor.Seek(qks[len(qks)-2])
		secondSlice := helpers.NewAllowList(row.ToArray()...)
		cursor.Close()
		assert.InDelta(t, slice/2, sampleEmptyWalkIDs(bucket, top, objectCount, true), 1e-6)
		assert.InDelta(t, slice, sampleEmptyWalkIDs(bucket, secondSlice, objectCount, true), 1e-6)
	})

	t.Run("no slice sampled a match", func(t *testing.T) {
		bucket := stores[1].Bucket(helpers.BucketFromPropNameLSM("int"))
		// each band sits above the lowest IDs of its slice, the only ones sampled
		descBand := idsWhere(func(i int) bool { return i >= 1938 && i < 1968 })
		ascBand := idsWhere(func(i int) bool { return i >= 35 && i < 60 })
		for _, band := range []struct {
			name string
			ids  helpers.AllowList
			desc bool
		}{{"desc", descBand, true}, {"asc", ascBand, false}} {
			emptyIDs := sampleEmptyWalkIDs(bucket, band.ids, objectCount, band.desc)
			assert.Equal(t, float64(objectCount)/2, emptyIDs, band.name)
		}
	})

	t.Run("matches between samples", func(t *testing.T) {
		const count = 6000
		_, store := newCandidateTestSorter(t)
		for _, r := range sortRows(count, groupedRow(1)) {
			putSortRow(t, store, r)
		}
		flushSortBuckets(t, store)
		// 140 matches in the next-to-last slice of ~188 values, above its sample
		bucket := store.Bucket(helpers.BucketFromPropNameLSM("int"))
		qks := bucket.QuantileKeys(correlationSampleSlices)
		cursor := bucket.CursorRoaringSet()
		var band []uint64
		i := 0
		for k, bm := cursor.Seek(qks[len(qks)-2]); k != nil && len(band) < 140; k, bm = cursor.Next() {
			if i >= correlationSampleIDs+8 {
				band = append(band, bm.ToArray()...)
			}
			i++
		}
		cursor.Close()
		require.Len(t, band, 140)
		ids := helpers.NewAllowList(band...)
		qp := NewQueryPlanner(store, s.dataTypesHelper, nil)

		useInverted := planSort(context.Background(), qp, ids, 10, sort1("int", "asc"))
		assert.False(t, useInverted, "an all-miss sample charges half the index")
	})

	t.Run("keyset tail rarer than the sample can see", func(t *testing.T) {
		const count = 20000
		_, store := newCandidateTestSorter(t)
		for _, r := range sortRows(count, groupedRow(1)) {
			putSortRow(t, store, r)
		}
		flushSortBuckets(t, store)
		var tail []uint64
		for i := count - 70; i < count; i++ {
			tail = append(tail, uint64(i))
		}
		qp := NewQueryPlanner(store, s.dataTypesHelper, nil)
		useInverted := planSort(context.Background(), qp, helpers.NewAllowList(tail...), 1,
			sort2("int", "asc", "text", "asc"))
		assert.False(t, useInverted, "a 0.35% tail is missed by every sample but sits at the walk's far end")
	})

	t.Run("slices smaller than a sample", func(t *testing.T) {
		const smallCount = 200
		_, store := newCandidateTestSorter(t)
		for _, r := range sortRows(smallCount, groupedRow(1)) {
			putSortRow(t, store, r)
		}
		flushSortBuckets(t, store)
		bucket := store.Bucket(helpers.BucketFromPropNameLSM("int"))
		// a sample running past its slice's end would find the matches a few slices early
		emptyIDs := sampleEmptyWalkIDs(bucket, helpers.NewAllowList(46, 47, 48), smallCount, false)
		assert.InDelta(t, 23, emptyIDs, 5)
	})
}
