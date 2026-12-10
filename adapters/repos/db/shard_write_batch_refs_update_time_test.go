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
	"strconv"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

type updateTimeFixture struct {
	t         *testing.T
	ctx       context.Context
	s         *Shard
	className string
	id        strfmt.UUID
}

func newUpdateTimeFixture(t *testing.T, className string, indexTimestamps bool) *updateTimeFixture {
	t.Helper()
	ctx := testCtx()
	cfg := invertedConfig()
	cfg.IndexTimestamps = indexTimestamps
	class := &models.Class{
		Class:               className,
		InvertedIndexConfig: cfg,
		Properties: []*models.Property{
			{Name: "ref", DataType: []string{className}},
			{Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord},
		},
	}
	sl, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false)
	t.Cleanup(func() { _ = sl.Shutdown(ctx) })
	return &updateTimeFixture{
		t: t, ctx: ctx, s: concreteShard(t, sl), className: className,
		id: strfmt.UUID(uuid.NewString()),
	}
}

func (f *updateTimeFixture) put(ts int64, title string, vector []float32) {
	f.t.Helper()
	f.putID(f.id, ts, title, vector)
}

func (f *updateTimeFixture) putID(id strfmt.UUID, ts int64, title string, vector []float32) {
	f.t.Helper()
	require.NoError(f.t, f.s.PutObject(f.ctx, &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID: id, Class: f.className,
			CreationTimeUnix: 1, LastUpdateTimeUnix: ts,
			Properties: map[string]interface{}{"title": title},
		},
		Vector: vector,
	}))
}

func (f *updateTimeFixture) ref(ts int64) objects.BatchReference {
	return f.refFrom(f.id, ts)
}

func (f *updateTimeFixture) refFrom(source strfmt.UUID, ts int64) objects.BatchReference {
	return objects.BatchReference{
		From: &crossref.RefSource{
			Local: true, PeerName: "localhost", Class: schema.ClassName(f.className),
			Property: "ref", TargetID: source,
		},
		To:         &crossref.Ref{Local: true, PeerName: "localhost", Class: f.className, TargetID: strfmt.UUID(uuid.NewString())},
		UpdateTime: ts,
	}
}

func (f *updateTimeFixture) mergeRef(ts int64) {
	f.t.Helper()
	require.NoError(f.t, f.s.MergeObject(f.ctx, objects.MergeDocument{
		Class: f.className, ID: f.id, UpdateTime: ts,
		References: objects.BatchReferences{f.ref(0)},
	}))
}

func (f *updateTimeFixture) batchRefs(ts ...int64) {
	f.t.Helper()
	refs := make(objects.BatchReferences, len(ts))
	for i, v := range ts {
		refs[i] = f.ref(v)
	}
	for _, err := range f.s.AddReferencesBatch(f.ctx, refs) {
		require.NoError(f.t, err)
	}
}

func (f *updateTimeFixture) row() *storobj.Object {
	f.t.Helper()
	return f.rowOf(f.id)
}

func (f *updateTimeFixture) rowOf(id strfmt.UUID) *storobj.Object {
	f.t.Helper()
	idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
	require.NoError(f.t, err)
	b, err := f.s.store.Bucket(helpers.ObjectsBucketLSM).Get(idBytes)
	require.NoError(f.t, err)
	require.NotNil(f.t, b, "row missing")
	obj, err := storobj.FromBinaryDisk(b, f.className)
	require.NoError(f.t, err)
	return obj
}

func (f *updateTimeFixture) posting(ts int64) []uint64 {
	f.t.Helper()
	bucket := f.s.store.Bucket(helpers.BucketFromPropNameLSM(filters.InternalPropLastUpdateTimeUnix))
	require.NotNil(f.t, bucket)
	bm, release, err := bucket.RoaringSetGet(f.ctx, []byte(strconv.FormatInt(ts, 10)))
	require.NoError(f.t, err)
	defer release()
	return bm.ToArray()
}

func (f *updateTimeFixture) search(op filters.Operator, ts int64) int {
	f.t.Helper()
	found, _, err := f.s.ObjectSearch(f.ctx, 10, &filters.LocalFilter{Root: &filters.Clause{
		Operator: op,
		On:       &filters.Path{Class: schema.ClassName(f.className), Property: filters.InternalPropLastUpdateTimeUnix},
		Value:    &filters.Value{Value: strconv.FormatInt(ts, 10), Type: schema.DataTypeText},
	}}, nil, nil, nil, additional.Properties{}, nil)
	require.NoError(f.t, err)
	return len(found)
}

// expired sends the filter the object TTL sweep sends for deleteOn=_lastUpdateTimeUnix.
func (f *updateTimeFixture) expired(threshold int64) []strfmt.UUID {
	f.t.Helper()
	uuids, err := f.s.FindUUIDs(f.ctx, &filters.LocalFilter{Root: &filters.Clause{
		Operator: filters.OperatorLessThanEqual,
		On:       &filters.Path{Class: schema.ClassName(f.className), Property: filters.InternalPropLastUpdateTimeUnix},
		Value:    &filters.Value{Value: time.UnixMilli(threshold), Type: schema.DataTypeDate},
	}}, 0)
	require.NoError(f.t, err)
	return uuids
}

// requireOnlyAt asserts the row's update time is ts and that the object's docID
// is filed under ts and under none of the other times in all.
func (f *updateTimeFixture) requireOnlyAt(ts int64, all ...int64) {
	f.t.Helper()
	row := f.row()
	assert.Equal(f.t, ts, row.Object.LastUpdateTimeUnix, "row update time")
	for _, other := range all {
		if other == ts {
			assert.Equal(f.t, []uint64{row.DocID}, f.posting(other), "posting at %d", other)
		} else {
			assert.Empty(f.t, f.posting(other), "posting at %d", other)
		}
	}
	assert.Equal(f.t, 1, f.search(filters.OperatorEqual, ts), "== %d matches", ts)
	assert.Equal(f.t, 1, f.search(filters.OperatorGreaterThanEqual, ts), ">= %d matches", ts)
	assert.Equal(f.t, []strfmt.UUID{f.id}, f.expired(ts), "sweep <= %d matches", ts)
	assert.Empty(f.t, f.expired(ts-1), "sweep <= %d does not match", ts-1)
	for _, other := range all {
		if other != ts {
			assert.Equal(f.t, 0, f.search(filters.OperatorEqual, other), "== %d does not match", other)
		}
	}
}

func (f *updateTimeFixture) requireNowhere(all ...int64) {
	f.t.Helper()
	for _, ts := range all {
		assert.Empty(f.t, f.posting(ts), "posting at %d", ts)
		assert.Equal(f.t, 0, f.search(filters.OperatorEqual, ts), "== %d does not match", ts)
	}
	assert.Empty(f.t, f.expired(all[len(all)-1]), "sweep matches nothing")
}

// Times are 13 digits like real millisecond timestamps: the index orders keys
// as bytes, so mixed digit counts would not compare numerically.
func TestBatchReferenceLastUpdateTimePosting(t *testing.T) {
	const t0, t1, t2, t3 int64 = 1_700_000_000_000, 1_700_000_100_000, 1_700_000_200_000, 1_700_000_300_000
	vec := []float32{1, 2, 3}

	tests := []struct {
		name string
		run  func(t *testing.T, f *updateTimeFixture)
	}{
		{
			name: "control: single reference via MergeObject",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.mergeRef(t1)
				f.requireOnlyAt(t1, t0, t1)
			},
		},
		{
			name: "one batch reference",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.requireOnlyAt(t0, t0, t1)
				f.batchRefs(t1)
				f.requireOnlyAt(t1, t0, t1)
			},
		},
		{
			name: "two references in one call, same update time",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.batchRefs(t1, t1)
				f.requireOnlyAt(t1, t0, t1)
			},
		},
		{
			name: "two references in one call, increasing update times",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.batchRefs(t1, t2)
				f.requireOnlyAt(t2, t0, t1, t2)
			},
		},
		{
			name: "two references in one call, decreasing update times",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.batchRefs(t2, t1)
				f.requireOnlyAt(t1, t0, t1, t2)
			},
		},
		{
			name: "two successive batches",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.batchRefs(t1)
				f.batchRefs(t2)
				f.requireOnlyAt(t2, t0, t1, t2)
			},
		},
		{
			name: "batch reference then put keeping the docID",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				docID := f.row().DocID
				f.batchRefs(t1)
				f.put(t2, "b", vec)
				require.Equal(t, docID, f.row().DocID, "setup: docID preserved")
				f.requireOnlyAt(t2, t0, t1, t2)
			},
		},
		{
			name: "batch reference then put changing the docID",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				docID := f.row().DocID
				f.batchRefs(t1)
				f.put(t2, "b", []float32{3, 2, 1})
				require.NotEqual(t, docID, f.row().DocID, "setup: docID changed")
				f.requireOnlyAt(t2, t0, t1, t2)
				for _, ts := range []int64{t0, t1, t2} {
					assert.NotContains(t, f.posting(ts), docID, "old docID filed at %d", ts)
				}
			},
		},
		{
			name: "batch reference then delete",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				f.batchRefs(t1)
				require.NoError(t, f.s.DeleteObject(f.ctx, f.id, time.UnixMilli(t3)))
				f.requireNowhere(t0, t1, t2)
			},
		},
		{
			name: "posting already flushed to a segment",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				require.NoError(t, f.s.store.FlushMemtables(f.ctx))
				f.batchRefs(t1)
				f.requireOnlyAt(t1, t0, t1)
				require.NoError(t, f.s.store.FlushMemtables(f.ctx))
				f.requireOnlyAt(t1, t0, t1)
			},
		},
		{
			name: "one call with two objects and a missing object",
			run: func(t *testing.T, f *updateTimeFixture) {
				other := strfmt.UUID(uuid.NewString())
				f.put(t0, "a", vec)
				f.putID(other, t0, "b", vec)
				docIDs := []uint64{f.row().DocID, f.rowOf(other).DocID}

				errs := f.s.AddReferencesBatch(f.ctx, objects.BatchReferences{
					f.ref(t1),
					f.refFrom(strfmt.UUID(uuid.NewString()), t1),
					f.refFrom(other, t1),
				})
				require.Len(t, errs, 3)
				require.NoError(t, errs[0])
				require.Error(t, errs[1])
				require.NoError(t, errs[2])

				assert.Equal(t, t1, f.row().Object.LastUpdateTimeUnix)
				assert.Equal(t, t1, f.rowOf(other).Object.LastUpdateTimeUnix)
				assert.ElementsMatch(t, docIDs, f.posting(t1))
				assert.Empty(t, f.posting(t0))
			},
		},
		{
			name: "batch reference with the row's current update time",
			run: func(t *testing.T, f *updateTimeFixture) {
				f.put(t0, "a", vec)
				docID := f.row().DocID
				f.batchRefs(t0)
				assert.Equal(t, []uint64{docID}, f.posting(t0))
				f.requireOnlyAt(t0, t0, t1)
			},
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newUpdateTimeFixture(t, "RefTimePosting"+strconv.Itoa(i), true)
			tt.run(t, f)
		})
	}
}

func TestBatchReferenceWithoutIndexTimestamps(t *testing.T) {
	f := newUpdateTimeFixture(t, "RefTimeNoTimestamps", false)
	f.put(1_700_000_000_000, "a", []float32{1, 2, 3})
	f.batchRefs(1_700_000_100_000)

	assert.Equal(t, int64(1_700_000_100_000), f.row().Object.LastUpdateTimeUnix)
	assert.Nil(t, f.s.store.Bucket(helpers.BucketFromPropNameLSM(filters.InternalPropLastUpdateTimeUnix)))
}
