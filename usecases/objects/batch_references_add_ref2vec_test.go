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

package objects

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/config"
)

const (
	r2vSrcA = strfmt.UUID("a0000000-0000-0000-0000-000000000001")
	r2vSrcB = strfmt.UUID("b0000000-0000-0000-0000-000000000002")
	r2vTgt1 = strfmt.UUID("c0000000-0000-0000-0000-000000000011")
	r2vTgt2 = strfmt.UUID("c0000000-0000-0000-0000-000000000012")
)

func r2vSchema(multiTenant bool) []*models.Class {
	var mt *models.MultiTenancyConfig
	if multiTenant {
		mt = &models.MultiTenancyConfig{Enabled: true}
	}
	return []*models.Class{
		{
			Class: "Article", VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer: config.VectorizerModuleNone, MultiTenancyConfig: mt,
			Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}},
		},
		{
			Class: "Paragraph", VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer: config.VectorizerModuleNone, MultiTenancyConfig: mt,
		},
		{
			Class: "Plain", VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer: config.VectorizerModuleNone,
			Properties: []*models.Property{{Name: "hasParagraphs", DataType: []string{"Paragraph"}}},
		},
	}
}

func r2vRef(class string, src, tgt strfmt.UUID, tenant string) *models.BatchReference {
	return &models.BatchReference{
		From:   strfmt.URI("weaviate://localhost/" + class + "/" + string(src) + "/hasParagraphs"),
		To:     strfmt.URI("weaviate://localhost/Paragraph/" + string(tgt)),
		Tenant: tenant,
	}
}

func TestBatchAddReferences_Ref2Vec(t *testing.T) {
	// The panic row kills the test binary where the environment disables recovery.
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")

	stored := []float32{1, 2, 3}
	computed := []float32{3, 5, 7}
	errBoom := errors.New("boom")
	clearVector := func(o *models.Object) { o.Vector = nil }
	removeCentroid := func(o *models.Object) { delete(o.Vectors, "centroid") }
	changeCentroid := func(o *models.Object) { o.Vectors["centroid"] = []float32{9, 9, 9} }

	type failure int
	const (
		none failure = iota
		parentRead
		parentMissing
		vectorCompute
		vectorComputePanic
		mergeWrite
		putWrite
	)

	tests := []struct {
		name        string
		multiTenant bool
		refs        []*models.BatchReference
		storedVec   []float32
		storedVecs  models.Vectors
		// storedTime is the update time of the object read, 1 if unset.
		storedTime int64
		// recompute replaces the default computation, which sets the legacy vector to computed.
		recompute func(*models.Object)
		// fail is injected for source A only; source B always succeeds.
		fail failure
		repl *additional.ReplicationProperties

		wantReads  map[strfmt.UUID]int
		wantMerges map[strfmt.UUID]int
		wantPuts   map[strfmt.UUID]int
		wantTenant string
		// wantPutVectors is the named vectors every put must carry.
		wantPutVectors models.Vectors
		// wantMergeVectors is the named vectors every merge must carry.
		wantMergeVectors models.Vectors
		// wantErrIdx refs must carry an "update ref vector" error,
		// wantInvalidIdx refs keep a validation error, all others are error free.
		wantErrIdx     []int
		wantInvalidIdx []int
	}{
		{
			name: "two references from one source",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
			},
			storedVec: stored,
			repl:      &additional.ReplicationProperties{ConsistencyLevel: "ALL"},
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name:      "object read was updated in the current millisecond",
			refs:      []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVec: stored, storedTime: fakeTimeSource{}.Now(),
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name: "two different sources",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcB, r2vTgt2, ""),
			},
			storedVec: stored,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
		},
		{
			name:      "class not using ref2vec",
			refs:      []*models.BatchReference{r2vRef("Plain", r2vSrcA, r2vTgt1, "")},
			storedVec: stored,
		},
		{
			name: "invalid beacon is not recomputed and keeps its error",
			refs: []*models.BatchReference{
				{From: "not a beacon", To: strfmt.URI("weaviate://localhost/Paragraph/" + string(r2vTgt1))},
				r2vRef("Article", r2vSrcA, r2vTgt1, ""),
			},
			storedVec: stored,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1},
			wantInvalidIdx: []int{0},
		},
		{
			name: "source with only failed references is not read",
			refs: []*models.BatchReference{
				{From: strfmt.URI("weaviate://localhost/Article/" + string(r2vSrcA) + "/hasParagraphs"), To: "garbage"},
			},
			storedVec:      stored,
			wantInvalidIdx: []int{0},
		},
		{
			name:      "computed vector equals stored one",
			refs:      []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVec: computed,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name: "parent read fails",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
				r2vRef("Article", r2vSrcB, r2vTgt1, ""),
			},
			storedVec: stored, fail: parentRead,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantMerges: map[strfmt.UUID]int{r2vSrcB: 1},
			wantErrIdx: []int{0, 1},
		},
		{
			name:      "parent not found",
			refs:      []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVec: stored, fail: parentMissing,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1},
			wantErrIdx: []int{0},
		},
		{
			name: "vector computation fails",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
				r2vRef("Article", r2vSrcB, r2vTgt1, ""),
			},
			storedVec: stored, fail: vectorCompute,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantMerges: map[strfmt.UUID]int{r2vSrcB: 1},
			wantErrIdx: []int{0, 1},
		},
		{
			name: "vector computation panics",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
				r2vRef("Article", r2vSrcB, r2vTgt1, ""),
			},
			storedVec: stored, fail: vectorComputePanic,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantMerges: map[strfmt.UUID]int{r2vSrcB: 1},
			wantErrIdx: []int{0, 1},
		},
		{
			name: "merge fails",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
				r2vRef("Article", r2vSrcB, r2vTgt1, ""),
			},
			storedVec: stored, fail: mergeWrite,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantMerges: map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantErrIdx: []int{0, 1},
		},
		{
			name:        "multi-tenant source",
			multiTenant: true,
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, "t1"), r2vRef("Article", r2vSrcA, r2vTgt2, "t1"),
			},
			storedVec: stored, wantTenant: "t1",
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name: "legacy vector cleared",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
			},
			storedVec: stored, recompute: clearVector,
			repl:      &additional.ReplicationProperties{ConsistencyLevel: "ALL"},
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantPuts: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name:       "sole named centroid removed",
			refs:       []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVecs: models.Vectors{"centroid": stored}, recompute: removeCentroid,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantPuts: map[strfmt.UUID]int{r2vSrcA: 1},
		},
		{
			name:       "named centroid removed while another stays",
			refs:       []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVecs: models.Vectors{"centroid": stored, "own": []float32{7, 8, 9}}, recompute: removeCentroid,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantPuts: map[strfmt.UUID]int{r2vSrcA: 1},
			wantPutVectors: models.Vectors{"own": []float32{7, 8, 9}},
		},
		{
			name:       "named centroid changed with another named vector",
			refs:       []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "")},
			storedVecs: models.Vectors{"centroid": stored, "own": []float32{7, 8, 9}}, recompute: changeCentroid,
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantMerges: map[strfmt.UUID]int{r2vSrcA: 1},
			wantMergeVectors: models.Vectors{"centroid": []float32{9, 9, 9}, "own": []float32{7, 8, 9}},
		},
		{
			name: "put fails",
			refs: []*models.BatchReference{
				r2vRef("Article", r2vSrcA, r2vTgt1, ""), r2vRef("Article", r2vSrcA, r2vTgt2, ""),
				r2vRef("Article", r2vSrcB, r2vTgt1, ""),
			},
			storedVec: stored, recompute: clearVector, fail: putWrite,
			wantReads:  map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantPuts:   map[strfmt.UUID]int{r2vSrcA: 1, r2vSrcB: 1},
			wantErrIdx: []int{0, 1},
		},
		{
			name:        "multi-tenant source with cleared vector",
			multiTenant: true,
			refs:        []*models.BatchReference{r2vRef("Article", r2vSrcA, r2vTgt1, "t1")},
			storedVec:   stored, recompute: clearVector, wantTenant: "t1",
			wantReads: map[strfmt.UUID]int{r2vSrcA: 1}, wantPuts: map[strfmt.UUID]int{r2vSrcA: 1},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, b, repo, mp, _ := newNSManagers(t, r2vSchema(tc.multiTenant), false)
			b.timeSource = fakeTimeSource{}
			storedTime := tc.storedTime
			if storedTime == 0 {
				storedTime = 1
			}
			mp.On("UsingRef2Vec", "Article").Return(true)
			mp.On("UsingRef2Vec", mock.Anything).Return(false)

			repo.On("AddBatchReferences", mock.Anything).Return(nil)
			repo.On("Exists", mock.Anything, mock.Anything).Return(true, nil)

			readArgs := func(src strfmt.UUID) []any {
				return []any{"Article", src, search.SelectProperties{}, additional.Properties{}, tc.wantTenant}
			}
			switch tc.fail {
			case parentRead:
				repo.On("Object", readArgs(r2vSrcA)...).Return(nil, errBoom)
			case parentMissing:
				repo.On("Object", readArgs(r2vSrcA)...).Return(nil, nil)
			case none, vectorCompute, vectorComputePanic, mergeWrite, putWrite:
			}
			for _, src := range []strfmt.UUID{r2vSrcA, r2vSrcB} {
				repo.On("Object", readArgs(src)...).Return(
					&search.Result{
						ID: src, ClassName: "Article", Vector: slices.Clone(tc.storedVec),
						Vectors: maps.Clone(tc.storedVecs), Updated: storedTime,
					}, nil)
			}

			isA := mock.MatchedBy(func(o *models.Object) bool { return o.ID == r2vSrcA })
			if tc.fail == vectorCompute {
				mp.On("UpdateVector", isA, mock.AnythingOfType(FindObjectFn)).Return(nil, errBoom)
			}
			if tc.fail == vectorComputePanic {
				mp.On("UpdateVector", isA, mock.AnythingOfType(FindObjectFn)).
					Return(func(*models.Object) { panic("boom") }, nil)
			}
			if tc.recompute != nil {
				mp.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(tc.recompute, nil)
			}
			mp.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(computed, nil)

			if tc.fail == putWrite {
				repo.On("PutObject", isA, mock.Anything).Return(errBoom)
			}
			repo.On("PutObject", mock.Anything, mock.Anything).Return(nil)

			if tc.fail == mergeWrite {
				repo.On("Merge", mock.MatchedBy(func(m MergeDocument) bool { return m.ID == r2vSrcA })).Return(errBoom)
			}
			repo.On("Merge", mock.Anything).Return(nil)

			res, err := b.AddReferences(context.Background(), nil, tc.refs, tc.repl)
			require.NoError(t, err)
			require.Len(t, res, len(tc.refs))

			for i := range tc.refs {
				switch {
				case slices.Contains(tc.wantInvalidIdx, i):
					require.Error(t, res[i].Err)
					assert.NotContains(t, res[i].Err.Error(), "update ref vector")
				case slices.Contains(tc.wantErrIdx, i):
					require.Error(t, res[i].Err, "ref %d", i)
					assert.Contains(t, res[i].Err.Error(), "update ref vector")
				default:
					assert.NoError(t, res[i].Err, "ref %d", i)
				}
			}

			reads := map[strfmt.UUID]int{}
			for _, c := range repo.Calls {
				if c.Method == "Object" && c.Arguments.String(0) == "Article" {
					reads[c.Arguments.Get(1).(strfmt.UUID)]++
				}
			}
			merges := map[strfmt.UUID]int{}
			for _, m := range repo.CapturedMerges {
				merges[m.doc.ID]++
				assert.Equal(t, "Article", m.doc.Class)
				if tc.storedTime == 0 {
					assert.Equal(t, fakeTimeSource{}.Now(), m.doc.UpdateTime)
				} else {
					assert.Equal(t, tc.storedTime+1, m.doc.UpdateTime, "one past the time read")
				}
				if tc.recompute == nil {
					assert.Equal(t, computed, m.doc.Vector)
				} else {
					assert.Nil(t, m.doc.Vector)
				}
				assert.Equal(t, tc.wantMergeVectors, m.doc.Vectors)
				assert.Nil(t, m.doc.References)
				assert.Nil(t, m.doc.PrimitiveSchema)
				assert.Equal(t, tc.wantTenant, m.tenant)
				assert.Equal(t, tc.repl, m.repl)
			}
			puts := map[strfmt.UUID]int{}
			for _, p := range repo.CapturedPuts {
				puts[p.object.ID]++
				assert.Equal(t, "Article", p.object.Class)
				assert.Equal(t, tc.wantTenant, p.object.Tenant)
				assert.Equal(t, storedTime+1, p.object.LastUpdateTimeUnix, "one past the time read")
				assert.Empty(t, p.vector)
				assert.Empty(t, p.object.Vector)
				assert.Equal(t, tc.repl, p.repl)
				assert.Len(t, p.vectors, len(tc.wantPutVectors))
				for name, vec := range tc.wantPutVectors {
					assert.Equal(t, vec, models.Vector(p.vectors[name]), name)
				}
				assert.NotContains(t, p.vectors, "centroid")
			}
			computations := 0
			for _, c := range mp.Calls {
				if c.Method == "UpdateVector" {
					computations++
				}
			}
			wantComputations := 0
			for src, n := range tc.wantReads {
				if src != r2vSrcA || (tc.fail != parentRead && tc.fail != parentMissing) {
					wantComputations += n
				}
			}
			for _, src := range []strfmt.UUID{r2vSrcA, r2vSrcB} {
				assert.Equal(t, tc.wantReads[src], reads[src], "reads of %s", src)
				assert.Equal(t, tc.wantMerges[src], merges[src], "merges of %s", src)
				assert.Equal(t, tc.wantPuts[src], puts[src], "puts of %s", src)
			}
			assert.Equal(t, wantComputations, computations)
		})
	}
}

func TestRefVectorRemoved(t *testing.T) {
	tests := []struct {
		name        string
		prevVector  []float32
		prevVectors models.Vectors
		vector      []float32
		vectors     models.Vectors
		want        bool
	}{
		{name: "nil to nil"},
		{name: "vector to nil", prevVector: []float32{1}, want: true},
		{name: "vector to empty", prevVector: []float32{1}, vector: []float32{}, want: true},
		{name: "vector to other vector", prevVector: []float32{1}, vector: []float32{2}},
		{name: "nil to vector", vector: []float32{2}},
		{
			name:        "named key removed",
			prevVectors: models.Vectors{"a": []float32{1}, "b": []float32{2}}, vectors: models.Vectors{"a": []float32{1}}, want: true,
		},
		{name: "sole named key removed", prevVectors: models.Vectors{"a": []float32{1}}, want: true},
		{name: "named key added", prevVectors: models.Vectors{"a": []float32{1}}, vectors: models.Vectors{"a": []float32{1}, "b": []float32{2}}},
		{name: "named value changed", prevVectors: models.Vectors{"a": []float32{1}}, vectors: models.Vectors{"a": []float32{2}}},
		{name: "both empty", prevVectors: models.Vectors{}, vectors: models.Vectors{}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			obj := &models.Object{Vector: tc.vector, Vectors: tc.vectors}
			assert.Equal(t, tc.want, refVectorRemoved(tc.prevVector, tc.prevVectors, obj))
		})
	}
}
