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
	stored := []float32{1, 2, 3}
	computed := []float32{3, 5, 7}
	errBoom := errors.New("boom")

	type failure int
	const (
		none failure = iota
		parentRead
		parentMissing
		vectorCompute
		mergeWrite
	)

	tests := []struct {
		name        string
		multiTenant bool
		refs        []*models.BatchReference
		storedVec   []float32
		// fail is injected for source A only; source B always succeeds.
		fail failure
		repl *additional.ReplicationProperties

		wantReads  map[strfmt.UUID]int
		wantMerges map[strfmt.UUID]int
		wantTenant string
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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, b, repo, mp, _ := newNSManagers(t, r2vSchema(tc.multiTenant), false)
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
			case none, vectorCompute, mergeWrite:
			}
			for _, src := range []strfmt.UUID{r2vSrcA, r2vSrcB} {
				repo.On("Object", readArgs(src)...).Return(
					&search.Result{ID: src, ClassName: "Article", Vector: slices.Clone(tc.storedVec)}, nil)
			}

			isA := mock.MatchedBy(func(o *models.Object) bool { return o.ID == r2vSrcA })
			if tc.fail == vectorCompute {
				mp.On("UpdateVector", isA, mock.AnythingOfType(FindObjectFn)).Return(nil, errBoom)
			}
			mp.On("UpdateVector", mock.Anything, mock.AnythingOfType(FindObjectFn)).Return(computed, nil)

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
				assert.NotZero(t, m.doc.UpdateTime)
				assert.Equal(t, computed, m.doc.Vector)
				assert.Nil(t, m.doc.References)
				assert.Nil(t, m.doc.PrimitiveSchema)
				assert.Equal(t, tc.wantTenant, m.tenant)
				assert.Equal(t, tc.repl, m.repl)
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
			}
			assert.Equal(t, wantComputations, computations)
		})
	}
}
