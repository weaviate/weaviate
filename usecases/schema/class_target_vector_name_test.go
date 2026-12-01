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

package schema

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex"
	"github.com/weaviate/weaviate/entities/versioned"
)

var targetVectorNameCases = []struct {
	name         string
	targetVector string
	valid        bool
}{
	{name: "path traversal", targetVector: "../../../../../../tmp/x"},
	{name: "slash", targetVector: "a/b"},
	{name: "backslash", targetVector: `a\b`},
	{name: "dot dot", targetVector: ".."},
	{name: "dot", targetVector: "a.b"},
	{name: "NUL", targetVector: "a\x00b"},
	{name: "trailing newline", targetVector: "abc\n"},
	{name: "leading digit", targetVector: "1vec"},
	{name: "dash", targetVector: "my-vec"},
	{name: "over max length", targetVector: "a" + strings.Repeat("b", schema.TargetVectorNameMaxLength)},
	{name: "empty", targetVector: ""},
	{name: "single underscore", targetVector: "_", valid: true},
	{name: "single letter", targetVector: "a", valid: true},
	{name: "mixed", targetVector: "Vec_2", valid: true},
	{name: "max length", targetVector: "a" + strings.Repeat("b", schema.TargetVectorNameMaxLength-1), valid: true},
}

func namedVectorConfig() models.VectorConfig {
	return models.VectorConfig{
		VectorIndexType: hnswT,
		Vectorizer:      map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
	}
}

func TestUpdateClass_TargetVectorNameOfAddedVector(t *testing.T) {
	const className = "Book"
	for _, tc := range targetVectorNameCases {
		t.Run(tc.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			stored := &models.Class{
				Class:             className,
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			fakeSchemaManager.On("ReadOnlyClass", className).Return(stored)
			fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).
				Return(map[string]versioned.Class{className: {Class: stored}}, nil)
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			updated := &models.Class{
				Class: className,
				VectorConfig: map[string]models.VectorConfig{
					"existing":      namedVectorConfig(),
					tc.targetVector: namedVectorConfig(),
				},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}

			err := handler.UpdateClass(context.Background(), nil, className, updated)
			if tc.valid {
				require.NoError(t, err)
				fakeSchemaManager.AssertCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
				return
			}
			require.ErrorContains(t, err, "target vector name")
			// Refused before the RAFT proposal: nothing can be persisted.
			fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
		})
	}
}

// A stored invalid name must not make its class impossible to update, nor
// let a second invalid name in.
func TestUpdateClass_StoredInvalidTargetVectorName(t *testing.T) {
	const (
		className = "Book"
		poisoned  = "../../../../../../tmp/x"
	)
	tests := []struct {
		name         string
		vectorConfig map[string]models.VectorConfig
		wantErr      bool
	}{
		{
			name:         "unrelated update keeps the stored name",
			vectorConfig: map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig()},
		},
		{
			name:         "adding a valid vector",
			vectorConfig: map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig(), "added": namedVectorConfig()},
		},
		{
			name:         "adding another invalid vector",
			vectorConfig: map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig(), "../y": namedVectorConfig()},
			wantErr:      true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			stored := &models.Class{
				Class:             className,
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			fakeSchemaManager.On("ReadOnlyClass", className).Return(stored)
			fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).
				Return(map[string]versioned.Class{className: {Class: stored}}, nil)
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			updated := &models.Class{
				Class:             className,
				Description:       "changed",
				VectorConfig:      tt.vectorConfig,
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}

			err := handler.UpdateClass(context.Background(), nil, className, updated)
			if tt.wantErr {
				require.ErrorContains(t, err, `"../y"`)
				fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
				return
			}
			require.NoError(t, err)
			fakeSchemaManager.AssertCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
		})
	}
}

// HFresh derives longer file names from the vector name than the other index
// types, so a name within the general limit can still be too long for it.
func TestAddClass_TargetVectorNameTooLongForIndexType(t *testing.T) {
	for _, tc := range []struct {
		indexType string
		nameLen   int
		valid     bool
	}{
		{indexType: vectorindex.VectorIndexTypeHFresh, nameLen: 221},
		{indexType: vectorindex.VectorIndexTypeHFresh, nameLen: schema.TargetVectorNameMaxLength},
		{indexType: vectorindex.VectorIndexTypeHNSW, nameLen: schema.TargetVectorNameMaxLength, valid: true},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.indexType, tc.nameLen), func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil).Maybe()
			fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return(nil).Maybe()

			cfg := namedVectorConfig()
			cfg.VectorIndexType = tc.indexType
			class := &models.Class{
				Class:             "Book",
				VectorConfig:      map[string]models.VectorConfig{"a" + strings.Repeat("b", tc.nameLen-1): cfg},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			_, _, err := handler.AddClass(context.Background(), nil, class)
			if tc.valid {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "should not be longer than 220 characters")
			fakeSchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
		})
	}
}

// Create and backup restore must refuse an invalid name in the schema
// handler itself, not only through the module provider.
func TestAddAndRestoreClass_TargetVectorName(t *testing.T) {
	for _, tc := range targetVectorNameCases {
		t.Run("add/"+tc.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil).Maybe()
			fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return(nil).Maybe()

			class := &models.Class{
				Class:             "Book",
				VectorConfig:      map[string]models.VectorConfig{tc.targetVector: namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			_, _, err := handler.AddClass(context.Background(), nil, class)
			if tc.valid {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "target vector name")
			fakeSchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
		})
		t.Run("restore/"+tc.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			fakeSchemaManager.On("RestoreClass", mock.Anything, mock.Anything).Return(nil).Maybe()
			fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return(nil).Maybe()

			schemaBytes, err := json.Marshal(&models.Class{
				Class:        "Book",
				VectorConfig: map[string]models.VectorConfig{tc.targetVector: namedVectorConfig()},
			})
			require.NoError(t, err)

			err = handler.RestoreClass(context.Background(),
				&backup.ClassDescriptor{Name: "Book", Schema: schemaBytes}, map[string]string{}, false, false)
			if tc.valid {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "target vector name")
			fakeSchemaManager.AssertNotCalled(t, "RestoreClass", mock.Anything, mock.Anything)
		})
	}
}

// A stored invalid name is only accepted when the leader still stores it: a
// lagging node must not re-introduce a name the leader already removed.
func TestUpdateClass_StoredInvalidTargetVectorNameConfirmedByLeader(t *testing.T) {
	const (
		className = "Book"
		poisoned  = "../../../../../../tmp/x"
	)
	tests := []struct {
		name         string
		leaderVecs   map[string]models.VectorConfig
		leaderErr    error
		wantRejected bool
	}{
		{
			name:       "leader still stores the name",
			leaderVecs: map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig()},
		},
		{
			name:         "leader no longer stores the name",
			leaderVecs:   map[string]models.VectorConfig{"existing": namedVectorConfig()},
			wantRejected: true,
		},
		{
			name:         "leader cannot be read",
			leaderErr:    errors.New("no leader"),
			wantRejected: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			stale := &models.Class{
				Class:             className,
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			fakeSchemaManager.On("ReadOnlyClass", className).Return(stale)
			if tt.leaderErr != nil {
				fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).Return(nil, tt.leaderErr)
			} else {
				leader := &models.Class{
					Class:             className,
					VectorConfig:      tt.leaderVecs,
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				}
				fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).
					Return(map[string]versioned.Class{className: {Class: leader}}, nil)
			}
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			updated := &models.Class{
				Class:             className,
				Description:       "changed",
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig(), poisoned: namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			// ReplaceClassInternal: UpdateClass's authz diff against the leader
			// would escalate on the removed name first.
			err := ReplaceClassInternal(handler, context.Background(), className, updated)
			if !tt.wantRejected {
				require.NoError(t, err)
				fakeSchemaManager.AssertCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
				return
			}
			require.Error(t, err)
			fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
		})
	}
}

// A stored name too long for its index files is kept only while the leader
// still stores it. A lagging node must not re-introduce one the leader removed.
func TestUpdateClass_StoredTooLongTargetVectorNameConfirmedByLeader(t *testing.T) {
	const className = "Book"
	long := strings.Repeat("a", 225)
	hfresh := models.VectorConfig{
		VectorIndexType: "hfresh",
		Vectorizer:      map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
	}
	tests := []struct {
		name         string
		leaderVecs   map[string]models.VectorConfig
		wantRejected bool
	}{
		{name: "leader still stores the name", leaderVecs: map[string]models.VectorConfig{"existing": namedVectorConfig(), long: hfresh}},
		{name: "leader no longer stores the name", leaderVecs: map[string]models.VectorConfig{"existing": namedVectorConfig()}, wantRejected: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			handler.config.HFreshEnabled = true
			handler.asyncIndexingEnabled = true
			stale := &models.Class{
				Class:             className,
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig(), long: hfresh},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			leader := &models.Class{Class: className, VectorConfig: tt.leaderVecs, ReplicationConfig: &models.ReplicationConfig{Factor: 1}}
			fakeSchemaManager.On("ReadOnlyClass", className).Return(stale)
			fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).
				Return(map[string]versioned.Class{className: {Class: leader}}, nil)
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			updated := &models.Class{
				Class:             className,
				Description:       "changed",
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig(), long: hfresh},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			err := ReplaceClassInternal(handler, context.Background(), className, updated)
			if !tt.wantRejected {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "should not be longer than 220 characters")
			fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
		})
	}
}

// A drop the cleanup task would refuse must be refused before its marker is
// applied, or the drop could never complete.
func TestDeleteClassVectorIndex_NameRefusedByCleanup(t *testing.T) {
	for _, tc := range []struct {
		targetVector string
		refused      bool
	}{
		{targetVector: "../../tmp/x", refused: true},
		{targetVector: "a/b", refused: true},
		{targetVector: `a\b`, refused: true},
		{targetVector: "a..b", refused: true},
		{targetVector: "my-vec"},
		{targetVector: "1vec"},
		{targetVector: "foo"},
	} {
		t.Run(tc.targetVector, func(t *testing.T) {
			cls := classWithVectors(map[string]models.VectorConfig{
				"good":          {VectorIndexType: "hnsw"},
				tc.targetVector: {VectorIndexType: "hnsw"},
			})
			h, sm, enq := newDropVectorHandler(t, cls)
			sm.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			err := h.DeleteClassVectorIndex(context.Background(), nil, "C", tc.targetVector)
			if !tc.refused {
				require.NoError(t, err)
				require.Equal(t, [][]string{{tc.targetVector}}, enq.enqueued)
				return
			}
			require.ErrorIs(t, err, ErrValidation)
			sm.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
			require.Empty(t, enq.enqueued)
		})
	}
}

// A new name that passes the regex can still be too long for the files of its
// index type. It is refused on create and update, and a stored one is kept.
func TestTargetVectorNameTooLongForIndexType(t *testing.T) {
	tests := []struct {
		indexType string
		maxLen    int
	}{
		{indexType: "hnsw", maxLen: 230},
		{indexType: "flat", maxLen: 230}, // the regex limit is the tighter one
		{indexType: "dynamic", maxLen: 230},
		{indexType: "hfresh", maxLen: 220},
	}
	vectorConfigOfType := func(indexType string) models.VectorConfig {
		return models.VectorConfig{
			VectorIndexType: indexType,
			Vectorizer:      map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
		}
	}
	newHandler := func(t *testing.T) (*Handler, *fakeSchemaManager) {
		handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
		handler.config.HFreshEnabled = true
		handler.asyncIndexingEnabled = true
		return handler, fakeSchemaManager
	}
	for _, tt := range tests {
		for _, length := range []int{tt.maxLen, tt.maxLen + 1} {
			targetVector := strings.Repeat("a", length)
			wantErr := length > tt.maxLen

			t.Run(fmt.Sprintf("add/%s/%d", tt.indexType, length), func(t *testing.T) {
				handler, fakeSchemaManager := newHandler(t)
				fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil).Maybe()
				fakeSchemaManager.On("ReadOnlyClass", mock.Anything).Return(nil).Maybe()

				_, _, err := handler.AddClass(context.Background(), nil, &models.Class{
					Class:             "Book",
					VectorConfig:      map[string]models.VectorConfig{targetVector: vectorConfigOfType(tt.indexType)},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				})
				if !wantErr {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, "target vector name")
				fakeSchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
			})

			t.Run(fmt.Sprintf("update/%s/%d", tt.indexType, length), func(t *testing.T) {
				handler, fakeSchemaManager := newHandler(t)
				stored := &models.Class{
					Class:             "Book",
					VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig()},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				}
				fakeSchemaManager.On("ReadOnlyClass", "Book").Return(stored)
				fakeSchemaManager.On("QueryReadOnlyClasses", []string{"Book"}).
					Return(map[string]versioned.Class{"Book": {Class: stored}}, nil)
				fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

				err := handler.UpdateClass(context.Background(), nil, "Book", &models.Class{
					Class: "Book",
					VectorConfig: map[string]models.VectorConfig{
						"existing": namedVectorConfig(), targetVector: vectorConfigOfType(tt.indexType),
					},
					ReplicationConfig: &models.ReplicationConfig{Factor: 1},
				})
				if !wantErr {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, "target vector name")
				fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
			})
		}
	}

	t.Run("hfresh limit names the type and the limit", func(t *testing.T) {
		handler, _ := newHandler(t)
		err := handler.validateNewTargetVectors(&models.Class{
			Class:        "Book",
			VectorConfig: map[string]models.VectorConfig{strings.Repeat("a", 221): vectorConfigOfType("hfresh")},
		}, nil)
		require.ErrorContains(t, err, `should not be longer than 220 characters for vector index type "hfresh"`)
	})

	t.Run("a stored hfresh name over the limit is kept", func(t *testing.T) {
		handler, fakeSchemaManager := newHandler(t)
		long := strings.Repeat("a", 225)
		class := &models.Class{
			Class:        "Book",
			VectorConfig: map[string]models.VectorConfig{long: vectorConfigOfType("hfresh")},
		}
		fakeSchemaManager.On("QueryReadOnlyClasses", []string{"Book"}).
			Return(map[string]versioned.Class{"Book": {Class: class}}, nil)
		require.NoError(t, handler.validateNewTargetVectors(class, class))
	})
}

// A named vector an update adds takes exactly one vectorizer, as on create.
func TestUpdateClass_VectorizerOfAddedVector(t *testing.T) {
	const className = "Book"
	tests := []struct {
		name       string
		vectorizer any
		wantErr    string
	}{
		{name: "two vectorizers", vectorizer: map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}, "none": map[string]interface{}{}}, wantErr: "must consist only 1 configuration"},
		{name: "one vectorizer", vectorizer: map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
			stored := &models.Class{
				Class:             className,
				VectorConfig:      map[string]models.VectorConfig{"existing": namedVectorConfig()},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}
			fakeSchemaManager.On("ReadOnlyClass", className).Return(stored)
			fakeSchemaManager.On("QueryReadOnlyClasses", []string{className}).
				Return(map[string]versioned.Class{className: {Class: stored}}, nil)
			fakeSchemaManager.On("ReplaceClass", mock.Anything, mock.Anything).Return(nil).Maybe()

			updated := &models.Class{
				Class: className,
				VectorConfig: map[string]models.VectorConfig{
					"existing": namedVectorConfig(),
					"added":    {VectorIndexType: hnswT, Vectorizer: tt.vectorizer},
				},
				ReplicationConfig: &models.ReplicationConfig{Factor: 1},
			}

			err := handler.UpdateClass(context.Background(), nil, className, updated)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
			fakeSchemaManager.AssertNotCalled(t, "ReplaceClass", mock.Anything, mock.Anything)
		})
	}
}
