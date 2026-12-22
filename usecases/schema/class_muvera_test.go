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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/vectorindex"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	"github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func muveraClass(indexType string, cfg any) *models.Class {
	return &models.Class{
		Class: "Muvera",
		VectorConfig: map[string]models.VectorConfig{
			"mv": {
				VectorIndexType:   indexType,
				Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
				VectorIndexConfig: cfg,
			},
		},
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
}

func muveraUserConfig(multivectorEnabled bool, ksim, dprojections, repetitions int) hnsw.UserConfig {
	uc := hnsw.NewDefaultUserConfig()
	uc.Multivector = hnsw.MultivectorConfig{
		Enabled:     multivectorEnabled,
		Aggregation: hnsw.DefaultMultivectorAggregation,
		MuveraConfig: hnsw.MuveraConfig{
			Enabled:      true,
			KSim:         ksim,
			DProjections: dprojections,
			Repetitions:  repetitions,
		},
	}
	return uc
}

// A class created through the handler with muvera parameters the encoder cannot be built from
// used to be accepted, the collection then failed or panicked on every write to that vector.
func TestAddClass_MuveraParameters(t *testing.T) {
	tests := []struct {
		name         string
		multivector  map[string]interface{}
		expectErrMsg string
	}{
		{
			name:        "defaults",
			multivector: map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true}},
		},
		{
			name: "smallest accepted values",
			multivector: map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{
				"enabled": true, "ksim": float64(0), "dprojections": float64(1), "repetitions": float64(1),
			}},
		},
		{
			name:        "muvera disabled ignores its parameters",
			multivector: map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": false, "ksim": float64(-1)}},
		},
		{
			name:         "negative ksim",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "ksim": float64(-1)}},
			expectErrMsg: "ksim must be between 0 and 10, got -1",
		},
		{
			name:         "ksim above the upper bound",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "ksim": float64(11)}},
			expectErrMsg: "ksim must be at most 10",
		},
		{
			name:         "zero dprojections",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "dprojections": float64(0)}},
			expectErrMsg: "dprojections must be between 1 and",
		},
		{
			name:         "negative dprojections",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "dprojections": float64(-1)}},
			expectErrMsg: "dprojections must be between 1 and",
		},
		{
			name:         "zero repetitions",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "repetitions": float64(0)}},
			expectErrMsg: "repetitions must be between 1 and",
		},
		{
			name:         "negative repetitions",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "repetitions": float64(-1)}},
			expectErrMsg: "repetitions must be between 1 and",
		},
		{
			name:         "unbounded repetitions",
			multivector:  map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{"enabled": true, "repetitions": float64(1 << 40)}},
			expectErrMsg: "repetitions must be between 1 and",
		},
		{
			name: "encoded dimensions above the cap",
			multivector: map[string]interface{}{"enabled": true, "muvera": map[string]interface{}{
				"enabled": true, "ksim": float64(10), "dprojections": float64(64), "repetitions": float64(32),
			}},
			expectErrMsg: "repetitions × 2^ksim × dprojections must be at most",
		},
		{
			name:         "muvera without multivector",
			multivector:  map[string]interface{}{"enabled": false, "muvera": map[string]interface{}{"enabled": true}},
			expectErrMsg: "muvera requires multivector to be enabled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := addMuveraClass(t, vectorindex.VectorIndexTypeHNSW, map[string]interface{}{"multivector": tt.multivector})
			if tt.expectErrMsg != "" {
				require.ErrorContains(t, err, tt.expectErrMsg)
				return
			}
			require.NoError(t, err)
		})
	}

	// a dynamic index refuses multivector outright, the muvera flag alone used to slip through
	t.Run("dynamic index with muvera", func(t *testing.T) {
		_, err := addMuveraClass(t, vectorindex.VectorIndexTypeDYNAMIC, map[string]interface{}{
			"hnsw": map[string]interface{}{
				"multivector": map[string]interface{}{"muvera": map[string]interface{}{"enabled": true}},
			},
		})
		require.ErrorContains(t, err, "muvera requires multivector to be enabled")
	})
}

func addMuveraClass(t *testing.T, indexType string, cfg map[string]interface{}) (*fakeSchemaManager, error) {
	t.Helper()
	handler, fakeSchemaManager := newTestHandler(t, &fakeDB{})
	handler.parser.configParser = vectorindex.ParseAndValidateConfig
	handler.asyncIndexingEnabled = true
	fakeSchemaManager.On("AddClass", mock.Anything, mock.Anything).Return(nil).Maybe()

	_, _, err := handler.AddClass(context.Background(), nil, muveraClass(indexType, cfg))
	if err != nil {
		fakeSchemaManager.AssertNotCalled(t, "AddClass", mock.Anything, mock.Anything)
	}
	return fakeSchemaManager, err
}

// The encoder is built once from the parameters, so an update must neither change them nor be
// blocked by a class that was persisted with bad ones before they were validated.
func TestValidateMuveraSettings_Update(t *testing.T) {
	asDynamic := func(uc hnsw.UserConfig) schemaConfig.VectorIndexConfig {
		return dynamic.UserConfig{HnswUC: uc}
	}
	withSecondVector := func(class *models.Class, cfg schemaConfig.VectorIndexConfig) *models.Class {
		class.VectorConfig["added"] = models.VectorConfig{
			VectorIndexType:   vectorindex.VectorIndexTypeHNSW,
			Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexConfig: cfg,
		}
		return class
	}
	hnswT := vectorindex.VectorIndexTypeHNSW
	hfreshT := vectorindex.VectorIndexTypeHFresh
	asHFresh := func(ksim, dprojections, repetitions int) schemaConfig.VectorIndexConfig {
		uc := hfresh.NewDefaultUserConfig()
		uc.Multivector.Enabled = true
		uc.Multivector.MuveraConfig = hnsw.MuveraConfig{Enabled: true, KSim: ksim, DProjections: dprojections, Repetitions: repetitions}
		return uc
	}

	tests := []struct {
		name         string
		initial      *models.Class
		updated      *models.Class
		expectErrMsg string
	}{
		{
			name:    "unchanged",
			initial: muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated: muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
		},
		{
			name:    "unchanged bad values are grandfathered",
			initial: muveraClass(hnswT, muveraUserConfig(true, -1, 0, -5)),
			updated: muveraClass(hnswT, muveraUserConfig(true, -1, 0, -5)),
		},
		{
			name:    "unchanged muvera without multivector is grandfathered",
			initial: muveraClass(hnswT, muveraUserConfig(false, 4, 16, 10)),
			updated: muveraClass(hnswT, muveraUserConfig(false, 4, 16, 10)),
		},
		{
			name:         "changed ksim",
			initial:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated:      muveraClass(hnswT, muveraUserConfig(true, 5, 16, 10)),
			expectErrMsg: `muvera ksim is immutable: attempted change from "4" to "5"`,
		},
		{
			name:         "changed dprojections",
			initial:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated:      muveraClass(hnswT, muveraUserConfig(true, 4, 8, 10)),
			expectErrMsg: `muvera dprojections is immutable: attempted change from "16" to "8"`,
		},
		{
			name:         "changed repetitions",
			initial:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 20)),
			expectErrMsg: `muvera repetitions is immutable: attempted change from "10" to "20"`,
		},
		{
			name:         "bad value cannot be repaired in place",
			initial:      muveraClass(hnswT, muveraUserConfig(true, -1, 16, 10)),
			updated:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			expectErrMsg: `muvera ksim is immutable`,
		},
		{
			name:         "changed in a dynamic index",
			initial:      muveraClass(vectorindex.VectorIndexTypeDYNAMIC, asDynamic(muveraUserConfig(true, 4, 16, 10))),
			updated:      muveraClass(vectorindex.VectorIndexTypeDYNAMIC, asDynamic(muveraUserConfig(true, 6, 16, 10))),
			expectErrMsg: `muvera ksim is immutable`,
		},
		{
			name:    "unchanged in an hfresh index",
			initial: muveraClass(hfreshT, asHFresh(4, 16, 10)),
			updated: muveraClass(hfreshT, asHFresh(4, 16, 10)),
		},
		{
			name:         "changed ksim in an hfresh index",
			initial:      muveraClass(hfreshT, asHFresh(2, 4, 2)),
			updated:      muveraClass(hfreshT, asHFresh(4, 4, 2)),
			expectErrMsg: `muvera ksim is immutable: attempted change from "2" to "4"`,
		},
		{
			name:         "changed dprojections in an hfresh index",
			initial:      muveraClass(hfreshT, asHFresh(2, 4, 2)),
			updated:      muveraClass(hfreshT, asHFresh(2, 16, 2)),
			expectErrMsg: `muvera dprojections is immutable: attempted change from "4" to "16"`,
		},
		{
			name:         "changed repetitions in an hfresh index",
			initial:      muveraClass(hfreshT, asHFresh(2, 4, 2)),
			updated:      muveraClass(hfreshT, asHFresh(2, 4, 10)),
			expectErrMsg: `muvera repetitions is immutable: attempted change from "2" to "10"`,
		},
		{
			// an update body without the three fields parses to their defaults
			name:    "parameters left out of an hfresh update fall back to defaults",
			initial: muveraClass(hfreshT, asHFresh(2, 4, 2)),
			updated: muveraClass(hfreshT, func() hfresh.UserConfig {
				uc := hfresh.NewDefaultUserConfig()
				uc.Multivector.Enabled = true
				uc.Multivector.MuveraConfig.Enabled = true
				return uc
			}()),
			expectErrMsg: `muvera ksim is immutable: attempted change from "2" to "4"`,
		},
		{
			name:    "added vector with valid parameters",
			initial: muveraClass(hnswT, muveraUserConfig(true, -1, 16, 10)),
			updated: withSecondVector(muveraClass(hnswT, muveraUserConfig(true, -1, 16, 10)), muveraUserConfig(true, 4, 16, 10)),
		},
		{
			name:         "added vector with bad parameters",
			initial:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated:      withSecondVector(muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)), muveraUserConfig(true, 4, 16, 0)),
			expectErrMsg: `target vector "added": invalid muvera config: repetitions must be between 1 and`,
		},
		{
			name:         "added vector with muvera but no multivector",
			initial:      muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)),
			updated:      withSecondVector(muveraClass(hnswT, muveraUserConfig(true, 4, 16, 10)), muveraUserConfig(false, 4, 16, 10)),
			expectErrMsg: `muvera requires multivector to be enabled`,
		},
		{
			name:    "parameters of a vector without muvera are free to change",
			initial: muveraClass(hnswT, hnsw.NewDefaultUserConfig()),
			updated: muveraClass(hnswT, func() hnsw.UserConfig {
				uc := hnsw.NewDefaultUserConfig()
				uc.Multivector.MuveraConfig.KSim = -1
				return uc
			}()),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newTestHandler(t, &fakeDB{})
			err := handler.validateMuveraSettings(tt.updated, tt.initial)
			if tt.expectErrMsg != "" {
				require.ErrorContains(t, err, tt.expectErrMsg)
				return
			}
			require.NoError(t, err)
		})
	}
}
