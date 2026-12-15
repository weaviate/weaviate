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

package hnsw

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func boundsConfig(mutate func(*UserConfig)) UserConfig {
	uc := NewDefaultUserConfig()
	if mutate != nil {
		mutate(&uc)
	}
	return uc
}

func TestValidateUpperBounds(t *testing.T) {
	tests := []struct {
		name    string
		uc      UserConfig
		wantErr []string
	}{
		{name: "defaults", uc: boundsConfig(nil)},
		{name: "default multi-vector config", uc: NewDefaultMultiVectorUserConfig()},
		{name: "ef auto", uc: boundsConfig(func(uc *UserConfig) { uc.EF = DefaultEF })},
		{name: "ef at the limit", uc: boundsConfig(func(uc *UserConfig) { uc.EF = MaximumEF })},
		{name: "ef above the limit", uc: boundsConfig(func(uc *UserConfig) { uc.EF = MaximumEF + 1 }), wantErr: []string{"ef is 10001"}},
		{name: "ef MaxInt", uc: boundsConfig(func(uc *UserConfig) { uc.EF = math.MaxInt }), wantErr: []string{"ef is"}},
		{name: "dynamicEfMin above the limit", uc: boundsConfig(func(uc *UserConfig) { uc.DynamicEFMin = MaximumEF + 1 }), wantErr: []string{"dynamicEfMin is"}},
		{name: "dynamicEfMax above the limit", uc: boundsConfig(func(uc *UserConfig) { uc.DynamicEFMax = MaximumEF + 1 }), wantErr: []string{"dynamicEfMax is"}},
		{name: "efConstruction at the limit", uc: boundsConfig(func(uc *UserConfig) { uc.EFConstruction = MaximumEFConstruction })},
		{name: "efConstruction above the limit", uc: boundsConfig(func(uc *UserConfig) { uc.EFConstruction = MaximumEFConstruction + 1 }), wantErr: []string{"efConstruction is"}},
		{
			name: "all four at once",
			uc: boundsConfig(func(uc *UserConfig) {
				uc.EF, uc.DynamicEFMin, uc.DynamicEFMax, uc.EFConstruction = 1e8, 1e8, 1e8, 1e8
			}),
			wantErr: []string{"ef is", "dynamicEfMin is", "dynamicEfMax is", "efConstruction is", "invalid hnsw config"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateUpperBounds(tt.uc, nil)
			if len(tt.wantErr) == 0 {
				require.NoError(t, err)
				return
			}
			for _, want := range tt.wantErr {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

func TestValidateUpperBoundsGrandfathersStoredValues(t *testing.T) {
	const big = 100_000_000
	fields := []struct {
		name string
		set  func(*UserConfig, int)
	}{
		{"ef", func(uc *UserConfig, v int) { uc.EF = v }},
		{"dynamicEfMin", func(uc *UserConfig, v int) { uc.DynamicEFMin = v }},
		{"dynamicEfMax", func(uc *UserConfig, v int) { uc.DynamicEFMax = v }},
		{"efConstruction", func(uc *UserConfig, v int) { uc.EFConstruction = v }},
	}
	for _, f := range fields {
		t.Run(f.name, func(t *testing.T) {
			with := func(v int) UserConfig { return boundsConfig(func(uc *UserConfig) { f.set(uc, v) }) }
			stored := with(big)

			require.Error(t, ValidateUpperBounds(stored, nil), "create")
			require.NoError(t, ValidateUpperBounds(with(big), &stored), "unchanged")
			require.NoError(t, ValidateUpperBounds(with(big-1), &stored), "lowered, still above")
			require.NoError(t, ValidateUpperBounds(with(200), &stored), "lowered into range")
			require.ErrorContains(t, ValidateUpperBounds(with(big+1), &stored), f.name+" is", "raised")

			inRange := with(200)
			require.ErrorContains(t, ValidateUpperBounds(with(big), &inRange), f.name+" is", "from in range to above")
		})
	}

	t.Run("one grandfathered field does not excuse another", func(t *testing.T) {
		stored := boundsConfig(func(uc *UserConfig) { uc.EF = big })
		updated := boundsConfig(func(uc *UserConfig) { uc.EF, uc.DynamicEFMax = big, big })
		err := ValidateUpperBounds(updated, &stored)
		require.ErrorContains(t, err, "dynamicEfMax is")
		require.NotContains(t, err.Error(), "ef is")
	})
}

func TestParseAcceptsValuesAboveUpperBounds(t *testing.T) {
	tests := []struct {
		name          string
		input         map[string]interface{}
		isMultiVector bool
	}{
		{
			name: "issue reproduction: ef and efConstruction one hundred million",
			input: map[string]interface{}{
				"ef": float64(100_000_000), "efConstruction": float64(100_000_000),
			},
		},
		{
			name: "dynamic ef bounds",
			input: map[string]interface{}{
				"dynamicEfMin": float64(100_000_000), "dynamicEfMax": float64(100_000_000),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseAndValidateConfig(tt.input, tt.isMultiVector)
			require.NoError(t, err, "startup parsing must tolerate values above the bounds")
			require.Error(t, ValidateUpperBounds(cfg.(UserConfig), nil),
				"the same config must fail the create/update bounds")
		})
	}
}

func TestBoundedConfigAllocationSizes(t *testing.T) {
	const queueItemBytes = 32 // priorityqueue.Item[any]
	require.LessOrEqual(t, 2*queueItemBytes*MaximumEF, 1<<20, "per-search queues at the ef limit")
	require.LessOrEqual(t, 2*queueItemBytes*MaximumEFConstruction, 1<<20, "per-insert queues at the efConstruction limit")
}
