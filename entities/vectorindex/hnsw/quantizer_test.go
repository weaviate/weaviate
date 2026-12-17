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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Once a quantizer is enabled the commit log is written with it and the
// vectors on disk belong to it, so a class update can neither swap it for
// another one nor disable it. Enabling one on an uncompressed index is the
// deferred upgrade path and stays allowed.
func TestValidateQuantizerUnchanged(t *testing.T) {
	withQuantizer := func(name string) UserConfig {
		uc := UserConfig{}
		switch name {
		case "pq":
			uc.PQ.Enabled = true
		case "sq":
			uc.SQ.Enabled = true
		case "rq":
			uc.RQ = RQConfig{Enabled: true, Bits: 8}
		case "bq":
			uc.BQ.Enabled = true
		}
		return uc
	}

	quantizers := []string{"none", "pq", "sq", "rq", "bq"}
	for _, from := range quantizers {
		for _, to := range quantizers {
			t.Run(from+" to "+to, func(t *testing.T) {
				err := ValidateQuantizerUnchanged(withQuantizer(from), withQuantizer(to))
				if from == "none" || from == to {
					require.NoError(t, err)
					return
				}
				require.EqualError(t, err, fmt.Sprintf(
					"quantizer is immutable once enabled: attempted change from %q to %q", from, to))
			})
		}
	}

	t.Run("enabling a second quantizer next to the first", func(t *testing.T) {
		update := withQuantizer("rq")
		update.BQ.Enabled = true
		require.EqualError(t, ValidateQuantizerUnchanged(withQuantizer("rq"), update),
			`quantizer is immutable once enabled: attempted change from "rq" to "rq+bq"`)
	})

	t.Run("changing the settings of the enabled quantizer", func(t *testing.T) {
		initial := UserConfig{PQ: PQConfig{
			Enabled: true, Segments: 8, Centroids: 256, TrainingLimit: 100_000,
		}}
		update := UserConfig{PQ: PQConfig{
			Enabled: true, Segments: 16, Centroids: 256, TrainingLimit: 50_000,
		}}
		require.NoError(t, ValidateQuantizerUnchanged(initial, update))
	})
}

// PQ keeps the centers it was trained with, so the centroid count is frozen
// with the quantizer. A count that cannot be trained has left the index
// uncompressed and has to stay correctable.
func TestValidateQuantizerUnchanged_PQCentroids(t *testing.T) {
	pq := func(encoder string, centroids int) UserConfig {
		uc := NewDefaultUserConfig()
		uc.PQ.Enabled = true
		uc.PQ.Encoder.Type = encoder
		uc.PQ.Centroids = centroids
		return uc
	}
	disabled := func(centroids int) UserConfig {
		uc := pq(PQEncoderTypeKMeans, centroids)
		uc.PQ.Enabled = false
		return uc
	}
	// the pq block of a class that uses another quantizer names no count
	rq := func(centroids int) UserConfig {
		uc := disabled(centroids)
		uc.RQ = RQConfig{Enabled: true, Bits: 8}
		return uc
	}
	kmeans, tile := PQEncoderTypeKMeans, PQEncoderTypeTile

	tests := []struct {
		name             string
		initial, updated UserConfig
		wantErr          string
	}{
		{
			name: "lowered", initial: pq(kmeans, 256), updated: pq(kmeans, 16),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "256" to "16"`,
		},
		{
			name: "raised", initial: pq(kmeans, 16), updated: pq(kmeans, 256),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "16" to "256"`,
		},
		{
			name: "changed to a count that cannot be trained", initial: pq(kmeans, 256), updated: pq(kmeans, 512),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "256" to "512"`,
		},
		{
			name: "changed from the lowest count", initial: pq(kmeans, 1), updated: pq(kmeans, 2),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "1" to "2"`,
		},
		{
			name: "changed with the tile encoder", initial: pq(tile, 128), updated: pq(tile, 256),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "128" to "256"`,
		},
		{
			name: "kmeans takes any count a byte can address", initial: pq(kmeans, 100), updated: pq(kmeans, 128),
			wantErr: `pq centroids is immutable once pq is enabled: attempted change from "100" to "128"`,
		},
		{
			name: "disabled along with a changed count", initial: pq(kmeans, 256), updated: disabled(16),
			wantErr: `quantizer is immutable once enabled: attempted change from "pq" to "none"`,
		},
		{name: "unchanged", initial: pq(kmeans, 128), updated: pq(kmeans, 128)},
		{name: "enabling pq with fewer than the default", initial: disabled(256), updated: pq(kmeans, 16)},
		{name: "enabling pq with the default", initial: disabled(16), updated: pq(kmeans, 256)},
		{name: "changed while pq is disabled", initial: disabled(256), updated: disabled(16)},
		{name: "changed under another quantizer", initial: rq(256), updated: rq(16)},
		{name: "correcting too high a count", initial: pq(kmeans, 257), updated: pq(kmeans, 256)},
		{name: "correcting zero", initial: pq(kmeans, 0), updated: pq(kmeans, 256)},
		{name: "correcting a negative count", initial: pq(kmeans, -1), updated: pq(kmeans, 256)},
		{name: "correcting a count the tile encoder cannot use", initial: pq(tile, 100), updated: pq(tile, 128)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateQuantizerUnchanged(tt.initial, tt.updated)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tt.wantErr)
		})
	}
}
