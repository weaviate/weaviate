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
			Enabled: true, Segments: 16, Centroids: 128, TrainingLimit: 50_000, RescoreLimit: 30,
		}}
		require.NoError(t, ValidateQuantizerUnchanged(initial, update))
	})
}
