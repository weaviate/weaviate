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

	"github.com/weaviate/weaviate/entities/vectorindex/common"
)

const (
	MultivectorAggregationMaxSim = "maxSim"
)

const (
	DefaultMultivectorEnabled       = false
	DefaultMultivectorMuveraEnabled = false
	DefaultMultivectorKSim          = 4
	DefaultMultivectorDProjections  = 16
	DefaultMultivectorRepetitions   = 10
	DefaultMultivectorAggregation   = "maxSim"
)

const (
	MaxMultivectorKSim = 10
	// MaxMuveraEncodedDimensions caps Repetitions × 2^KSim × DProjections, the encoder allocates in proportion to it.
	MaxMuveraEncodedDimensions = 1 << 20
)

// Multivector configuration
type MultivectorConfig struct {
	Enabled      bool         `json:"enabled"`
	MuveraConfig MuveraConfig `json:"muvera"`
	Aggregation  string       `json:"aggregation"`
}

type MuveraConfig struct {
	Enabled      bool `json:"enabled"`
	KSim         int  `json:"ksim"`
	DProjections int  `json:"dprojections"`
	Repetitions  int  `json:"repetitions"`
}

// MuveraEnabled reports whether vectors are held MUVERA-encoded. The muvera flag alone is not
// enough, a single-vector index has nothing to encode and would read its vectors from an empty bucket.
func (c MultivectorConfig) MuveraEnabled() bool {
	return c.Enabled && c.MuveraConfig.Enabled
}

// Validate rejects parameters the encoder cannot be built from. It is deliberately not part of
// ParseAndValidateConfig, which also runs on restore and log replay of already persisted classes.
func (m MuveraConfig) Validate() error {
	if m.KSim < 0 || m.KSim > MaxMultivectorKSim {
		return fmt.Errorf("ksim must be between 0 and %d, got %d", MaxMultivectorKSim, m.KSim)
	}
	if m.DProjections < 1 || m.DProjections > MaxMuveraEncodedDimensions {
		return fmt.Errorf("dprojections must be between 1 and %d, got %d", MaxMuveraEncodedDimensions, m.DProjections)
	}
	if m.Repetitions < 1 || m.Repetitions > MaxMuveraEncodedDimensions {
		return fmt.Errorf("repetitions must be between 1 and %d, got %d", MaxMuveraEncodedDimensions, m.Repetitions)
	}
	if encoded := int64(m.Repetitions) * int64(m.DProjections) << m.KSim; encoded > MaxMuveraEncodedDimensions {
		return fmt.Errorf("repetitions × 2^ksim × dprojections must be at most %d, got %d",
			MaxMuveraEncodedDimensions, encoded)
	}
	return nil
}

// EncodedDimensions returns the dimensionality of a MUVERA-encoded vector: Repetitions × 2^KSim clusters × DProjections.
// Returns 0 unless all three factors are positive, parsing only bounds the upper end of KSim.
func (m MuveraConfig) EncodedDimensions() int {
	if m.KSim < 0 || m.Repetitions < 1 || m.DProjections < 1 {
		return 0
	}
	return m.Repetitions * (1 << m.KSim) * m.DProjections
}

func validAggregation(v string) error {
	switch v {
	case MultivectorAggregationMaxSim:
	default:
		return fmt.Errorf("invalid aggregation type %s", v)
	}

	return nil
}

func ValidateMultivectorConfig(cfg MultivectorConfig) error {
	if !cfg.Enabled {
		return nil
	}
	err := validAggregation(cfg.Aggregation)
	if err != nil {
		return err
	}

	return nil
}

func parseMultivectorMap(in map[string]interface{}, multivector *MultivectorConfig, isMultiVector bool) error {
	if isMultiVector {
		// also without an explicit flag, which the re-parse of the persisted class would force anyway
		multivector.Enabled = true
	}

	multivectorConfigValue, ok := in["multivector"]
	if !ok {
		return nil
	}

	multivectorConfigMap, ok := multivectorConfigValue.(map[string]interface{})
	if !ok {
		return nil
	}

	if err := common.OptionalBoolFromMap(multivectorConfigMap, "enabled", func(v bool) {
		if isMultiVector {
			// vectorizer set is a multi vector vectorizer, enable multi vector index
			multivector.Enabled = true
		} else {
			multivector.Enabled = v
		}
	}); err != nil {
		return err
	}

	muveraValue, ok := multivectorConfigMap["muvera"]
	if !ok {
		return nil
	}

	muveraMap, ok := muveraValue.(map[string]interface{})
	if !ok {
		return nil
	}

	if err := common.OptionalBoolFromMap(muveraMap, "enabled", func(v bool) {
		multivector.MuveraConfig.Enabled = v
	}); err != nil {
		return err
	}

	if err := common.OptionalIntFromMap(muveraMap, "ksim", func(v int) {
		multivector.MuveraConfig.KSim = v
	}); err != nil {
		return err
	}

	if err := common.OptionalIntFromMap(muveraMap, "dprojections", func(v int) {
		multivector.MuveraConfig.DProjections = v
	}); err != nil {
		return err
	}

	if err := common.OptionalIntFromMap(muveraMap, "repetitions", func(v int) {
		multivector.MuveraConfig.Repetitions = v
	}); err != nil {
		return err
	}

	if err := common.OptionalStringFromMap(multivectorConfigMap, "aggregation", func(v string) {
		multivector.Aggregation = v
	}); err != nil {
		return err
	}

	return nil
}
