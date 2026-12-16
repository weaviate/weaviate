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
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/weaviate/weaviate/entities/schema/config"
	vectorIndexCommon "github.com/weaviate/weaviate/entities/vectorindex/common"
)

const (
	// Set these defaults if the user leaves them blank
	DefaultCleanupIntervalSeconds = 5 * 60
	DefaultMaxConnections         = 32
	DefaultEFConstruction         = 128
	DefaultEF                     = -1 // indicates "let Weaviate pick"
	DefaultDynamicEFMin           = 100
	DefaultDynamicEFMax           = 500
	DefaultDynamicEFFactor        = 8
	DefaultSkip                   = false
	DefaultFlatSearchCutoff       = 40000

	FilterStrategySweeping = "sweeping"
	FilterStrategyAcorn    = "acorn"
	FilterStrategyPathseer = "pathseer"

	DefaultFilterStrategy = FilterStrategyAcorn

	// Fail validation if those criteria are not met
	MinmumMaxConnections  = 4
	MaximumMaxConnections = 2047
	MinmumEFConstruction  = 4
)

// UserConfig bundles all values settable by a user in the per-class settings
type UserConfig struct {
	Skip                     bool              `json:"skip"`
	CleanupIntervalSeconds   int               `json:"cleanupIntervalSeconds"`
	MaxConnections           int               `json:"maxConnections"`
	EFConstruction           int               `json:"efConstruction"`
	EF                       int               `json:"ef"`
	DynamicEFMin             int               `json:"dynamicEfMin"`
	DynamicEFMax             int               `json:"dynamicEfMax"`
	DynamicEFFactor          int               `json:"dynamicEfFactor"`
	VectorCacheMaxObjects    int               `json:"vectorCacheMaxObjects"`
	FlatSearchCutoff         int               `json:"flatSearchCutoff"`
	Distance                 string            `json:"distance"`
	PQ                       PQConfig          `json:"pq"`
	BQ                       BQConfig          `json:"bq"`
	SQ                       SQConfig          `json:"sq"`
	RQ                       RQConfig          `json:"rq"`
	FilterStrategy           string            `json:"filterStrategy"`
	Multivector              MultivectorConfig `json:"multivector"`
	SkipDefaultQuantization  bool              `json:"skipDefaultQuantization"`
	TrackDefaultQuantization bool              `json:"trackDefaultQuantization"`
}

// IndexType returns the type of the underlying vector index, thus making sure
// the schema.VectorIndexConfig interface is implemented
func (u UserConfig) IndexType() string {
	return "hnsw"
}

func (u UserConfig) DistanceName() string {
	return u.Distance
}

func (u UserConfig) IsMultiVector() bool {
	return u.Multivector.Enabled
}

// SetDefaults in the user-specifyable part of the config
func (u *UserConfig) SetDefaults() {
	u.MaxConnections = DefaultMaxConnections
	u.EFConstruction = DefaultEFConstruction
	u.CleanupIntervalSeconds = DefaultCleanupIntervalSeconds
	u.VectorCacheMaxObjects = vectorIndexCommon.DefaultVectorCacheMaxObjects
	u.EF = DefaultEF
	u.DynamicEFFactor = DefaultDynamicEFFactor
	u.DynamicEFMax = DefaultDynamicEFMax
	u.DynamicEFMin = DefaultDynamicEFMin
	u.Skip = DefaultSkip
	u.FlatSearchCutoff = DefaultFlatSearchCutoff
	u.Distance = vectorIndexCommon.DefaultDistanceMetric
	u.PQ = PQConfig{
		Enabled:        DefaultPQEnabled,
		BitCompression: DefaultPQBitCompression,
		Segments:       DefaultPQSegments,
		Centroids:      DefaultPQCentroids,
		TrainingLimit:  DefaultPQTrainingLimit,
		RescoreLimit:   RescoreLimitAuto,
		RescoreFactor:  RescoreFactorAuto,
		Encoder: PQEncoder{
			Type:         DefaultPQEncoderType,
			Distribution: DefaultPQEncoderDistribution,
		},
	}
	u.BQ = BQConfig{
		Enabled:       DefaultBQEnabled,
		RescoreLimit:  RescoreLimitAuto,
		RescoreFactor: RescoreFactorAuto,
	}
	u.SQ = SQConfig{
		Enabled:       DefaultSQEnabled,
		TrainingLimit: DefaultSQTrainingLimit,
		RescoreLimit:  RescoreLimitAuto,
		RescoreFactor: RescoreFactorAuto,
	}
	u.RQ = RQConfig{
		Enabled:       DefaultRQEnabled,
		Bits:          DefaultRQBits,
		RescoreLimit:  RescoreLimitAuto,
		RescoreFactor: RescoreFactorAuto,
		Centering:     DefaultRQCentering,
		TrainingLimit: DefaultRQTrainingLimit,
	}
	if strategy := os.Getenv("HNSW_DEFAULT_FILTER_STRATEGY"); strategy == FilterStrategySweeping {
		u.FilterStrategy = FilterStrategySweeping
	} else {
		u.FilterStrategy = FilterStrategyAcorn
	}
	u.Multivector = MultivectorConfig{
		Aggregation: DefaultMultivectorAggregation,
		Enabled:     DefaultMultivectorEnabled,
		MuveraConfig: MuveraConfig{
			Enabled:      DefaultMultivectorMuveraEnabled,
			KSim:         DefaultMultivectorKSim,
			DProjections: DefaultMultivectorDProjections,
			Repetitions:  DefaultMultivectorRepetitions,
		},
	}
}

// ParseAndValidateConfig from an unknown input value, as this is not further
// specified in the API to allow of exchanging the index type
func ParseAndValidateConfig(input interface{}, isMultiVector bool) (config.VectorIndexConfig, error) {
	uc := UserConfig{}
	uc.SetDefaults()

	// a multi-vector vectorizer implies a multi-vector index, even without a
	// "multivector" block for parseMultivectorMap to see
	if isMultiVector {
		uc.Multivector.Enabled = true
	}

	if input == nil {
		return uc, nil
	}

	asMap, ok := input.(map[string]interface{})
	if !ok || asMap == nil {
		return uc, fmt.Errorf("input must be a non-nil map")
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "maxConnections", func(v int) {
		uc.MaxConnections = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "cleanupIntervalSeconds", func(v int) {
		uc.CleanupIntervalSeconds = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "efConstruction", func(v int) {
		uc.EFConstruction = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "ef", func(v int) {
		uc.EF = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "dynamicEfFactor", func(v int) {
		uc.DynamicEFFactor = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "dynamicEfMax", func(v int) {
		uc.DynamicEFMax = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "dynamicEfMin", func(v int) {
		uc.DynamicEFMin = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "vectorCacheMaxObjects", func(v int) {
		uc.VectorCacheMaxObjects = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalIntFromMap(asMap, "flatSearchCutoff", func(v int) {
		uc.FlatSearchCutoff = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalBoolFromMap(asMap, "skip", func(v bool) {
		uc.Skip = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalStringFromMap(asMap, "distance", func(v string) {
		uc.Distance = v
	}); err != nil {
		return uc, err
	}

	if err := parsePQMap(asMap, &uc.PQ); err != nil {
		return uc, err
	}

	if err := parseBQMap(asMap, &uc.BQ); err != nil {
		return uc, err
	}

	if err := parseSQMap(asMap, &uc.SQ); err != nil {
		return uc, err
	}

	if err := parseRQMap(asMap, &uc.RQ); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalStringFromMap(asMap, "filterStrategy", func(v string) {
		uc.FilterStrategy = v
	}); err != nil {
		return uc, err
	}

	if err := parseMultivectorMap(asMap, &uc.Multivector, isMultiVector); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalBoolFromMap(asMap, "skipDefaultQuantization", func(v bool) {
		uc.SkipDefaultQuantization = v
	}); err != nil {
		return uc, err
	}

	if err := vectorIndexCommon.OptionalBoolFromMap(asMap, "trackDefaultQuantization", func(v bool) {
		uc.TrackDefaultQuantization = v
	}); err != nil {
		return uc, err
	}

	return uc, uc.validate()
}

func (u *UserConfig) validate() error {
	var errMsgs []string
	if u.MaxConnections < MinmumMaxConnections {
		errMsgs = append(errMsgs, fmt.Sprintf(
			"maxConnections must be a positive integer with a minimum of %d",
			MinmumMaxConnections,
		))
	}

	if u.MaxConnections > MaximumMaxConnections {
		errMsgs = append(errMsgs, fmt.Sprintf(
			"maxConnections must be less than %d",
			MaximumMaxConnections+1,
		))
	}

	if u.EFConstruction < MinmumEFConstruction {
		errMsgs = append(errMsgs, fmt.Sprintf(
			"efConstruction must be a positive integer with a minimum of %d",
			MinmumMaxConnections,
		))
	}

	if u.FilterStrategy != FilterStrategySweeping && u.FilterStrategy != FilterStrategyAcorn && u.FilterStrategy != FilterStrategyPathseer {
		errMsgs = append(errMsgs, "filterStrategy must be either 'sweeping' or 'acorn', or 'pathseer'")
	}

	if len(errMsgs) > 0 {
		return fmt.Errorf("invalid hnsw config: %s",
			strings.Join(errMsgs, ", "))
	}

	enabled := 0
	if u.PQ.Enabled {
		enabled++
	}
	if u.BQ.Enabled {
		enabled++
	}
	if u.SQ.Enabled {
		enabled++
	}
	if u.RQ.Enabled {
		enabled++
	}
	if enabled > 1 {
		return fmt.Errorf("invalid hnsw config: more than a single compression methods enabled")
	}

	if err := ValidatePQConfig(u.PQ); err != nil {
		return err
	}

	err := ValidateRQConfig(u.RQ)
	if err != nil {
		return err
	}

	if u.RQ.Enabled && u.RQ.Centering && u.Multivector.Enabled && !u.Multivector.MuveraConfig.Enabled {
		return fmt.Errorf("invalid hnsw config: rq centering is not supported for multivector indexes")
	}

	if u.Multivector.MuveraConfig.Enabled && u.Multivector.MuveraConfig.KSim > MaxMultivectorKSim {
		return fmt.Errorf("invalid hnsw config: ksim must be at most %d", MaxMultivectorKSim)
	}

	return nil
}

func NewDefaultUserConfig() UserConfig {
	uc := UserConfig{}
	uc.SetDefaults()
	return uc
}

func NewDefaultMultiVectorUserConfig() UserConfig {
	uc := UserConfig{}
	uc.SetDefaults()
	uc.Multivector = MultivectorConfig{Enabled: true}
	return uc
}

func ParseDefaultQuantization(vectorIndexConfig config.VectorIndexConfig, compression string) (config.VectorIndexConfig, error) {
	return ParseDefaultQuantizationForDistance(vectorIndexConfig, compression, vectorIndexConfig.(UserConfig).Distance)
}

// ParseDefaultQuantizationForDistance applies the server's default
// quantization unless the user configured one. distance is the distance the
// index compresses under; the hnsw arm of a dynamic index takes the dynamic
// index's. An RQ default is skipped on a distance RQ cannot compress, leaving
// the index uncompressed: the user never asked for RQ, so this is not an error.
func ParseDefaultQuantizationForDistance(vectorIndexConfig config.VectorIndexConfig, compression, distance string) (config.VectorIndexConfig, error) {
	hnswConfig := vectorIndexConfig.(UserConfig)
	pqEnabled := hnswConfig.PQ.Enabled
	sqEnabled := hnswConfig.SQ.Enabled
	rqEnabled := hnswConfig.RQ.Enabled
	bqEnabled := hnswConfig.BQ.Enabled
	skipDefaultQuantization := hnswConfig.SkipDefaultQuantization
	hnswConfig.TrackDefaultQuantization = false
	if pqEnabled || sqEnabled || rqEnabled || bqEnabled || skipDefaultQuantization {
		return hnswConfig, nil
	}
	if strings.HasPrefix(compression, "rq-") && !vectorIndexCommon.RQSupportsDistance(distance) {
		return hnswConfig, nil
	}
	switch compression {
	case "", "none":
		return hnswConfig, nil
	case "pq":
		hnswConfig.PQ.Enabled = true
	case "sq":
		hnswConfig.SQ.Enabled = true
	case "rq-1":
		hnswConfig.RQ.Enabled = true
		hnswConfig.RQ.Bits = 1
	case "rq-4":
		hnswConfig.RQ.Enabled = true
		hnswConfig.RQ.Bits = 4
	case "rq-8":
		hnswConfig.RQ.Enabled = true
		hnswConfig.RQ.Bits = 8
	case "bq":
		hnswConfig.BQ.Enabled = true
	default:
		return hnswConfig, errors.New("invalid default quantization for hnsw index: " + compression)
	}
	hnswConfig.TrackDefaultQuantization = true
	return hnswConfig, nil
}
