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

package hfresh

import (
	"math"
	"os"

	"github.com/dustin/go-humanize"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/schema/config"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hfresh"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

const (
	maxPostingSizeFloor uint32 = 192 // Minimum vectors per posting
	minPostingSizeFloor uint32 = 3   // Minimum vectors for split threshold
)

const singlePostingMaxSizeEnv = "EXPERIMENTAL_HFRESH_SINGLE_POSTING_MAX_SIZE"

// singlePostingMaxSizeFromEnv reads the size, such as 10MiB, up to which an
// index stays in one posting. Unset, zero or invalid leaves the feature off.
func singlePostingMaxSizeFromEnv(logger logrus.FieldLogger) uint64 {
	v := os.Getenv(singlePostingMaxSizeEnv)
	if v == "" {
		return 0
	}

	size, err := humanize.ParseBytes(v)
	if err != nil {
		logger.WithField("value", v).Warnf("invalid %s, single-posting mode stays disabled: %v",
			singlePostingMaxSizeEnv, err)
		return 0
	}
	return size
}

type Config struct {
	Logger                       logrus.FieldLogger
	Scheduler                    *queue.Scheduler
	DistanceProvider             distancer.Provider
	RootPath                     string
	ID                           string
	ShardName                    string
	ClassName                    string
	PrometheusMetrics            *monitoring.PrometheusMetrics
	InternalPostingCandidates    int                                     `json:"internalPostingCandidates,omitempty"` // Number of candidates to consider when running a centroid search internally
	ReassignNeighbors            int                                     `json:"reassignNeighbors,omitempty"`         // Number of neighboring centroids to consider for reassigning vectors
	MaxDistanceRatio             float32                                 `json:"maxDistanceRatio,omitempty"`          // Maximum distance ratio for the search, used to filter out candidates that are too far away
	Store                        StoreConfig                             `json:"store"`                               // Configuration for the underlying LSMKV store
	Centroids                    CentroidConfig                          `json:"centroids"`                           // Configuration for the centroid index
	TombstoneCallbacks           cyclemanager.CycleCallbackGroup         // Callbacks for handling tombstones
	VectorForIDThunk             common.VectorForID[float32]             `json:"vectorForIDThunk,omitempty"`      // Function to get a vector by index ID
	MultiVectorForIDThunk        common.VectorForID[[]float32]           `json:"multiVectorForIDThunk,omitempty"` // Function to get a multi-vector by index ID
	TempVectorForIDWithViewThunk common.TempVectorForIDWithView[float32] `json:"-"`
}

type StoreConfig struct {
	MakeBucketOptions lsmkv.MakeBucketOptions `json:"makeBucketOptions,omitempty"` // Make bucket options for the store
}

type CentroidConfig struct {
	HNSWConfig *hnsw.Config `json:"hnswConfig,omitempty"`
}

const (
	DefaultInternalPostingCandidates = 64
	DefaultReassignNeighbors         = 8
	DefaultMaxDistanceRatio          = 10_000
)

func (c *Config) Validate() error {
	c.Logger = common.LoggerOrDiscard(c.Logger)

	if c.InternalPostingCandidates <= 0 {
		c.InternalPostingCandidates = DefaultInternalPostingCandidates
	}
	if c.ReassignNeighbors <= 0 {
		c.ReassignNeighbors = DefaultReassignNeighbors
	}
	if c.MaxDistanceRatio <= 0 {
		c.MaxDistanceRatio = DefaultMaxDistanceRatio
	}

	if c.TempVectorForIDWithViewThunk == nil {
		return errors.New("tempVectorForIDWithViewThunk cannot be nil")
	}

	if c.VectorForIDThunk == nil {
		return errors.New("vectorForIDThunk cannot be nil")
	}

	return nil
}

func DefaultConfig() *Config {
	return &Config{
		Logger:                    logrus.New(),
		InternalPostingCandidates: DefaultInternalPostingCandidates,
		ReassignNeighbors:         DefaultReassignNeighbors,
		MaxDistanceRatio:          DefaultMaxDistanceRatio,
		DistanceProvider:          distancer.NewL2SquaredProvider(),
		Store:                     StoreConfig{MakeBucketOptions: lsmkv.MakeRegularBucketOptions},
	}
}

func ValidateUserConfigUpdate(initial, updated config.VectorIndexConfig) error {
	initialParsed, ok := initial.(ent.UserConfig)
	if !ok {
		return errors.Errorf("initial is not UserConfig, but %T", initial)
	}

	updatedParsed, ok := updated.(ent.UserConfig)
	if !ok {
		return errors.Errorf("updated is not UserConfig, but %T", updated)
	}

	immutableFields := []immutableParameter{
		{
			name:     "distance",
			accessor: func(c ent.UserConfig) interface{} { return c.Distance },
		},
		{
			name:     "replicas",
			accessor: func(c ent.UserConfig) interface{} { return c.Replicas },
		},
		{
			name:     "multivector.muvera.enabled",
			accessor: func(c ent.UserConfig) interface{} { return c.Multivector.MuveraConfig.Enabled },
		},
		{
			name:     "multivector.muvera.ksim",
			accessor: func(c ent.UserConfig) interface{} { return c.Multivector.MuveraConfig.KSim },
		},
		{
			name:     "multivector.muvera.dprojections",
			accessor: func(c ent.UserConfig) interface{} { return c.Multivector.MuveraConfig.DProjections },
		},
		{
			name:     "multivector.muvera.repetitions",
			accessor: func(c ent.UserConfig) interface{} { return c.Multivector.MuveraConfig.Repetitions },
		},
	}

	for _, u := range immutableFields {
		if err := validateImmutableField(u, initialParsed, updatedParsed); err != nil {
			return err
		}
	}

	return nil
}

type immutableParameter struct {
	accessor func(c ent.UserConfig) interface{}
	name     string
}

func validateImmutableField(u immutableParameter,
	previous, next ent.UserConfig,
) error {
	oldField := u.accessor(previous)
	newField := u.accessor(next)
	if oldField != newField {
		return errors.Errorf("%s is immutable: attempted change from \"%v\" to \"%v\"",
			u.name, oldField, newField)
	}

	return nil
}

// MaxPostingVectors returns how many vectors can fit in one posting
// given the dimensions and I/O budget.
// I/O budget: 48KB.
// Dims is the number of dimensions of the vector, after compression
// if applicable.
func (h *HFresh) computeMaxPostingSize(dims int) uint32 {
	maxBytes := h.maxPostingSizeKB * 1024 // budget

	return uint32(math.Ceil(float64(maxBytes) / postingEntryBytes(dims)))
}

// postingEntryBytes is the size of one posting entry with dims dimensions.
func postingEntryBytes(dims int) float64 {
	bytesPerDim := 0.125                                  // RQ1
	metadata := 8 + 1 + compressionhelpers.RQMetadataSize // id + version + RQ metadata

	return float64(dims)*bytesPerDim + float64(metadata)
}

func (h *HFresh) setMaxPostingSize(dims uint32) error {
	if dims == 0 || h.maxPostingSizeKB < ent.MaxPostingSizeKBFloor {
		return errors.New("unable to set max posting size")
	}
	h.maxPostingSize = max(h.computeMaxPostingSize(int(dims)), maxPostingSizeFloor)
	h.bootstrapThreshold = uint32(min(float64(h.singlePostingMaxSize)/postingEntryBytes(int(dims)), math.MaxUint32))
	h.minPostingSize = max(h.maxPostingSize/3, minPostingSizeFloor)

	if h.minPostingSize >= h.maxPostingSize {
		return errors.New("min posting size must be less than max posting size")
	}

	// logs the limit splitLimit applies, so a tiny size does not read as off
	singlePostingMode := h.singlePostingMaxSize > 0
	var singlePostingMax uint32
	if singlePostingMode {
		singlePostingMax = max(h.bootstrapThreshold, h.maxPostingSize)
		if h.bootstrapThreshold < h.maxPostingSize {
			h.logger.WithField("id", h.id).Warnf("%s=%d bytes holds fewer vectors than a normal posting, the single posting splits at %d vectors",
				singlePostingMaxSizeEnv, h.singlePostingMaxSize, h.maxPostingSize)
		}
	}

	h.logger.WithFields(
		logrus.Fields{
			"action":               "hfresh_configure",
			"id":                   h.id,
			"minPostingSize":       h.minPostingSize,
			"maxPostingSize":       h.maxPostingSize,
			"maxPostingSizeKB":     h.maxPostingSizeKB,
			"singlePostingMode":    singlePostingMode,
			"singlePostingMaxSize": h.singlePostingMaxSize,
			"singlePostingMax":     singlePostingMax,
		},
	).Warn("hfresh posting sizes configured")
	return nil
}
