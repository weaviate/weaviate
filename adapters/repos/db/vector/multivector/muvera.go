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

package multivector

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/byteops"
)

type MuveraConfig struct {
	KSim         int
	NumClusters  int // Number of clusters for K-means or number of bits for SimHash
	Dimensions   int // Dimensions of each vector
	DProjections int // Number of projections for D-Projections
	DFinal       int // Number of projections for final projection
	Repetitions  int // Number of repetitions
}

type MuveraEncoder struct {
	config               MuveraConfig
	gaussians            [][][]float32 // Random Gaussian vectors for SimHash projection
	S                    [][][]float32 // Random projection matrix with ±1 entries
	dotDistancerProvider distancer.Provider
	muveraStore          *lsmkv.Store
	configErr            error
}

const (
	DefaultMuveraSeed = uint64(0x532ca5105169b1df)
)

func NewMuveraEncoder(config ent.MuveraConfig, muveraStore *lsmkv.Store) *MuveraEncoder {
	encoder := &MuveraEncoder{
		config: MuveraConfig{
			KSim:         config.KSim,
			NumClusters:  int(math.Pow(2, float64(config.KSim))),
			DProjections: config.DProjections,
			Repetitions:  config.Repetitions,
		},
		dotDistancerProvider: distancer.NewDotProductProvider(),
		muveraStore:          muveraStore,
		configErr:            config.Validate(),
	}

	return encoder
}

// InitEncoder draws the projections for the given token dimensionality. A config that validation
// let through on restore or log replay is rejected here instead of panicking on the allocations.
func (encoder *MuveraEncoder) InitEncoder(dimensions int) error {
	if err := encoder.ConfigError(); err != nil {
		return err
	}
	if dimensions < 1 {
		return fmt.Errorf("muvera encoder needs at least one dimension, got %d", dimensions)
	}
	rng := rand.New(rand.NewPCG(DefaultMuveraSeed, 0x385ab5285169b1ac))
	encoder.config.Dimensions = dimensions
	encoder.gaussians = make([][][]float32, encoder.config.Repetitions)
	encoder.S = make([][][]float32, encoder.config.Repetitions)
	for rep := 0; rep < encoder.config.Repetitions; rep++ {
		// Initialize random Gaussian vectors
		encoder.gaussians[rep] = make([][]float32, encoder.config.KSim)
		for i := 0; i < encoder.config.KSim; i++ {
			encoder.gaussians[rep][i] = make([]float32, encoder.config.Dimensions)
			for j := 0; j < encoder.config.Dimensions; j++ {
				u1 := rng.Float64()
				u2 := rng.Float64()
				encoder.gaussians[rep][i][j] = float32(math.Sqrt(-2.0*math.Log(u1)) * math.Cos(2*math.Pi*u2))
			}
		}

		encoder.S[rep] = initProjectionMatrix(encoder.config.DProjections, encoder.config.Dimensions, rng)
	}
	return nil
}

func initProjectionMatrix(rows int, cols int, rng *rand.Rand) [][]float32 {
	matrix := make([][]float32, rows)
	for i := 0; i < rows; i++ {
		matrix[i] = make([]float32, cols)
		for j := 0; j < cols; j++ {
			matrix[i][j] = float32(rng.IntN(2)*2 - 1)
		}
	}
	return matrix
}

// simHash computes the SimHash of a vector using random Gaussian projections
func (e *MuveraEncoder) simHash(vec []float32, gaussians [][]float32) uint64 {
	var result uint64
	distancer := e.dotDistancerProvider.New(vec)

	for i := 0; i < e.config.KSim; i++ {
		dotProduct, err := distancer.Distance(gaussians[i])
		if err != nil {
			return 0.0
		}
		// Set bit based on sign of dot product
		if dotProduct < 0 {
			result |= 1 << uint(i)
		}
	}
	return result
}

func (e *MuveraEncoder) encode(fullVec [][]float32, isDoc bool) []float32 {
	encodedVec := make([]float32, e.config.Repetitions*e.config.NumClusters*e.config.DProjections)

	// For each repetition
	tmpVec := make([]float32, e.config.NumClusters*e.config.Dimensions)
	for rep := 0; rep < e.config.Repetitions; rep++ {
		// Get SimHash for each token
		repetitionClusterCounts := make([]uint16, e.config.NumClusters)
		clusterMappings := make([]uint64, len(fullVec))
		for relative, token := range fullVec {
			cluster := e.simHash(token, e.gaussians[rep])
			clusterMappings[relative] = cluster
			repetitionClusterCounts[cluster]++
			startIdx := cluster * uint64(e.config.Dimensions)
			for i := 0; i < e.config.Dimensions; i++ {
				tmpVec[startIdx+uint64(i)] += token[i]
			}
		}

		// doc ONLY operations
		if isDoc {
			for cluster, count := range repetitionClusterCounts {
				if count == 0 {
					continue
				}
				startIdx := uint64(cluster) * uint64(e.config.Dimensions)
				for i := 0; i < e.config.Dimensions; i++ {
					tmpVec[startIdx+uint64(i)] = (1 / float32(count)) * tmpVec[startIdx+uint64(i)]
				}
			}
			for cluster := uint64(0); cluster < uint64(e.config.NumClusters); cluster++ {
				if repetitionClusterCounts[cluster] == 0 {
					// Find nearest non-empty cluster
					minHamming := float32(math.MaxFloat32)
					nearestPoint := uint64(0)
					for docIdx, clusterMapped := range clusterMappings {
						hamming, err := distancer.HammingBitwise([]uint64{cluster}, []uint64{clusterMapped})
						if err != nil {
							return nil
						}
						if hamming < minHamming {
							minHamming = hamming
							nearestPoint = uint64(docIdx)
						}
					}
					startIdx := cluster * uint64(e.config.Dimensions)
					for i := 0; i < e.config.Dimensions; i++ {
						tmpVec[startIdx+uint64(i)] = fullVec[nearestPoint][i]
					}
				}
			}
		}
		// doc ONLY operations ended

		scale := 1.0 / float32(math.Sqrt(float64(e.config.DProjections)))
		projOffset := rep * e.config.NumClusters * e.config.DProjections
		matrix := e.S[rep]
		// Process each cluster
		for j := 0; j < e.config.NumClusters; j++ {
			// Calculate source and destination offsets
			srcStart := j * e.config.Dimensions
			dstStart := projOffset + (j * e.config.DProjections)

			// Process in chunks of 4 for better cache utilization
			for k := 0; k < e.config.DProjections; k++ {
				var sum float32
				// Process 4 elements at a time
				for l := 0; l < e.config.Dimensions; l += 4 {
					end := l + 4
					if end > e.config.Dimensions {
						end = e.config.Dimensions
					}
					// Unroll the inner loop
					for m := l; m < end; m++ {
						sum += matrix[k][m] * tmpVec[srcStart+m]
					}
				}
				encodedVec[dstStart+k] = sum * scale
			}
		}

		// Reset tmpVec, this is needed only for query encoding
		clear(tmpVec)
	}

	return encodedVec
}

// EncodeQuery encodes a query vector using Muvera
func (e *MuveraEncoder) EncodeQuery(query [][]float32) []float32 {
	return e.encode(query, false)
}

// EncodeDoc encodes a document vector using Muvera
func (e *MuveraEncoder) EncodeDoc(fullDoc [][]float32) []float32 {
	return e.encode(fullDoc, true)
}

// ConfigError reports why the encoder cannot be initialized from its config, nil if it can
// or if a previously persisted encoder was loaded in its place.
func (e *MuveraEncoder) ConfigError() error {
	if e.configErr == nil {
		return nil
	}
	return fmt.Errorf("invalid muvera config: %w", e.configErr)
}

func (e *MuveraEncoder) Dimensions() int {
	return e.config.Dimensions
}

func MuveraBytesFromFloat32(vec []float32) []byte {
	slice := make([]byte, len(vec)*4)
	byteops.CopySliceToBytes(slice, vec)
	return slice
}

func MuveraFromBytes(bytes []byte) []float32 {
	vec := make([]float32, len(bytes)/4)
	byteops.CopyBytesToSlice(vec, bytes)
	return vec
}

func (e *MuveraEncoder) GetMuveraVectorForID(id uint64, bucketName string) ([]float32, error) {
	// pinned for the read: an unpinned pointer can be shut down between the
	// lookup and the Get, unmapping the segments underneath it
	bucket, release := e.muveraStore.AcquireBucketForRead(bucketName)
	if bucket == nil {
		return nil, fmt.Errorf("muvera bucket %q: %w", bucketName, lsmkv.ErrBucketNotFound)
	}
	defer release()

	var idBytes [8]byte
	binary.BigEndian.PutUint64(idBytes[:], id)
	muveraBytes, err := bucket.Get(idBytes[:])
	if err != nil {
		return nil, fmt.Errorf("getting vector for id: %w", err)
	}
	if len(muveraBytes) == 0 {
		return nil, storobj.NewErrNotFoundf(id, "GetMuveraVectorForID")
	}

	return MuveraFromBytes(muveraBytes), nil
}

// MuveraData is an alias for the MuveraData type in entities/vectorindex/compression.
type MuveraData = compression.MuveraData

type CommitLogger interface {
	AddMuvera(MuveraData) error
}

func (e *MuveraEncoder) PersistMuvera(logger CommitLogger) error {
	return logger.AddMuvera(MuveraData{
		KSim:         uint32(e.config.KSim),
		NumClusters:  uint32(e.config.NumClusters),
		Dimensions:   uint32(e.config.Dimensions),
		DProjections: uint32(e.config.DProjections),
		Repetitions:  uint32(e.config.Repetitions),
		Gaussians:    e.gaussians,
		S:            e.S,
	})
}

func (e *MuveraEncoder) LoadMuveraConfig(data MuveraData) {
	e.configErr = nil
	e.config.KSim = int(data.KSim)
	e.config.NumClusters = int(data.NumClusters)
	e.config.Dimensions = int(data.Dimensions)
	e.config.DProjections = int(data.DProjections)
	e.config.Repetitions = int(data.Repetitions)
	e.gaussians = data.Gaussians
	e.S = data.S
}
