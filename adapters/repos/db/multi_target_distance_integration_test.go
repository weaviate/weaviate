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

//go:build integrationTest

package db

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/searchparams"
	vectorIndexCommon "github.com/weaviate/weaviate/entities/vectorindex/common"
	entflat "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// Test_MultiTargetSearchByDistance pins weaviate/weaviate#13834: a
// multi-target search with a distance threshold must return exactly the
// objects whose COMBINED distance is within the threshold. The combined
// threshold was passed to every per-target search, which drops an object
// whose per-target distances are all above it even though their weighted sum
// is not (negative dot distances, or weights below 1), so it never reached the
// combination; and a threshold of 0 or below was never applied to the combined
// distance. Runs on one and three shards, by distance alone and with a limit
// above the object count, where the result must be the same.
func Test_MultiTargetSearchByDistance(t *testing.T) {
	const (
		dims    = 4
		objects = 40
	)
	targets := []string{"a", "b"}

	type combination struct {
		name string
		tc   *dto.TargetCombination
	}
	combinations := []combination{
		{"sum", &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}}},
		{"average", &dto.TargetCombination{Type: dto.Average, Weights: []float32{0.5, 0.5}}},
		{"minimum", &dto.TargetCombination{Type: dto.Minimum}},
		{"manual weights below 1", &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0.2, 0.3}}},
		{"manual weights above 1", &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{2, 0.5}}},
		{"manual weight zero", &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0, 1}}},
		{"manual weight negative", &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{-0.5, 1}}},
	}

	type indexCase struct {
		name   string
		config func(distance string) (string, schemaConfig.VectorIndexConfig)
	}
	indexes := []indexCase{
		{"flat", func(d string) (string, schemaConfig.VectorIndexConfig) {
			c := entflat.NewDefaultUserConfig()
			c.Distance = d
			return c.IndexType(), c
		}},
		{"hnsw", func(d string) (string, schemaConfig.VectorIndexConfig) {
			c := enthnsw.NewDefaultUserConfig()
			c.Distance = d
			return c.IndexType(), c
		}},
	}

	metrics := []string{
		vectorIndexCommon.DistanceDot,
		vectorIndexCommon.DistanceCosine,
		vectorIndexCommon.DistanceL2Squared,
		vectorIndexCommon.DistanceManhattan,
	}

	layouts := []struct {
		name  string
		state func() *sharding.State
	}{{"one shard", singleShardState}, {"three shards", multiShardState}}

	for _, layout := range layouts {
		for _, idx := range indexes {
			for _, metric := range metrics {
				t.Run(fmt.Sprintf("%s, %s %s", layout.name, idx.name, metric), func(t *testing.T) {
					ctx := context.Background()
					className := fmt.Sprintf("MultiTargetDist_%s_%s", idx.name, sanitizeMetric(metric))
					indexType, cfg := idx.config(metric)
					class := &models.Class{
						Class:               className,
						InvertedIndexConfig: invertedConfig(),
						VectorConfig: map[string]models.VectorConfig{
							"a": {Vectorizer: noopVectorizerConfig(), VectorIndexType: indexType, VectorIndexConfig: cfg},
							"b": {Vectorizer: noopVectorizerConfig(), VectorIndexType: indexType, VectorIndexConfig: cfg},
						},
					}
					repo := openTestDatabase(t, t.TempDir(), layout.state(), monitoring.GetMetrics(), nil, nil, class)
					t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })

					rnd := rand.New(rand.NewSource(13834))
					vec := func() []float32 {
						v := make([]float32, dims)
						for i := range v {
							v[i] = rnd.Float32()*2 - 1
						}
						return v
					}

					stored := map[strfmt.UUID]map[string][]float32{}
					for i := 0; i < objects; i++ {
						id := strfmt.UUID(uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("%s-%d", className, i))).String())
						vecs := map[string][]float32{"a": vec(), "b": vec()}
						stored[id] = vecs
						require.NoError(t, repo.PutObject(ctx, &models.Object{ID: id, Class: className}, nil, vecs, nil, nil, 0))
					}
					query := map[string][]float32{"a": vec(), "b": vec()}

					for _, comb := range combinations {
						combined := map[strfmt.UUID]float64{}
						for id, vecs := range stored {
							da := referenceDistance(metric, query["a"], vecs["a"])
							db := referenceDistance(metric, query["b"], vecs["b"])
							if comb.tc.Type == dto.Minimum {
								combined[id] = math.Min(da, db)
							} else {
								combined[id] = float64(comb.tc.Weights[0])*da + float64(comb.tc.Weights[1])*db
							}
						}

						// thresholds halfway between consecutive combined distances,
						// so float rounding cannot move an object across one
						sorted := make([]float64, 0, len(combined))
						for _, d := range combined {
							sorted = append(sorted, d)
						}
						sort.Float64s(sorted)
						for _, q := range []int{3, 10, 20, 30} {
							threshold := (sorted[q-1] + sorted[q]) / 2

							for _, limit := range []int{filters.LimitFlagSearchByDist, 100} {
								t.Run(fmt.Sprintf("%s, threshold %.4f (%d objects), limit %d", comb.name, threshold, q, limit), func(t *testing.T) {
									want := []string{}
									for id, d := range combined {
										if d <= threshold {
											want = append(want, id.String())
										}
									}
									sort.Strings(want)

									res, err := repo.VectorSearch(ctx, dto.GetParams{
										ClassName:  className,
										Pagination: &filters.Pagination{Limit: limit},
										NearVector: &searchparams.NearVector{
											Distance:     threshold,
											WithDistance: true,
										},
										TargetVectorCombination: comb.tc,
										AdditionalProperties:    additional.Properties{Distance: true},
									}, targets, []models.Vector{query["a"], query["b"]})
									require.NoError(t, err)

									got := make([]string, 0, len(res))
									for _, r := range res {
										got = append(got, r.ID.String())
										assert.LessOrEqual(t, float64(r.Dist), threshold+1e-4,
											"object %s returned with combined distance above the threshold", r.ID)
									}
									sort.Strings(got)
									assert.Equal(t, want, got, "objects within the combined threshold")
								})
							}
						}
					}
				})
			}
		}
	}
}

func sanitizeMetric(m string) string {
	out := []byte(m)
	for i, c := range out {
		if c == '-' {
			out[i] = '_'
		}
	}
	return string(out)
}

// referenceDistance is the distance Weaviate reports for a metric, computed
// independently of the distancer package.
func referenceDistance(metric string, x, y []float32) float64 {
	var dot, nx, ny, l2, l1 float64
	for i := range x {
		a, b := float64(x[i]), float64(y[i])
		dot += a * b
		nx += a * a
		ny += b * b
		l2 += (a - b) * (a - b)
		l1 += math.Abs(a - b)
	}
	switch metric {
	case vectorIndexCommon.DistanceDot:
		return -dot
	case vectorIndexCommon.DistanceCosine:
		return 1 - dot/(math.Sqrt(nx)*math.Sqrt(ny))
	case vectorIndexCommon.DistanceL2Squared:
		return l2
	case vectorIndexCommon.DistanceManhattan:
		return l1
	default:
		panic("unsupported metric " + metric)
	}
}
