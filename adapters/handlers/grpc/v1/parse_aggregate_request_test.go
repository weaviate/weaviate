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

package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/handlers/graphql/local/common_filters"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func TestGRPCAggregateRequest(t *testing.T) {
	tests := []struct {
		name  string
		req   *pb.AggregateRequest
		out   *aggregation.Params
		error bool
	}{
		{
			name: "mixed vector input near vector targeting legacy vector",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Aggregations: []*pb.AggregateRequest_Aggregation{
					{
						Property: "first",
						Aggregation: &pb.AggregateRequest_Aggregation_Text_{
							Text: &pb.AggregateRequest_Aggregation_Text{
								Count: true,
							},
						},
					},
				},
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Alpha: 0.5,
						NearText: &pb.NearTextSearch{
							Query:     []string{"hello"},
							Certainty: ptr(0.6),
						},
					},
				},
			},
			out: &aggregation.Params{
				ClassName: schema.ClassName(mixedVectorsClass),
				Properties: []aggregation.ParamProperty{
					{
						Name: "first",
						Aggregators: []aggregation.Aggregator{
							{
								Type: "count",
							},
						},
					},
				},
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Alpha: 0.5,
					NearTextParams: &searchparams.NearTextParams{
						Values:    []string{"hello"},
						Certainty: 0.6,
					},
					FusionAlgorithm: common_filters.HybridFusionDefault,
				},
			},
			error: false,
		},
		{
			name: "mixed vector input near vector targeting named vector",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Aggregations: []*pb.AggregateRequest_Aggregation{
					{
						Property: "first",
						Aggregation: &pb.AggregateRequest_Aggregation_Text_{
							Text: &pb.AggregateRequest_Aggregation_Text{
								Count: true,
							},
						},
					},
				},
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Alpha: 0.5,
						NearText: &pb.NearTextSearch{
							Query:     []string{"hello"},
							Certainty: ptr(0.6),
						},
						Targets: &pb.Targets{TargetVectors: []string{"first_vec"}},
					},
				},
			},
			out: &aggregation.Params{
				ClassName: schema.ClassName(mixedVectorsClass),
				Properties: []aggregation.ParamProperty{
					{
						Name: "first",
						Aggregators: []aggregation.Aggregator{
							{
								Type: "count",
							},
						},
					},
				},
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Alpha: 0.5,
					NearTextParams: &searchparams.NearTextParams{
						TargetVectors: []string{"first_vec"},
						Values:        []string{"hello"},
						Certainty:     0.6,
					},
					FusionAlgorithm: common_filters.HybridFusionDefault,
					TargetVectors:   []string{"first_vec"},
				},
			},
			error: false,
		},
		{
			name: "multiple target vectors",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Alpha: 0.5,
						NearText: &pb.NearTextSearch{
							Query:     []string{"hello"},
							Certainty: ptr(0.6),
						},
						Targets: &pb.Targets{TargetVectors: []string{"first_vec", "second_vec"}},
					},
				},
			},
			error: true,
		},
		{
			name: "hybrid with alpha",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Query: "hello",
						Alpha: 0.5,
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Query:           "hello",
					Alpha:           0.5,
					FusionAlgorithm: common_filters.HybridFusionDefault,
				},
			},
			error: false,
		},
		{
			name: "hybrid with alpha_param SET",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Query:         "hello",
						AlphaParam:    ptr(float32(0.5)),
						UseAlphaParam: true,
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Query:           "hello",
					Alpha:           0.5,
					FusionAlgorithm: common_filters.HybridFusionDefault,
				},
			},
			error: false,
		},
		{
			name: "hybrid with alpha_param UNSET",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Query:         "hello",
						UseAlphaParam: true,
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Query:           "hello",
					Alpha:           common_filters.DefaultAlpha,
					FusionAlgorithm: common_filters.HybridFusionDefault,
				},
			},
			error: false,
		},
		{
			name: "hybrid with defaults",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Query: "hello",
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Query:           "hello",
					FusionAlgorithm: common_filters.HybridFusionDefault,
				},
			},
			error: false,
		},
		{
			name: "near vector with per-target vectors and single target",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_NearVector{
					NearVector: &pb.NearVector{
						Targets:          &pb.Targets{TargetVectors: []string{"first_vec"}},
						VectorForTargets: []*pb.VectorForTarget{{Name: "first_vec", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}}},
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
					TargetVectors: []string{"first_vec"},
				},
			},
			error: false,
		},
		{
			name: "hybrid near vector with per-target vectors and single target",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Alpha: 0.5,
						NearVector: &pb.NearVector{
							VectorForTargets: []*pb.VectorForTarget{{Name: "first_vec", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}}},
						},
						Targets: &pb.Targets{TargetVectors: []string{"first_vec"}},
					},
				},
			},
			out: &aggregation.Params{
				ClassName:        schema.ClassName(mixedVectorsClass),
				IncludeMetaCount: true,
				Hybrid: &searchparams.HybridSearch{
					Alpha:           0.5,
					FusionAlgorithm: common_filters.HybridFusionDefault,
					NearVectorParams: &searchparams.NearVector{
						Vectors:       []models.Vector{[]float32{1, 2, 3}},
						TargetVectors: []string{"first_vec"},
					},
					TargetVectors: []string{"first_vec"},
				},
			},
			error: false,
		},
		{
			name: "hybrid vector_bytes not a multiple of 4",
			req: &pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{Alpha: 0.5, Query: "q", VectorBytes: make([]byte, 5)},
				},
			},
			error: true,
		},
		{
			name: "text top occurrences without a limit",
			req: &pb.AggregateRequest{
				Collection: mixedVectorsClass,
				Aggregations: []*pb.AggregateRequest_Aggregation{{
					Property:    "first",
					Aggregation: &pb.AggregateRequest_Aggregation_Text_{Text: &pb.AggregateRequest_Aggregation_Text{TopOccurences: true}},
				}},
			},
			out: &aggregation.Params{
				ClassName: schema.ClassName(mixedVectorsClass),
				Properties: []aggregation.ParamProperty{{
					Name:        "first",
					Aggregators: []aggregation.Aggregator{aggregation.NewTopOccurrencesAggregator(nil)},
				}},
			},
		},
		{
			name: "text top occurrences with a limit",
			req: &pb.AggregateRequest{
				Collection: mixedVectorsClass,
				Aggregations: []*pb.AggregateRequest_Aggregation{{
					Property: "first",
					Aggregation: &pb.AggregateRequest_Aggregation_Text_{Text: &pb.AggregateRequest_Aggregation_Text{
						TopOccurences: true, TopOccurencesLimit: ptr(uint32(3)),
					}},
				}},
			},
			out: &aggregation.Params{
				ClassName: schema.ClassName(mixedVectorsClass),
				Properties: []aggregation.ParamProperty{{
					Name:        "first",
					Aggregators: []aggregation.Aggregator{aggregation.NewTopOccurrencesAggregator(ptr(3))},
				}},
			},
		},
	}

	parser := NewAggregateParser(getClass, namespacing.Disabled, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := parser.Aggregate(tt.req)
			if tt.error {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.EqualValues(t, tt.out, out)
			}
		})
	}
}

func TestGRPCAggregateHybridMinimumOrTokensMatch(t *testing.T) {
	tests := []struct {
		name    string
		minimum int32
		wantErr bool
	}{
		{name: "negative", minimum: -1, wantErr: true},
		{name: "zero", minimum: 0},
		{name: "positive", minimum: 2},
	}

	parser := NewAggregateParser(getClass, namespacing.Disabled, nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := parser.Aggregate(&pb.AggregateRequest{
				Collection:   mixedVectorsClass,
				ObjectsCount: true,
				Search: &pb.AggregateRequest_Hybrid{
					Hybrid: &pb.Hybrid{
						Query: "apple banana",
						Bm25SearchOperator: &pb.SearchOperatorOptions{
							Operator:             pb.SearchOperatorOptions_OPERATOR_OR,
							MinimumOrTokensMatch: &tt.minimum,
						},
					},
				},
			})

			if tt.wantErr {
				require.EqualError(t, err, "minimumOrTokensMatch must be greater than or equal to 0")
				require.Nil(t, out)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, out)
			require.NotNil(t, out.Hybrid)
			require.Equal(t, int(tt.minimum), out.Hybrid.MinimumOrTokensMatch)
			require.Equal(t, pb.SearchOperatorOptions_OPERATOR_OR.String(), out.Hybrid.SearchOperator)
		})
	}
}
