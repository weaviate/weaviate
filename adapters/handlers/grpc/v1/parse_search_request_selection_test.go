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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	vectorIndex "github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/byteops"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// TestParseHybridSelection: hybrid diversity is carried on the top-level
func TestParseHybridSelection(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}

	mmr := func() *pb.Selection {
		return &pb.Selection{Selection: &pb.Selection_Mmr{
			Mmr: &pb.Selection_MMR{Limit: ptr(uint32(3)), Balance: ptr(float32(0))},
		}}
	}

	t.Run("top-level Hybrid selection reaches GetParams.Selection", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: classname,
			HybridSearch: &pb.Hybrid{
				Query:      "q",
				Selection:  mmr(),
				NearVector: &pb.NearVector{VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3})},
			},
		}, cfg)
		require.NoError(t, err)
		require.NotNil(t, out.Selection)
		require.NotNil(t, out.Selection.MMR)
		require.Equal(t, uint32(3), out.Selection.MMR.Limit)
		require.Equal(t, float32(0), out.Selection.MMR.Balance)
	})

	t.Run("selection on hybrid near_vector sub-query is rejected", func(t *testing.T) {
		_, err := parser.Search(&pb.SearchRequest{
			Collection: classname,
			HybridSearch: &pb.Hybrid{
				Query: "q",
				NearVector: &pb.NearVector{
					VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
					Selection:   mmr(),
				},
			},
		}, cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "top-level hybrid search")
		require.Contains(t, err.Error(), "near_vector")
	})

	t.Run("selection on hybrid near_text sub-query is rejected", func(t *testing.T) {
		_, err := parser.Search(&pb.SearchRequest{
			Collection: classname,
			HybridSearch: &pb.Hybrid{
				Query: "q",
				NearText: &pb.NearTextSearch{
					Query:     []string{"cats"},
					Selection: mmr(),
				},
			},
		}, cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "top-level hybrid search")
		require.Contains(t, err.Error(), "near_text")
	})

	t.Run("no selection leaves GetParams.Selection nil", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection:   classname,
			HybridSearch: &pb.Hybrid{Query: "q"},
		}, cfg)
		require.NoError(t, err)
		require.Nil(t, out.Selection)
	})
}

func TestParseSelectionLimitValidation(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}

	mmr := func(limit *uint32) *pb.Selection {
		return &pb.Selection{Selection: &pb.Selection_Mmr{
			Mmr: &pb.Selection_MMR{Limit: limit, Balance: ptr(float32(0.5))},
		}}
	}

	tests := []struct {
		name    string
		limit   *uint32
		wantErr bool
	}{
		{"unset limit errors", nil, true},
		{"zero limit errors", ptr(uint32(0)), true},
		{"limit of 1 is allowed", ptr(uint32(1)), false},
	}
	for _, tt := range tests {
		t.Run(tt.name+" on near_vector", func(t *testing.T) {
			_, err := parser.Search(&pb.SearchRequest{
				Collection: classname,
				NearVector: &pb.NearVector{
					VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
					Selection:   mmr(tt.limit),
				},
			}, cfg)
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "MMR limit")
			} else {
				require.NoError(t, err)
			}
		})
		t.Run(tt.name+" on hybrid", func(t *testing.T) {
			_, err := parser.Search(&pb.SearchRequest{
				Collection: classname,
				HybridSearch: &pb.Hybrid{
					Query:     "q",
					Selection: mmr(tt.limit),
				},
			}, cfg)
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "MMR limit")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestParseSelectionMultiVectorRejected(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}

	mmr := func() *pb.Selection {
		return &pb.Selection{Selection: &pb.Selection_Mmr{
			Mmr: &pb.Selection_MMR{Limit: ptr(uint32(3)), Balance: ptr(float32(0))},
		}}
	}

	t.Run("named multi-vector target errors", func(t *testing.T) {
		_, err := parser.Search(&pb.SearchRequest{
			Collection: multiVecClassWithColBERT,
			NearVector: &pb.NearVector{
				Vectors: []*pb.Vectors{
					{VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
				},
				TargetVectors: []string{"custom_colbert"},
				Selection:     mmr(),
			},
		}, cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "multi-vector")
	})

	t.Run("default (unnamed) multi-vector target errors", func(t *testing.T) {
		_, err := parser.Search(&pb.SearchRequest{
			Collection: legacyMultiVecClass,
			HybridSearch: &pb.Hybrid{
				Query:     "q",
				Selection: mmr(),
			},
		}, cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "multi-vector")
	})

	t.Run("default single-vector target is allowed", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: classname,
			HybridSearch: &pb.Hybrid{
				Query:     "q",
				Selection: mmr(),
			},
		}, cfg)
		require.NoError(t, err)
		require.NotNil(t, out.Selection)
	})
}

func TestParseSelectionMinDistance(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}

	mmr := func(minDistance *float32) *pb.Selection {
		return &pb.Selection{Selection: &pb.Selection_Mmr{
			Mmr: &pb.Selection_MMR{Limit: ptr(uint32(3)), Balance: ptr(float32(1)), MinDistance: minDistance},
		}}
	}

	tests := []struct {
		name        string
		collection  string
		minDistance *float32
		want        float32
		wantErr     string
	}{
		{name: "unset leaves it disabled", collection: classname},
		{name: "zero leaves it disabled", collection: classname, minDistance: ptr(float32(0))},
		{name: "positive value is carried over", collection: classname, minDistance: ptr(float32(0.05)), want: 0.05},
		{name: "negative errors", collection: classname, minDistance: ptr(float32(-0.1)), wantErr: "MMR min distance"},
		{name: "NaN errors", collection: classname, minDistance: ptr(float32(math.NaN())), wantErr: "MMR min distance"},
		{name: "infinite errors", collection: classname, minDistance: ptr(float32(math.Inf(1))), wantErr: "MMR min distance"},
		{name: "dot distance errors", collection: dotClass, minDistance: ptr(float32(0.05)), wantErr: "dot distance"},
		{name: "dot distance without it is allowed", collection: dotClass},
		{name: "dot distance with zero is allowed", collection: dotClass, minDistance: ptr(float32(0))},
	}
	for _, tt := range tests {
		reqs := map[string]*pb.SearchRequest{
			"near_vector": {
				Collection: tt.collection,
				NearVector: &pb.NearVector{
					VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
					Selection:   mmr(tt.minDistance),
				},
			},
			"hybrid": {
				Collection:   tt.collection,
				HybridSearch: &pb.Hybrid{Query: "q", Selection: mmr(tt.minDistance)},
			},
		}
		for kind, req := range reqs {
			t.Run(tt.name+" on "+kind, func(t *testing.T) {
				out, err := parser.Search(req, cfg)
				if tt.wantErr != "" {
					require.Error(t, err)
					require.Contains(t, err.Error(), tt.wantErr)
					return
				}
				require.NoError(t, err)
				require.NotNil(t, out.Selection)
				require.Equal(t, tt.want, out.Selection.MMR.MinDistance)
			})
		}
	}

	t.Run("distance is resolved per target vector", func(t *testing.T) {
		class := &models.Class{VectorConfig: map[string]models.VectorConfig{
			"dot": {VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceDot}},
			"cos": {VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine}},
		}}
		require.Equal(t, vectorIndex.DistanceDot, targetVectorDistance(class, "dot"))
		require.Equal(t, vectorIndex.DistanceCosine, targetVectorDistance(class, "cos"))
		require.Empty(t, targetVectorDistance(class, "missing"))
		require.Empty(t, targetVectorDistance(class, ""))
	})
}
