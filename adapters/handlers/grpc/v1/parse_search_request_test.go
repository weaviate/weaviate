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
	"fmt"
	"math"
	"sort"
	"testing"

	"github.com/weaviate/weaviate/adapters/handlers/graphql/local/common_filters"
	"github.com/weaviate/weaviate/usecases/byteops"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents/additional/generate"
	"github.com/weaviate/weaviate/usecases/modulecomponents/additional/rank"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearAudio"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearDepth"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearImage"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearImu"
	nearText2 "github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearText"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearThermal"
	"github.com/weaviate/weaviate/usecases/modulecomponents/arguments/nearVideo"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	vectorIndex "github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/flat"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const (
	UUID3 = "a4de3ca0-6975-464f-b23b-adddd83630d7"
	UUID4 = "7e10ec81-a26d-4ac7-8264-3e3e05397ddc"
)

// TODO amourao: add operator and minimum should match to the tests
var (
	classname                = "TestClass"
	refClass1                = "OtherClass"
	refClass2                = "AnotherClass"
	dotClass                 = "DotClass"
	objClass                 = "ObjClass"
	multiVecClass            = "MultiVecClass"
	multiVecClassWithColBERT = "MultiVecClassWithColBERT"
	singleNamedVecClass      = "SingleNamedVecClass"
	regularWithColBERTClass  = "RegularWithColBERTClass"
	mixedVectorsClass        = "MixedVectorsClass"
	boostClass               = "BoostClass"
	legacyMultiVecClass      = "LegacyMultiVecClass"

	scheme = schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class: classname,
					Properties: []*models.Property{
						{Name: "name", DataType: schema.DataTypeText.PropString()},
						{Name: "int", DataType: schema.DataTypeInt.PropString()},
						{Name: "number", DataType: schema.DataTypeNumber.PropString()},
						{Name: "floats", DataType: schema.DataTypeNumberArray.PropString()},
						{Name: "uuid", DataType: schema.DataTypeUUID.PropString()},
						{Name: "ref", DataType: []string{refClass1}},
						{Name: "multiRef", DataType: []string{refClass1, refClass2}},
					},
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DefaultDistanceMetric},
				},
				{
					Class: boostClass,
					Properties: []*models.Property{
						{Name: "name", DataType: schema.DataTypeText.PropString()},
						{Name: "int", DataType: schema.DataTypeInt.PropString()},
						{Name: "number", DataType: schema.DataTypeNumber.PropString()},
						{Name: "floats", DataType: schema.DataTypeNumberArray.PropString()},
						{Name: "date", DataType: schema.DataTypeDate.PropString()},
						{Name: "location", DataType: schema.DataTypeGeoCoordinates.PropString(), GeoIndexType: models.PropertyGeoIndexTypeBkd},
					},
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DefaultDistanceMetric},
				},
				{
					Class: refClass1,
					Properties: []*models.Property{
						{Name: "something", DataType: schema.DataTypeText.PropString()},
						{Name: "somethings", DataType: schema.DataTypeTextArray.PropString()},
						{Name: "ref2", DataType: []string{refClass2}},
					},
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DefaultDistanceMetric},
				},
				{
					Class: refClass2,
					Properties: []*models.Property{
						{Name: "else", DataType: schema.DataTypeText.PropString()},
						{Name: "ref3", DataType: []string{refClass2}},
					},
				},
				{
					Class: dotClass,
					Properties: []*models.Property{
						{Name: "something", DataType: schema.DataTypeText.PropString()},
					},
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceDot},
				},
				{
					Class: objClass,
					Properties: []*models.Property{
						{
							Name:     "something",
							DataType: schema.DataTypeObject.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "name",
									DataType: schema.DataTypeText.PropString(),
								},
								{
									Name:     "else",
									DataType: schema.DataTypeObject.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "name",
											DataType: schema.DataTypeText.PropString(),
										},
									},
								},
								{
									Name:     "elses",
									DataType: schema.DataTypeObjectArray.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "name",
											DataType: schema.DataTypeText.PropString(),
										},
									},
								},
							},
						},
					},
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DefaultDistanceMetric},
				},
				{
					Class: multiVecClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					VectorConfig: map[string]models.VectorConfig{
						"custom": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
						"first": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"second": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
					},
				},
				{
					Class: multiVecClassWithColBERT,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					VectorConfig: map[string]models.VectorConfig{
						"custom": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
						"custom_colbert": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine, Multivector: hnsw.MultivectorConfig{Enabled: true}},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
						"first": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"second": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
					},
				},
				{
					Class: singleNamedVecClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					VectorConfig: map[string]models.VectorConfig{
						"default": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
					},
				},
				{
					Class: regularWithColBERTClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					VectorConfig: map[string]models.VectorConfig{
						"regular_no_type": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
						"regular_unspecified": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"regular_fp32": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"regular_fp32_and_name": {
							VectorIndexType:   "flat",
							VectorIndexConfig: flat.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"colbert_fp32": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine, Multivector: hnsw.MultivectorConfig{Enabled: true}},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
						"colbert_fp32_2": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine, Multivector: hnsw.MultivectorConfig{Enabled: true}},
							Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
						},
					},
				},
				{
					Class: legacyMultiVecClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					Vectorizer:        "text2vec-contextionary",
					VectorIndexType:   "hnsw",
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine, Multivector: hnsw.MultivectorConfig{Enabled: true}},
				},
				{
					Class: mixedVectorsClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					Vectorizer:        "text2vec-contextionary",
					VectorIndexType:   "hnsw",
					VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
					VectorConfig: map[string]models.VectorConfig{
						"first_vec": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
						"second_vec": {
							VectorIndexType:   "hnsw",
							VectorIndexConfig: hnsw.UserConfig{Distance: vectorIndex.DistanceCosine},
							Vectorizer:        map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
					},
				},
			},
		},
	}
)

func TestGRPCSearchRequest(t *testing.T) {
	one := float64(1.0)

	defaultTestClassProps := search.SelectProperties{{Name: "name", IsPrimitive: true}, {Name: "int", IsPrimitive: true}, {Name: "number", IsPrimitive: true}, {Name: "floats", IsPrimitive: true}, {Name: "uuid", IsPrimitive: true}}
	defaultNamedVecProps := search.SelectProperties{{Name: "first", IsPrimitive: true}}

	defaultPagination := &filters.Pagination{Limit: 10}
	quorum := pb.ConsistencyLevel_CONSISTENCY_LEVEL_QUORUM
	someString1 := "a word"
	someString2 := "other"

	tests := []struct {
		name  string
		req   *pb.SearchRequest
		out   dto.GetParams
		error bool
	}{
		{
			name: "hybrid neartext",
			req: &pb.SearchRequest{
				Collection: classname,
				Metadata:   &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{
					Query: "query",
					NearText: &pb.NearTextSearch{
						Query:    []string{"first and", "second", "query"},
						MoveTo:   &pb.NearTextSearch_Move{Force: 0.5, Concepts: []string{"first", "and second"}, Uuids: []string{UUID3, UUID4}},
						MoveAway: &pb.NearTextSearch_Move{Force: 0.3, Concepts: []string{"second to last", "really last"}, Uuids: []string{UUID4}},
					},
				},
			},
			out: dto.GetParams{
				ClassName:  classname,
				Pagination: defaultPagination,
				HybridSearch: &searchparams.HybridSearch{
					Query:           "query",
					FusionAlgorithm: common_filters.HybridRelativeScoreFusion,
					NearTextParams: &searchparams.NearTextParams{
						Limit:        10, // default
						Values:       []string{"first and", "second", "query"},
						MoveTo:       searchparams.ExploreMove{Force: 0.5, Values: []string{"first", "and second"}},
						MoveAwayFrom: searchparams.ExploreMove{Force: 0.3, Values: []string{"second to last", "really last"}},
					},
				},

				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "hybrid nearvector returns all named vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},

				HybridSearch: &pb.Hybrid{
					Alpha: 1.0,
					Query: "nearvecquery",
					NearVector: &pb.NearVector{
						VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
						Certainty:   &one,
						Distance:    &one,
					},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				HybridSearch: &searchparams.HybridSearch{
					Alpha:           1.0,
					Query:           "nearvecquery",
					FusionAlgorithm: 1,
					NearVectorParams: &searchparams.NearVector{
						Vectors:       []models.Vector{[]float32{1, 2, 3}},
						Certainty:     1.0,
						Distance:      1.0,
						WithDistance:  true,
						TargetVectors: []string{"custom"},
					},
					TargetVectors: []string{"custom"},
				},
			},
			error: false,
		},
		{
			name: "hybrid nearvector returns all named vectors with fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},

				HybridSearch: &pb.Hybrid{
					Alpha: 1.0,
					Query: "nearvecquery",
					NearVector: &pb.NearVector{
						Certainty: &one,
						Distance:  &one,
						Vectors: []*pb.Vectors{
							{
								VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
								Type:        pb.Vectors_VECTOR_TYPE_SINGLE_FP32,
							},
						},
					},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				HybridSearch: &searchparams.HybridSearch{
					Alpha:           1.0,
					Query:           "nearvecquery",
					FusionAlgorithm: 1,
					NearVectorParams: &searchparams.NearVector{
						Vectors:       []models.Vector{[]float32{1, 2, 3}},
						Certainty:     1.0,
						Distance:      1.0,
						WithDistance:  true,
						TargetVectors: []string{"custom"},
					},
					TargetVectors: []string{"custom"},
				},
			},
			error: false,
		},
		{
			name: "hybrid nearvector returns all named vectors with colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClassWithColBERT,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},

				HybridSearch: &pb.Hybrid{
					Alpha: 1.0,
					Query: "nearvecquery",
					NearVector: &pb.NearVector{
						Certainty: &one,
						Distance:  &one,
						Vectors: []*pb.Vectors{
							{
								VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{
									{1, 2, 3},
									{11, 22, 33},
									{111, 222, 333},
								}),
								Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32,
							},
						},
					},
					TargetVectors: []string{"custom_colbert"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClassWithColBERT,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second", "custom_colbert"}, Vector: true, NoProps: true},
				HybridSearch: &searchparams.HybridSearch{
					Alpha:           1.0,
					Query:           "nearvecquery",
					FusionAlgorithm: 1,
					NearVectorParams: &searchparams.NearVector{
						Vectors:       []models.Vector{[][]float32{{1, 2, 3}, {11, 22, 33}, {111, 222, 333}}},
						Certainty:     1.0,
						Distance:      1.0,
						WithDistance:  true,
						TargetVectors: []string{"custom_colbert"},
					},
					TargetVectors: []string{"custom_colbert"},
				},
			},
			error: false,
		},
		{
			name: "nearvector with fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Distance: &one,
					Vectors: []*pb.Vectors{
						{
							VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3}),
							Type:        pb.Vectors_VECTOR_TYPE_SINGLE_FP32,
						},
					},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
					Distance:      1.0,
					WithDistance:  true,
					TargetVectors: []string{"custom"},
				},
			},
			error: false,
		},
		{
			name: "nearvector with colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClassWithColBERT,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Certainty: &one,
					Vectors: []*pb.Vectors{
						{
							VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}}),
							Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
						},
					},
					TargetVectors: []string{"custom_colbert"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClassWithColBERT,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second", "custom_colbert"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[][]float32{{1, 2, 3}}},
					Certainty:     1.0,
					TargetVectors: []string{"custom_colbert"},
				},
			},
			error: false,
		},
		{
			name: "near text wrong uuid format",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearText: &pb.NearTextSearch{
					Query:  []string{"first"},
					MoveTo: &pb.NearTextSearch_Move{Force: 0.5, Uuids: []string{"not a uuid"}},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name:  "No classname",
			req:   &pb.SearchRequest{},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "No return values given",
			req:  &pb.SearchRequest{Collection: classname},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: defaultTestClassProps,
			},
			error: false,
		},
		{
			name: "Empty return properties given",
			req:  &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{}, AdditionalProperties: additional.Properties{
					NoProps: true,
				},
			},
			error: false,
		},
		{
			name: "Empty return properties given with new default logic",
			req:  &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{}, AdditionalProperties: additional.Properties{
					NoProps: true,
				},
			},
			error: false,
		},
		{
			name: "No return values given for dot distance",
			req:  &pb.SearchRequest{Collection: dotClass},
			out: dto.GetParams{
				ClassName: dotClass, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "something", IsPrimitive: true}},
			},
			error: false,
		},
		{
			name: "Metadata return values",
			req:  &pb.SearchRequest{Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false, IsConsistent: true}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				AdditionalProperties: additional.Properties{
					Vector:       true,
					NoProps:      false,
					IsConsistent: true,
				},
			},
			error: false,
		},
		{
			name: "Metadata ID only query",
			req:  &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{}, Metadata: &pb.MetadataRequest{Uuid: true}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: search.SelectProperties{},
				AdditionalProperties: additional.Properties{
					ID:      true,
					NoProps: true,
				},
			},
			error: false,
		},
		{
			name: "Metadata ID only query using new default logic",
			req:  &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{}, Metadata: &pb.MetadataRequest{Uuid: true}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: search.SelectProperties{},
				AdditionalProperties: additional.Properties{
					ID:      true,
					NoProps: true,
				},
			},
			error: false,
		},
		{
			name: "Properties return all nonref values",
			req:  &pb.SearchRequest{Collection: classname},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: defaultTestClassProps,
			},
			error: false,
		},
		{
			name: "Vectors returns all named vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:        []float32{1, 2, 3},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					TargetVectors: []string{"custom"},
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
				},
			},
			error: false,
		},
		{
			name: "Vectors returns all named fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3})},
					},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					TargetVectors: []string{"custom"},
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
				},
			},
			error: false,
		},
		{
			name: "Vectors returns all named colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClassWithColBERT,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}, {1, 2, 3}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
					},
					TargetVectors: []string{"custom_colbert"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClassWithColBERT,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second", "custom_colbert"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					TargetVectors: []string{"custom_colbert"},
					Vectors:       []models.Vector{[][]float32{{1, 2, 3}, {1, 2, 3}}},
				},
			},
			error: false,
		},
		{
			name: "Should error when passed ColBERT vectors when normal vectors are only supported",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}, {1, 2, 3}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
					},
					TargetVectors: []string{"custom"},
				},
			},
			error: true,
		},
		{
			name: "Vectors throws error if no target vectors are given",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector: []float32{1, 2, 3},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Vectors does not throw error if more than one target vectors are given",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:        []float32{1, 2, 3},
					TargetVectors: []string{"custom", "first"},
				},
			},
			out: dto.GetParams{
				ClassName:            multiVecClass,
				Pagination:           defaultPagination,
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}},
					TargetVectors: []string{"custom", "first"},
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum},
			}, error: false,
		},
		{
			name: "Properties return all nonref values with new default logic",
			req:  &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{ReturnAllNonrefProperties: true}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: defaultTestClassProps,
			},
			error: false,
		},
		{
			name: "Properties return all nonref values with ref and specific props using new default logic",
			req: &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{
				ReturnAllNonrefProperties: true,
				RefProperties: []*pb.RefPropertiesRequest{{
					ReferenceProperty: "ref",
					TargetCollection:  refClass1,
					Metadata:          &pb.MetadataRequest{Vector: true, Certainty: false},
					Properties:        &pb.PropertiesRequest{NonRefProperties: []string{"something"}},
				}},
			}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: append(defaultTestClassProps,
					search.SelectProperty{Name: "ref", IsPrimitive: false, Refs: []search.SelectClass{
						{
							ClassName:            refClass1,
							RefProperties:        search.SelectProperties{{Name: "something", IsPrimitive: true}},
							AdditionalProperties: additional.Properties{Vector: true},
						},
					}},
				),
			},
			error: false,
		},
		{
			name: "Properties return all nonref values with ref and all nonref props using new default logic",
			req: &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{
				ReturnAllNonrefProperties: true,
				RefProperties: []*pb.RefPropertiesRequest{{
					ReferenceProperty: "ref",
					TargetCollection:  refClass1,
					Metadata:          &pb.MetadataRequest{Vector: true, Certainty: false},
					Properties:        &pb.PropertiesRequest{ReturnAllNonrefProperties: true},
				}},
			}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: append(defaultTestClassProps,
					search.SelectProperty{Name: "ref", IsPrimitive: false, Refs: []search.SelectClass{
						{
							ClassName: refClass1,
							RefProperties: search.SelectProperties{
								{Name: "something", IsPrimitive: true},
								{Name: "somethings", IsPrimitive: true},
							},
							AdditionalProperties: additional.Properties{Vector: true},
						},
					}},
				),
			},
			error: false,
		},
		{
			name: "Properties return values only ref",
			req: &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{
				RefProperties: []*pb.RefPropertiesRequest{
					{
						ReferenceProperty: "ref",
						TargetCollection:  refClass1,
						Metadata:          &pb.MetadataRequest{Vector: true, Certainty: false},
						Properties:        &pb.PropertiesRequest{NonRefProperties: []string{"something"}},
					},
				},
			}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, Refs: []search.SelectClass{{ClassName: refClass1, RefProperties: search.SelectProperties{{Name: "something", IsPrimitive: true}}, AdditionalProperties: additional.Properties{
					Vector: true,
				}}}}},
			},
			error: false,
		},
		{
			name: "Properties return values only ref using new default logic",
			req: &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{
				RefProperties: []*pb.RefPropertiesRequest{
					{
						ReferenceProperty: "ref",
						TargetCollection:  refClass1,
						Metadata:          &pb.MetadataRequest{Vector: true, Certainty: false},
						Properties:        &pb.PropertiesRequest{NonRefProperties: []string{"something"}},
					},
				},
			}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, Refs: []search.SelectClass{{ClassName: refClass1, RefProperties: search.SelectProperties{{Name: "something", IsPrimitive: true}}, AdditionalProperties: additional.Properties{
					Vector: true,
				}}}}},
			},
			error: false,
		},
		{
			name: "Properties return values non-ref",
			req:  &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"name", "Number"}}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "name", IsPrimitive: true}, {Name: "number", IsPrimitive: true}},
			},
			error: false,
		},
		{
			name: "Properties return values non-ref with new default logic",
			req:  &pb.SearchRequest{Uses_123Api: true, Collection: classname, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"name", "Number"}}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "name", IsPrimitive: true}, {Name: "number", IsPrimitive: true}},
			},
			error: false,
		},
		{
			name: "ref returns no values given",
			req:  &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{RefProperties: []*pb.RefPropertiesRequest{{ReferenceProperty: "ref", TargetCollection: refClass1}}}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, Refs: []search.SelectClass{{ClassName: refClass1, RefProperties: search.SelectProperties{{Name: "something", IsPrimitive: true}, {Name: "somethings", IsPrimitive: true}}}}}},
			},
			error: false,
		},
		{
			name:  "Properties return values multi-ref (no linked class with error)",
			req:   &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{RefProperties: []*pb.RefPropertiesRequest{{ReferenceProperty: "multiRef", Metadata: &pb.MetadataRequest{Vector: true, Certainty: false}, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"something"}}}}}},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Properties return values multi-ref",
			req: &pb.SearchRequest{Collection: classname, Properties: &pb.PropertiesRequest{RefProperties: []*pb.RefPropertiesRequest{
				{ReferenceProperty: "multiRef", TargetCollection: refClass1, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false}, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"something"}}},
				{ReferenceProperty: "MultiRef", TargetCollection: refClass2, Metadata: &pb.MetadataRequest{Uuid: true}, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"Else"}}},
			}}},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, Properties: search.SelectProperties{
					{Name: "multiRef", IsPrimitive: false, Refs: []search.SelectClass{{ClassName: refClass1, RefProperties: search.SelectProperties{{Name: "something", IsPrimitive: true}}, AdditionalProperties: additional.Properties{Vector: true}}}},
					{Name: "multiRef", IsPrimitive: false, Refs: []search.SelectClass{{ClassName: refClass2, RefProperties: search.SelectProperties{{Name: "else", IsPrimitive: true}}, AdditionalProperties: additional.Properties{ID: true}}}},
				},
			},
			error: false,
		},
		{
			name: "hybrid ranked",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{Query: "query", FusionType: pb.Hybrid_FUSION_TYPE_RANKED, Alpha: 0.75, Properties: []string{"name", "Number"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRankedFusion, Alpha: 0.75, Properties: []string{"name", "number"}},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "hybrid ranked groupby",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				GroupBy:      &pb.GroupBy{Path: []string{"name"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				HybridSearch: &pb.Hybrid{Query: "query", FusionType: pb.Hybrid_FUSION_TYPE_RANKED, Alpha: 0.75, Properties: []string{"name", "Number"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRankedFusion, Alpha: 0.75, Properties: []string{"name", "number"}},
				GroupBy:              &searchparams.GroupBy{Property: "name", Groups: 2, ObjectsPerGroup: 3, Properties: defaultTestClassProps},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false, Group: true},
			},
			error: false,
		},
		{
			name: "hybrid targetvectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{TargetVectors: []string{"first"}, Query: "query", FusionType: pb.Hybrid_FUSION_TYPE_RANKED, Alpha: 0.75, Properties: []string{"first"}},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{TargetVectors: []string{"first"}, Query: "query", FusionAlgorithm: common_filters.HybridRankedFusion, Alpha: 0.75, Properties: []string{"first"}},
				Properties:           defaultNamedVecProps,
				AdditionalProperties: additional.Properties{Vectors: []string{"custom", "first", "second"}, NoProps: false, Vector: true},
			},
			error: false,
		},
		{
			name: "hybrid relative",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{Query: "query", FusionType: pb.Hybrid_FUSION_TYPE_RELATIVE_SCORE},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRelativeScoreFusion},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "hybrid default",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{Query: "query"},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRelativeScoreFusion},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "hybrid with alpha_param set",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{Query: "query", AlphaParam: ptr(float32(0.25)), UseAlphaParam: true},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRelativeScoreFusion, Alpha: 0.25},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "hybrid with alpha_param unset",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true, Certainty: false},
				HybridSearch: &pb.Hybrid{Query: "query", UseAlphaParam: true},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination, HybridSearch: &searchparams.HybridSearch{Query: "query", FusionAlgorithm: common_filters.HybridRelativeScoreFusion, Alpha: common_filters.DefaultAlpha},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "bm25",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name", "Number"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				KeywordRanking:       &searchparams.KeywordRanking{Query: "query", Properties: []string{"name", "number"}, Type: "bm25"},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
			},
			error: false,
		},
		{
			name: "bm25 groupby",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy:    &pb.GroupBy{Path: []string{"name"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name", "Number"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				KeywordRanking:       &searchparams.KeywordRanking{Query: "query", Properties: []string{"name", "number"}, Type: "bm25"},
				GroupBy:              &searchparams.GroupBy{Property: "name", Groups: 2, ObjectsPerGroup: 3, Properties: defaultTestClassProps},
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false, Group: true},
			},
			error: false,
		},
		{
			name: "filter simple",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "test"},
					On:        []string{"name"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter simple (new type)",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "test"}, Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "name"}}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter uuid",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: UUID3}, On: []string{"uuid"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On:       &filters.Path{Class: schema.ClassName(classname), Property: "uuid"},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: UUID3, Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter or",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_OR, Filters: []*pb.Filters{
					{Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "test"}, On: []string{"name"}},
					{Operator: pb.Filters_OPERATOR_NOT_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "other"}, On: []string{"name"}},
				}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						Operator: filters.OperatorOr,
						Operands: []filters.Clause{
							{
								Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
								On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
								Operator: filters.OperatorEqual,
							},
							{
								Value:    &filters.Value{Value: "other", Type: schema.DataTypeText},
								On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
								Operator: filters.OperatorNotEqual,
							},
						},
					},
				},
			},
			error: false,
		},
		{
			name: "filter and",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_AND, Filters: []*pb.Filters{
					{Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "test"}, On: []string{"name"}},
					{Operator: pb.Filters_OPERATOR_NOT_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "other"}, On: []string{"name"}},
				}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						Operator: filters.OperatorAnd,
						Operands: []filters.Clause{
							{
								Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
								On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
								Operator: filters.OperatorEqual,
							},
							{
								Value:    &filters.Value{Value: "other", Type: schema.DataTypeText},
								On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
								Operator: filters.OperatorNotEqual,
							},
						},
					},
				},
			},
			error: false,
		},
		{
			name: "filter not",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_NOT, Filters: []*pb.Filters{
					{Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "test"}, On: []string{"name"}},
				}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						Operator: filters.OperatorNot,
						Operands: []filters.Clause{
							{
								Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
								On:       &filters.Path{Class: schema.ClassName(classname), Property: "name"},
								Operator: filters.OperatorEqual,
							},
						},
					},
				},
			},
			error: false,
		},
		{
			name: "filter reference",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_LESS_THAN, TestValue: &pb.Filters_ValueText{ValueText: "test"}, On: []string{"ref", refClass1, "something"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child:    &filters.Path{Class: schema.ClassName(refClass1), Property: "something"},
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter reference (new filters)",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_LESS_THAN, TestValue: &pb.Filters_ValueText{ValueText: "test"}, Target: &pb.FilterTarget{Target: &pb.FilterTarget_SingleTarget{SingleTarget: &pb.FilterReferenceSingleTarget{On: "ref", Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "something"}}}}}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child:    &filters.Path{Class: schema.ClassName(refClass1), Property: "something"},
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "nested ref",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_LESS_THAN, TestValue: &pb.Filters_ValueText{ValueText: "test"}, On: []string{"ref", refClass1, "ref2", refClass2, "ref3", refClass2, "else"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child: &filters.Path{
								Class:    schema.ClassName(refClass1),
								Property: "ref2",
								Child: &filters.Path{
									Class:    schema.ClassName(refClass2),
									Property: "ref3",
									Child: &filters.Path{
										Class:    schema.ClassName(refClass2),
										Property: "else",
									},
								},
							},
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: "test", Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter reference on array prop with contains",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_CONTAINS_ANY, TestValue: &pb.Filters_ValueTextArray{ValueTextArray: &pb.TextArray{Values: []string{"text"}}}, On: []string{"ref", refClass1, "somethings"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child: &filters.Path{
								Class:    schema.ClassName(refClass1),
								Property: "somethings",
							},
						},
						Operator: filters.ContainsAny,
						Value:    &filters.Value{Value: []string{"text"}, Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "filter reference",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueText{ValueText: "test"},
					On:        []string{"ref", refClass1}, // two values do not work, property is missing
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "length filter ref",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					On:        []string{"ref", refClass1, "len(something)"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child: &filters.Path{
								Class:    schema.ClassName(refClass1),
								Property: "len(something)",
							},
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "count filter single target ref old",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					On:        []string{"ref"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "count filter single target ref new",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					Target:    &pb.FilterTarget{Target: &pb.FilterTarget_Count{Count: &pb.FilterReferenceCount{On: "ref"}}},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "count filter multi target ref old",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					On:        []string{"multiRef"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "multiRef",
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "count filter multi target ref new",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					Target: &pb.FilterTarget{Target: &pb.FilterTarget_Count{Count: &pb.FilterReferenceCount{
						On: "multiRef",
					}}},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "multiRef",
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "length filter",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_LESS_THAN,
					TestValue: &pb.Filters_ValueInt{ValueInt: 3},
					On:        []string{"len(name)"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "len(name)",
						},
						Operator: filters.OperatorLessThan,
						Value:    &filters.Value{Value: 3, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "contains all filter with int value on float prop",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_CONTAINS_ALL,
					TestValue: &pb.Filters_ValueIntArray{ValueIntArray: &pb.IntArray{Values: []int64{3}}},
					On:        []string{"floats"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "floats",
						},
						Operator: filters.ContainsAll,
						Value:    &filters.Value{Value: []float64{3}, Type: schema.DataTypeNumber},
					},
				},
			},
			error: false,
		},
		{
			name: "contains none filter with text value",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_CONTAINS_NONE,
					TestValue: &pb.Filters_ValueTextArray{ValueTextArray: &pb.TextArray{Values: []string{"name1", "name2"}}},
					On:        []string{"name"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "name",
						},
						Operator: filters.ContainsNone,
						Value:    &filters.Value{Value: []string{"name1", "name2"}, Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},

		{
			name: "filter reference on array prop with contains",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Filters: &pb.Filters{Operator: pb.Filters_OPERATOR_CONTAINS_ANY, TestValue: &pb.Filters_ValueTextArray{ValueTextArray: &pb.TextArray{Values: []string{"text"}}}, On: []string{"ref", refClass1, "somethings"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "ref",
							Child: &filters.Path{
								Class:    schema.ClassName(refClass1),
								Property: "somethings",
							},
						},
						Operator: filters.ContainsAny,
						Value:    &filters.Value{Value: []string{"text"}, Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},

		{
			name: "metadata filter id",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: UUID4},
					On:        []string{filters.InternalPropID},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: filters.InternalPropID,
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: UUID4, Type: schema.DataTypeText},
					},
				},
			},
			error: false,
		},
		{
			name: "metadata filter time",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "2022-03-18T20:26:34.586-05:00"},
					On:        []string{filters.InternalPropCreationTimeUnix},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{NoProps: false},
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: filters.InternalPropCreationTimeUnix,
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: "2022-03-18T20:26:34.586-05:00", Type: schema.DataTypeDate},
					},
				},
			},
			error: false,
		},
		{
			name: "filter on integer property with uncoercable text value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "fish"},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with coercable text (int) value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1"},
					On:        []string{"int"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "int",
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: 1, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "filter on integer property with text value that is a fractional float",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1.2"},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with text value that is a whole-number float",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1.0"},
					On:        []string{"int"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "int",
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: 1, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "filter on integer property with fractional float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: 1.2},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with whole-number float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: 1.0},
					On:        []string{"int"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "int",
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: 1, Type: schema.DataTypeInt},
					},
				},
			},
			error: false,
		},
		{
			name: "filter on integer property with NaN float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: math.NaN()},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with +Inf float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: math.Inf(1)},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with -Inf float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: math.Inf(-1)},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with out-of-range float value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueNumber{ValueNumber: 1e30},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on integer property with out-of-range text value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1e30"},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "containsAll on integer array with NaN float element",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_CONTAINS_ALL,
					TestValue: &pb.Filters_ValueNumberArray{ValueNumberArray: &pb.NumberArray{Values: []float64{math.NaN()}}},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "containsAll on integer array with out-of-range float element",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_CONTAINS_ALL,
					TestValue: &pb.Filters_ValueNumberArray{ValueNumberArray: &pb.NumberArray{Values: []float64{1e30}}},
					On:        []string{"int"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on number property with uncoercable text value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "fish"},
					On:        []string{"number"},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "filter on number property with coercable text (int) value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1"},
					On:        []string{"number"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "number",
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: 1.0, Type: schema.DataTypeNumber},
					},
				},
			},
			error: false,
		},
		{
			name: "filter on number property with coercable text (float) value",
			req: &pb.SearchRequest{
				Collection: classname,
				Filters: &pb.Filters{
					Operator:  pb.Filters_OPERATOR_EQUAL,
					TestValue: &pb.Filters_ValueText{ValueText: "1.2"},
					On:        []string{"number"},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				Filters: &filters.LocalFilter{
					Root: &filters.Clause{
						On: &filters.Path{
							Class:    schema.ClassName(classname),
							Property: "number",
						},
						Operator: filters.OperatorEqual,
						Value:    &filters.Value{Value: 1.2, Type: schema.DataTypeNumber},
					},
				},
			},
			error: false,
		},
		{
			name: "near text search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearText: &pb.NearTextSearch{
					Query:    []string{"first and", "second", "query"},
					MoveTo:   &pb.NearTextSearch_Move{Force: 0.5, Concepts: []string{"first", "and second"}, Uuids: []string{UUID3, UUID4}},
					MoveAway: &pb.NearTextSearch_Move{Force: 0.3, Concepts: []string{"second to last", "really last"}, Uuids: []string{UUID4}},
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearText": &nearText2.NearTextParams{
						Values: []string{"first and", "second", "query"},
						MoveTo: nearText2.ExploreMove{
							Force:  0.5,
							Values: []string{"first", "and second"},
							Objects: []nearText2.ObjectMove{
								{ID: UUID3, Beacon: crossref.NewLocalhost(classname, UUID3).String()},
								{ID: UUID4, Beacon: crossref.NewLocalhost(classname, UUID4).String()},
							},
						},
						MoveAwayFrom: nearText2.ExploreMove{
							Force:  0.3,
							Values: []string{"second to last", "really last"},
							Objects: []nearText2.ObjectMove{
								{ID: UUID4, Beacon: crossref.NewLocalhost(classname, UUID4).String()},
							},
						},
						Limit: 10, // default
					},
				},
			},
			error: false,
		},
		{
			name: "near audio search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearAudio: &pb.NearAudioSearch{
					Audio: "audio file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearAudio": &nearAudio.NearAudioParams{
						Audio: "audio file",
					},
				},
			},
			error: false,
		},
		{
			name: "near video search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearVideo: &pb.NearVideoSearch{
					Video: "video file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearVideo": &nearVideo.NearVideoParams{
						Video: "video file",
					},
				},
			},
			error: false,
		},
		{
			name: "near image search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearImage: &pb.NearImageSearch{
					Image: "image file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearImage": &nearImage.NearImageParams{
						Image: "image file",
					},
				},
			},
			error: false,
		},
		{
			name: "near depth search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearDepth: &pb.NearDepthSearch{
					Depth: "depth file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearDepth": &nearDepth.NearDepthParams{
						Depth: "depth file",
					},
				},
			},
			error: false,
		},
		{
			name: "near thermal search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearThermal: &pb.NearThermalSearch{
					Thermal: "thermal file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearThermal": &nearThermal.NearThermalParams{
						Thermal: "thermal file",
					},
				},
			},
			error: false,
		},
		{
			name: "near IMU search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				NearImu: &pb.NearIMUSearch{
					Imu: "IMU file",
				},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:           defaultTestClassProps,
				AdditionalProperties: additional.Properties{Vector: true, NoProps: false},
				ModuleParams: map[string]interface{}{
					"nearIMU": &nearImu.NearIMUParams{
						IMU: "IMU file",
					},
				},
			},
			error: false,
		},
		{
			name: "Consistency",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				ConsistencyLevel: &quorum,
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties:            defaultTestClassProps,
				AdditionalProperties:  additional.Properties{Vector: true, NoProps: false},
				ReplicationProperties: &additional.ReplicationProperties{ConsistencyLevel: "QUORUM"},
			},
			error: false,
		},
		{
			name: "Generative",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				Generative: &pb.GenerativeSearch{SingleResponsePrompt: someString1, GroupedResponseTask: someString2, GroupedProperties: []string{"one", "two"}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: append(defaultTestClassProps, []search.SelectProperty{{Name: "one", IsPrimitive: true}, {Name: "two", IsPrimitive: true}}...),
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
					ModuleParams: map[string]interface{}{
						"generate": &generate.Params{Prompt: &someString1, Task: &someString2, Properties: []string{"one", "two"}, PropertiesToExtract: []string{"one", "two"}},
					},
				},
			},
			error: false,
		},
		{
			name: "Generative without properties",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true}, Properties: &pb.PropertiesRequest{NonRefProperties: []string{}},
				Generative: &pb.GenerativeSearch{GroupedResponseTask: someString2},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
					ModuleParams: map[string]interface{}{
						"generate": &generate.Params{Task: &someString2, PropertiesToExtract: []string{"name", "int", "number", "floats", "uuid"}},
					},
				},
			},
			error: false,
		},
		{
			name: "Sort",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				SortBy: []*pb.SortBy{{Ascending: false, Path: []string{"name"}}},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: defaultTestClassProps,
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
				},
				Sort: []filters.Sort{{Order: "desc", Path: []string{"name"}}},
			},
			error: false,
		},
		{
			name: "Sort and vector search",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				SortBy:     []*pb.SortBy{{Ascending: false, Path: []string{"name"}}},
				NearVector: &pb.NearVector{Vector: []float32{1, 2, 3}},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "group by normal prop",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy:    &pb.GroupBy{Path: []string{"name"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				NearVector: &pb.NearVector{Vector: []float32{1, 2, 3}},
				Properties: &pb.PropertiesRequest{},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: search.SelectProperties{{Name: "name", IsPrimitive: true, IsObject: false}},
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
					Group:   true,
				},
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}},
				GroupBy:    &searchparams.GroupBy{Groups: 2, ObjectsPerGroup: 3, Property: "name", Properties: search.SelectProperties{{Name: "name", IsPrimitive: true, IsObject: false}}},
			},
			error: false,
		},
		{
			name: "group by ref prop",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy:    &pb.GroupBy{Path: []string{"ref"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				NearVector: &pb.NearVector{Vector: []float32{1, 2, 3}},
				Properties: &pb.PropertiesRequest{},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, IsObject: false}},
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
					Group:   true,
				},
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}},
				GroupBy:    &searchparams.GroupBy{Groups: 2, ObjectsPerGroup: 3, Property: "ref", Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, IsObject: false}}},
			},
			error: false,
		},
		{
			name: "group by ref prop with fp32 vectors",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy: &pb.GroupBy{Path: []string{"ref"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceToBytes([]float32{1, 2, 3})},
					},
				},
				Properties: &pb.PropertiesRequest{},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, IsObject: false}},
				AdditionalProperties: additional.Properties{
					Vector:  true,
					NoProps: false,
					Group:   true,
				},
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}},
				GroupBy:    &searchparams.GroupBy{Groups: 2, ObjectsPerGroup: 3, Property: "ref", Properties: search.SelectProperties{{Name: "ref", IsPrimitive: false, IsObject: false}}},
			},
			error: false,
		},
		{
			name: "should error group by ref prop with unsupported colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy: &pb.GroupBy{Path: []string{"ref"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}, {11, 22, 33}, {111, 222, 333}}), Index: 0, Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
					},
				},
				Properties: &pb.PropertiesRequest{},
			},
			error: true,
		},
		{
			name: "group by with too long path",
			req: &pb.SearchRequest{
				Collection: classname, Metadata: &pb.MetadataRequest{Vector: true},
				GroupBy:    &pb.GroupBy{Path: []string{"ref", "Class"}, NumberOfGroups: 2, ObjectsPerGroup: 3},
				NearVector: &pb.NearVector{Vector: []float32{1, 2, 3}},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Object properties return",
			req: &pb.SearchRequest{
				Collection: objClass,
				Properties: &pb.PropertiesRequest{
					ObjectProperties: []*pb.ObjectPropertiesRequest{
						{
							PropName:            "something",
							PrimitiveProperties: []string{"name"},
							ObjectProperties: []*pb.ObjectPropertiesRequest{
								{
									PropName:            "else",
									PrimitiveProperties: []string{"name"},
								},
								{
									PropName:            "elses",
									PrimitiveProperties: []string{"name"},
								},
							},
						},
					},
				},
			},
			out: dto.GetParams{
				ClassName: objClass, Pagination: defaultPagination,
				Properties: search.SelectProperties{
					{
						Name: "something", IsPrimitive: false, IsObject: true,
						Props: search.SelectProperties{
							{Name: "name", IsPrimitive: true},
							{
								Name: "else", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
							{
								Name: "elses", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
						},
					},
				},
			},
		},
		{
			name: "Empty return values given nested",
			req:  &pb.SearchRequest{Collection: objClass},
			out: dto.GetParams{
				ClassName: objClass, Pagination: defaultPagination,
				Properties: search.SelectProperties{
					{
						Name: "something", IsPrimitive: false, IsObject: true,
						Props: search.SelectProperties{
							{Name: "name", IsPrimitive: true},
							{
								Name: "else", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
							{
								Name: "elses", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
						},
					},
				},
			},
			error: false,
		},
		{
			name: "No return values given nested with new default logic",
			req:  &pb.SearchRequest{Uses_123Api: true, Collection: objClass, Properties: &pb.PropertiesRequest{ReturnAllNonrefProperties: true}},
			out: dto.GetParams{
				ClassName: objClass, Pagination: defaultPagination,
				Properties: search.SelectProperties{
					{
						Name: "something", IsPrimitive: false, IsObject: true,
						Props: search.SelectProperties{
							{Name: "name", IsPrimitive: true},
							{
								Name: "else", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
							{
								Name: "elses", IsPrimitive: false, IsObject: true,
								Props: search.SelectProperties{{
									Name: "name", IsPrimitive: true,
								}},
							},
						},
					},
				},
			},
			error: false,
		},
		{
			name: "Rerank without query",
			req: &pb.SearchRequest{
				Collection: classname,
				Rerank:     &pb.Rerank{Property: someString1},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: append(defaultTestClassProps, search.SelectProperty{Name: someString1, IsPrimitive: true}),
				AdditionalProperties: additional.Properties{
					NoProps:      false,
					ModuleParams: map[string]interface{}{"rerank": &rank.Params{Property: &someString1}},
				},
			},
			error: false,
		},
		{
			name: "Rerank with query",
			req: &pb.SearchRequest{
				Collection: classname,
				Rerank:     &pb.Rerank{Property: someString1, Query: &someString2},
			},
			out: dto.GetParams{
				ClassName: classname, Pagination: defaultPagination,
				Properties: append(defaultTestClassProps, search.SelectProperty{Name: someString1, IsPrimitive: true}),
				AdditionalProperties: additional.Properties{
					NoProps:      false,
					ModuleParams: map[string]interface{}{"rerank": &rank.Params{Property: &someString1, Query: &someString2}},
				},
			},
			error: false,
		},

		{
			name: "Target vector join min",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_MIN},
				},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}}, TargetVectors: []string{"first", "second"}},
			},
			error: false,
		},
		{
			name: "Target vector join avg",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_AVERAGE},
				},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Average, Weights: []float32{0.5, 0.5}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}}, TargetVectors: []string{"first", "second"}},
			},
			error: false,
		},
		{
			name: "Target vector join manual weights",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_MANUAL, WeightsForTargets: []*pb.WeightsForTarget{{Target: "first", Weight: 0.1}, {Target: "second", Weight: 0.8}}},
				},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0.1, 0.8}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3}}, TargetVectors: []string{"first", "second"}},
			},
			error: false,
		},
		{
			name: "Target vector join manual weights missing",
			req: &pb.SearchRequest{
				Collection: classname,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_MANUAL, WeightsForTargets: []*pb.WeightsForTarget{{Target: "first", Weight: 0.1}}},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Target vector join manual weights non-existing",
			req: &pb.SearchRequest{
				Collection: classname,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_MANUAL, WeightsForTargets: []*pb.WeightsForTarget{{Target: "nonExistent", Weight: 0.1}}},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Target vector does not exist",
			req: &pb.SearchRequest{
				Collection: classname,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
					Targets:     &pb.Targets{TargetVectors: []string{"first", "IdoNotExist"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_SUM},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Near vector with targets per vector",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					Targets:         &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_SUM},
					VectorPerTarget: map[string][]byte{"first": byteVector([]float32{1, 2, 3}), "second": byteVector([]float32{1, 2, 3, 4})},
				},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Sum, Weights: []float32{1, 1}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3, 4}}, TargetVectors: []string{"first", "second"}},
			},
			error: false,
		},
		{
			name: "Near vector with vector and targets per vector",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					VectorBytes:     byteVector([]float32{1, 2, 3}),
					Targets:         &pb.Targets{TargetVectors: []string{"first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_SUM},
					VectorPerTarget: map[string][]byte{"first": byteVector([]float32{1, 2, 3}), "second": byteVector([]float32{1, 2, 3, 4})},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Near vector with targets per vector and wrong target vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					VectorBytes:     byteVector([]float32{1, 2, 3}),
					Targets:         &pb.Targets{TargetVectors: []string{"first"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_SUM},
					VectorPerTarget: map[string][]byte{"first": byteVector([]float32{1, 2, 3}), "second": byteVector([]float32{1, 2, 3, 4})},
				},
			},
			out:   dto.GetParams{},
			error: true,
		},
		{
			name: "Near vector with single named vector config and no target",
			req: &pb.SearchRequest{
				Collection: singleNamedVecClass,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
				},
			},
			out: dto.GetParams{
				ClassName: singleNamedVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false,
				},
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}, TargetVectors: []string{"default"}},
			},
			error: false,
		},
		{
			name: "Dont disable certainty for compatible parameters",
			req: &pb.SearchRequest{
				Collection: singleNamedVecClass,
				NearVector: &pb.NearVector{
					VectorBytes: byteVector([]float32{1, 2, 3}),
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: singleNamedVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: true,
				},
				NearVector: &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}, TargetVectors: []string{"default"}},
			},
			error: false,
		},
		{
			name: "Disable certainty for incompatible parameters",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					Targets:         &pb.Targets{TargetVectors: []string{"first", "second"}},
					VectorPerTarget: map[string][]byte{"first": byteVector([]float32{1, 2, 3}), "second": byteVector([]float32{1, 2, 3, 4})},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{1, 2, 3, 4}}, TargetVectors: []string{"first", "second"}},
			},
			error: false,
		},
		{
			name: "Multi vector input",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					Targets:          &pb.Targets{TargetVectors: []string{"first", "first", "second"}},
					VectorForTargets: []*pb.VectorForTarget{{Name: "first", VectorBytes: byteVector([]float32{1, 2, 3})}, {Name: "first", VectorBytes: byteVector([]float32{2, 3, 4})}, {Name: "second", VectorBytes: byteVector([]float32{1, 2, 3, 4})}},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0, 0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{2, 3, 4}, []float32{1, 2, 3, 4}}, TargetVectors: []string{"first", "first", "second"}},
			},
			error: false,
		},
		{
			name: "Multi vector input with weights",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					Targets:          &pb.Targets{TargetVectors: []string{"first", "first", "second"}, Combination: pb.CombinationMethod_COMBINATION_METHOD_TYPE_MANUAL, WeightsForTargets: []*pb.WeightsForTarget{{Target: "first", Weight: 0.1}, {Target: "first", Weight: 0.9}, {Target: "second", Weight: 0.5}}},
					VectorForTargets: []*pb.VectorForTarget{{Name: "first", VectorBytes: byteVector([]float32{1, 2, 3})}, {Name: "first", VectorBytes: byteVector([]float32{2, 3, 4})}, {Name: "second", VectorBytes: byteVector([]float32{1, 2, 3, 4})}},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.ManualWeights, Weights: []float32{0.1, 0.9, 0.5}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{2, 3, 4}, []float32{1, 2, 3, 4}}, TargetVectors: []string{"first", "first", "second"}},
			},
			error: false,
		},
		{
			name: "Multi vector input with fp32 vectors",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				NearVector: &pb.NearVector{
					Targets: &pb.Targets{TargetVectors: []string{"first", "first", "second"}},
					VectorForTargets: []*pb.VectorForTarget{
						{
							Name: "first",
							Vectors: []*pb.Vectors{
								{
									Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
									VectorBytes: byteVectorMulti([][]float32{{1, 2, 3}, {2, 3, 4}}),
								},
							},
						},
						{
							Name: "second",
							Vectors: []*pb.Vectors{
								{
									Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
									VectorBytes: byteVectorMulti([][]float32{{1, 2, 3, 4}}),
								},
							},
						},
					},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: multiVecClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0, 0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{2, 3, 4}, []float32{1, 2, 3, 4}}, TargetVectors: []string{"first", "first", "second"}},
			},
			error: false,
		},
		{
			name: "Multi vector input with mix of fp32 vectors",
			req: &pb.SearchRequest{
				Collection: regularWithColBERTClass,
				NearVector: &pb.NearVector{
					Targets: &pb.Targets{TargetVectors: []string{"regular_no_type", "regular_unspecified", "regular_fp32", "regular_fp32_and_name"}},
					VectorForTargets: []*pb.VectorForTarget{
						{Name: "regular_no_type", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}},
						{Name: "regular_unspecified", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{11, 22, 33}), Type: pb.Vectors_VECTOR_TYPE_UNSPECIFIED}}},
						{Name: "regular_fp32", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{111, 222, 333}), Type: pb.Vectors_VECTOR_TYPE_SINGLE_FP32}}},
						{Name: "regular_fp32_and_name", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3}), Type: pb.Vectors_VECTOR_TYPE_SINGLE_FP32, Name: "regular_fp32_and_name"}}},
					},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: regularWithColBERTClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0, 0, 0}},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}, []float32{11, 22, 33}, []float32{111, 222, 333}, []float32{1, 2, 3}},
					TargetVectors: []string{"regular_no_type", "regular_unspecified", "regular_fp32", "regular_fp32_and_name"},
				},
			},
			error: false,
		},
		{
			name: "Multi vector input with mix of fp32 and colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: regularWithColBERTClass,
				NearVector: &pb.NearVector{
					Targets: &pb.Targets{TargetVectors: []string{"regular_no_type", "regular_unspecified", "regular_fp32", "regular_fp32_and_name", "colbert_fp32"}},
					VectorForTargets: []*pb.VectorForTarget{
						{Name: "regular_no_type", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}},
						{Name: "regular_unspecified", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{11, 22, 33}), Type: pb.Vectors_VECTOR_TYPE_UNSPECIFIED}}},
						{Name: "regular_fp32", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{111, 222, 333}), Type: pb.Vectors_VECTOR_TYPE_SINGLE_FP32}}},
						{Name: "regular_fp32_and_name", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3}), Type: pb.Vectors_VECTOR_TYPE_SINGLE_FP32, Name: "regular_fp32_and_name"}}},
						{Name: "colbert_fp32", Vectors: []*pb.Vectors{
							{VectorBytes: byteVectorMulti([][]float32{{1, 2, 3}, {1, 2, 3}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, Name: "colbert_fp32"},
						}},
					},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: regularWithColBERTClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0, 0, 0, 0}},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}, []float32{11, 22, 33}, []float32{111, 222, 333}, []float32{1, 2, 3}, [][]float32{{1, 2, 3}, {1, 2, 3}}},
					TargetVectors: []string{"regular_no_type", "regular_unspecified", "regular_fp32", "regular_fp32_and_name", "colbert_fp32"},
				},
			},
			error: false,
		},
		{
			name: "Multi vector input with only colbert fp32 vectors",
			req: &pb.SearchRequest{
				Collection: regularWithColBERTClass,
				NearVector: &pb.NearVector{
					Targets: &pb.Targets{TargetVectors: []string{"colbert_fp32", "colbert_fp32_2"}},
					VectorForTargets: []*pb.VectorForTarget{
						{Name: "colbert_fp32", Vectors: []*pb.Vectors{
							{VectorBytes: byteVectorMulti([][]float32{{1, 2, 3}, {1, 2, 3}}), Index: 0, Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, Name: "colbert_fp32"},
						}},
						{Name: "colbert_fp32_2", Vectors: []*pb.Vectors{
							{VectorBytes: byteVectorMulti([][]float32{{11, 22, 33}, {11, 22, 33}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
						}},
					},
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName: regularWithColBERTClass, Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0}},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[][]float32{{1, 2, 3}, {1, 2, 3}}, [][]float32{{11, 22, 33}, {11, 22, 33}}},
					TargetVectors: []string{"colbert_fp32", "colbert_fp32_2"},
				},
			},
			error: false,
		},
		{
			name: "per-target vectors without targets message",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					TargetVectors:    []string{"custom"},
					VectorForTargets: []*pb.VectorForTarget{{Name: "custom", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}}},
				},
			},
			out: dto.GetParams{
				ClassName:               multiVecClass,
				Pagination:              defaultPagination,
				Properties:              search.SelectProperties{},
				AdditionalProperties:    additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}, TargetVectors: []string{"custom"}},
			},
			error: false,
		},
		{
			name: "two per-target vectors without targets message",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					TargetVectors: []string{"custom"},
					VectorForTargets: []*pb.VectorForTarget{{Name: "custom", Vectors: []*pb.Vectors{
						{VectorBytes: byteVector([]float32{1, 2, 3})},
						{VectorBytes: byteVector([]float32{2, 3, 4})},
					}}},
				},
			},
			out: dto.GetParams{
				ClassName:               multiVecClass,
				Pagination:              defaultPagination,
				Properties:              search.SelectProperties{},
				AdditionalProperties:    additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0, 0}},
				NearVector:              &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}, []float32{2, 3, 4}}, TargetVectors: []string{"custom", "custom"}},
			},
			error: false,
		},
		{
			name: "hybrid per-target vectors without targets message",
			req: &pb.SearchRequest{
				Collection: multiVecClass,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				HybridSearch: &pb.Hybrid{
					Alpha: 1.0,
					Query: "nearvecquery",
					NearVector: &pb.NearVector{
						VectorForTargets: []*pb.VectorForTarget{{Name: "custom", Vectors: []*pb.Vectors{{VectorBytes: byteVector([]float32{1, 2, 3})}}}},
					},
					TargetVectors: []string{"custom"},
				},
			},
			out: dto.GetParams{
				ClassName:               multiVecClass,
				Pagination:              defaultPagination,
				Properties:              search.SelectProperties{},
				AdditionalProperties:    additional.Properties{Vectors: []string{"custom", "first", "second"}, Vector: true, NoProps: true},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0}},
				HybridSearch: &searchparams.HybridSearch{
					Alpha:           1.0,
					Query:           "nearvecquery",
					FusionAlgorithm: 1,
					NearVectorParams: &searchparams.NearVector{
						Vectors:       []models.Vector{[]float32{1, 2, 3}},
						TargetVectors: []string{"custom"},
					},
					TargetVectors: []string{"custom"},
				},
			},
			error: false,
		},
		{
			name: "mixed vector input near vector targeting legacy vector",
			req: &pb.SearchRequest{
				Collection: mixedVectorsClass,
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Certainty: ptr(0.6),
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName:  mixedVectorsClass,
				Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: true,
				},
				NearVector: &searchparams.NearVector{
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
					TargetVectors: nil,
					Certainty:     0.6,
				},
			},
			error: false,
		},
		{
			name: "mixed vector input near vector targeting named vector",
			req: &pb.SearchRequest{
				Collection: mixedVectorsClass,
				NearVector: &pb.NearVector{
					Vector: []float32{1, 2, 3},
					Targets: &pb.Targets{
						TargetVectors: []string{"first_vec"},
					},
					Certainty: ptr(0.6),
				},
				Metadata: &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName:  mixedVectorsClass,
				Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: true,
				},
				NearVector: &searchparams.NearVector{
					TargetVectors: []string{"first_vec"},
					Vectors:       []models.Vector{[]float32{1, 2, 3}},
					Certainty:     0.6,
				},
				TargetVectorCombination: &dto.TargetCombination{Type: dto.Minimum, Weights: []float32{0}},
			},
			error: false,
		},
		{
			name: "non vector search with certainty requested",
			req: &pb.SearchRequest{
				Collection: mixedVectorsClass,
				Metadata:   &pb.MetadataRequest{Certainty: true},
			},
			out: dto.GetParams{
				ClassName:  mixedVectorsClass,
				Pagination: defaultPagination,
				Properties: defaultNamedVecProps,
				AdditionalProperties: additional.Properties{
					NoProps: false, Certainty: false,
				},
			},
			error: false,
		},
		{
			name: "MMR selection with multi-vector target should error",
			req: &pb.SearchRequest{
				Collection: multiVecClassWithColBERT,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vectors: []*pb.Vectors{
						{VectorBytes: byteops.Fp32SliceOfSlicesToBytes([][]float32{{1, 2, 3}}), Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32},
					},
					TargetVectors: []string{"custom_colbert"},
					Selection:     &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{}}},
				},
			},
			error: true,
		},
		{
			name: "MMR limit larger than default query limit should error",
			req: &pb.SearchRequest{
				Collection: classname,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Selection: &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{Limit: ptr(uint32(11))}}},
				},
			},
			error: true,
		},
		{
			name: "MMR limit larger than explicit query limit should error",
			req: &pb.SearchRequest{
				Collection: classname,
				Limit:      5,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Selection: &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{Limit: ptr(uint32(6))}}},
				},
			},
			error: true,
		},
		{
			name: "MMR balance below 0 should error",
			req: &pb.SearchRequest{
				Collection: classname,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Selection: &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{Limit: ptr(uint32(5)), Balance: ptr(float32(-0.1))}}},
				},
			},
			error: true,
		},
		{
			name: "MMR balance above 1 should error",
			req: &pb.SearchRequest{
				Collection: classname,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Selection: &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{Limit: ptr(uint32(5)), Balance: ptr(float32(1.1))}}},
				},
			},
			error: true,
		},
		{
			name: "MMR limit equal to query limit is allowed",
			req: &pb.SearchRequest{
				Collection: classname,
				Limit:      5,
				Metadata:   &pb.MetadataRequest{Vector: true},
				Properties: &pb.PropertiesRequest{},
				NearVector: &pb.NearVector{
					Vector:    []float32{1, 2, 3},
					Selection: &pb.Selection{Selection: &pb.Selection_Mmr{Mmr: &pb.Selection_MMR{Limit: ptr(uint32(5)), Balance: ptr(float32(0.5))}}},
				},
			},
			out: dto.GetParams{
				ClassName:            classname,
				Pagination:           &filters.Pagination{Limit: 5},
				Properties:           search.SelectProperties{},
				AdditionalProperties: additional.Properties{Vector: true, NoProps: true},
				NearVector:           &searchparams.NearVector{Vectors: []models.Vector{[]float32{1, 2, 3}}},
				Selection:            &searchparams.Selection{MMR: &searchparams.SelectionMMR{Limit: 5, Balance: 0.5}},
			},
			error: false,
		},
	}

	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := parser.Search(tt.req, &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}})
			if tt.error {
				require.NotNil(t, err)
			} else {
				require.Nil(t, err)
				// The order of vector names in slice is non-deterministic,
				// causing this test to be flaky. Sort first, no more flake
				sortNamedVecs(tt.out.AdditionalProperties.Vectors)
				sortNamedVecs(out.AdditionalProperties.Vectors)
				require.EqualValues(t, tt.out.Properties, out.Properties)
				require.EqualValues(t, tt.out, out)
			}
		})
	}
}

func TestGRPCSearchRequestBoostPropertyTypeValidation(t *testing.T) {
	propertyValue := func(prop string) *pb.Boost_Condition {
		return &pb.Boost_Condition{Condition: &pb.Boost_Condition_PropertyValue{
			PropertyValue: &pb.Boost_PropertyValueFunction{Property: prop},
		}}
	}
	timeDecay := func(prop string) *pb.Boost_Condition {
		return &pb.Boost_Condition{Condition: &pb.Boost_Condition_TimeDecay{
			TimeDecay: &pb.Boost_TimeDecayFunction{Property: prop, Scale: "7d"},
		}}
	}
	numericDecay := func(prop string) *pb.Boost_Condition {
		return &pb.Boost_Condition{Condition: &pb.Boost_Condition_NumericDecay{
			NumericDecay: &pb.Boost_NumericDecayFunction{Property: prop, Scale: 10},
		}}
	}
	geoDecay := func(prop string, scale float64) *pb.Boost_Condition {
		return &pb.Boost_Condition{Condition: &pb.Boost_Condition_GeoDecay{
			GeoDecay: &pb.Boost_GeoDecayFunction{Property: prop, Latitude: 52.5, Longitude: 13.4, Scale: scale},
		}}
	}
	geoDecayWith := func(mutate func(d *pb.Boost_GeoDecayFunction)) *pb.Boost_Condition {
		d := &pb.Boost_GeoDecayFunction{Property: "location", Latitude: 52.5, Longitude: 13.4, Scale: 1000}
		mutate(d)
		return &pb.Boost_Condition{Condition: &pb.Boost_Condition_GeoDecay{GeoDecay: d}}
	}

	tests := []struct {
		name  string
		cond  *pb.Boost_Condition
		error bool
	}{
		{"property_value on number is valid", propertyValue("number"), false},
		{"property_value on int is valid", propertyValue("int"), false},
		{"property_value on text errors", propertyValue("name"), true},
		{"property_value on number array errors", propertyValue("floats"), true},
		{"property_value on nonexistent property errors", propertyValue("doesNotExist"), true},
		{"property_value on nested path errors", propertyValue("number.foo"), true},
		{"time_decay on date is valid", timeDecay("date"), false},
		{"time_decay on number errors", timeDecay("number"), true},
		{"time_decay on text errors", timeDecay("name"), true},
		{"time_decay on nonexistent property errors", timeDecay("doesNotExist"), true},
		{"time_decay on nested path errors", timeDecay("date.foo"), true},
		{"numeric_decay on number is valid", numericDecay("number"), false},
		{"numeric_decay on int is valid", numericDecay("int"), false},
		{"numeric_decay on date errors", numericDecay("date"), true},
		{"numeric_decay on nonexistent property errors", numericDecay("doesNotExist"), true},
		{"numeric_decay on nested path errors", numericDecay("number.foo"), true},
		{"geo_decay on geoCoordinates is valid", geoDecay("location", 1000), false},
		{"geo_decay on number errors", geoDecay("number", 1000), true},
		{"geo_decay on text errors", geoDecay("name", 1000), true},
		{"geo_decay on nonexistent property errors", geoDecay("doesNotExist", 1000), true},
		{"geo_decay on nested path errors", geoDecay("location.latitude", 1000), true},
		{"geo_decay without a property errors", geoDecay("", 1000), true},
		{"geo_decay with a zero scale errors", geoDecay("location", 0), true},
		{"geo_decay with a negative scale errors", geoDecay("location", -5), true},
		{"geo_decay with a NaN scale errors", geoDecay("location", math.NaN()), true},
		{"geo_decay with an infinite scale errors", geoDecay("location", math.Inf(1)), true},
		{"geo_decay with a negative offset errors", geoDecayWith(func(d *pb.Boost_GeoDecayFunction) { d.Offset = ptr(-1.0) }), true},
		{"geo_decay with an offset is valid", geoDecayWith(func(d *pb.Boost_GeoDecayFunction) { d.Offset = ptr(250.0) }), false},
		{"geo_decay with a NaN origin errors", geoDecayWith(func(d *pb.Boost_GeoDecayFunction) { d.Latitude = float32(math.NaN()) }), true},
		{"geo_decay with a decay value above 1 errors", geoDecayWith(func(d *pb.Boost_GeoDecayFunction) { d.DecayValue = ptr(float32(1.5)) }), true},
		{"geo_decay with a curve is valid", geoDecayWith(func(d *pb.Boost_GeoDecayFunction) { d.Curve = ptr(pb.Boost_DECAY_CURVE_GAUSS) }), false},
	}

	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := &pb.SearchRequest{
				Collection: boostClass,
				Boost:      &pb.Boost{Conditions: []*pb.Boost_Condition{tt.cond}},
			}
			_, err := parser.Search(req, &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}})
			if tt.error {
				require.NotNil(t, err)
			} else {
				require.Nil(t, err)
			}
		})
	}
}

func TestGRPCSearchRequestGeoOperators(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}
	onLocation := &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "location"}}
	box := &pb.Filters_ValueGeoBox{ValueGeoBox: &pb.GeoBoundingBoxFilter{
		SouthLatitude: 47, WestLongitude: 5, NorthLatitude: 55, EastLongitude: 15,
	}}
	geoRange := &pb.Filters_ValueGeo{ValueGeo: &pb.GeoCoordinatesFilter{Latitude: 52.5, Longitude: 13.4, Distance: 1000}}

	t.Run("a geo box filter", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: boostClass,
			Filters:    &pb.Filters{Operator: pb.Filters_OPERATOR_WITHIN_GEO_BOX, Target: onLocation, TestValue: box},
		}, cfg)
		require.NoError(t, err)
		require.NotNil(t, out.Filters)
		assert.Equal(t, filters.OperatorWithinGeoBox, out.Filters.Root.Operator)
		assert.Equal(t, schema.DataTypeGeoCoordinates, out.Filters.Root.Value.Type)
		assert.Equal(t, filters.GeoBox{
			SouthWest: &models.GeoCoordinates{Latitude: ptr(float32(47)), Longitude: ptr(float32(5))},
			NorthEast: &models.GeoCoordinates{Latitude: ptr(float32(55)), Longitude: ptr(float32(15))},
		}, out.Filters.Root.Value.Value)
	})

	rejected := []struct {
		name    string
		filter  *pb.Filters
		wantErr string
	}{
		{
			name:    "a box value with the range operator",
			filter:  &pb.Filters{Operator: pb.Filters_OPERATOR_WITHIN_GEO_RANGE, Target: onLocation, TestValue: box},
			wantErr: "needs operator WithinGeoBox",
		},
		{
			name:    "a range value with the box operator",
			filter:  &pb.Filters{Operator: pb.Filters_OPERATOR_WITHIN_GEO_BOX, Target: onLocation, TestValue: geoRange},
			wantErr: "needs operator WithinGeoRange",
		},
		{
			name: "text on a geo property",
			filter: &pb.Filters{
				Operator: pb.Filters_OPERATOR_EQUAL, Target: onLocation,
				TestValue: &pb.Filters_ValueText{ValueText: "berlin"},
			},
			wantErr: "can only be filtered with a geo range or a geo box",
		},
		{
			name: "the box operator on a text property",
			filter: &pb.Filters{
				Operator: pb.Filters_OPERATOR_WITHIN_GEO_BOX, TestValue: box,
				Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "name"}},
			},
			wantErr: "needs a geoCoordinates property",
		},
		{
			name: "the range operator on a number property",
			filter: &pb.Filters{
				Operator: pb.Filters_OPERATOR_WITHIN_GEO_RANGE, TestValue: geoRange,
				Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "number"}},
			},
			wantErr: "needs a geoCoordinates property",
		},
	}
	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parser.Search(&pb.SearchRequest{Collection: boostClass, Filters: tt.filter}, cfg)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	t.Run("a sort by distance", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: boostClass,
			SortBy: []*pb.SortBy{{
				Ascending: true, Path: []string{"location"},
				DistanceFrom: &pb.SortBy_GeoOrigin{Latitude: 52.5, Longitude: 13.4},
			}},
		}, cfg)
		require.NoError(t, err)
		assert.Equal(t, []filters.Sort{{
			Order: "asc", Path: []string{"location"},
			DistanceFrom: &filters.SortGeoOrigin{Latitude: 52.5, Longitude: 13.4},
		}}, out.Sort)
	})

	t.Run("a geo decay boost", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: boostClass,
			Boost: &pb.Boost{Conditions: []*pb.Boost_Condition{{
				Condition: &pb.Boost_Condition_GeoDecay{GeoDecay: &pb.Boost_GeoDecayFunction{
					Property: "location", Latitude: 52.5, Longitude: 13.4, Scale: 2000,
					Offset: ptr(100.0), Curve: ptr(pb.Boost_DECAY_CURVE_LINEAR), DecayValue: ptr(float32(0.25)),
				}},
				Weight: ptr(float32(2)),
			}}},
		}, cfg)
		require.NoError(t, err)
		require.NotNil(t, out.Boost)
		require.Len(t, out.Boost.Conditions, 1)
		assert.Equal(t, float32(2), out.Boost.Conditions[0].Weight)
		assert.Equal(t, &filters.Decay{
			Path:          &filters.Path{Property: "location"},
			IsGeo:         true,
			OriginGeo:     filters.GeoOrigin{Latitude: 52.5, Longitude: 13.4},
			ScaleNumeric:  2000,
			OffsetNumeric: 100,
			Curve:         filters.DecayCurveLinear,
			DecayValue:    0.25,
		}, out.Boost.Conditions[0].Decay)
	})
}

// A boost scores by properties read from the returned objects, so the search
// must fetch them even when the user selected others; the reply must not carry
// them.
func TestGRPCSearchRequestSelectsBoostProperties(t *testing.T) {
	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}
	onlyName := &pb.PropertiesRequest{NonRefProperties: []string{"name"}}
	boost := func(conds ...*pb.Boost_Condition) *pb.Boost { return &pb.Boost{Conditions: conds} }
	hidden := func(name string) search.SelectProperty { return search.SelectProperty{Name: name} }
	name := search.SelectProperty{Name: "name", IsPrimitive: true}

	tests := []struct {
		name string
		req  *pb.SearchRequest
		want search.SelectProperties
	}{
		{
			name: "nothing to rank by",
			req:  &pb.SearchRequest{Collection: boostClass, Properties: onlyName},
			want: search.SelectProperties{name},
		},
		{
			name: "numeric decay",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_NumericDecay{NumericDecay: &pb.Boost_NumericDecayFunction{Property: "number", Scale: 10}},
			})},
			want: search.SelectProperties{name, hidden("number")},
		},
		{
			name: "time decay",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_TimeDecay{TimeDecay: &pb.Boost_TimeDecayFunction{Property: "date", Scale: "7d"}},
			})},
			want: search.SelectProperties{name, hidden("date")},
		},
		{
			name: "geo decay",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_GeoDecay{GeoDecay: &pb.Boost_GeoDecayFunction{Property: "location", Scale: 10}},
			})},
			want: search.SelectProperties{name, hidden("location")},
		},
		{
			name: "property value",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_PropertyValue{PropertyValue: &pb.Boost_PropertyValueFunction{Property: "int"}},
			})},
			want: search.SelectProperties{name, hidden("int")},
		},
		{
			name: "a boost filter, nested in an and",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_Filter{Filter: &pb.Filters{
					Operator: pb.Filters_OPERATOR_AND,
					Filters: []*pb.Filters{
						{
							Operator: pb.Filters_OPERATOR_GREATER_THAN, TestValue: &pb.Filters_ValueInt{ValueInt: 3},
							Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "int"}},
						},
						{
							Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueText{ValueText: "a"},
							Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "name"}},
						},
					},
				}},
			})},
			want: search.SelectProperties{name, hidden("int")},
		},
		{
			name: "several conditions on one property select it once",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(
				&pb.Boost_Condition{Condition: &pb.Boost_Condition_NumericDecay{
					NumericDecay: &pb.Boost_NumericDecayFunction{Property: "number", Scale: 10},
				}},
				&pb.Boost_Condition{Condition: &pb.Boost_Condition_PropertyValue{
					PropertyValue: &pb.Boost_PropertyValueFunction{Property: "number"},
				}},
			)},
			want: search.SelectProperties{name, hidden("number")},
		},
		{
			name: "a property the user selected stays as selected",
			req: &pb.SearchRequest{
				Collection: boostClass, Properties: &pb.PropertiesRequest{NonRefProperties: []string{"name", "number"}},
				Boost: boost(&pb.Boost_Condition{Condition: &pb.Boost_Condition_NumericDecay{
					NumericDecay: &pb.Boost_NumericDecayFunction{Property: "number", Scale: 10},
				}}),
			},
			want: search.SelectProperties{name, {Name: "number", IsPrimitive: true}},
		},
		{
			name: "a boost on an array is not selected, it would read as references",
			req: &pb.SearchRequest{Collection: boostClass, Properties: onlyName, Boost: boost(&pb.Boost_Condition{
				Condition: &pb.Boost_Condition_Filter{Filter: &pb.Filters{
					Operator: pb.Filters_OPERATOR_EQUAL, TestValue: &pb.Filters_ValueNumber{ValueNumber: 1},
					Target: &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: "floats"}},
				}},
			})},
			want: search.SelectProperties{name},
		},
		{
			name: "a sort leaves the selection to the index",
			req: &pb.SearchRequest{
				Collection: boostClass, Properties: onlyName,
				SortBy: []*pb.SortBy{{Path: []string{"int"}}},
			},
			want: search.SelectProperties{name},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := parser.Search(tt.req, cfg)
			require.NoError(t, err)
			assert.Equal(t, tt.want, out.Properties)
			assert.False(t, out.AdditionalProperties.NoProps)
		})
	}

	t.Run("no selected properties at all", func(t *testing.T) {
		out, err := parser.Search(&pb.SearchRequest{
			Collection: boostClass, Properties: &pb.PropertiesRequest{},
			Boost: boost(&pb.Boost_Condition{Condition: &pb.Boost_Condition_NumericDecay{
				NumericDecay: &pb.Boost_NumericDecayFunction{Property: "number", Scale: 10},
			}}),
		}, cfg)
		require.NoError(t, err)
		assert.Equal(t, search.SelectProperties{hidden("number")}, out.Properties)
		assert.False(t, out.AdditionalProperties.NoProps, "the objects' properties must be read for the boost")
	})
}

func getClass(name string) (*models.Class, error) {
	class := scheme.GetClass(name)
	if class == nil {
		return nil, fmt.Errorf("class %s not found", name)
	}
	return class, nil
}

func sortNamedVecs(vecs []string) {
	sort.Slice(vecs, func(i, j int) bool {
		return vecs[i] < vecs[j]
	})
}

func ptr[T any](t T) *T {
	return &t
}
