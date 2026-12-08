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

package batch_test

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/batch"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	UUID3 = "a4de3ca0-6975-464f-b23b-adddd83630d7"
	UUID4 = "7e10ec81-a26d-4ac7-8264-3e3e05397ddc"
)

func newStruct(t *testing.T, values map[string]interface{}) *structpb.Struct {
	b, err := json.Marshal(values)
	require.Nil(t, err)
	s := &structpb.Struct{}
	err = protojson.Unmarshal(b, s)
	require.Nil(t, err)
	return s
}

func byteVector(vec []float32) []byte {
	vector := make([]byte, len(vec)*4)

	for i := 0; i < len(vec); i++ {
		binary.LittleEndian.PutUint32(vector[i*4:i*4+4], math.Float32bits(vec[i]))
	}

	return vector
}

func byteVectorMulti(mat [][]float32) []byte {
	matrix := make([]byte, 2)
	binary.LittleEndian.PutUint16(matrix, uint16(len(mat[0])))
	for _, vec := range mat {
		matrix = append(matrix, byteVector(vec)...)
	}
	return matrix
}

func TestGRPCBatchRequest(t *testing.T) {
	collection := "TestClass"
	refClass1 := "OtherClass"
	refClass2 := "AnotherClass"
	multiVecClass := "MultiVec"
	scheme := schema.Schema{
		Objects: &models.Schema{
			Classes: []*models.Class{
				{
					Class: collection,
					Properties: []*models.Property{
						{Name: "name", DataType: schema.DataTypeText.PropString()},
						{Name: "number", DataType: []string{"int"}},
						{Name: "ref", DataType: []string{refClass1}},
						{Name: "multiRef", DataType: []string{refClass1, refClass2}},
					},
				},
				{
					Class: refClass1,
					Properties: []*models.Property{
						{Name: "something", DataType: schema.DataTypeText.PropString()},
						{Name: "ref2", DataType: []string{refClass2}},
					},
				},
				{
					Class: refClass2,
					Properties: []*models.Property{
						{Name: "else", DataType: schema.DataTypeText.PropString()},
						{Name: "ref3", DataType: []string{refClass2}},
					},
				},
				{
					Class: multiVecClass,
					Properties: []*models.Property{
						{Name: "first", DataType: schema.DataTypeText.PropString()},
					},
					VectorConfig: map[string]models.VectorConfig{
						"custom": {
							VectorIndexType: "hnsw",
							Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
						},
						"first": {
							VectorIndexType: "flat",
							Vectorizer:      map[string]interface{}{"text2vec-contextionary": map[string]interface{}{}},
						},
					},
				},
			},
		},
	}

	var nilMap map[string]interface{}
	tests := []struct {
		name      string
		req       []*pb.BatchObject
		out       []*models.Object
		outError  []int
		origIndex map[int]int
	}{
		{
			name: "empty object",
			req:  []*pb.BatchObject{{Collection: collection, Uuid: UUID4}},
			out:  []*models.Object{{Class: collection, Properties: nilMap, ID: UUID4}},
		},
		{
			name:     "no UUID",
			req:      []*pb.BatchObject{{Collection: collection}},
			out:      []*models.Object{},
			outError: []int{0},
		},
		{
			name: "only normal props",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				NonRefProperties: newStruct(t, map[string]interface{}{
					"name": "something",
					"age":  45,
				}),
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"name": "something",
				"age":  float64(45),
			}}},
		},
		{
			name: "only single refs",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				SingleTargetRefProps: []*pb.BatchObject_SingleTargetRefProps{
					{PropName: "ref", Uuids: []string{UUID3, UUID4}},
				},
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"ref": []interface{}{
					map[string]interface{}{"beacon": batch.BEACON_START + refClass1 + "/" + UUID3},
					map[string]interface{}{"beacon": batch.BEACON_START + refClass1 + "/" + UUID4},
				},
			}}},
		},
		{
			name: "named vectors",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Vectors: []*pb.Vectors{
				{
					Name:        "custom",
					VectorBytes: byteVector([]float32{0.1, 0.2, 0.3}),
				},
			}}},
			out: []*models.Object{{
				Class: collection, ID: UUID4, Properties: nilMap,
				Vectors: map[string]models.Vector{
					"custom": []float32{0.1, 0.2, 0.3},
				},
			}},
		},
		{
			name: "only mult ref",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				MultiTargetRefProps: []*pb.BatchObject_MultiTargetRefProps{
					{PropName: "multiRef", Uuids: []string{UUID3, UUID4}, TargetCollection: refClass2},
				},
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"multiRef": []interface{}{
					map[string]interface{}{"beacon": batch.BEACON_START + refClass2 + "/" + UUID3},
					map[string]interface{}{"beacon": batch.BEACON_START + refClass2 + "/" + UUID4},
				},
			}}},
		},
		{
			name: "all property types",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				MultiTargetRefProps: []*pb.BatchObject_MultiTargetRefProps{
					{PropName: "multiRef", Uuids: []string{UUID4, UUID3}, TargetCollection: refClass2},
				},
				SingleTargetRefProps: []*pb.BatchObject_SingleTargetRefProps{
					{PropName: "ref", Uuids: []string{UUID4, UUID3}},
				},
				NonRefProperties: newStruct(t, map[string]interface{}{
					"name": "else",
					"age":  46,
				}),
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"multiRef": []interface{}{
					map[string]interface{}{"beacon": batch.BEACON_START + refClass2 + "/" + UUID4},
					map[string]interface{}{"beacon": batch.BEACON_START + refClass2 + "/" + UUID3},
				},
				"ref": []interface{}{
					map[string]interface{}{"beacon": batch.BEACON_START + refClass1 + "/" + UUID4},
					map[string]interface{}{"beacon": batch.BEACON_START + refClass1 + "/" + UUID3},
				},
				"name": "else",
				"age":  float64(46),
			}}},
		},
		{
			name: "mult ref to single target",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				MultiTargetRefProps: []*pb.BatchObject_MultiTargetRefProps{
					{PropName: "ref", Uuids: []string{UUID3, UUID4}, TargetCollection: refClass2},
				},
			}}},
			out:      []*models.Object{},
			outError: []int{0},
		},
		{
			name: "single ref to multi target",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				SingleTargetRefProps: []*pb.BatchObject_SingleTargetRefProps{
					{PropName: "multiRef", Uuids: []string{UUID3, UUID4}},
				},
			}}},
			out:      []*models.Object{},
			outError: []int{0},
		},
		{
			name: "slice props",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				NonRefProperties: newStruct(t, map[string]interface{}{"name": "something"}),
				BooleanArrayProperties: []*pb.BooleanArrayProperties{
					{PropName: "boolArray1", Values: []bool{true, true}},
					{PropName: "boolArray2", Values: []bool{false, true}},
				},
				IntArrayProperties: []*pb.IntArrayProperties{
					{PropName: "int1", Values: []int64{2, 3, 4}}, {PropName: "int2", Values: []int64{7, 8}},
				},
				NumberArrayProperties: []*pb.NumberArrayProperties{
					{PropName: "float1", Values: []float64{1, 2, 3}}, {PropName: "float2", Values: []float64{4, 5}},
				},
				TextArrayProperties: []*pb.TextArrayProperties{
					{PropName: "text1", Values: []string{"first", "second"}}, {PropName: "text2", Values: []string{"third"}},
				},
				EmptyListProps: []string{"text3"},
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"name":       "something",
				"boolArray1": []interface{}{true, true},
				"boolArray2": []interface{}{false, true},
				"int1":       []interface{}{int64(2), int64(3), int64(4)},
				"int2":       []interface{}{int64(7), int64(8)},
				"float1":     []interface{}{1., 2., 3.},
				"float2":     []interface{}{4., 5.},
				"text1":      []interface{}{"first", "second"},
				"text2":      []interface{}{"third"},
				"text3":      []interface{}{},
			}}},
		},
		{
			name: "object props",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				ObjectProperties: []*pb.ObjectProperties{
					{
						PropName: "simpleObj", Value: &pb.ObjectPropertiesValue{
							NonRefProperties: newStruct(t, map[string]interface{}{"name": "something"}),
						},
					},
					{
						PropName: "nestedObj", Value: &pb.ObjectPropertiesValue{
							ObjectProperties: []*pb.ObjectProperties{{
								PropName: "obj", Value: &pb.ObjectPropertiesValue{
									NonRefProperties: newStruct(t, map[string]interface{}{"name": "something"}),
									EmptyListProps:   []string{"empty"},
								},
							}},
						},
					},
				},
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"simpleObj": map[string]interface{}{"name": "something"},
				"nestedObj": map[string]interface{}{
					"obj": map[string]interface{}{"name": "something", "empty": []interface{}{}},
				},
			}}},
		},
		{
			name: "object array props",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				ObjectArrayProperties: []*pb.ObjectArrayProperties{
					{
						PropName: "simpleObjs", Values: []*pb.ObjectPropertiesValue{
							{
								NonRefProperties: newStruct(t, map[string]interface{}{"name": "something"}),
							},
							{
								NonRefProperties: newStruct(t, map[string]interface{}{"name": "something else"}),
							},
						},
					},
					{
						PropName: "nestedObjs", Values: []*pb.ObjectPropertiesValue{
							{
								ObjectProperties: []*pb.ObjectProperties{{
									PropName: "obj", Value: &pb.ObjectPropertiesValue{
										NonRefProperties: newStruct(t, map[string]interface{}{"name": "something"}),
									},
								}},
							},
							{
								ObjectProperties: []*pb.ObjectProperties{{
									PropName: "obj", Value: &pb.ObjectPropertiesValue{
										NonRefProperties: newStruct(t, map[string]interface{}{"name": "something else"}),
									},
								}},
							},
						},
					},
				},
			}}},
			out: []*models.Object{{Class: collection, ID: UUID4, Properties: map[string]interface{}{
				"simpleObjs": []interface{}{map[string]interface{}{"name": "something"}, map[string]interface{}{"name": "something else"}},
				"nestedObjs": []interface{}{
					map[string]interface{}{"obj": map[string]interface{}{"name": "something"}},
					map[string]interface{}{"obj": map[string]interface{}{"name": "something else"}},
				},
			}}},
		},
		{
			name:      "mix of errors and no errors",
			req:       []*pb.BatchObject{{Collection: collection, Uuid: UUID4}, {Collection: collection}, {Collection: collection}, {Collection: collection, Uuid: UUID3}},
			out:       []*models.Object{{Class: collection, Properties: nilMap, ID: UUID4}, {Class: collection, Properties: nilMap, ID: UUID3}},
			outError:  []int{1, 2},
			origIndex: map[int]int{0: 0, 1: 3},
		},
		{
			name: "named multi vectors",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Vectors: []*pb.Vectors{
				{
					Name:        "custom",
					VectorBytes: byteVector([]float32{0.1, 0.2, 0.3}),
				},
				{
					Name: "colbert",
					VectorBytes: byteVectorMulti([][]float32{
						{0.1, 0.2, 0.3},
						{0.4, 0.5, 0.6},
					}),
					Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32,
				},
			}}},
			out: []*models.Object{{
				Class: collection, ID: UUID4, Properties: nilMap,
				Vectors: map[string]models.Vector{
					"custom":  []float32{0.1, 0.2, 0.3},
					"colbert": [][]float32{{0.1, 0.2, 0.3}, {0.4, 0.5, 0.6}},
				},
			}},
		},
		{
			name: "named multi vectors with 1 token level embedding",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Vectors: []*pb.Vectors{
				{
					Name:        "custom",
					VectorBytes: byteVector([]float32{0.1, 0.2, 0.3}),
				},
				{
					Name:        "colbert",
					VectorBytes: byteVectorMulti([][]float32{{0.1, 0.2, 0.3}, {0.3, 0.2, 0.1}}),
					Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
				},
				{
					Name:        "colbert1",
					VectorBytes: byteVectorMulti([][]float32{{0.1}}),
					Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
				},
			}}},
			out: []*models.Object{{
				Class: collection, ID: UUID4, Properties: nilMap,
				Vectors: map[string]models.Vector{
					"custom":   []float32{0.1, 0.2, 0.3},
					"colbert":  [][]float32{{0.1, 0.2, 0.3}, {0.3, 0.2, 0.1}},
					"colbert1": [][]float32{{0.1}},
				},
			}},
		},
		{
			name: "named regular vectors",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Vectors: []*pb.Vectors{
				{
					Name:        "regular_without_specified_type",
					VectorBytes: byteVector([]float32{0.1, 0.2, 0.3}),
				},
				{
					Name:        "regular_with_type",
					Index:       0,
					VectorBytes: byteVector([]float32{0.11, 0.22, 0.33}),
					Type:        pb.Vectors_VECTOR_TYPE_SINGLE_FP32,
				},
				{
					Name:        "regular_with_explicit_unspecified_type",
					Index:       0,
					VectorBytes: byteVector([]float32{0.111, 0.222, 0.333}),
					Type:        pb.Vectors_VECTOR_TYPE_UNSPECIFIED,
				},
			}}},
			out: []*models.Object{{
				Class: collection, ID: UUID4, Properties: nilMap,
				Vectors: map[string]models.Vector{
					"regular_without_specified_type":         []float32{0.1, 0.2, 0.3},
					"regular_with_type":                      []float32{0.11, 0.22, 0.33},
					"regular_with_explicit_unspecified_type": []float32{0.111, 0.222, 0.333},
				},
			}},
		},
		{
			name: "named mix of regular and colbert vectors with all possible types",
			req: []*pb.BatchObject{{Collection: collection, Uuid: UUID4, Vectors: []*pb.Vectors{
				{
					Name:        "regular_without_specified_type",
					VectorBytes: byteVector([]float32{0.1, 0.2, 0.3}),
				},
				{
					Name:        "regular_with_type",
					VectorBytes: byteVector([]float32{0.11, 0.22, 0.33}),
					Type:        pb.Vectors_VECTOR_TYPE_SINGLE_FP32,
				},
				{
					Name:        "regular_with_explicit_unspecified_type",
					VectorBytes: byteVector([]float32{0.111, 0.222, 0.333}),
					Type:        pb.Vectors_VECTOR_TYPE_UNSPECIFIED,
				},
				{
					Name:        "colbert_fp32_1_token_level_embedding",
					VectorBytes: byteVectorMulti([][]float32{{0.111}}),
					Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
				},
				{
					Name:        "colbert_fp32_normal_case",
					VectorBytes: byteVectorMulti([][]float32{{0.1, 0.1, 0.1}, {0.2, 0.2, 0.2}}),
					Type:        pb.Vectors_VECTOR_TYPE_MULTI_FP32,
				},
				{
					Name:        "regular_with_only_one_value",
					VectorBytes: byteVector([]float32{0.1}),
				},
			}}},
			out: []*models.Object{{
				Class: collection, ID: UUID4, Properties: nilMap,
				Vectors: map[string]models.Vector{
					"regular_without_specified_type":         []float32{0.1, 0.2, 0.3},
					"regular_with_type":                      []float32{0.11, 0.22, 0.33},
					"regular_with_explicit_unspecified_type": []float32{0.111, 0.222, 0.333},
					"colbert_fp32_1_token_level_embedding":   [][]float32{{0.111}},
					"colbert_fp32_normal_case":               [][]float32{{0.1, 0.1, 0.1}, {0.2, 0.2, 0.2}},
					"regular_with_only_one_value":            []float32{0.1},
				},
			}},
		},
	}
	getClass := func(class, shard string) (string, *models.Class, error) {
		return class, scheme.GetClass(class), nil
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, origIndex, batchErrors := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: tt.req}, getClass, nil, namespacing.Disabled)
			if len(tt.outError) > 0 {
				require.NotNil(t, batchErrors)
				if len(tt.out) > 0 {
					require.Equal(t, tt.out, out)
					require.Equal(t, tt.origIndex, origIndex)
				}
			} else {
				require.Len(t, batchErrors, 0)
				require.Equal(t, tt.out, out)
			}
		})
	}
}

// TestGRPCBatchRequest_MultiTargetNamespace pins the cross-namespace
// policy for MultiTargetRefProps at the parser boundary. The
// user-supplied TargetCollection is the only target source for the
// multi-target branch, so QualifyRefTarget must apply here exactly as
// it does in references_add / references_update / properties_validation
// / the search and filter parsers — otherwise stored beacons could
// carry a qualified class name (breaking namespace portability) or a
// foreign-NS deny could be silently bypassed.
func TestGRPCBatchRequest_MultiTargetNamespace(t *testing.T) {
	src := "customer1:Zoo"
	a := "customer1:Animal"
	classes := map[string]*models.Class{
		src: {
			Class: src,
			Properties: []*models.Property{
				{Name: "linkedTo", DataType: []string{"customer1:Animal", "customer1:Habitat"}},
			},
		},
		a: {Class: a},
	}
	getClass := func(class, shard string) (string, *models.Class, error) {
		return class, classes[class], nil
	}
	makeReq := func(target string) *pb.BatchObjectsRequest {
		return &pb.BatchObjectsRequest{Objects: []*pb.BatchObject{{
			Collection: src, Uuid: UUID4,
			Properties: &pb.BatchObject_Properties{
				MultiTargetRefProps: []*pb.BatchObject_MultiTargetRefProps{
					{PropName: "linkedTo", Uuids: []string{UUID3}, TargetCollection: target},
				},
			},
		}}}
	}

	namespaced := &models.Principal{Username: "u", Namespace: "customer1"}
	for _, tc := range []struct {
		name       string
		principal  *models.Principal
		target     string
		wantBeacon string
	}{
		{name: "namespaced principal short target writes short beacon", principal: namespaced, target: "Animal", wantBeacon: batch.BEACON_START + "Animal/" + UUID3},
		{name: "admin own-namespace qualified target is stripped to short", principal: &models.Principal{Username: "admin"}, target: "customer1:Animal", wantBeacon: batch.BEACON_START + "Animal/" + UUID3},
		{name: "empty target writes a classless beacon", principal: namespaced, target: "", wantBeacon: batch.BEACON_START + "/" + UUID3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, _, errs := batch.BatchObjectsFromProto(makeReq(tc.target), getClass, tc.principal, wlnamespaces.NewPrefixing())
			require.Len(t, errs, 0)
			require.Len(t, out, 1)
			refs := out[0].Properties.(map[string]interface{})["linkedTo"].([]interface{})
			require.Len(t, refs, 1)
			require.Equal(t, tc.wantBeacon, refs[0].(map[string]interface{})["beacon"])
		})
	}

	t.Run("admin foreign-namespace qualified target is rejected", func(t *testing.T) {
		admin := &models.Principal{Username: "admin"}
		_, _, errs := batch.BatchObjectsFromProto(makeReq("customer2:Animal"), getClass, admin, wlnamespaces.NewPrefixing())
		require.Len(t, errs, 1)
		require.Contains(t, errs[0].Error(), "not a valid class name")
	})

	t.Run("namespaced principal cannot type any prefix", func(t *testing.T) {
		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		_, _, errs := batch.BatchObjectsFromProto(makeReq("customer1:Animal"), getClass, principal, wlnamespaces.NewPrefixing())
		require.Len(t, errs, 1)
		require.Contains(t, errs[0].Error(), "not a valid class name")
	})
}

// TestGRPCBatchRequest_AutoSchemaQualifiesNamespace pins that an object whose
// class is not yet in schema carries the resolver's qualified name, and that an
// empty collection fails that object alone without reaching the resolver.
func TestGRPCBatchRequest_AutoSchemaQualifiesNamespace(t *testing.T) {
	t.Run("short name", func(t *testing.T) {
		getClass := func(class, shard string) (string, *models.Class, error) {
			// The resolver qualifies the short name, and the class is nil because auto-schema creates it.
			return "ns1:" + class, nil, nil
		}
		req := []*pb.BatchObject{{Collection: "Movies", Uuid: UUID4}}

		out, _, batchErrors := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: req}, getClass, nil, namespacing.Disabled)

		require.Len(t, batchErrors, 0)
		require.Len(t, out, 1)
		require.Equal(t, "ns1:Movies", out[0].Class)
	})

	t.Run("empty name beside a short name", func(t *testing.T) {
		getClass := func(class, shard string) (string, *models.Class, error) {
			require.NotEmpty(t, class, "resolver called with an empty collection")
			return "ns1:" + class, nil, nil
		}
		req := []*pb.BatchObject{{Collection: "", Uuid: UUID4}, {Collection: "Movies", Uuid: UUID4}}

		out, originalIndex, batchErrors := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: req}, getClass, nil, namespacing.Disabled)

		require.Len(t, batchErrors, 1)
		require.ErrorIs(t, batchErrors[0], objects.ErrEmptyClass)
		require.Len(t, out, 1)
		require.Equal(t, "ns1:Movies", out[0].Class)
		require.Equal(t, map[int]int{0: 1}, originalIndex)
	})
}

// The worker re-sends the same pointers on retry; a parse that rewrites the
// request changes what the retry sends.
func TestBatchObjectsFromProtoDoesNotMutateRequest(t *testing.T) {
	const (
		rawCollection      = "Zoo"
		resolvedCollection = "customer1:Zoo"
		rawTarget          = "customer1:Animal"
	)
	classes := map[string]*models.Class{
		resolvedCollection: {
			Class: resolvedCollection,
			Properties: []*models.Property{
				{Name: "linkedTo", DataType: []string{"customer1:Animal", "customer1:Habitat"}},
			},
		},
	}
	getClass := func(class, shard string) (string, *models.Class, error) {
		return resolvedCollection, classes[resolvedCollection], nil
	}
	req := &pb.BatchObjectsRequest{Objects: []*pb.BatchObject{{
		Collection: rawCollection, Uuid: UUID4,
		Properties: &pb.BatchObject_Properties{
			MultiTargetRefProps: []*pb.BatchObject_MultiTargetRefProps{
				{PropName: "linkedTo", Uuids: []string{UUID3}, TargetCollection: rawTarget},
			},
		},
	}}}

	out, _, errs := batch.BatchObjectsFromProto(req, getClass, &models.Principal{Username: "admin"}, wlnamespaces.NewPrefixing())

	require.Len(t, errs, 0)
	require.Len(t, out, 1)
	require.Equal(t, resolvedCollection, out[0].Class, "the parsed object carries the resolved class")
	require.Equal(t, rawCollection, req.Objects[0].Collection, "the request collection must be untouched")
	require.Equal(t, rawTarget, req.Objects[0].Properties.MultiTargetRefProps[0].TargetCollection,
		"the request reference target must be untouched")
}

func TestBatchObjectsFromProtoMalformedInput(t *testing.T) {
	const collection = "Doc"
	classes := map[string]*models.Class{
		collection: {
			Class: collection,
			Properties: []*models.Property{
				{Name: "multiRef", DataType: []string{"Doc", "Other"}},
			},
		},
	}
	getClass := func(class, shard string) (string, *models.Class, error) {
		return class, classes[class], nil
	}
	badNumbers := &pb.NumberArrayProperties{PropName: "nums", ValuesBytes: make([]byte, 9)}

	tests := []struct {
		name string
		obj  *pb.BatchObject
	}{
		{
			name: "multi vector of 1 byte",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "v", Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, VectorBytes: []byte{0x01}},
			}},
		},
		{
			name: "multi vector with trailing partial bytes",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "v", Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, VectorBytes: append(byteVectorMulti([][]float32{{1, 2}}), 0x01)},
			}},
		},
		{
			name: "multi vector with zero dimension",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "v", Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, VectorBytes: []byte{0x00, 0x00}},
			}},
		},
		{
			name: "valid vector before an invalid multi vector",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "ok", VectorBytes: byteVector([]float32{1})},
				{Name: "v", Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, VectorBytes: []byte{0x01}},
				{Name: "ok2", VectorBytes: byteVector([]float32{1})},
			}},
		},
		{
			name: "vector_bytes of 5 bytes",
			obj:  &pb.BatchObject{VectorBytes: make([]byte, 5)},
		},
		{
			name: "single named vector of 5 bytes",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "v", Type: pb.Vectors_VECTOR_TYPE_SINGLE_FP32, VectorBytes: make([]byte, 5)},
			}},
		},
		{
			name: "unspecified named vector of 5 bytes",
			obj: &pb.BatchObject{Vectors: []*pb.Vectors{
				{Name: "v", VectorBytes: make([]byte, 5)},
			}},
		},
		{
			name: "number array values_bytes of 9 bytes",
			obj: &pb.BatchObject{Properties: &pb.BatchObject_Properties{
				NumberArrayProperties: []*pb.NumberArrayProperties{badNumbers},
			}},
		},
		{
			name: "number array values_bytes of 9 bytes nested in an object",
			obj: &pb.BatchObject{Properties: &pb.BatchObject_Properties{
				ObjectProperties: []*pb.ObjectProperties{{
					PropName: "obj",
					Value:    &pb.ObjectPropertiesValue{NumberArrayProperties: []*pb.NumberArrayProperties{badNumbers}},
				}},
			}},
		},
		{
			name: "number array values_bytes of 9 bytes nested in an object array",
			obj: &pb.BatchObject{Properties: &pb.BatchObject_Properties{
				ObjectArrayProperties: []*pb.ObjectArrayProperties{{
					PropName: "objs",
					Values:   []*pb.ObjectPropertiesValue{{NumberArrayProperties: []*pb.NumberArrayProperties{badNumbers}}},
				}},
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.obj.Collection = collection
			tt.obj.Uuid = UUID4
			var (
				out  []*models.Object
				errs map[int]error
			)
			require.NotPanics(t, func() {
				out, _, errs = batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: []*pb.BatchObject{tt.obj}}, getClass, nil, namespacing.Disabled)
			})
			require.Len(t, errs, 1, "number of errors")
			require.Empty(t, out, "an object reported as failed must not be written")
		})
	}

	t.Run("failing object does not drop its neighbours", func(t *testing.T) {
		bad := &pb.BatchObject{Collection: collection, Uuid: UUID3, Vectors: []*pb.Vectors{
			{Name: "v", Type: pb.Vectors_VECTOR_TYPE_MULTI_FP32, VectorBytes: []byte{0x00, 0x00}},
		}}
		good := &pb.BatchObject{Collection: collection, Uuid: UUID4}
		out, origIndex, errs := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: []*pb.BatchObject{bad, good}}, getClass, nil, namespacing.Disabled)
		require.Len(t, errs, 1)
		require.Contains(t, errs, 0)
		require.Len(t, out, 1)
		require.EqualValues(t, UUID4, out[0].ID)
		require.Equal(t, map[int]int{0: 1}, origIndex)
	})

	t.Run("nil nested object value", func(t *testing.T) {
		obj := &pb.BatchObject{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
			ObjectProperties: []*pb.ObjectProperties{{PropName: "obj"}},
		}}
		require.NotPanics(t, func() {
			out, _, errs := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: []*pb.BatchObject{obj}}, getClass, nil, namespacing.Disabled)
			require.Empty(t, errs)
			require.Len(t, out, 1)
		})
	})

	beacon := func(target, uuid string) interface{} {
		return map[string]interface{}{"beacon": batch.BEACON_START + target + "/" + uuid}
	}
	multiRef := func(target string, uuids ...string) *pb.BatchObject_MultiTargetRefProps {
		return &pb.BatchObject_MultiTargetRefProps{PropName: "multiRef", Uuids: uuids, TargetCollection: target}
	}

	refTests := []struct {
		name  string
		props map[string]interface{}
		refs  []*pb.BatchObject_MultiTargetRefProps
		want  []interface{}
	}{
		{
			name:  "string value is replaced by the reference",
			props: map[string]interface{}{"multiRef": "text"},
			refs:  []*pb.BatchObject_MultiTargetRefProps{multiRef("Doc", UUID3)},
			want:  []interface{}{beacon("Doc", UUID3)},
		},
		{
			name:  "object value is replaced by the reference",
			props: map[string]interface{}{"multiRef": map[string]interface{}{"a": "b"}},
			refs:  []*pb.BatchObject_MultiTargetRefProps{multiRef("Doc", UUID3)},
			want:  []interface{}{beacon("Doc", UUID3)},
		},
		{
			name:  "list value is replaced by the reference",
			props: map[string]interface{}{"multiRef": []interface{}{"a", "b"}},
			refs:  []*pb.BatchObject_MultiTargetRefProps{multiRef("Doc", UUID3)},
			want:  []interface{}{beacon("Doc", UUID3)},
		},
		{
			name:  "non-reference value is replaced once, then entries accumulate",
			props: map[string]interface{}{"multiRef": "text"},
			refs:  []*pb.BatchObject_MultiTargetRefProps{multiRef("Doc", UUID3), multiRef("Other", UUID4)},
			want:  []interface{}{beacon("Doc", UUID3), beacon("Other", UUID4)},
		},
		{
			name: "entries for different targets accumulate",
			refs: []*pb.BatchObject_MultiTargetRefProps{multiRef("Doc", UUID3), multiRef("Other", UUID4, UUID3)},
			want: []interface{}{beacon("Doc", UUID3), beacon("Other", UUID4), beacon("Other", UUID3)},
		},
	}
	for _, tt := range refTests {
		t.Run(tt.name, func(t *testing.T) {
			obj := &pb.BatchObject{Collection: collection, Uuid: UUID4, Properties: &pb.BatchObject_Properties{
				MultiTargetRefProps: tt.refs,
			}}
			if tt.props != nil {
				obj.Properties.NonRefProperties = newStruct(t, tt.props)
			}
			require.NotPanics(t, func() {
				out, _, errs := batch.BatchObjectsFromProto(&pb.BatchObjectsRequest{Objects: []*pb.BatchObject{obj}}, getClass, nil, namespacing.Disabled)
				require.Empty(t, errs)
				require.Len(t, out, 1)
				require.Equal(t, tt.want, out[0].Properties.(map[string]interface{})["multiRef"])
			})
		})
	}
}
