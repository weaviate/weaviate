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

package vector_index_params

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
)

// TestVectorIndexParamsMultiTarget_REST checks that the REST multi-target
// surface (targetVectors, vectorPerTarget, targetCombination,
// vectorIndexParams, targetVectorIndexParams) runs the same search as the
// equivalent gRPC request, id by id, and rejects malformed bodies.
func TestVectorIndexParamsMultiTarget_REST(t *testing.T) {
	c := setupSingleNode(t)
	uri := singleNode.GetWeaviate().URI()
	class, shared := twoVectorShared.get(t)
	// the id-by-id checks need numQueries queries, not the statistical count
	ds := &dataset{vectors: shared.vectors, queries: shared.queries[:numQueries]}

	targets := []string{graphTarget, ivfTarget}
	graphQ := func(q []float32) []targetQuery { return isolate(graphTarget, q) }
	ivfQ := func(q []float32) []targetQuery { return isolate(ivfTarget, q) }
	// Each case pairs REST body fields with the equivalent gRPC request; the
	// query vectors (vectorPerTarget on REST) come from queries. The
	// parameters keep the results inexact (low ef, low probe) and therefore
	// sensitive to a parameter that one surface drops.
	nearVectorCases := []struct {
		name      string
		rest      map[string]any
		queries   func(q []float32) []targetQuery
		method    pb.CombinationMethod
		params    *pb.VectorIndexParams
		perTarget []*pb.VectorIndexParamsForTarget
	}{
		{
			name: "manualWeights with per-target ef",
			rest: map[string]any{
				"targetCombination":       map[string]any{"method": "manualWeights", "weights": map[string]float64{graphTarget: 1, ivfTarget: 0}},
				"vectorIndexParams":       map[string]any{"ef": 1000},
				"targetVectorIndexParams": map[string]any{graphTarget: map[string]any{"ef": 10}},
			},
			queries:   graphQ,
			method:    manual,
			params:    &pb.VectorIndexParams{Ef: u32(1000)},
			perTarget: []*pb.VectorIndexParamsForTarget{forTarget(graphTarget, &pb.VectorIndexParams{Ef: u32(10)})},
		},
		{
			name: "manualWeights on ivf with per-target searchProbe",
			rest: map[string]any{
				"targetCombination":       map[string]any{"method": "manualWeights", "weights": map[string]float64{graphTarget: 0, ivfTarget: 1}},
				"targetVectorIndexParams": map[string]any{ivfTarget: map[string]any{"searchProbe": 1}, graphTarget: map[string]any{"ef": 10}},
			},
			queries: ivfQ,
			method:  manual,
			perTarget: []*pb.VectorIndexParamsForTarget{
				forTarget(ivfTarget, &pb.VectorIndexParams{SearchProbe: u32(1)}),
				forTarget(graphTarget, &pb.VectorIndexParams{Ef: u32(10)}),
			},
		},
		{
			name: "relativeScore with request-wide params",
			rest: map[string]any{
				"targetCombination": map[string]any{"method": "relativeScore", "weights": map[string]float64{graphTarget: 0.7, ivfTarget: 0.3}},
				"vectorIndexParams": map[string]any{"ef": 10, "searchProbe": 1},
			},
			queries: func(q []float32) []targetQuery {
				return []targetQuery{{graphTarget, q, 0.7}, {ivfTarget, negate(q), 0.3}}
			},
			method: pb.CombinationMethod_COMBINATION_METHOD_TYPE_RELATIVE_SCORE,
			params: &pb.VectorIndexParams{Ef: u32(10), SearchProbe: u32(1)},
		},
	}
	for _, tc := range nearVectorCases {
		t.Run("near-vector "+tc.name, func(t *testing.T) {
			for qi, q := range ds.queries {
				tq := tc.queries(q)
				vpt := map[string]any{}
				for _, x := range tq {
					vpt[x.name] = x.vec
				}
				body := map[string]any{"limit": k, "targetVectors": targets, "vectorPerTarget": vpt}
				for key, v := range tc.rest {
					body[key] = v
				}
				got := restOKIDs(t, uri, class, "near-vector", body)
				require.Len(t, got, k)
				want := searchIDs(t, c, multiTargetRequest(class, k, tc.method, tq, tc.params, tc.perTarget...))
				require.Equal(t, want, got, "query %d", qi)
			}
		})
	}

	t.Run("near-vector single vector fans out to every target", func(t *testing.T) {
		// No targetCombination: several targets default to minimum, which
		// needs no weights (sum and average are pinned separately below).
		params := map[string]any{"ef": 10, "searchProbe": 1}
		for qi, q := range ds.queries {
			fanOut := map[string]any{"vector": q, "limit": k, "targetVectors": targets, "vectorIndexParams": params}
			perTarget := map[string]any{
				"vectorPerTarget": map[string]any{graphTarget: q, ivfTarget: q},
				"limit":           k, "targetVectors": targets, "vectorIndexParams": params,
			}
			fanOutIDs := restOKIDs(t, uri, class, "near-vector", fanOut)
			require.Len(t, fanOutIDs, k)
			require.Equal(t, restOKIDs(t, uri, class, "near-vector", perTarget), fanOutIDs, "query %d", qi)

			// gRPC fan-out: one vector, several targets
			want := searchIDs(t, c, &pb.SearchRequest{
				Collection: class, Limit: k, Metadata: &pb.MetadataRequest{Uuid: true},
				NearVector: &pb.NearVector{
					Vectors: singleVectors(q),
					Targets: &pb.Targets{TargetVectors: targets},
				},
				VectorIndexParams: &pb.VectorIndexParams{Ef: u32(10), SearchProbe: u32(1)},
				Uses_127Api:       true,
			})
			require.Equal(t, want, fanOutIDs, "query %d", qi)
		}
	})

	// sum and average need implicit weights in the shard join, as gRPC sets
	t.Run("sum and average combinations match gRPC", func(t *testing.T) {
		q := ds.queries[0]
		cases := []struct {
			method     string
			grpcMethod pb.CombinationMethod
		}{
			{"sum", sum},
			{"average", pb.CombinationMethod_COMBINATION_METHOD_TYPE_AVERAGE},
		}
		for _, tc := range cases {
			t.Run("near-vector "+tc.method, func(t *testing.T) {
				got := restOKIDs(t, uri, class, "near-vector", map[string]any{
					"vector": q, "limit": k, "targetVectors": targets,
					"targetCombination": map[string]any{"method": tc.method},
				})
				want := searchIDs(t, c, multiTargetRequest(class, k, tc.grpcMethod, both(q), nil))
				require.Equal(t, want, got)
			})
			t.Run("near-object "+tc.method, func(t *testing.T) {
				got := restOKIDs(t, uri, class, "near-object", map[string]any{
					"id": idFor(1), "limit": k, "targetVectors": targets,
					"targetCombination": map[string]any{"method": tc.method},
				})
				want := searchIDs(t, c, &pb.SearchRequest{
					Collection: class, Limit: k, Metadata: &pb.MetadataRequest{Uuid: true},
					NearObject:  &pb.NearObject{Id: idFor(1), Targets: &pb.Targets{TargetVectors: targets, Combination: tc.grpcMethod}},
					Uses_127Api: true,
				})
				require.Equal(t, want, got)
			})
		}
	})

	t.Run("near-object with targetVectors", func(t *testing.T) {
		for i := 0; i < numQueries; i++ {
			id := idFor(i * 97)
			got := restOKIDs(t, uri, class, "near-object", map[string]any{
				"id": id, "limit": k, "targetVectors": targets,
				"targetCombination":       map[string]any{"method": "manualWeights", "weights": map[string]float64{graphTarget: 0.5, ivfTarget: 0.5}},
				"targetVectorIndexParams": map[string]any{graphTarget: map[string]any{"ef": 10}, ivfTarget: map[string]any{"searchProbe": 1}},
			})
			want := searchIDs(t, c, &pb.SearchRequest{
				Collection: class, Limit: k, Metadata: &pb.MetadataRequest{Uuid: true},
				NearObject: &pb.NearObject{Id: id, Targets: &pb.Targets{
					TargetVectors: targets, Combination: manual,
					WeightsForTargets: []*pb.WeightsForTarget{{Target: graphTarget, Weight: 0.5}, {Target: ivfTarget, Weight: 0.5}},
				}},
				VectorIndexParamsForTargets: []*pb.VectorIndexParamsForTarget{
					forTarget(graphTarget, &pb.VectorIndexParams{Ef: u32(10)}),
					forTarget(ivfTarget, &pb.VectorIndexParams{SearchProbe: u32(1)}),
				},
				Uses_127Api: true,
			})
			require.Len(t, got, k)
			require.Equal(t, want, got, "object %s", id)
		}
	})

	t.Run("hybrid with targetVectors matches gRPC", func(t *testing.T) {
		alpha := float32(1)
		weights := map[string]float64{graphTarget: 0.5, ivfTarget: 0.5}
		for qi, q := range ds.queries {
			got := restOKIDs(t, uri, class, "hybrid", map[string]any{
				"query": "object", "alpha": 1, "vector": q, "limit": k, "targetVectors": targets,
				"targetCombination":       map[string]any{"method": "manualWeights", "weights": weights},
				"targetVectorIndexParams": map[string]any{graphTarget: map[string]any{"ef": 10}, ivfTarget: map[string]any{"searchProbe": 1}},
			})
			want := searchIDs(t, c, &pb.SearchRequest{
				Collection: class, Limit: k, Metadata: &pb.MetadataRequest{Uuid: true},
				HybridSearch: &pb.Hybrid{
					Query: "object", AlphaParam: &alpha, UseAlphaParam: true, Vectors: singleVectors(q),
					Targets: &pb.Targets{
						TargetVectors: targets, Combination: manual,
						WeightsForTargets: []*pb.WeightsForTarget{{Target: graphTarget, Weight: 0.5}, {Target: ivfTarget, Weight: 0.5}},
					},
				},
				VectorIndexParamsForTargets: []*pb.VectorIndexParamsForTarget{
					forTarget(graphTarget, &pb.VectorIndexParams{Ef: u32(10)}),
					forTarget(ivfTarget, &pb.VectorIndexParams{SearchProbe: u32(1)}),
				},
				Uses_127Api: true,
			})
			require.Len(t, got, k)
			require.Equal(t, want, got, "query %d", qi)
		}
	})

	// On twoVectorShared both targets hold the same vector, so every
	// combination method ranks alike and a swapped method would pass the
	// parity checks above. distinctVectorShared holds different vectors per
	// target: each method must still match gRPC id by id, and the methods
	// must rank differently from each other on some queries (sum and average
	// order alike by construction, average being sum/2).
	t.Run("combination methods are discriminable", func(t *testing.T) {
		class, ds := distinctVectorShared.get(t)
		targets := []string{leftTarget, rightTarget}
		weights := map[string]float64{leftTarget: 0.9, rightTarget: 0.1}
		methods := []struct {
			name     string
			grpc     pb.CombinationMethod
			weighted bool
		}{
			{"sum", sum, false},
			{"average", pb.CombinationMethod_COMBINATION_METHOD_TYPE_AVERAGE, false},
			{"minimum", pb.CombinationMethod_COMBINATION_METHOD_TYPE_MIN, false},
			{"manualWeights", manual, true},
			{"relativeScore", pb.CombinationMethod_COMBINATION_METHOD_TYPE_RELATIVE_SCORE, true},
		}
		got := map[string][][]string{}
		for _, m := range methods {
			combination := map[string]any{"method": m.name}
			if m.weighted {
				combination["weights"] = weights
			}
			got[m.name] = make([][]string, len(ds.queries))
			for qi, q := range ds.queries {
				rest := restOKIDs(t, uri, class, "near-vector", map[string]any{
					"vector": q, "limit": k, "targetVectors": targets, "targetCombination": combination,
				})
				require.Len(t, rest, k, "%s query %d", m.name, qi)
				tq := []targetQuery{{leftTarget, q, float32(weights[leftTarget])}, {rightTarget, q, float32(weights[rightTarget])}}
				want := searchIDs(t, c, multiTargetRequest(class, k, m.grpc, tq, nil))
				require.Equal(t, want, rest, "%s query %d", m.name, qi)
				got[m.name][qi] = rest
			}
		}
		require.Equal(t, got["sum"], got["average"], "average is sum/2, so both must rank alike")
		for _, pair := range [][2]string{{"sum", "minimum"}, {"sum", "manualWeights"}, {"minimum", "manualWeights"}, {"manualWeights", "relativeScore"}} {
			n := countDiffering(got[pair[0]], got[pair[1]])
			t.Logf("%s and %s differ on %d of %d queries", pair[0], pair[1], n, len(ds.queries))
			require.Positive(t, n, "%s and %s never differ, so a swapped method would pass the parity check", pair[0], pair[1])
		}
	})

	t.Run("errors", func(t *testing.T) {
		q := ds.queries[0]
		vpt := map[string]any{graphTarget: q, ivfTarget: q}
		tests := []struct {
			name       string
			searchType string
			body       map[string]any
			wantStatus int
		}{
			{"targetVector and targetVectors", "near-vector", map[string]any{"vector": q, "targetVector": graphTarget, "targetVectors": targets}, http.StatusUnprocessableEntity},
			{"duplicate target", "near-vector", map[string]any{"vector": q, "targetVectors": []string{graphTarget, graphTarget}}, http.StatusBadRequest},
			{"unknown target", "near-vector", map[string]any{"vector": q, "targetVectors": []string{graphTarget, "nope"}}, http.StatusBadRequest},
			{"weights with sum", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetCombination": map[string]any{"method": "sum", "weights": map[string]float64{graphTarget: 1, ivfTarget: 1}}}, http.StatusUnprocessableEntity},
			{"manualWeights missing a weight", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetCombination": map[string]any{"method": "manualWeights", "weights": map[string]float64{graphTarget: 1}}}, http.StatusUnprocessableEntity},
			{"unknown combination method", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetCombination": map[string]any{"method": "max"}}, http.StatusUnprocessableEntity},
			{"neither vector nor vectorPerTarget", "near-vector", map[string]any{"targetVectors": targets}, http.StatusUnprocessableEntity},
			{"both vector and vectorPerTarget", "near-vector", map[string]any{"vector": q, "vectorPerTarget": vpt, "targetVectors": targets}, http.StatusUnprocessableEntity},
			{"vectorPerTarget extra key", "near-vector", map[string]any{"targetVectors": []string{graphTarget}, "vectorPerTarget": vpt}, http.StatusUnprocessableEntity},
			{"vectorPerTarget missing key", "near-vector", map[string]any{"targetVectors": targets, "vectorPerTarget": map[string]any{graphTarget: q}}, http.StatusUnprocessableEntity},
			{"targetVectorIndexParams unknown key", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{"nope": map[string]any{"ef": 10}}}, http.StatusUnprocessableEntity},
			{"targetVectorIndexParams target not searched", "near-vector", map[string]any{"vector": q, "targetVectors": []string{graphTarget}, "targetVectorIndexParams": map[string]any{ivfTarget: map[string]any{"searchProbe": 10}}}, http.StatusUnprocessableEntity},
			{"searchProbe negative", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "vectorIndexParams": map[string]any{"searchProbe": -1}}, http.StatusUnprocessableEntity},
			{"per-target searchProbe negative", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{ivfTarget: map[string]any{"searchProbe": -1}}}, http.StatusUnprocessableEntity},
			{"searchProbe above cap", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "vectorIndexParams": map[string]any{"searchProbe": 10001}}, http.StatusUnprocessableEntity},
			{"filterStrategy fast", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "vectorIndexParams": map[string]any{"filterStrategy": "fast"}}, http.StatusUnprocessableEntity},
			{"per-target filterStrategy fast", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{graphTarget: map[string]any{"filterStrategy": "fast"}}}, http.StatusUnprocessableEntity},
			{"bm25 with targetVectorIndexParams", "bm25", map[string]any{"query": "object", "targetVectorIndexParams": map[string]any{graphTarget: map[string]any{"ef": 10}}}, http.StatusUnprocessableEntity},
			{"wrong-typed searchProbe", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "vectorIndexParams": map[string]any{"searchProbe": "ten"}}, http.StatusBadRequest},
			{"near-object targetVector and targetVectors", "near-object", map[string]any{"id": idFor(0), "targetVector": graphTarget, "targetVectors": targets}, http.StatusUnprocessableEntity},
			{"empty targetVectorIndexParams entry is a no-op", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{graphTarget: map[string]any{}}}, http.StatusOK},
			{"null targetVectorIndexParams entry", "near-vector", map[string]any{"vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{graphTarget: nil}}, http.StatusUnprocessableEntity},
			{"hybrid unknown target in targetVectorIndexParams", "hybrid", map[string]any{"query": "object", "vector": q, "targetVectors": targets, "targetVectorIndexParams": map[string]any{"nope": map[string]any{"ef": 10}}}, http.StatusUnprocessableEntity},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tt.body["limit"] = k
				code, out := restSearch(t, uri, class, tt.searchType, tt.body)
				require.Equal(t, tt.wantStatus, code, "%v", out)
				t.Logf("%d: %v", code, out)
			})
		}
	})
}
