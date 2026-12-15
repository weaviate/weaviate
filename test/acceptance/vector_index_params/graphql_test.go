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
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

// sixDecimals rounds every component to the %f precision Vec2String writes
// into a GraphQL query, so the GraphQL and the gRPC request below search the
// same float32 vector and an id-by-id equality cannot fail on a near tie.
func sixDecimals(v []float32) []float32 {
	out := make([]float32, len(v))
	for i, x := range v {
		f, err := strconv.ParseFloat(fmt.Sprintf("%f", x), 32)
		if err != nil {
			panic(err)
		}
		out[i] = float32(f)
	}
	return out
}

// TestVectorIndexParamsGraphQLUnaffected pins the documented non-goal: GraphQL
// has no per-request params. Get nearVector returns what a gRPC request
// without params returns, an ef argument is a GraphQL error, and Aggregate
// with nearVector keeps working.
func TestVectorIndexParamsGraphQLUnaffected(t *testing.T) {
	c := setupSingleNode(t)
	class, ds := hnswShared.get(t)

	t.Run("Get nearVector searches at the collection ef", func(t *testing.T) {
		differs := 0
		for qi, orig := range ds.queries[:numQueries] {
			q := sixDecimals(orig)
			res := graphqlhelper.AssertGraphQL(t, helper.RootAuth, fmt.Sprintf(
				`{ Get { %s(nearVector: {vector: %s}, limit: %d) { _additional { id } } } }`,
				class, graphqlhelper.Vec2String(q), k))
			var got []string
			for _, obj := range res.Get("Get", class).AsSlice() {
				got = append(got, obj.(map[string]any)["_additional"].(map[string]any)["id"].(string))
			}
			want := searchIDs(t, c, nearVectorRequest(class, q, k, nil))
			require.Equal(t, want, got, "query %d", qi)
			if !assert.ObjectsAreEqual(want, searchIDs(t, c, nearVectorRequest(class, q, k, u32(10)))) {
				differs++
			}
		}
		require.Positive(t, differs, "ef=10 never differs from the collection ef, so the equalities above prove nothing")
	})

	t.Run("nearVector has no ef argument", func(t *testing.T) {
		errs := graphqlhelper.ErrorGraphQL(t, helper.RootAuth, fmt.Sprintf(
			`{ Get { %s(nearVector: {vector: %s, ef: 10}, limit: %d) { _additional { id } } } }`,
			class, graphqlhelper.Vec2String(ds.queries[0]), k))
		require.NotEmpty(t, errs)
		// the quoted field name: a bare "ef" also matches "reference" or "default"
		assert.Contains(t, errs[0].Message, `"ef"`)
	})

	t.Run("Aggregate nearVector", func(t *testing.T) {
		res := graphqlhelper.AssertGraphQL(t, helper.RootAuth, fmt.Sprintf(
			`{ Aggregate { %s(nearVector: {vector: %s}, objectLimit: %d) { meta { count } } } }`,
			class, graphqlhelper.Vec2String(ds.queries[0]), k))
		count := res.Get("Aggregate", class).AsSlice()[0].(map[string]any)["meta"].(map[string]any)["count"]
		require.Equal(t, fmt.Sprint(k), fmt.Sprint(count))
	})
}
