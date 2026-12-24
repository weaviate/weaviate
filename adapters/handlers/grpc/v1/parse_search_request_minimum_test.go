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
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// TestGRPCSearchMinimumOrTokensMatch covers the gRPC side of the
// minimumOrTokensMatch validation: a negative value would silently disable the
// token matching in the BM25 searcher, so the parser rejects it, while an
// omitted, zero or positive value keeps working.
func TestGRPCSearchMinimumOrTokensMatch(t *testing.T) {
	negative := int32(-1)
	zero := int32(0)
	positive := int32(3)

	operator := func(min *int32) *pb.SearchOperatorOptions {
		return &pb.SearchOperatorOptions{MinimumOrTokensMatch: min}
	}

	parser := NewParser(false, getClass, nil, namespacing.Disabled)
	cfg := &config.Config{QueryDefaults: config.QueryDefaults{Limit: 10}}

	tests := []struct {
		name    string
		req     *pb.SearchRequest
		want    int
		wantErr bool
	}{
		{
			name: "bm25 with a negative minimum is rejected",
			req: &pb.SearchRequest{
				Collection: classname,
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name"}, SearchOperator: operator(&negative)},
			},
			wantErr: true,
		},
		{
			name: "bm25 without a minimum",
			req: &pb.SearchRequest{
				Collection: classname,
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name"}},
			},
			want: 0,
		},
		{
			name: "bm25 with a zero minimum",
			req: &pb.SearchRequest{
				Collection: classname,
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name"}, SearchOperator: operator(&zero)},
			},
			want: 0,
		},
		{
			name: "bm25 with a positive minimum",
			req: &pb.SearchRequest{
				Collection: classname,
				Bm25Search: &pb.BM25{Query: "query", Properties: []string{"name"}, SearchOperator: operator(&positive)},
			},
			want: 3,
		},
		{
			name: "hybrid with a negative minimum is rejected",
			req: &pb.SearchRequest{
				Collection:   classname,
				HybridSearch: &pb.Hybrid{Query: "query", Bm25SearchOperator: operator(&negative)},
			},
			wantErr: true,
		},
		{
			name: "hybrid with a positive minimum",
			req: &pb.SearchRequest{
				Collection:   classname,
				HybridSearch: &pb.Hybrid{Query: "query", Bm25SearchOperator: operator(&positive)},
			},
			want: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out, err := parser.Search(tt.req, cfg)
			if tt.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "minimumOrTokensMatch")
				return
			}

			require.NoError(t, err)
			if out.KeywordRanking != nil {
				require.Equal(t, tt.want, out.KeywordRanking.MinimumOrTokensMatch)
			} else {
				require.NotNil(t, out.HybridSearch)
				require.Equal(t, tt.want, out.HybridSearch.MinimumOrTokensMatch)
			}
		})
	}
}
