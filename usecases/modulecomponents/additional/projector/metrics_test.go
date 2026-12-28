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

package projector

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/search"
)

func TestRequestsTotal(t *testing.T) {
	tests := []struct {
		name    string
		in      []search.Result
		params  interface{}
		wantErr bool
	}{
		{name: "successful projection", in: randomResults(3, 5), params: &Params{}},
		{name: "failed projection", in: []search.Result{{}, {Vector: []float32{1}}}, params: &Params{}, wantErr: true},
		{name: "unknown params", in: randomResults(3, 5), params: "invalid", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := testutil.ToFloat64(requestsTotal)

			// a new projector per case: all instances share one counter
			_, err := New().AdditionalPropertyFn(context.Background(), tt.in, tt.params, nil, nil, nil)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, before+1, testutil.ToFloat64(requestsTotal))
		})
	}
}
