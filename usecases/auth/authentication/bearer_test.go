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

package authentication

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBearerToken(t *testing.T) {
	tests := []struct {
		name          string
		target        string
		authorization string
		contentType   string
		body          string
		want          string
	}{
		{name: "none", target: "/foo", want: ""},
		{name: "header", target: "/foo", authorization: "Bearer h", want: "h"},
		{name: "query", target: "/foo?access_token=q", want: "q"},
		{name: "header wins over query", target: "/foo?access_token=q", authorization: "Bearer h", want: "h"},
		{name: "empty bearer falls back to query", target: "/foo?access_token=q", authorization: "Bearer ", want: "q"},
		{name: "lowercase scheme is ignored", target: "/foo", authorization: "bearer h", want: ""},
		{name: "basic auth falls back to query", target: "/foo?access_token=q", authorization: "Basic Zm9vOmJhcg==", want: "q"},
		{name: "repeated query parameter uses first", target: "/foo?access_token=q1&access_token=q2", want: "q1"},
		{name: "form body is ignored", target: "/foo", contentType: "application/x-www-form-urlencoded", body: "access_token=f", want: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, tc.target, strings.NewReader(tc.body))
			if tc.authorization != "" {
				r.Header.Set("Authorization", tc.authorization)
			}
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}
			assert.Equal(t, tc.want, BearerToken(r))
		})
	}
}
