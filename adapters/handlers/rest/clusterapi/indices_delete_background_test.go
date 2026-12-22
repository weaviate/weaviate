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

package clusterapi

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaTypes "github.com/weaviate/weaviate/usecases/replica/types"
)

type backgroundMarkShards struct {
	shards
	background []bool
}

func (f *backgroundMarkShards) DeleteObjectBatch(ctx context.Context, _, _ string, _ []strfmt.UUID, _ time.Time, _ bool, _ uint64) objects.BatchSimpleObjects {
	f.background = append(f.background, backgroundaccess.Is(ctx))
	return objects.BatchSimpleObjects{}
}

func (f *backgroundMarkShards) FindUUIDs(ctx context.Context, _, _ string, _ *filters.LocalFilter, _ int, _ uint64) ([]strfmt.UUID, error) {
	f.background = append(f.background, backgroundaccess.Is(ctx))
	return []strfmt.UUID{"a"}, nil
}

func TestBackgroundWorkHandlersHonourTheBackgroundMark(t *testing.T) {
	uuids := []strfmt.UUID{"a"}
	deleteBody, err := shared.IndicesPayloads.BatchDeleteParams.Marshal(uuids, time.UnixMilli(1), false)
	require.NoError(t, err)
	findBody, err := shared.IndicesPayloads.FindUUIDsParams.Marshal(nil, 10)
	require.NoError(t, err)
	query := "?" + url.Values{replica.RequestKey: {"r1"}, replica.SchemaVersionKey: {"1"}}.Encode()
	logger, _ := test.NewNullLogger()
	on, off := func() bool { return true }, func() bool { return false }
	for _, tt := range []struct {
		name, header string
		want         bool
	}{
		{name: "no header"},
		{name: "background header", header: "true", want: true},
		{name: "unknown header value", header: "yes"},
	} {
		serve := func(t *testing.T, h http.Handler, method, path string, body []byte) {
			req := httptest.NewRequest(method, path, bytes.NewReader(body))
			if method == http.MethodPost {
				shared.IndicesPayloads.FindUUIDsParams.SetContentTypeHeaderReq(req)
			} else {
				shared.IndicesPayloads.BatchDeleteParams.SetContentTypeHeaderReq(req)
			}
			if tt.header != "" {
				req.Header.Set(backgroundaccess.Header, tt.header)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		}
		t.Run(tt.name+"/indices", func(t *testing.T) {
			fake := &backgroundMarkShards{}
			h := NewIndices(fake, nil, NewNoopAuthHandler(), off, logger).Indices()
			serve(t, h, http.MethodDelete, "/indices/C1/shards/S1/objects"+query, deleteBody)
			serve(t, h, http.MethodPost, "/indices/C1/shards/S1/objects/_find", findBody)
			require.Equal(t, []bool{tt.want, tt.want}, fake.background)
		})
		t.Run(tt.name+"/replicas", func(t *testing.T) {
			r := replicaTypes.NewMockReplicator(t)
			r.EXPECT().ReplicateDeletions(mock.MatchedBy(func(ctx context.Context) bool {
				return backgroundaccess.Is(ctx) == tt.want
			}), "C1", "S1", "r1", uuids, mock.Anything, false, uint64(1)).Return(replica.SimpleResponse{}).Once()
			h := NewReplicatedIndices(r, NewNoopAuthHandler(), off, off, logger, on).Indices()
			serve(t, h, http.MethodDelete, "/replicas/indices/C1/shards/S1/objects"+query, deleteBody)
		})
	}
}
