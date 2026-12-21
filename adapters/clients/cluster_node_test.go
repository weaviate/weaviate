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

package clients

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/objectcount"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/usecases/replica"
)

func TestRemoteNode_GetRebalanceDraft(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		body      string
		want      replicationTypes.RebalanceNodeMeasurement
		wantErrAs any
	}{
		{
			name:   "200 decodes every field",
			status: http.StatusOK,
			body: `{"node":"node-1","diskTotalBytes":1000,"diskAvailableBytes":400,"diskWarningPercentage":80,` +
				`"memoryLimitBytes":2048,"replicationWorkers":5,"error":"partial",` +
				`"shards":[{"collection":"Articles","shard":"s1","bytes":300}]}`,
			want: replicationTypes.RebalanceNodeMeasurement{
				Node:                  "node-1",
				DiskTotalBytes:        1000,
				DiskAvailableBytes:    400,
				DiskWarningPercentage: 80,
				MemoryLimitBytes:      2048,
				ReplicationWorkers:    5,
				Error:                 "partial",
				Shards:                []replicationTypes.RebalanceShardSize{{Collection: "Articles", Shard: "s1", Bytes: 300}},
			},
		},
		{
			name:      "404 for a missing draft returns an error",
			status:    http.StatusNotFound,
			body:      "read draft: no such file or directory",
			wantErrAs: &enterrors.ErrUnexpectedStatusCode{},
		},
		{
			name:      "non-200 returns an error",
			status:    http.StatusInternalServerError,
			body:      "boom",
			wantErrAs: &enterrors.ErrUnexpectedStatusCode{},
		},
		{
			name:      "malformed 200 body returns an error",
			status:    http.StatusOK,
			body:      "{not json",
			wantErrAs: &enterrors.ErrUnmarshalBody{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "/replication/rebalance/measurement", r.URL.Path)
				assert.Equal(t, url.Values{"draftTask": {"plan-1"}, "draftVersion": {"7"}}, r.URL.Query())
				w.WriteHeader(tt.status)
				_, err := w.Write([]byte(tt.body))
				assert.NoError(t, err)
			}))
			defer server.Close()

			got, err := NewRemoteNode(server.Client()).GetRebalanceDraft(context.Background(), server.Listener.Addr().String(), "plan-1", 7)
			if tt.wantErrAs != nil {
				require.ErrorAs(t, err, tt.wantErrAs)
				require.Zero(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// TestRemoteNodeStatusCarriesTheSchemaVersion checks a node status request
// puts the asking node's class version on the wire.
func TestRemoteNodeStatusCarriesTheSchemaVersion(t *testing.T) {
	var got string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Query().Get(replica.SchemaVersionKey)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer ts.Close()

	_, err := NewRemoteNode(ts.Client()).GetNodeStatus(t.Context(), ts.URL[7:], "C1", "", verbosity.OutputVerbose, 7)

	require.NoError(t, err)
	require.Equal(t, "7", got)
}

func TestRemoteNode_GetObjectCounts(t *testing.T) {
	req := objectcount.Request{Owner: "node1", ETags: map[string][]uint64{"C": {7, 8}}}
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		want      objectcount.Response
		wantErrAs any
	}{
		{
			name:   "200 decodes the counts",
			status: http.StatusOK,
			body:   `{"C":{"buckets":2,"changed":{"1":{"etag":9,"shards":{"s":3}}}},"D":{"buckets":1}}`,
			want: objectcount.Response{
				"C": {Buckets: 2, Changed: map[int]objectcount.Bucket{1: {ETag: 9, Shards: map[string]int64{"s": 3}}}},
				"D": {Buckets: 1},
			},
		},
		{
			name:      "404 from a node without the endpoint is an error",
			status:    http.StatusNotFound,
			body:      "404 page not found",
			wantErrAs: &enterrors.ErrUnexpectedStatusCode{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, objectcount.Path, r.URL.Path)
				var got objectcount.Request
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&got))
				assert.Equal(t, req, got)
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			u, err := url.Parse(server.URL)
			require.NoError(t, err)

			got, err := NewRemoteNode(server.Client()).GetObjectCounts(context.Background(), u.Host, req)
			if tc.wantErrAs != nil {
				require.ErrorAs(t, err, tc.wantErrAs)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRemoteNode_GetObjectCountTotal(t *testing.T) {
	req := objectcount.TotalRequest{Collection: "C"}
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		want      objectcount.Total
		wantErrAs any
	}{
		{
			name:   "200 decodes the total",
			status: http.StatusOK,
			body:   `{"count":7,"counted":2,"uncounted":1}`,
			want:   objectcount.Total{Count: 7, Counted: 2, Uncounted: 1},
		},
		{
			name:      "404 from a node that has not counted the collection is an error",
			status:    http.StatusNotFound,
			body:      "collection not counted here yet",
			wantErrAs: &enterrors.ErrUnexpectedStatusCode{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, objectcount.TotalPath, r.URL.Path)
				var got objectcount.TotalRequest
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&got))
				assert.Equal(t, req, got)
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer server.Close()
			u, err := url.Parse(server.URL)
			require.NoError(t, err)

			got, err := NewRemoteNode(server.Client()).GetObjectCountTotal(context.Background(), u.Host, req)
			if tc.wantErrAs != nil {
				require.ErrorAs(t, err, tc.wantErrAs)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
