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

package clusterapi_test

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaTypes "github.com/weaviate/weaviate/usecases/replica/types"
)

type replicaReadClient interface {
	FetchObject(ctx context.Context, host, index, shard string, id strfmt.UUID,
		props search.SelectProperties, addl additional.Properties, numRetries int, schemaVersion uint64) (replica.Replica, error)
	FetchObjects(ctx context.Context, host, index, shard string, ids []strfmt.UUID, schemaVersion uint64) ([]replica.Replica, error)
	DigestObjects(ctx context.Context, host, index, shard string, ids []strfmt.UUID,
		numRetries int, schemaVersion uint64) ([]types.RepairResponse, error)
	DigestObjectsInRange(ctx context.Context, host, index, shard string,
		initialUUID, finalUUID strfmt.UUID, limit int, schemaVersion uint64) ([]types.RepairDigest, error)
}

func newReplicaReadTestServer(t *testing.T, replicator replicaTypes.Replicator) (replicaReadClient, string) {
	t.Helper()
	logger, _ := test.NewNullLogger()
	indices := clusterapi.NewReplicatedIndices(replicator, clusterapi.NewNoopAuthHandler(),
		func() bool { return false }, func() bool { return false }, logger, func() bool { return true })
	mux := http.NewServeMux()
	mux.Handle("/replicas/indices/", indices.Indices())
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client, err := clients.NewReplicationClient(&http.Client{})
	require.NoError(t, err)
	return client, strings.TrimPrefix(server.URL, "http://")
}

// TestReplicaReadsHandOnTheSchemaVersion checks that each replica read hands
// the sender's class version from the wire to the replicator.
func TestReplicaReadsHandOnTheSchemaVersion(t *testing.T) {
	const version = uint64(7)
	id := strfmt.UUID("8d4f2c1a-3b5e-4f6a-9c7d-1e2f3a4b5c6d")
	replicator := replicaTypes.NewMockReplicator(t)
	client, host := newReplicaReadTestServer(t, replicator)
	ctx := t.Context()

	replicator.EXPECT().FetchObject(mock.Anything, "C1", "S1", id, version).
		Return(replica.Replica{ID: id, Deleted: true}, nil).Once()
	replicator.EXPECT().FetchObjects(mock.Anything, "C1", "S1", []strfmt.UUID{id}, version).
		Return([]replica.Replica{{ID: id, Deleted: true}}, nil).Once()
	replicator.EXPECT().DigestObjects(mock.Anything, "C1", "S1", []strfmt.UUID{id}, version).
		Return([]types.RepairResponse{{ID: id.String()}}, nil).Once()
	replicator.EXPECT().DigestObjectsInRange(mock.Anything, "C1", "S1", id, id, 10, version).
		Return(nil, nil).Once()

	_, err := client.FetchObject(ctx, host, "C1", "S1", id, nil, additional.Properties{}, 0, version)
	require.NoError(t, err)
	_, err = client.FetchObjects(ctx, host, "C1", "S1", []strfmt.UUID{id}, version)
	require.NoError(t, err)
	_, err = client.DigestObjects(ctx, host, "C1", "S1", []strfmt.UUID{id}, 0, version)
	require.NoError(t, err)
	_, err = client.DigestObjectsInRange(ctx, host, "C1", "S1", id, id, 10, version)
	require.NoError(t, err)
}

// A malformed schema_version is refused before the replicator sees the read.
func TestReplicaReadsRefuseAMalformedSchemaVersion(t *testing.T) {
	id := "8d4f2c1a-3b5e-4f6a-9c7d-1e2f3a4b5c6d"
	ids := base64.StdEncoding.EncodeToString([]byte(`["` + id + `"]`))
	_, host := newReplicaReadTestServer(t, replicaTypes.NewMockReplicator(t))
	objects := "http://" + host + "/replicas/indices/C1/shards/S1/objects"

	cases := []struct {
		name, method, url, body string
	}{
		{name: "FetchObject", method: http.MethodGet, url: objects + "/" + id + "?schema_version=x"},
		{name: "FetchObjects", method: http.MethodGet, url: objects + "?schema_version=x&ids=" + ids},
		{name: "DigestObjects", method: http.MethodGet, url: objects + "/_digest?schema_version=x", body: `["` + id + `"]`},
		{
			name: "DigestObjectsInRange", method: http.MethodPost, url: objects + "/digestsInRange?schema_version=x",
			body: `{"initialUUID":"` + id + `","finalUUID":"` + id + `","limit":1}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(t.Context(), tc.method, tc.url, strings.NewReader(tc.body))
			require.NoError(t, err)
			res, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			assert.Equal(t, http.StatusBadRequest, res.StatusCode)
		})
	}
}
