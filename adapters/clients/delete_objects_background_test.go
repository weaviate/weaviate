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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	clusterapi "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
)

func TestBackgroundWorkClientsCarryTheBackgroundMark(t *testing.T) {
	headers := make(chan string, 1)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers <- r.Header.Get(backgroundaccess.Header)
		body := []byte("{}")
		switch {
		case strings.HasSuffix(r.URL.Path, "/_find"):
			clusterapi.IndicesPayloads.FindUUIDsResults.SetContentTypeHeader(w)
			b, err := clusterapi.IndicesPayloads.FindUUIDsResults.Marshal([]strfmt.UUID{"a"})
			require.NoError(t, err)
			body = b
		case !strings.HasPrefix(r.URL.Path, "/replicas"):
			clusterapi.IndicesPayloads.BatchDeleteResults.SetContentTypeHeader(w)
			body = []byte("[]")
		}
		_, err := w.Write(body)
		require.NoError(t, err)
	}))
	defer ts.Close()
	host := ts.URL[len("http://"):]
	remote, replication := newRemoteIndex(ts.Client()), newReplicationClient(t, ts.Client())
	uuids, deletionTime := []strfmt.UUID{"a"}, time.UnixMilli(1)
	calls := map[string]func(ctx context.Context) error{
		"remote delete": func(ctx context.Context) error {
			require.Empty(t, remote.DeleteObjectBatch(ctx, host, "C1", "S1", uuids, deletionTime, false, 1))
			return nil
		},
		"replication delete": func(ctx context.Context) error {
			_, err := replication.DeleteObjects(ctx, host, "C1", "S1", "r1", uuids, deletionTime, false, 1)
			return err
		},
		"remote find": func(ctx context.Context) error {
			found, err := remote.FindUUIDs(ctx, host, "C1", "S1", nil, 10, 0)
			require.Equal(t, uuids, found)
			return err
		},
		"replication find": func(ctx context.Context) error {
			found, err := replication.FindUUIDs(ctx, host, "C1", "S1", nil, 10)
			require.Equal(t, uuids, found)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, call(context.Background()))
			require.Empty(t, <-headers)
			require.NoError(t, call(backgroundaccess.With(context.Background())))
			require.Equal(t, "true", <-headers)
		})
	}
}
