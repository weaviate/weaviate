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

//	_       _
//
// __      _____  __ ___   ___  __ _| |_ ___
//
//	\ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//	 \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//	  \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//	 Copyright © 2016 - 2022 SeMI Technologies B.V. All rights reserved.
//
//	 CONTACT: hello@semi.technology
package clients

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/entities/additional"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clusterapi "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/usecases/queryadmission"
	"github.com/weaviate/weaviate/usecases/replica"
)

func TestRemoteIndexReInitShardIn(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1:reinit"
	fs := newFakeRemoteIndexServer(t, http.MethodPut, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())
	t.Run("ConnectionError", func(t *testing.T) {
		err := client.ReInitShard(ctx, "", "C1", "S1")
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})
	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
		n++
	}
	t.Run("Success", func(t *testing.T) {
		err := client.ReInitShard(ctx, fs.host, "C1", "S1")
		assert.Nil(t, err)
	})
}

func TestRemoteIndexCreateShard(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())
	t.Run("ConnectionError", func(t *testing.T) {
		err := client.CreateShard(ctx, "", "C1", "S1")
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})
	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusCreated)
		}
		n++
	}
	t.Run("Success", func(t *testing.T) {
		err := client.CreateShard(ctx, fs.host, "C1", "S1")
		assert.Nil(t, err)
	})
}

func TestRemoteIndexShardStatus(t *testing.T) {
	t.Parallel()
	var (
		ctx    = context.Background()
		path   = "/indices/C1/shards/S1/status"
		fs     = newFakeRemoteIndexServer(t, http.MethodGet, path)
		Status = "READONLY"
	)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())
	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.GetShardStatus(ctx, "", "C1", "S1")
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})
	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.Header().Set("content-type", "any")
		case 1:
			clusterapi.IndicesPayloads.GetShardStatusResults.SetContentTypeHeader(w)
		default:
			clusterapi.IndicesPayloads.GetShardStatusResults.SetContentTypeHeader(w)
			bytes, _ := clusterapi.IndicesPayloads.GetShardStatusResults.Marshal(Status)
			w.Write(bytes)
		}
		n++
	}

	t.Run("ContentType", func(t *testing.T) {
		_, err := client.GetShardStatus(ctx, fs.host, "C1", "S1")
		assert.NotNil(t, err)
	})
	t.Run("Status", func(t *testing.T) {
		_, err := client.GetShardStatus(ctx, fs.host, "C1", "S1")
		assert.NotNil(t, err)
	})
	t.Run("Success", func(t *testing.T) {
		st, err := client.GetShardStatus(ctx, fs.host, "C1", "S1")
		assert.Nil(t, err)
		assert.Equal(t, "READONLY", st)
	})
}

// A status read is one attempt within shardStatusTimeout, since the caller asks the next replica.
func TestRemoteIndexShardStatusReadsAreBounded(t *testing.T) {
	t.Parallel()
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer hung.Close()
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer stalled.Close()
	down := httptest.NewServer(http.NotFoundHandler())
	downHost := down.URL[7:]
	down.Close()

	for _, read := range []struct {
		name string
		call func(ctx context.Context, client *RemoteIndex, host string) error
	}{
		{name: "status", call: func(ctx context.Context, client *RemoteIndex, host string) error {
			_, err := client.GetShardStatus(ctx, host, "C1", "S1")
			return err
		}},
		{name: "queue size", call: func(ctx context.Context, client *RemoteIndex, host string) error {
			_, err := client.GetShardQueueSize(ctx, host, "C1", "S1")
			return err
		}},
	} {
		for _, peer := range []struct {
			name   string
			server *httptest.Server
		}{
			{name: "peer never answers", server: hung},
			{name: "peer stalls an error body", server: stalled},
		} {
			t.Run(read.name+"/"+peer.name, func(t *testing.T) {
				// Arrange
				client := newRemoteIndex(peer.server.Client())
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				start := time.Now()

				// Act
				err := read.call(ctx, client, peer.server.URL[7:])

				// Assert
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Less(t, time.Since(start), 5*time.Second)
			})
		}
		t.Run(read.name+"/peer answers 500", func(t *testing.T) {
			// Arrange
			var requests atomic.Int32
			failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer failing.Close()

			// Act
			err := read.call(t.Context(), newRemoteIndex(failing.Client()), failing.URL[7:])

			// Assert
			require.ErrorContains(t, err, "status code: 500")
			require.Equal(t, int32(1), requests.Load(), "requests")
		})
		t.Run(read.name+"/peer refuses the connection", func(t *testing.T) {
			// Arrange
			var dials atomic.Int32
			transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}}
			client := newRemoteIndex(&http.Client{Transport: transport})

			// Act
			err := read.call(t.Context(), client, downHost)

			// Assert
			require.ErrorContains(t, err, "connect")
			require.Equal(t, int32(1), dials.Load(), "dials")
		})
	}
}

func TestRemoteIndexPutFile(t *testing.T) {
	t.Parallel()
	var (
		ctx  = context.Background()
		path = "/indices/C1/shards/S1/files/file1"
		fs   = newFakeRemoteIndexServer(t, http.MethodPost, path)
	)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())

	rsc := struct {
		*strings.Reader
		io.Closer
	}{
		strings.NewReader("hello, world"),
		io.NopCloser(nil),
	}
	t.Run("ConnectionError", func(t *testing.T) {
		err := client.PutFile(ctx, "", "C1", "S1", "file1", rsc)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})
	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
		n++
	}

	t.Run("Success", func(t *testing.T) {
		err := client.PutFile(ctx, fs.host, "C1", "S1", "file1", rsc)
		assert.Nil(t, err)
	})
}

// A failed check must not report the object as present, or a caller reading
// the bool first answers "already exists" for an object that was never stored.
func TestRemoteIndexExistsFailedCheck(t *testing.T) {
	t.Parallel()

	id := strfmt.UUID("5a1cd361-1e0d-42ae-bd52-ee09cb5f31cc")
	fs := newFakeRemoteIndexServer(t, http.MethodGet, "/indices/C1/shards/S1/objects/"+id.String())
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}
	ts := fs.server(t)
	defer ts.Close()

	down := httptest.NewServer(http.NotFoundHandler())
	downHost := down.URL[7:]
	down.Close()

	tests := []struct {
		name string
		host string
	}{
		{name: "owner answers 500", host: fs.host},
		{name: "owner refuses the connection", host: downHost},
	}
	client := newRemoteIndex(ts.Client())
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			exists, err := client.Exists(context.Background(), tt.host, "C1", "S1", id, 0)
			require.Error(t, err)
			assert.False(t, exists)
		})
	}
}

func newRemoteIndex(httpClient *http.Client) *RemoteIndex {
	ri := NewRemoteIndex(httpClient)
	ri.minBackOff = time.Millisecond * 1
	// maxBackOff drives MaxElapsedTime = n*maxBackOff in the retryer.
	// A small value like 10ms makes MaxElapsedTime=90ms, which a single
	// slow CI round-trip can exhaust before retries complete. 500ms gives
	// MaxElapsedTime=4.5s — still fast in practice (actual backoff starts
	// at minBackOff=1ms) but resilient to CI scheduling jitter.
	ri.maxBackOff = time.Millisecond * 500
	ri.timeoutUnit = time.Millisecond * 20
	return ri
}

type fakeRemoteIndexServer struct {
	method   string
	path     string
	host     string
	doBefore func(w http.ResponseWriter, r *http.Request) error
	doAfter  func(w http.ResponseWriter, r *http.Request)
}

func newFakeRemoteIndexServer(t *testing.T, method, path string) *fakeRemoteIndexServer {
	t.Helper()

	f := &fakeRemoteIndexServer{
		method: method,
		path:   path,
	}
	f.doBefore = func(w http.ResponseWriter, r *http.Request) error {
		if r.Method != f.method {
			w.WriteHeader(http.StatusBadRequest)
			return fmt.Errorf("method want %s got %s", method, r.Method)
		}
		if f.path != r.URL.Path {
			w.WriteHeader(http.StatusBadRequest)
			return fmt.Errorf("path want %s got %s", path, r.URL.Path)
		}
		return nil
	}
	return f
}

func (f *fakeRemoteIndexServer) server(t *testing.T) *httptest.Server {
	if f.doBefore == nil {
		f.doBefore = func(w http.ResponseWriter, r *http.Request) error {
			if r.Method != f.method {
				w.WriteHeader(http.StatusBadRequest)
				return fmt.Errorf("method want %s got %s", f.method, r.Method)
			}
			if f.path != r.URL.Path {
				w.WriteHeader(http.StatusBadRequest)
				return fmt.Errorf("path want %s got %s", f.path, r.URL.Path)
			}
			return nil
		}
	}
	handler := func(w http.ResponseWriter, r *http.Request) {
		if err := f.doBefore(w, r); err != nil {
			t.Error(err)
			return
		}
		if f.doAfter != nil {
			f.doAfter(w, r)
		}
	}
	serv := httptest.NewServer(http.HandlerFunc(handler))
	f.host = serv.URL[7:]
	return serv
}

func TestRemoteIndexAddAsyncReplicationTargetNode(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	indexName := "C1"
	shardName := "S1"
	endpoint := AsyncReplicationTargetNodeEndpoint(indexName, shardName)

	fs := newFakeRemoteIndexServer(t, http.MethodPost, endpoint)
	ts := fs.server(t)
	defer ts.Close()

	client := newRemoteIndex(ts.Client())
	override := additional.AsyncReplicationTargetNodeOverride{}

	t.Run("ConnectionError", func(t *testing.T) {
		err := client.AddAsyncReplicationTargetNode(ctx, "", indexName, shardName, override, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusOK)
		}
		n++
	}

	t.Run("Success", func(t *testing.T) {
		err := client.AddAsyncReplicationTargetNode(ctx, fs.host, indexName, shardName, override, 0)
		assert.Nil(t, err)
	})
}

func TestRemoteIndexRemoveAsyncReplicationTargetNode(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	indexName := "C1"
	shardName := "S1"
	endpoint := AsyncReplicationTargetNodeEndpoint(indexName, shardName)

	fs := newFakeRemoteIndexServer(t, http.MethodDelete, endpoint)
	ts := fs.server(t)
	defer ts.Close()

	client := newRemoteIndex(ts.Client())
	override := additional.AsyncReplicationTargetNodeOverride{}

	t.Run("ConnectionError", func(t *testing.T) {
		err := client.RemoveAsyncReplicationTargetNode(ctx, "", indexName, shardName, override)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	n := 0
	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		switch n {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
		n++
	}

	t.Run("Success", func(t *testing.T) {
		err := client.RemoveAsyncReplicationTargetNode(ctx, fs.host, indexName, shardName, override)
		assert.Nil(t, err)
	})
}

// TestRemoteIndexSearchShardShedRehydratesOverloaded pins M2: retry
// exhaustion on a 429-shedding remote node must rehydrate
// queryadmission.ErrOverloaded, not collapse to a generic 500.
func TestRemoteIndexSearchShardShedRehydratesOverloaded(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1/objects/_search"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())

	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("node overloaded, request shed"))
	}

	_, _, _, err := client.SearchShard(ctx, fs.host, "C1", "S1",
		nil, nil, 0, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, 0, true)
	require.Error(t, err)
	require.ErrorIs(t, err, queryadmission.ErrOverloaded,
		"a cross-node admission shed (429) surviving retry exhaustion must carry ErrOverloaded, got: %v", err)
	// The underlying status detail is preserved for operators.
	require.Contains(t, err.Error(), "429")
}

// TestRemoteIndexSearchShardNon429NotOverloaded is the negative control: a
// non-429 exhaustion (500) must NOT be mislabelled as an admission shed.
func TestRemoteIndexSearchShardNon429NotOverloaded(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1/objects/_search"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())

	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}

	_, _, _, err := client.SearchShard(ctx, fs.host, "C1", "S1",
		nil, nil, 0, 10, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, 0, true)
	require.Error(t, err)
	require.NotErrorIs(t, err, queryadmission.ErrOverloaded)
}

// TestRemoteIndexAggregateShedRehydratesOverloaded mirrors the SearchShard
// case: a remote aggregation shed (429) surviving retry exhaustion must carry
// ErrOverloaded so the ingress maps it, not collapse to a generic error.
func TestRemoteIndexAggregateShedRehydratesOverloaded(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1/objects/_aggregations"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())

	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte("node overloaded, request shed"))
	}

	_, err := client.Aggregate(ctx, fs.host, "C1", "S1", aggregation.Params{}, 0)
	require.Error(t, err)
	require.ErrorIs(t, err, queryadmission.ErrOverloaded,
		"a cross-node aggregation shed (429) surviving retry exhaustion must carry ErrOverloaded, got: %v", err)
	require.Contains(t, err.Error(), "429")
}

func TestRemoteIndexAggregateNon429NotOverloaded(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/indices/C1/shards/S1/objects/_aggregations"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())

	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}

	_, err := client.Aggregate(ctx, fs.host, "C1", "S1", aggregation.Params{}, 0)
	require.Error(t, err)
	require.NotErrorIs(t, err, queryadmission.ErrOverloaded)
}

// TestRemoteIndexAggregateRetriesOnce pins that a remote aggregation is sent
// at most twice to a replica that keeps failing, as the caller then moves on
// to the shard's other replicas.
func TestRemoteIndexAggregateRetriesOnce(t *testing.T) {
	t.Parallel()

	for _, code := range []int{http.StatusInternalServerError, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			t.Parallel()

			path := "/indices/C1/shards/S1/objects/_aggregations"
			fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
			ts := fs.server(t)
			defer ts.Close()
			client := newRemoteIndex(ts.Client())

			var attempts atomic.Int64
			fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.WriteHeader(code)
			}

			_, err := client.Aggregate(t.Context(), fs.host, "C1", "S1", aggregation.Params{}, 0)
			require.Error(t, err)
			require.Equal(t, int64(2), attempts.Load())
		})
	}
}

// TestRemoteIndexAggregateBoundedByCallerDeadline pins that a remote
// aggregation with a caller deadline is bounded by that deadline alone, as it
// scans a whole shard, and falls back to the query timeout without one.
func TestRemoteIndexAggregateBoundedByCallerDeadline(t *testing.T) {
	t.Parallel()

	path := "/indices/C1/shards/S1/objects/_aggregations"
	fs := newFakeRemoteIndexServer(t, http.MethodPost, path)
	ts := fs.server(t)
	defer ts.Close()
	client := newRemoteIndex(ts.Client())
	queryTimeout := client.timeoutUnit * QUERY_TIMEOUT_VALUE

	fs.doAfter = func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * queryTimeout):
		case <-r.Context().Done():
			return
		}
		payload, err := clusterapi.IndicesPayloads.AggregationResult.Marshal(
			&aggregation.Result{Groups: []aggregation.Group{{Count: 7}}})
		require.NoError(t, err)
		clusterapi.IndicesPayloads.AggregationResult.SetContentTypeHeader(w)
		_, _ = w.Write(payload)
	}

	tests := []struct {
		name string
		// callerDeadline is the caller's own deadline, none when 0
		callerDeadline time.Duration
		wantErr        error
	}{
		{name: "caller deadline past the query timeout", callerDeadline: 10 * queryTimeout},
		{name: "caller deadline before the answer", callerDeadline: queryTimeout / 2, wantErr: context.DeadlineExceeded},
		{name: "no caller deadline", wantErr: context.DeadlineExceeded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			if tt.callerDeadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tt.callerDeadline)
				defer cancel()
			}

			res, err := client.Aggregate(ctx, fs.host, "C1", "S1", aggregation.Params{}, 0)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Len(t, res.Groups, 1)
			require.Equal(t, 7, res.Groups[0].Count)
		})
	}
}

// TestRemoteIndexReadsCarryTheSchemaVersion checks each shard read puts the
// coordinator's class version on the wire, as writes do.
func TestRemoteIndexReadsCarryTheSchemaVersion(t *testing.T) {
	var mu sync.Mutex
	got := map[string]string{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		read := r.URL.Path
		if r.URL.Query().Get("check_exists") == "true" {
			read += "?exists"
		}
		got[read] = r.URL.Query().Get(replica.SchemaVersionKey)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()
	host, client, ctx := ts.URL[7:], newRemoteIndex(ts.Client()), t.Context()
	const id = strfmt.UUID("c5e2ea4f-7d4c-4b6e-8a1e-2a9b1f0d3c11")

	_, _ = client.GetObject(ctx, host, "C1", "S1", id, nil, additional.Properties{}, 7)
	_, _ = client.Exists(ctx, host, "C1", "S1", id, 7)
	_, _ = client.MultiGetObjects(ctx, host, "C1", "S1", []strfmt.UUID{id}, 7)
	_, _, _, _ = client.SearchShard(ctx, host, "C1", "S1", nil, nil, 0, 1, nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, 7, true)
	_, _ = client.Aggregate(ctx, host, "C1", "S1", aggregation.Params{}, 7)
	_, _ = client.FindUUIDs(ctx, host, "C1", "S1", nil, 1, 7)

	objects := "/indices/C1/shards/S1/objects"
	require.Equal(t, map[string]string{
		objects + "/" + id.String():             "7",
		objects + "/" + id.String() + "?exists": "7",
		objects:                                 "7",
		objects + "/_search":                    "7",
		objects + "/_aggregations":              "7",
		objects + "/_find":                      "7",
	}, got)
}
