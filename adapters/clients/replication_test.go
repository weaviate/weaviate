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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

const (
	RequestError             = "RIDNotFound"
	RequestSuccess           = "RIDSuccess"
	RequestInternalError     = "RIDInternal"
	RequestMalFormedResponse = "RIDMalFormed"
)

const (
	UUID1 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168241")
	UUID2 = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168242")
)

type fakeServer struct {
	method                string
	path                  string
	RequestError          replica.SimpleResponse
	RequestSuccess        replica.SimpleResponse
	host                  string
	ExpectedSchemaVersion string
}

func newFakeReplicationServer(t *testing.T, method, path string, schemaVersion uint64) *fakeServer {
	t.Helper()
	return &fakeServer{
		method:                method,
		path:                  path,
		RequestError:          replica.SimpleResponse{Errors: []replicaerrors.Error{{Msg: "error"}}},
		RequestSuccess:        replica.SimpleResponse{},
		ExpectedSchemaVersion: fmt.Sprint(schemaVersion),
	}
}

func (f *fakeServer) server(t *testing.T) *httptest.Server {
	t.Helper()
	handler := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != f.method {
			t.Errorf("method want %s got %s", f.method, r.Method)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if f.path != r.URL.Path {
			t.Errorf("path want %s got %s", f.path, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		schemaVersion := r.URL.Query().Get(replica.SchemaVersionKey)
		if f.ExpectedSchemaVersion != "0" && schemaVersion != f.ExpectedSchemaVersion {
			t.Errorf("schemaVersion want %s got %s", f.ExpectedSchemaVersion, schemaVersion)
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		requestID := r.URL.Query().Get(replica.RequestKey)
		switch requestID {
		case RequestInternalError:
			w.WriteHeader(http.StatusInternalServerError)
		case RequestError:
			bytes, _ := json.Marshal(&f.RequestError)
			w.Write(bytes)
		case RequestSuccess:
			bytes, _ := json.Marshal(&replica.SimpleResponse{})
			w.Write(bytes)
		case RequestMalFormedResponse:
			w.Write([]byte(`mal formed`))
		}
	}
	serv := httptest.NewServer(http.HandlerFunc(handler))
	f.host = serv.URL[7:]
	return serv
}

func anyObject(uuid strfmt.UUID) models.Object {
	return models.Object{
		Class:              "C1",
		CreationTimeUnix:   900000000001,
		LastUpdateTimeUnix: 900000000002,
		ID:                 uuid,
		Properties: map[string]interface{}{
			"stringProp":    "string",
			"textProp":      "text",
			"datePropArray": []string{"1980-01-01T00:00:00+02:00"},
		},
	}
}

func TestReplicationPutObject(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	f := newFakeReplicationServer(t, http.MethodPost, "/replicas/indices/C1/shards/S1/objects", 0)
	ts := f.server(t)
	defer ts.Close()

	client := newReplicationClient(t, ts.Client())
	t.Run("EncodeRequest", func(t *testing.T) {
		obj := &storobj.Object{}
		_, err := client.PutObject(ctx, "Node1", "C1", "S1", "RID", obj, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "encode")
	})

	obj := &storobj.Object{MarshallerVersion: 1, Object: anyObject(UUID1)}
	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.PutObject(ctx, "", "C1", "S1", "", obj, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.PutObject(ctx, f.host, "C1", "S1", RequestError, obj, 0)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: f.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.PutObject(ctx, f.host, "C1", "S1", RequestMalFormedResponse, obj, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.PutObject(ctx, f.host, "C1", "S1", RequestInternalError, obj, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationDeleteObject(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	uuid := UUID1
	deletionTime := time.Now()
	path := fmt.Sprintf("/replicas/indices/C1/shards/S1/objects/%s/%d", uuid.String(), deletionTime.UnixMilli())
	fs := newFakeReplicationServer(t, http.MethodDelete, path, 0)
	ts := fs.server(t)
	defer ts.Close()

	client := newReplicationClient(t, ts.Client())
	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.DeleteObject(ctx, "", "C1", "S1", "", uuid, deletionTime, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.DeleteObject(ctx, fs.host, "C1", "S1", RequestError, uuid, deletionTime, 0)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.DeleteObject(ctx, fs.host, "C1", "S1", RequestMalFormedResponse, uuid, deletionTime, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.DeleteObject(ctx, fs.host, "C1", "S1", RequestInternalError, uuid, deletionTime, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationPutObjects(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fs := newFakeReplicationServer(t, http.MethodPost, "/replicas/indices/C1/shards/S1/objects", 123)
	fs.RequestError.Errors = append(fs.RequestError.Errors, replicaerrors.Error{Msg: "error2"})
	ts := fs.server(t)
	defer ts.Close()

	client := newReplicationClient(t, ts.Client())
	t.Run("EncodeRequest", func(t *testing.T) {
		objs := []*storobj.Object{{}}
		_, err := client.PutObjects(ctx, "Node1", "C1", "S1", "RID", objs, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "encode")
	})

	objects := []*storobj.Object{
		{MarshallerVersion: 1, Object: anyObject(UUID1)},
		{MarshallerVersion: 1, Object: anyObject(UUID2)},
	}

	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.PutObjects(ctx, "", "C1", "S1", "", objects, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.PutObjects(ctx, fs.host, "C1", "S1", RequestError, objects, 123)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.PutObjects(ctx, fs.host, "C1", "S1", RequestMalFormedResponse, objects, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.PutObjects(ctx, fs.host, "C1", "S1", RequestInternalError, objects, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationMergeObject(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uuid := UUID1
	f := newFakeReplicationServer(t, http.MethodPatch, "/replicas/indices/C1/shards/S1/objects/"+uuid.String(), 0)
	ts := f.server(t)
	defer ts.Close()

	client := newReplicationClient(t, ts.Client())
	doc := &objects.MergeDocument{ID: uuid}
	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.MergeObject(ctx, "", "C1", "S1", "", doc, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.MergeObject(ctx, f.host, "C1", "S1", RequestError, doc, 0)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: f.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.MergeObject(ctx, f.host, "C1", "S1", RequestMalFormedResponse, doc, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.MergeObject(ctx, f.host, "C1", "S1", RequestInternalError, doc, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationAddReferences(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	fs := newFakeReplicationServer(t, http.MethodPost, "/replicas/indices/C1/shards/S1/objects/references", 0)
	fs.RequestError.Errors = append(fs.RequestError.Errors, replicaerrors.Error{Msg: "error2"})
	ts := fs.server(t)
	defer ts.Close()

	client := newReplicationClient(t, ts.Client())
	refs := []objects.BatchReference{{OriginalIndex: 1}, {OriginalIndex: 2}}
	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.AddReferences(ctx, "", "C1", "S1", "", refs, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.AddReferences(ctx, fs.host, "C1", "S1", RequestError, refs, 0)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.AddReferences(ctx, fs.host, "C1", "S1", RequestMalFormedResponse, refs, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.AddReferences(ctx, fs.host, "C1", "S1", RequestInternalError, refs, 0)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationDeleteObjects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	fs := newFakeReplicationServer(t, http.MethodDelete, "/replicas/indices/C1/shards/S1/objects", 0)
	fs.RequestError.Errors = append(fs.RequestError.Errors, replicaerrors.Error{Msg: "error2"})
	ts := fs.server(t)
	defer ts.Close()
	client := newReplicationClient(t, ts.Client())

	uuids := []strfmt.UUID{strfmt.UUID("1"), strfmt.UUID("2")}
	deletionTime := time.Now()

	t.Run("ConnectionError", func(t *testing.T) {
		_, err := client.DeleteObjects(ctx, "", "C1", "S1", "", uuids, deletionTime, false, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.DeleteObjects(ctx, fs.host, "C1", "S1", RequestError, uuids, deletionTime, false, 123)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.DeleteObjects(ctx, fs.host, "C1", "S1", RequestMalFormedResponse, uuids, deletionTime, false, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.DeleteObjects(ctx, fs.host, "C1", "S1", RequestInternalError, uuids, deletionTime, false, 123)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationAbort(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/replicas/indices/C1/shards/S1:abort"
	fs := newFakeReplicationServer(t, http.MethodPost, path, 0)
	ts := fs.server(t)
	defer ts.Close()
	client := newReplicationClient(t, ts.Client())
	// Pin timeoutUnit to the retry budget so Abort's deadline
	// (timeoutUnit*ABORT_TIMEOUT_VALUE = 4s) dwarfs the round-trip and retries
	// for every subtest below, independent of the helper default.
	client.timeoutUnit = client.maxBackOff * 100

	t.Run("ConnectionError", func(t *testing.T) {
		client := newReplicationClient(t, ts.Client())
		client.maxBackOff = client.timeoutUnit * 20
		_, err := client.Abort(ctx, "", "C1", "S1", "")
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		resp, err := client.Abort(ctx, fs.host, "C1", "S1", RequestError)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		_, err := client.Abort(ctx, fs.host, "C1", "S1", RequestMalFormedResponse)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		_, err := client.Abort(ctx, fs.host, "C1", "S1", RequestInternalError)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationCommit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := "/replicas/indices/C1/shards/S1:commit"
	fs := newFakeReplicationServer(t, http.MethodPost, path, 0)
	ts := fs.server(t)
	defer ts.Close()
	resp := replica.SimpleResponse{}
	client := newReplicationClient(t, ts.Client())

	t.Run("ConnectionError", func(t *testing.T) {
		err := client.Commit(ctx, "", "C1", "S1", "", &resp)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("Error", func(t *testing.T) {
		err := client.Commit(ctx, fs.host, "C1", "S1", RequestError, &resp)
		assert.Nil(t, err)
		assert.Equal(t, replica.SimpleResponse{Errors: fs.RequestError.Errors}, resp)
	})

	t.Run("DecodeResponse", func(t *testing.T) {
		err := client.Commit(ctx, fs.host, "C1", "S1", RequestMalFormedResponse, &resp)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "decode response")
	})

	t.Run("ServerInternalError", func(t *testing.T) {
		err := client.Commit(ctx, fs.host, "C1", "S1", RequestInternalError, &resp)
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "status code")
	})
}

func TestReplicationFetchObject(t *testing.T) {
	t.Parallel()

	expected := replica.Replica{
		ID: UUID1,
		Object: &storobj.Object{
			MarshallerVersion: 1,
			Object: models.Object{
				Class: "C1",
				ID:    UUID1,
				Properties: map[string]interface{}{
					"stringProp": "abc",
				},
			},
			Vector:    []float32{1, 2, 3, 4, 5},
			VectorLen: 5,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := expected.MarshalBinary()
		w.Write(b)
	}))

	c := newReplicationClient(t, server.Client())
	resp, err := c.FetchObject(context.Background(), server.URL[7:],
		"C1", "S1", expected.ID, nil, additional.Properties{}, 9, 0)
	require.Nil(t, err)
	assert.Equal(t, expected.ID, resp.ID)
	assert.Equal(t, expected.Deleted, resp.Deleted)
	assert.EqualValues(t, expected.Object, resp.Object)
}

func TestReplicationFetchObjects(t *testing.T) {
	t.Parallel()
	expected := replica.Replicas{
		{
			ID: UUID1,
			Object: &storobj.Object{
				MarshallerVersion: 1,
				Object: models.Object{
					Class: "C1",
					ID:    UUID1,
					Properties: map[string]interface{}{
						"stringProp": "abc",
					},
				},
				Vector:    []float32{1, 2, 3, 4, 5},
				VectorLen: 5,
			},
		},
		{
			ID: UUID2,
			Object: &storobj.Object{
				MarshallerVersion: 1,
				Object: models.Object{
					Class: "C1",
					ID:    UUID2,
					Properties: map[string]interface{}{
						"floatProp": float64(123),
					},
				},
				Vector:    []float32{10, 20, 30, 40, 50},
				VectorLen: 5,
			},
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := expected.MarshalBinary()
		w.Write(b)
	}))

	c := newReplicationClient(t, server.Client())
	resp, err := c.FetchObjects(context.Background(), server.URL[7:], "C1", "S1", []strfmt.UUID{expected[0].ID}, 0)
	require.Nil(t, err)
	require.Len(t, resp, 2)
	assert.Equal(t, expected[0].ID, resp[0].ID)
	assert.Equal(t, expected[0].Deleted, resp[0].Deleted)
	assert.EqualValues(t, expected[0].Object, resp[0].Object)
	assert.Equal(t, expected[1].ID, resp[1].ID)
	assert.Equal(t, expected[1].Deleted, resp[1].Deleted)
	assert.EqualValues(t, expected[1].Object, resp[1].Object)
}

func TestReplicationDigestObjects(t *testing.T) {
	t.Parallel()

	now := time.Now()
	expected := []types.RepairResponse{
		{
			ID:         UUID1.String(),
			UpdateTime: now.UnixMilli(),
			Version:    1,
		},
		{
			ID:         UUID2.String(),
			Deleted:    true,
			UpdateTime: now.UnixMilli(),
			Version:    1,
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := json.Marshal(expected)
		w.Write(b)
	}))

	c := newReplicationClient(t, server.Client())
	resp, err := c.DigestObjects(context.Background(), server.URL[7:], "C1", "S1", []strfmt.UUID{
		strfmt.UUID(expected[0].ID),
		strfmt.UUID(expected[1].ID),
	}, 9, 0)
	require.Nil(t, err)
	require.Len(t, resp, 2)
	assert.Equal(t, expected[0].ID, resp[0].ID)
	assert.Equal(t, expected[0].Deleted, resp[0].Deleted)
	assert.Equal(t, expected[0].UpdateTime, resp[0].UpdateTime)
	assert.Equal(t, expected[0].Version, resp[0].Version)
	assert.Equal(t, expected[1].ID, resp[1].ID)
	assert.Equal(t, expected[1].Deleted, resp[1].Deleted)
	assert.Equal(t, expected[1].UpdateTime, resp[1].UpdateTime)
	assert.Equal(t, expected[1].Version, resp[1].Version)
}

func TestReplicationOverwriteObjects(t *testing.T) {
	t.Parallel()

	now := time.Now()
	input := []*objects.VObject{
		{
			LatestObject: &models.Object{
				ID:                 UUID1,
				Class:              "C1",
				CreationTimeUnix:   now.UnixMilli(),
				LastUpdateTimeUnix: now.Add(time.Hour).UnixMilli(),
				Properties: map[string]interface{}{
					"stringProp": "abc",
				},
				Vector: []float32{1, 2, 3, 4, 5},
			},
			StaleUpdateTime: now.UnixMilli(),
			Version:         0,
		},
	}
	expected := []types.RepairResponse{
		{
			ID:         UUID1.String(),
			Version:    1,
			UpdateTime: now.Add(time.Hour).UnixMilli(),
		},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := json.Marshal(expected)
		w.Write(b)
	}))

	c := newReplicationClient(t, server.Client())
	resp, err := c.OverwriteObjects(context.Background(), server.URL[7:], "C1", "S1", input)
	require.Nil(t, err)
	require.Len(t, resp, 1)
	assert.Equal(t, expected[0].ID, resp[0].ID)
	assert.Equal(t, expected[0].Version, resp[0].Version)
	assert.Equal(t, expected[0].UpdateTime, resp[0].UpdateTime)

	t.Run("NotReady412MapsToSentinel", func(t *testing.T) {
		notReady := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "shard \"S1\" not loaded on this node", http.StatusPreconditionFailed)
		}))
		defer notReady.Close()

		c := newReplicationClient(t, notReady.Client())
		_, err := c.OverwriteObjects(context.Background(), notReady.URL[7:], "C1", "S1", input)
		require.ErrorIs(t, err, replica.ErrAsyncReplicationNotActive,
			"a 412 from a cold replica must map to the typed retry-later sentinel")
	})
}

func TestReplicationHashTreeLevel(t *testing.T) {
	t.Parallel()

	expected := []hashtree.Digest{
		{0x0102030405060708, 0x090a0b0c0d0e0f10},
		{0xdeadbeefcafebabe, 0x0123456789abcdef},
	}

	// level-local discriminant: size must equal hashtree.LeavesCount(level)
	// = 8 for level 3.
	discriminant := hashtree.NewBitset(hashtree.LeavesCount(3))
	discriminant.Set(0)
	discriminant.Set(2)

	t.Run("BinaryResponse", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "zstd", r.Header.Get("X-Request-Compression"))
			assert.Equal(t, "binary", r.Header.Get("X-Accept-Response-Encoding"))
			buf := make([]byte, len(expected)*hashtree.DigestLength)
			for i, d := range expected {
				b, _ := d.MarshalBinary()
				copy(buf[i*hashtree.DigestLength:], b)
			}
			w.Header().Set("X-Response-Encoding", "binary")
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(buf)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		got, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.NoError(t, err)
		require.Equal(t, expected, got)
	})

	t.Run("JSONFallback", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// No X-Response-Encoding header → legacy JSON path
			b, _ := json.Marshal(expected)
			w.Write(b)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		got, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.NoError(t, err)
		require.Equal(t, expected, got)
	})

	t.Run("ConnectionError", func(t *testing.T) {
		c := newReplicationClient(t, &http.Client{})
		_, err := c.HashTreeLevel(context.Background(), "127.0.0.1:0", "C1", "S1", 3, discriminant)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("ServerError", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "internal error", http.StatusInternalServerError)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "status code")
		assert.NotErrorIs(t, err, replica.ErrAsyncReplicationNotActive,
			"a 500 must stay a hard failure, not a retry-later signal")
	})

	t.Run("NotReady412MapsToSentinel", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "hashtree not initialized on shard \"S1\"", http.StatusPreconditionFailed)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.ErrorIs(t, err, replica.ErrAsyncReplicationNotActive,
			"a 412 means the replica is not ready and must map to the typed sentinel")
	})

	t.Run("NodeBooting503MapsToSentinel", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "503 Node not ready", http.StatusServiceUnavailable)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.ErrorIs(t, err, replica.ErrAsyncReplicationNotActive,
			"the node-level boot gate (503) must map to the typed retry-later sentinel")
	})

	t.Run("InvalidBinaryLength", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Response-Encoding", "binary")
			w.Write([]byte{0x01, 0x02, 0x03}) // not a multiple of DigestLength
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.HashTreeLevel(context.Background(), server.URL[7:], "C1", "S1", 3, discriminant)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read digest")
	})
}

func TestReplicationDigestObjectsInRange(t *testing.T) {
	t.Parallel()

	now := time.Now()
	expected := []types.RepairResponse{
		{ID: UUID1.String(), UpdateTime: now.UnixMilli()},
		{ID: UUID2.String(), UpdateTime: now.Add(time.Hour).UnixMilli()},
	}

	// buildBinaryPayload encodes expected records using the same layout as
	// writeDigestsInRangeResponse: 16-byte UUID + 8-byte UpdateTime big-endian.
	buildBinaryPayload := func(records []types.RepairResponse) []byte {
		buf := make([]byte, len(records)*replica.DigestObjectsInRangeRecordLength)
		for i, r := range records {
			id, err := uuid.Parse(r.ID)
			require.NoError(t, err)
			idBytes, err := id.MarshalBinary()
			require.NoError(t, err)
			copy(buf[i*replica.DigestObjectsInRangeRecordLength:], idBytes)
			binary.BigEndian.PutUint64(buf[i*replica.DigestObjectsInRangeRecordLength+16:], uint64(r.UpdateTime))
		}
		return buf
	}

	t.Run("BinaryResponse", func(t *testing.T) {
		payload := buildBinaryPayload(expected) // build in test goroutine; buildBinaryPayload uses require.*
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "binary", r.Header.Get("X-Accept-Response-Encoding"))
			w.Header().Set("X-Response-Encoding", "binary")
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(payload) //nolint:errcheck
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		got, err := c.DigestObjectsInRange(context.Background(), server.URL[7:], "C1", "S1", UUID1, UUID2, 10, 0)
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, uuid.MustParse(expected[0].ID), got[0].ID)
		assert.Equal(t, expected[0].UpdateTime, got[0].UpdateTime)
		assert.Equal(t, uuid.MustParse(expected[1].ID), got[1].ID)
		assert.Equal(t, expected[1].UpdateTime, got[1].UpdateTime)
	})

	t.Run("JSONFallback", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// No X-Response-Encoding header → legacy JSON path.
			b, _ := json.Marshal(replica.DigestObjectsInRangeResp{Digests: expected})
			w.Write(b) //nolint:errcheck
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		got, err := c.DigestObjectsInRange(context.Background(), server.URL[7:], "C1", "S1", UUID1, UUID2, 10, 0)
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, uuid.MustParse(expected[0].ID), got[0].ID)
		assert.Equal(t, expected[0].UpdateTime, got[0].UpdateTime)
		assert.Equal(t, uuid.MustParse(expected[1].ID), got[1].ID)
		assert.Equal(t, expected[1].UpdateTime, got[1].UpdateTime)
	})

	t.Run("EmptyBinaryResponse", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Response-Encoding", "binary")
			w.Header().Set("Content-Type", "application/octet-stream")
			// empty body — zero records
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		got, err := c.DigestObjectsInRange(context.Background(), server.URL[7:], "C1", "S1", UUID1, UUID2, 10, 0)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("ConnectionError", func(t *testing.T) {
		c := newReplicationClient(t, &http.Client{})
		_, err := c.DigestObjectsInRange(context.Background(), "127.0.0.1:0", "C1", "S1", UUID1, UUID2, 10, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "connect")
	})

	t.Run("ServerError", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "internal error", http.StatusInternalServerError)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.DigestObjectsInRange(context.Background(), server.URL[7:], "C1", "S1", UUID1, UUID2, 10, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "status code")
	})

	t.Run("TruncatedBinaryRecord", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Response-Encoding", "binary")
			// 10 bytes — not a multiple of DigestObjectsInRangeRecordLength (24)
			w.Write([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a}) //nolint:errcheck
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		c.timeoutUnit = time.Second
		_, err := c.DigestObjectsInRange(context.Background(), server.URL[7:], "C1", "S1", UUID1, UUID2, 10, 0)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read digest in range record")
	})
}

func TestBinaryStreamReadersClampNonPositiveMaxRecords(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name      string
		recordLen int
		read      func(r io.Reader, contentLength int64, maxRecords int) (int, error)
	}{
		{
			"digests in range", replica.DigestObjectsInRangeRecordLength,
			func(r io.Reader, contentLength int64, maxRecords int) (int, error) {
				results, err := readDigestsInRangeBinaryStream(r, contentLength, maxRecords)
				return len(results), err
			},
		},
		{
			"compare digests", replica.CompareDigestsRecordLength,
			func(r io.Reader, contentLength int64, maxRecords int) (int, error) {
				results, err := readCompareDigestsBinaryStream(r, contentLength, maxRecords)
				return len(results), err
			},
		},
		{
			"hashtree level digests", hashtree.DigestLength,
			func(r io.Reader, contentLength int64, maxRecords int) (int, error) {
				digests, err := readDigestsBinaryStream(r, contentLength, maxRecords)
				return len(digests), err
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			body := make([]byte, 2*tc.recordLen)
			for _, maxRecords := range []int{-1, 0} {
				n, err := tc.read(bytes.NewReader(body), int64(len(body)), maxRecords)
				require.NoError(t, err)
				require.Equal(t, 2, n)
			}
		})
	}
}

func TestReplicationOverwriteObjectsCompression(t *testing.T) {
	t.Parallel()

	now := time.Now()
	input := []*objects.VObject{
		{
			LatestObject: &models.Object{
				ID:                 UUID1,
				Class:              "C1",
				CreationTimeUnix:   now.UnixMilli(),
				LastUpdateTimeUnix: now.Add(time.Hour).UnixMilli(),
				Properties: map[string]interface{}{
					"stringProp": "abc",
				},
				Vector: []float32{1, 2, 3, 4, 5},
			},
			StaleUpdateTime: now.UnixMilli(),
			Version:         0,
		},
	}
	expected := []types.RepairResponse{
		{ID: UUID1.String(), UpdateTime: now.Add(time.Hour).UnixMilli()},
	}

	t.Run("SetsZstdCompressionHeader", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "zstd", r.Header.Get("X-Request-Compression"))
			assert.Equal(t, "binary", r.Header.Get("X-Request-Encoding"))
			b, _ := json.Marshal(expected)
			w.Write(b)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		resp, err := c.OverwriteObjects(context.Background(), server.URL[7:], "C1", "S1", input)
		require.NoError(t, err)
		require.Len(t, resp, 1)
		assert.Equal(t, expected[0].ID, resp[0].ID)
	})

	t.Run("BodyIsZstdCompressed", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			dec, err := zstd.NewReader(r.Body)
			require.NoError(t, err)
			defer dec.Close()

			raw, err := io.ReadAll(dec)
			require.NoError(t, err)

			got, err := shared.IndicesPayloads.VersionedObjectList.UnmarshalV2(raw)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, input[0].LatestObject.ID, got[0].LatestObject.ID)

			b, _ := json.Marshal(expected)
			w.Write(b)
		}))
		defer server.Close()

		c := newReplicationClient(t, server.Client())
		_, err := c.OverwriteObjects(context.Background(), server.URL[7:], "C1", "S1", input)
		require.NoError(t, err)
	})
}

func TestReplicationOverwriteObjectsConcurrent(t *testing.T) {
	t.Parallel()

	now := time.Now()
	input := []*objects.VObject{
		{
			LatestObject: &models.Object{
				ID:                 UUID1,
				Class:              "C1",
				LastUpdateTimeUnix: now.UnixMilli(),
			},
			StaleUpdateTime: now.UnixMilli(),
		},
	}
	expected := []types.RepairResponse{
		{ID: UUID1.String(), UpdateTime: now.UnixMilli()},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dec, err := zstd.NewReader(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer dec.Close()
		if _, err := io.ReadAll(dec); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		b, _ := json.Marshal(expected)
		w.Write(b)
	}))
	defer server.Close()

	c := newReplicationClient(t, server.Client())

	const goroutines = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = c.OverwriteObjects(context.Background(), server.URL[7:], "C1", "S1", input)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		require.NoErrorf(t, err, "goroutine %d failed", i)
	}
}

func TestReplicationOverwriteObjectsNoRetry(t *testing.T) {
	t.Parallel()

	now := time.Now()
	input := []*objects.VObject{
		{
			LatestObject:    &models.Object{ID: UUID1, Class: "C1", LastUpdateTimeUnix: now.UnixMilli()},
			StaleUpdateTime: now.UnixMilli(),
		},
	}

	cases := []struct {
		name string
		code int
	}{
		{name: "service unavailable", code: http.StatusServiceUnavailable},
		{name: "internal server error", code: http.StatusInternalServerError},
		{name: "too many requests", code: http.StatusTooManyRequests},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				http.Error(w, "boom", tc.code)
			}))
			defer server.Close()

			c := newReplicationClient(t, server.Client())
			_, err := c.OverwriteObjects(context.Background(), server.URL[7:], "C1", "S1", input)
			require.Error(t, err)
			assert.Equal(t, int32(1), calls.Load(), "OverwriteObjects must not retry on %d", tc.code)
		})
	}
}

func TestExpBackOff(t *testing.T) {
	N := 200
	av := time.Duration(0)
	delay := time.Nanosecond * 20
	for i := 0; i < N; i++ {
		av += backOff(delay)
	}
	av /= time.Duration(N)
	if av < time.Nanosecond*30 || av > time.Nanosecond*50 {
		t.Errorf("average time got %v", av)
	}
}

func newReplicationClient(t *testing.T, httpClient *http.Client) *replicationClient {
	t.Helper()
	c, err := NewReplicationClient(httpClient)
	require.NoError(t, err)
	c.minBackOff = time.Millisecond * 1
	c.maxBackOff = time.Millisecond * 8
	// Generous deadline: a localhost round-trip under -race CI load otherwise
	// loses to it, surfacing "context deadline exceeded" instead of the real error.
	c.timeoutUnit = time.Second
	return c
}

// ---------------------------------------------------------------------------
// Async-checkpoint client tests
// ---------------------------------------------------------------------------

// asyncCheckpointFakeServer is a focused httptest-based stub for the three
// async-checkpoint endpoints. Tests can assert on what the client sent
// (path, method, body shape) and control what comes back so the client
// encoder/decoder is exercised end-to-end.
type asyncCheckpointFakeServer struct {
	gotMethod string
	gotPath   string
	gotQuery  url.Values
	gotBody   []byte

	respCode int
	respBody []byte
}

func (f *asyncCheckpointFakeServer) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		f.gotMethod = r.Method
		f.gotPath = r.URL.Path
		f.gotQuery = r.URL.Query()
		f.gotBody, _ = io.ReadAll(r.Body)
		r.Body.Close()
		if f.respCode == 0 {
			f.respCode = http.StatusOK
		}
		w.WriteHeader(f.respCode)
		if len(f.respBody) > 0 {
			w.Write(f.respBody)
		}
	}
}

func TestReplicationClient_CreateAsyncCheckpoint_EncodesBody(t *testing.T) {
	t.Parallel()
	srv := &asyncCheckpointFakeServer{}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	host := ts.URL[len("http://"):]

	createdAt := time.UnixMilli(1_700_000_000_000).UTC()
	client := newReplicationClient(t, ts.Client())
	require.NoError(t, client.CreateAsyncCheckpoint(
		context.Background(), host, "MyClass", []string{"s1", "s2"}, 1234, createdAt))

	assert.Equal(t, http.MethodPost, srv.gotMethod)
	assert.Equal(t, "/replicas/indices/MyClass/async-checkpoint", srv.gotPath)

	// Body must serialise the fields the receiver REST handler decodes.
	var got map[string]any
	require.NoError(t, json.Unmarshal(srv.gotBody, &got))
	assert.Equal(t, []any{"s1", "s2"}, got["shards"])
	assert.Equal(t, float64(1234), got["cutoff_ms"])
	assert.Equal(t, float64(createdAt.UnixMilli()), got["created_at_ms"])
}

func TestReplicationClient_CreateAsyncCheckpoint_NonOKReturnsError(t *testing.T) {
	t.Parallel()
	srv := &asyncCheckpointFakeServer{respCode: http.StatusConflict, respBody: []byte("stale")}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	host := ts.URL[len("http://"):]

	client := newReplicationClient(t, ts.Client())
	err := client.CreateAsyncCheckpoint(
		context.Background(), host, "MyClass", []string{"s1"}, 1, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status code: 409")
	assert.Contains(t, err.Error(), "stale")
}

func TestReplicationClient_DeleteAsyncCheckpoint_EncodesBody(t *testing.T) {
	t.Parallel()
	srv := &asyncCheckpointFakeServer{}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	host := ts.URL[len("http://"):]

	client := newReplicationClient(t, ts.Client())
	require.NoError(t, client.DeleteAsyncCheckpoint(
		context.Background(), host, "MyClass", []string{"s1", "s2"}))

	assert.Equal(t, http.MethodDelete, srv.gotMethod)
	assert.Equal(t, "/replicas/indices/MyClass/async-checkpoint", srv.gotPath)
	var got map[string]any
	require.NoError(t, json.Unmarshal(srv.gotBody, &got))
	assert.Equal(t, []any{"s1", "s2"}, got["shards"])
}

func TestReplicationClient_GetAsyncCheckpointStatus_QueryStringAndDecode(t *testing.T) {
	t.Parallel()
	// Server response carries one active entry (s1) with a 16-byte
	// base64-encoded root and one inactive entry (s2) with empty root and
	// CreatedAtMs=0 — the wire shape produced by the receiver REST
	// handler. The client decoder must round-trip the active root to a
	// real Digest and map the inactive case to time.Time{}.
	activeRoot := hashtree.Digest{0xDEADBEEF, 0xCAFEBABE}
	activeRootBytes, err := activeRoot.MarshalBinary()
	require.NoError(t, err)
	wirePayload := fmt.Sprintf(
		`{"s1":{"root":"%s","cutoff_ms":555,"created_at_ms":1700000000000},`+
			`"s2":{"root":"","cutoff_ms":0,"created_at_ms":0}}`,
		base64.StdEncoding.EncodeToString(activeRootBytes))
	srv := &asyncCheckpointFakeServer{respBody: []byte(wirePayload)}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	host := ts.URL[len("http://"):]

	client := newReplicationClient(t, ts.Client())
	out, err := client.GetAsyncCheckpointStatus(
		context.Background(), host, "MyClass", []string{"s1", "s2"})
	require.NoError(t, err)

	// The shards must arrive as repeated query parameters, matching what
	// the receiver handler reads via r.URL.Query()["shards"].
	assert.Equal(t, http.MethodGet, srv.gotMethod)
	assert.Equal(t, "/replicas/indices/MyClass/async-checkpoint", srv.gotPath)
	assert.Equal(t, []string{"s1", "s2"}, srv.gotQuery["shards"])

	require.Contains(t, out, "s1")
	require.Contains(t, out, "s2")

	// Active entry: root round-trips, cutoff intact, createdAt has
	// millisecond precision.
	assert.Equal(t, activeRoot, out["s1"].Root)
	assert.Equal(t, int64(555), out["s1"].CutoffMs)
	assert.Equal(t, int64(1700000000000), out["s1"].CreatedAt.UnixMilli())

	// Inactive entry: root decodes to zero Digest, CreatedAt is the
	// zero time.Time (NOT 1970-01-01). This is what makes
	// IsZero() the simple "inactive" check on the consumer side.
	assert.Equal(t, hashtree.Digest{}, out["s2"].Root)
	assert.Equal(t, int64(0), out["s2"].CutoffMs)
	assert.True(t, out["s2"].CreatedAt.IsZero(),
		"inactive entry must decode CreatedAt as zero time.Time, got %v", out["s2"].CreatedAt)
}

func TestReplicationClient_GetAsyncCheckpointStatus_RootLengthMismatchSurfaces(t *testing.T) {
	t.Parallel()
	// Wire payload with a malformed root (wrong byte length). The decoder
	// must surface this as an error rather than silently zeroing — a
	// length mismatch indicates a protocol violation and should be loud.
	srv := &asyncCheckpointFakeServer{respBody: []byte(
		`{"s1":{"root":"AAAA","cutoff_ms":1,"created_at_ms":1}}`)}
	ts := httptest.NewServer(srv.handler(t))
	defer ts.Close()
	host := ts.URL[len("http://"):]

	client := newReplicationClient(t, ts.Client())
	_, err := client.GetAsyncCheckpointStatus(
		context.Background(), host, "MyClass", []string{"s1"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode async-checkpoint root for shard")
}

// A worst-case chunk's status GET URL must fit the ~60 KiB sidecar header budget documented on replica.AsyncCheckpointMaxShardsPerChunk.
func TestAsyncCheckpointStatusURLWorstCaseChunkFitsHeaderBudget(t *testing.T) {
	t.Parallel()
	shards := make([]string, replica.AsyncCheckpointMaxShardsPerChunk)
	for i := range shards {
		shards[i] = strings.Repeat("x", 64)
	}
	u := asyncCheckpointURL("weaviate-0.internal:7001", strings.Repeat("C", 64), shards, true)
	assert.LessOrEqual(t, len(u), 60*1024)
}

func TestAsyncNotReadyErrorStatusMapping(t *testing.T) {
	tests := []struct {
		name     string
		code     int
		sentinel bool
		reasonIs error
	}{
		{name: "412 replica not ready", code: http.StatusPreconditionFailed, sentinel: true},
		{name: "503 boot gate", code: http.StatusServiceUnavailable, sentinel: true, reasonIs: replica.ErrReplicaBooting},
		{name: "418 maintenance mode", code: http.StatusTeapot, sentinel: true, reasonIs: replica.ErrReplicaMaintenance},
		{name: "422 unprocessable", code: http.StatusUnprocessableEntity, sentinel: false},
		{name: "500 internal", code: http.StatusInternalServerError, sentinel: false},
		{name: "404 not found", code: http.StatusNotFound, sentinel: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := asyncNotReadyError(tt.code, []byte("body"))
			if !tt.sentinel {
				require.Nil(t, err)
				return
			}
			require.ErrorIs(t, err, replica.ErrAsyncReplicationNotActive)
			if tt.reasonIs != nil {
				require.ErrorIs(t, err, tt.reasonIs)
			}
		})
	}
}

// TestReplicaReadsCarryTheSchemaVersion checks each replica read puts the
// coordinator's class version on the wire, as writes do.
func TestReplicaReadsCarryTheSchemaVersion(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	got := map[string]url.Values{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got[r.URL.Path] = r.URL.Query()
		mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	c, host, ctx := newReplicationClient(t, server.Client()), server.URL[7:], t.Context()

	_, _ = c.FetchObject(ctx, host, "C1", "S1", UUID1, nil, additional.Properties{}, 0, 7)
	_, _ = c.FetchObjects(ctx, host, "C1", "S1", []strfmt.UUID{UUID1}, 7)
	_, _ = c.DigestObjects(ctx, host, "C1", "S1", []strfmt.UUID{UUID1}, 0, 7)
	_, _ = c.DigestObjectsInRange(ctx, host, "C1", "S1", UUID1, UUID2, 10, 7)

	mu.Lock()
	defer mu.Unlock()
	objects := "/replicas/indices/C1/shards/S1/objects"
	for _, path := range []string{objects + "/" + UUID1.String(), objects, objects + "/_digest", objects + "/digestsInRange"} {
		assert.Equal(t, "7", got[path].Get(replica.SchemaVersionKey), path)
	}
	assert.NotEmpty(t, got[objects].Get("ids"), "a full read keeps its ids next to the version")
}
