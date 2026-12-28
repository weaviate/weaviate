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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/objectcount"
)

type objectCountsFunc func(objectcount.Request) objectcount.Response

func (f objectCountsFunc) PeerObjectCounts(req objectcount.Request) objectcount.Response {
	return f(req)
}

func (objectCountsFunc) ObjectCountTotal(string) (objectcount.Total, bool) {
	return objectcount.Total{}, false
}

type objectCountTotals map[string]objectcount.Total

func (objectCountTotals) PeerObjectCounts(objectcount.Request) objectcount.Response { return nil }

func (t objectCountTotals) ObjectCountTotal(collection string) (objectcount.Total, bool) {
	total, ok := t[collection]
	return total, ok
}

func TestObjectCountTotal(t *testing.T) {
	handler := NewObjectCounts(objectCountTotals{"C": {Count: 7, Counted: 2, Uncounted: 1}}, NewNoopAuthHandler()).TotalHandler()
	for _, tc := range []struct {
		name   string
		method string
		body   string
		status int
		want   string
	}{
		{
			name: "answers with the total", method: http.MethodPost, body: `{"collection":"C"}`,
			status: http.StatusOK, want: `{"count":7,"counted":2,"uncounted":1}`,
		},
		{name: "404 for a collection not counted yet", method: http.MethodPost, body: `{"collection":"D"}`, status: http.StatusNotFound},
		{name: "only to a POST", method: http.MethodGet, status: http.StatusMethodNotAllowed},
		{name: "not to a broken body", method: http.MethodPost, body: `{"collection":`, status: http.StatusBadRequest},
		{name: "not without a collection", method: http.MethodPost, body: `{}`, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, objectcount.TotalPath, strings.NewReader(tc.body)))
			require.Equal(t, tc.status, rec.Code)
			if tc.want != "" {
				require.JSONEq(t, tc.want, rec.Body.String())
			}
		})
	}
}

func TestObjectCounts(t *testing.T) {
	var got objectcount.Request
	handler := NewObjectCounts(objectCountsFunc(func(req objectcount.Request) objectcount.Response {
		got = req
		return objectcount.Response{"C": {Buckets: 2, Changed: map[int]objectcount.Bucket{1: {ETag: 9, Shards: map[string]int64{"s": 3}}}}}
	}), NewNoopAuthHandler()).Handler()

	for _, tc := range []struct {
		name   string
		method string
		body   string
		status int
		want   string
	}{
		{
			name: "answers a pull", method: http.MethodPost, body: `{"owner":"node1","etags":{"C":[7,8]}}`,
			status: http.StatusOK, want: `{"C":{"buckets":2,"changed":{"1":{"etag":9,"shards":{"s":3}}}}}`,
		},
		{name: "only to a POST", method: http.MethodGet, status: http.StatusMethodNotAllowed},
		{name: "not to a broken body", method: http.MethodPost, body: `{"owner":`, status: http.StatusBadRequest},
		{name: "not without an owner", method: http.MethodPost, body: `{}`, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, "/cluster/object_counts", strings.NewReader(tc.body)))
			require.Equal(t, tc.status, rec.Code)
			if tc.want != "" {
				require.JSONEq(t, tc.want, rec.Body.String())
				require.Equal(t, objectcount.Request{Owner: "node1", ETags: map[string][]uint64{"C": {7, 8}}}, got)
			}
		})
	}
}

// A full answer encodes every shard an owner owns, so only a few run at once,
// and none for an owner that gave up waiting.
func TestObjectCounts_BoundsConcurrentAnswers(t *testing.T) {
	release := make(chan struct{})
	releaseAll := sync.OnceFunc(func() { close(release) })
	var answered atomic.Int32
	server := httptest.NewServer(NewObjectCounts(objectCountsFunc(func(req objectcount.Request) objectcount.Response {
		answered.Add(1)
		if req.Collection == "" {
			<-release
		}
		return objectcount.Response{}
	}), NewNoopAuthHandler()).Handler())
	t.Cleanup(server.Close)
	t.Cleanup(releaseAll)
	post := func(timeout time.Duration, body string) (int, error) {
		client := &http.Client{Timeout: timeout}
		res, err := client.Post(server.URL+objectcount.Path, "application/json", strings.NewReader(body))
		if err != nil {
			return 0, err
		}
		defer res.Body.Close()
		return res.StatusCode, nil
	}
	pull := func(timeout time.Duration) (int, error) { return post(timeout, `{"owner":"node1"}`) }

	done := make(chan int, maxConcurrentAnswers)
	for range maxConcurrentAnswers {
		go func() {
			code, _ := pull(time.Minute)
			done <- code
		}()
	}
	require.Eventually(t, func() bool { return answered.Load() == maxConcurrentAnswers }, 5*time.Second, time.Millisecond)
	for range 3 {
		_, err := pull(50 * time.Millisecond)
		require.Error(t, err, "a pull past the bound waits")
	}
	time.Sleep(100 * time.Millisecond) // the server sees those owners leave
	code, err := post(5*time.Second, `{"owner":"node2","collection":"C"}`)
	require.NoError(t, err, "a request for one collection's counts does not wait for the pulls")
	require.Equal(t, http.StatusOK, code)

	releaseAll()
	for range maxConcurrentAnswers {
		require.Equal(t, http.StatusOK, <-done)
	}
	code, err = pull(5 * time.Second)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, code)
	server.Close() // waits for every handler
	require.Equal(t, int32(maxConcurrentAnswers+2), answered.Load(), "owners that gave up get no answer")
}
