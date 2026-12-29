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

package remote_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/usecases/queryadmission"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
)

// localReplicas places every shard on the given nodes.
type localReplicas struct {
	local.ShardReader
	nodes []string
}

func (r localReplicas) ShardReplicas(_, _ string) ([]string, error) { return r.nodes, nil }

// newIndexOn has no leader reader: a search must not need the leader.
func newIndexOn(nodes []string, resolver hosts, client remote.IndexClient) *remote.Index {
	return remote.NewIndex("C", nil, localReplicas{nodes: nodes}, nil, resolver, client)
}

type hosts map[string]string

func (h hosts) NodeHostname(node string) (string, bool) { v, ok := h[node]; return v, ok }
func (h hosts) AllHostnames() []string                  { return nil }

// countingTransport counts the requests sent to each host, in order.
type countingTransport struct {
	mu    sync.Mutex
	asked map[string]int
	order []string
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	c.asked[r.URL.Host]++
	c.order = append(c.order, r.URL.Host)
	c.mu.Unlock()
	return http.DefaultTransport.RoundTrip(r)
}

func (c *countingTransport) count(host string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.asked[host]
}

// serveSearchResults answers searches after failing the first failures of them with code.
func serveSearchResults(t *testing.T, failures int64, code int) *httptest.Server {
	return serveAfter(t, failures, func(w http.ResponseWriter) { http.Error(w, http.StatusText(code), code) })
}

// serveCutShort answers searches after failing the first failures of them with
// a 503 whose body is cut short, as from a node dying mid-response.
func serveCutShort(t *testing.T, failures int64) *httptest.Server {
	return serveAfter(t, failures, func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusServiceUnavailable)
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
	})
}

// serveAfter answers searches after failing the first failures of them with fail.
func serveAfter(t *testing.T, failures int64, fail func(http.ResponseWriter)) *httptest.Server {
	body, err := shared.IndicesPayloads.SearchResults.Marshal(nil, nil)
	require.NoError(t, err)
	var left atomic.Int64
	left.Store(failures)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if left.Add(-1) >= 0 {
			fail(w)
			return
		}
		shared.IndicesPayloads.SearchResults.SetContentTypeHeader(w)
		_, _ = w.Write(body)
	}))
	t.Cleanup(s.Close)
	return s
}

func serveStatus(t *testing.T, code int, msg string) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, msg, code)
	}))
	t.Cleanup(s.Close)
	return s
}

// serveShutDown drops every connection, as a stopped node does. Unlike a
// closed server's port, its port cannot go to another server in the test.
func serveShutDown(t *testing.T) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			conn.Close()
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func hostOf(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

func searchShard(ri *remote.Index, localNode string) (string, error) {
	_, _, _, node, err := ri.SearchShard(context.Background(), "S", nil, nil, 0, 1,
		nil, nil, nil, nil, nil, additional.Properties{}, nil, nil, nil, localNode)
	return node, err
}

// A failed search returns a shed over a peer's error, and that over the local
// replica's, which only says why the search went remote.
func TestSearchShardReturnsTheMostTellingError(t *testing.T) {
	notLoaded := func(t *testing.T) string {
		return hostOf(serveStatus(t, http.StatusInternalServerError, "local shard not found"))
	}
	status := func(code int, msg string) func(t *testing.T) string {
		return func(t *testing.T) string { return hostOf(serveStatus(t, code, msg)) }
	}
	shedThenRecovering := func(t *testing.T) string {
		var shed atomic.Bool
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if !shed.Swap(true) {
				http.Error(w, "node overloaded", http.StatusTooManyRequests)
				return
			}
			http.Error(w, "shard recovering from peer", http.StatusInternalServerError)
		}))
		t.Cleanup(s.Close)
		return hostOf(s)
	}
	tests := []struct {
		name        string
		local, peer func(t *testing.T) string
		node        string
		shed        bool
		msg         string
	}{
		{"the peer sheds", notLoaded, status(http.StatusTooManyRequests, "node overloaded"), "B", true, "node overloaded"},
		{"the local replica sheds", status(http.StatusTooManyRequests, "node overloaded"), status(http.StatusInternalServerError, "shard recovering from peer"), "A", true, "node overloaded"},
		{"the peer is recovering", notLoaded, status(http.StatusInternalServerError, "shard recovering from peer"), "B", false, "shard recovering from peer"},
		{"the peer shed, then is recovering", notLoaded, shedThenRecovering, "B", false, "shard recovering from peer"},
		{"the peer is restarting", notLoaded, status(http.StatusUnprocessableEntity, `local index "C" not found`), "B", false, `local index "C" not found`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ri := newIndexOn([]string{"A", "B"},
				hosts{"A": tc.local(t), "B": tc.peer(t)}, clients.NewRemoteIndex(&http.Client{}))

			node, err := searchShard(ri, "A")
			require.ErrorContains(t, err, tc.msg)
			require.Equal(t, tc.shed, errors.Is(err, queryadmission.ErrOverloaded))
			require.Equal(t, tc.node, node)
		})
	}
}

// A replica that cannot serve a search right now costs the search one request:
// it moves on to another replica instead of retrying that one.
func TestSearchShardMovesOnFromAFailingReplica(t *testing.T) {
	tests := []struct {
		name string
		host func(t *testing.T) string
	}{
		{"recovering", func(t *testing.T) string {
			return hostOf(serveStatus(t, http.StatusInternalServerError, "shard recovering from peer"))
		}},
		{"restarting", func(t *testing.T) string {
			return hostOf(serveStatus(t, http.StatusUnprocessableEntity, `local index "C" not found`))
		}},
		{"unavailable", func(t *testing.T) string {
			return hostOf(serveStatus(t, http.StatusServiceUnavailable, "node not ready"))
		}},
		{"overloaded", func(t *testing.T) string {
			return hostOf(serveStatus(t, http.StatusTooManyRequests, "node overloaded"))
		}},
		{"shut down", func(t *testing.T) string { return hostOf(serveShutDown(t)) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			failing, healthy := tc.host(t), hostOf(serveSearchResults(t, 0, 0))
			tr := &countingTransport{asked: map[string]int{}}
			ri := newIndexOn([]string{"A", "B"},
				hosts{"A": failing, "B": healthy}, clients.NewRemoteIndex(&http.Client{Transport: tr}))

			// the first replica tried is random: search until the failing one went first
			for i := 0; tr.count(failing) == 0; i++ {
				require.Less(t, i, 200, "the failing replica was never tried")
				node, err := searchShard(ri, "")
				require.NoError(t, err)
				require.Equal(t, "B", node)
			}
			require.Equal(t, 1, tr.count(failing))
		})
	}
}

// With no other replica to move on to, the search still retries the one it has.
func TestSearchShardRetriesItsOnlyReplica(t *testing.T) {
	starting := hostOf(serveSearchResults(t, 2, http.StatusInternalServerError))
	tr := &countingTransport{asked: map[string]int{}}
	ri := newIndexOn([]string{"A"},
		hosts{"A": starting}, clients.NewRemoteIndex(&http.Client{Transport: tr}))

	node, err := searchShard(ri, "")
	require.NoError(t, err)
	require.Equal(t, "A", node)
	require.Equal(t, 3, tr.count(starting))
}

// A search goes remote when its own replica cannot serve it, e.g. while that
// replica recovers: it asks there only once every peer has failed.
func TestSearchShardAsksTheLocalReplicaLast(t *testing.T) {
	recovering := hostOf(serveStatus(t, http.StatusInternalServerError, "shard is recovering"))
	peer := hostOf(serveSearchResults(t, 1, http.StatusTooManyRequests))
	tr := &countingTransport{asked: map[string]int{}}
	ri := newIndexOn([]string{"A", "B"},
		hosts{"A": recovering, "B": peer}, clients.NewRemoteIndex(&http.Client{Transport: tr}))

	// the first replica tried is random: search often enough to see both orders
	for range 20 {
		node, err := searchShard(ri, "A")
		require.NoError(t, err)
		require.Equal(t, "B", node)
	}
	require.Equal(t, 1, tr.count(recovering), "only the search the peer shed asks it")
	require.Equal(t, 21, tr.count(peer), "the peer's one 429 is retried")
}

// A replica a retry cannot help (restarting, shut down) must not take the
// retry from one whose failure a retry clears, e.g. an overloaded replica.
func TestSearchShardRetriesAReplicaThatCanRecover(t *testing.T) {
	restarting := func(t *testing.T) string {
		return hostOf(serveStatus(t, http.StatusUnprocessableEntity, `local index "C" not found`))
	}
	shutDown := func(t *testing.T) string { return hostOf(serveShutDown(t)) }
	failsTwice := func(code int) func(t *testing.T) string {
		return func(t *testing.T) string { return hostOf(serveSearchResults(t, 2, code)) }
	}
	cutShortTwice := func(t *testing.T) string { return hostOf(serveCutShort(t, 2)) }

	tests := []struct {
		name       string
		recovers   func(t *testing.T) string // fails its first two searches, then serves
		recovering int
		stuck      func(t *testing.T) string
	}{
		{"overloaded, then restarting", failsTwice(http.StatusTooManyRequests), 1, restarting},
		{"recovering, then shut down", failsTwice(http.StatusInternalServerError), 1, shutDown},
		{"unavailable, then restarting", failsTwice(http.StatusServiceUnavailable), 1, restarting},
		{"cut short, then restarting", cutShortTwice, 1, restarting},
		{"two overloaded, then restarting", failsTwice(http.StatusTooManyRequests), 2, restarting},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stuck := tc.stuck(t)
			for i, stuckLast := 0, 0; stuckLast < 3; i++ {
				require.Less(t, i, 300, "the stuck replica was never asked last")
				names, addrs := []string{}, hosts{"Z": stuck}
				for k := range tc.recovering {
					name := string(rune('A' + k))
					names, addrs[name] = append(names, name), tc.recovers(t)
				}
				tr := &countingTransport{asked: map[string]int{}}
				ri := newIndexOn(append(names, "Z"),
					addrs, clients.NewRemoteIndex(&http.Client{Transport: tr}))

				node, err := searchShard(ri, "")
				require.NoError(t, err)
				require.NotEqual(t, "Z", node)
				require.Equal(t, 1, tr.count(stuck), "a retry cannot help the stuck replica")
				if tr.order[len(names)] == stuck {
					stuckLast++
				}
			}
		})
	}
}

// Full-replica search merges every replica, so one that sheds a search must
// get its retry instead of being dropped, or failing the search when all do.
func TestSearchAllReplicasRetriesABriefShed(t *testing.T) {
	tests := []struct {
		name  string
		local bool  // the coordinator holds a replica it cannot serve, e.g. recovering
		codes []int // each peer fails its first search with this code; 0 never fails
	}{
		{"every peer overloaded once", false, []int{http.StatusTooManyRequests, http.StatusTooManyRequests}},
		{"every peer unavailable once", false, []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusServiceUnavailable}},
		{"one of three peers overloaded once", false, []int{http.StatusTooManyRequests, 0, 0}},
		{"one peer overloaded once beside the local replica", true, []int{http.StatusTooManyRequests, 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			names, addrs := []string{}, hosts{}
			if tc.local {
				names, addrs["X"] = append(names, "X"), "127.0.0.1:1"
			}
			for k, code := range tc.codes {
				failures := int64(1)
				if code == 0 {
					failures = 0
				}
				name := string(rune('A' + k))
				names, addrs[name] = append(names, name), hostOf(serveSearchResults(t, failures, code))
			}
			ri := newIndexOn(names,
				addrs, clients.NewRemoteIndex(&http.Client{}))

			res, err := ri.SearchAllReplicas(context.Background(), logrus.New(), "S", nil, nil, 0, 1,
				nil, nil, nil, nil, nil, additional.Properties{}, "X", nil, nil, nil)
			require.NoError(t, err)
			require.Len(t, res, len(tc.codes), "every peer must be in the merge")
		})
	}
}

// A replica that shed one search gets its retry even when the other keeps
// failing in a way a retry could clear, and the stuck one does not take them all.
func TestSearchShardRetriesAnEarlierReplicaBesideAStuckOne(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			stuck := hostOf(serveSearchResults(t, 1<<20, code))
			for i, shedFirst := 0, 0; shedFirst < 3; i++ {
				require.Less(t, i, 300, "the shedding replica was never asked first")
				shed := hostOf(serveSearchResults(t, 1, http.StatusTooManyRequests))
				tr := &countingTransport{asked: map[string]int{}}
				ri := newIndexOn([]string{"A", "Z"},
					hosts{"A": shed, "Z": stuck}, clients.NewRemoteIndex(&http.Client{Transport: tr}))

				node, err := searchShard(ri, "")
				require.NoError(t, err)
				require.Equal(t, "A", node)
				require.LessOrEqual(t, tr.count(stuck), 2, "the stuck replica must not take every retry")
				if tr.order[0] == shed {
					shedFirst++
				}
			}
		})
	}
}
