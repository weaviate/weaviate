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

package remote

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/schema/leader"
	"github.com/weaviate/weaviate/cluster/schema/local"
)

var errAny = errors.New("anyErr")

func TestQueryReplica(t *testing.T) {
	var (
		ctx                      = context.Background()
		canceledCtx, cancledFunc = context.WithCancel(ctx)
	)
	cancledFunc()
	doIf := func(targetNode string) func(ctx context.Context, node, host string) (interface{}, error) {
		return func(_ context.Context, node, host string) (interface{}, error) {
			if node != targetNode {
				return nil, errAny
			}
			return node, nil
		}
	}
	tests := []struct {
		ctx        context.Context
		resolver   fakeNodeResolver
		schema     fakeSchema
		targetNode string
		success    bool
		name       string
	}{
		{
			ctx, newFakeResolver(0, 0), newFakeSchema(0, 0), "N0", false, "empty schema",
		},
		{
			ctx, newFakeResolver(0, 1), newFakeSchema(1, 2), "N2", false, "unresolved name",
		},
		{
			ctx, newFakeResolver(0, 1), newFakeSchema(0, 1), "N0", true, "one replica",
		},
		{
			ctx, newFakeResolver(0, 9), newFakeSchema(0, 9), "N2", true, "random selection",
		},
		{
			canceledCtx, newFakeResolver(0, 9), newFakeSchema(0, 9), "N2", false, "canceled",
		},
	}

	for _, test := range tests {
		rindex := Index{class: "C", leader: &test.schema, local: &test.schema, nodeResolver: &test.resolver}
		got, lastNode, err := rindex.queryReplicas(test.ctx, "S", doIf(test.targetNode), "")
		if !test.success {
			if got != nil {
				t.Errorf("%s: want: nil, got: %v", test.name, got)
			} else if err == nil {
				t.Errorf("%s: must return an error", test.name)
			}
			continue
		}
		if lastNode != test.targetNode {
			t.Errorf("%s: last responding node want:%s got:%s", test.name, test.targetNode, lastNode)
		}
	}
}

// errRetryable is a failure a retry on the same replica may clear (500, 429, 503).
type errRetryable struct{}

func (errRetryable) Error() string   { return "retryable" }
func (errRetryable) Retryable() bool { return true }

// Each replica is asked once without waiting, the local one last, then each
// round asks again those that failed in a way a retry can clear.
func TestQueryReplicasRetriesInRounds(t *testing.T) {
	const (
		fatal    = "fatal"    // a retry cannot clear it, e.g. a refused connection or a 422
		stuck    = "stuck"    // fails retryably on every ask
		recovers = "recovers" // fails retryably once, then answers
	)
	all3 := []string{"N0", "N1", "N2"}
	tests := []struct {
		name      string
		resolver  fakeNodeResolver
		schema    fakeSchema
		localNode string
		kind      map[string]string // a replica not listed is fatal
		cancel    bool              // the search ends once every replica was asked
		round     []string          // asked once each, in any order, before any retry
		answers   string            // the replica that answers in the end, if any
	}{
		{"one replica that cannot recover", newFakeResolver(0, 1), newFakeSchema(0, 1), "", map[string]string{"N0": stuck}, false, []string{"N0"}, ""},
		{"one replica that recovers", newFakeResolver(0, 1), newFakeSchema(0, 1), "", map[string]string{"N0": recovers}, false, []string{"N0"}, "N0"},
		{"no replica can retry", newFakeResolver(0, 3), newFakeSchema(0, 3), "", nil, false, all3, ""},
		{"an unresolvable replica is never asked", newFakeResolver(0, 2), newFakeSchema(0, 3), "", nil, false, []string{"N0", "N1"}, ""},
		{"the local replica is asked last", newFakeResolver(0, 3), newFakeSchema(0, 3), "N0", map[string]string{"N0": recovers, "N1": stuck}, false, all3, "N0"},
		{"the local replica is asked when no other can be", newFakeResolver(0, 1), newFakeSchema(0, 2), "N0", map[string]string{"N0": recovers}, false, []string{"N0"}, "N0"},
		{"each round asks the replicas that can retry", newFakeResolver(0, 3), newFakeSchema(0, 3), "", map[string]string{"N0": stuck, "N1": stuck}, false, all3, ""},
		{"a replica that recovers answers beside a stuck one", newFakeResolver(0, 2), newFakeSchema(0, 2), "", map[string]string{"N0": recovers, "N1": stuck}, false, []string{"N0", "N1"}, "N0"},
		{"a replica that recovers answers beside stuck and fatal ones", newFakeResolver(0, 3), newFakeSchema(0, 3), "", map[string]string{"N0": recovers, "N1": stuck}, false, all3, "N0"},
		{"the search ended", newFakeResolver(0, 2), newFakeSchema(0, 2), "", map[string]string{"N0": stuck, "N1": stuck}, true, []string{"N0", "N1"}, ""},
	}
	for _, tc := range tests {
		run := func(t *testing.T) {
			rindex := Index{class: "C", leader: &tc.schema, local: &tc.schema, nodeResolver: &tc.resolver}
			for range 50 {
				ctx, cancel := context.WithCancel(context.Background())
				var calls []string
				asked := map[string]int{}
				start := time.Now()
				resp, node, err := rindex.queryReplicas(ctx, "S", func(_ context.Context, node, _ string) (interface{}, error) {
					calls = append(calls, node)
					asked[node]++
					if len(calls) == len(tc.round) {
						require.Zero(t, time.Since(start), "the first round does not wait")
					}
					if tc.cancel && len(calls) == len(tc.round) {
						cancel()
					}
					switch tc.kind[node] {
					case recovers:
						if asked[node] > 1 {
							return node, nil
						}
						return nil, errRetryable{}
					case stuck:
						return nil, errRetryable{}
					default:
						return nil, errAny
					}
				}, tc.localNode)
				cancel()

				require.GreaterOrEqual(t, len(calls), len(tc.round))
				round, retries := calls[:len(tc.round)], calls[len(tc.round):]
				require.ElementsMatch(t, tc.round, round, "every replica is asked once first")
				if tc.localNode != "" {
					require.Equal(t, tc.localNode, round[len(round)-1], "the local replica is asked last")
				}
				var order []string
				for _, n := range round {
					if tc.kind[n] != "" {
						order = append(order, n)
					}
				}
				for k, n := range retries {
					require.Equal(t, order[k%len(order)], n, "every round keeps the first one's order")
				}

				switch {
				case tc.answers != "":
					require.NoError(t, err)
					require.Equal(t, tc.answers, resp)
					require.Equal(t, tc.answers, node)
				case tc.cancel:
					require.Empty(t, retries)
					require.ErrorIs(t, err, context.Canceled)
				case len(order) > 0:
					require.Len(t, retries, maxRetries*len(order), "each replica gets the client's retries")
					require.ErrorIs(t, err, errRetryable{})
				default:
					require.Empty(t, retries)
					require.Error(t, err)
				}
			}
		}
		t.Run(tc.name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

// A search succeeds whenever one replica would on its own, however the others
// fail, and never takes longer than when the client retried each in turn.
func TestQueryReplicasSucceedsWhenOneReplicaWould(t *testing.T) {
	after := func(ctx context.Context, d time.Duration, err error) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
			return err
		}
	}
	kinds := []struct {
		name     string
		recovers bool
		ask      func(ctx context.Context, n int) error // n counts the asks before
	}{
		{"answers", true, func(context.Context, int) error { return nil }},
		{"answers late", true, func(ctx context.Context, _ int) error { return after(ctx, 19*time.Second, nil) }},
		{"sheds once", true, func(_ context.Context, n int) error {
			if n < 1 {
				return errRetryable{}
			}
			return nil
		}},
		{"sheds twice", true, func(_ context.Context, n int) error {
			if n < 2 {
				return errRetryable{}
			}
			return nil
		}},
		{"fails once after 8s", true, func(ctx context.Context, n int) error {
			if n < 1 {
				return after(ctx, 8*time.Second, errRetryable{})
			}
			return nil
		}},
		{"fails after 15s", false, func(ctx context.Context, _ int) error { return after(ctx, 15*time.Second, errRetryable{}) }},
		{"fails after 8s", false, func(ctx context.Context, _ int) error { return after(ctx, 8*time.Second, errRetryable{}) }},
		{"fails after 2s", false, func(ctx context.Context, _ int) error { return after(ctx, 2*time.Second, errRetryable{}) }},
		{"sheds", false, func(context.Context, int) error { return errRetryable{} }},
		{"hangs", false, func(ctx context.Context, _ int) error { return after(ctx, queryTimeout, context.DeadlineExceeded) }},
		{"sheds once, then hangs", false, func(ctx context.Context, n int) error {
			if n < 1 {
				return errRetryable{}
			}
			return after(ctx, queryTimeout, context.DeadlineExceeded)
		}},
		{"refuses", false, func(context.Context, int) error { return errAny }},
	}

	var combos [][]int
	for a := range kinds {
		combos = append(combos, []int{a})
		for b := a; b < len(kinds); b++ {
			combos = append(combos, []int{a, b})
			for c := b; c < len(kinds); c++ {
				combos = append(combos, []int{a, b, c})
			}
		}
	}
	synctest.Test(t, func(t *testing.T) {
		for _, combo := range combos {
			var names []string
			recovers := false
			for _, k := range combo {
				names = append(names, kinds[k].name)
				recovers = recovers || kinds[k].recovers
			}
			resolver, schema := newFakeResolver(0, len(combo)), newFakeSchema(0, len(combo))
			rindex := Index{class: "C", leader: &schema, local: &schema, nodeResolver: &resolver}
			for range 20 { // the order is random
				asked := map[string]int{}
				start := time.Now()
				_, _, err := rindex.queryReplicas(context.Background(), "S", func(ctx context.Context, node, _ string) (interface{}, error) {
					n := asked[node]
					asked[node]++
					return node, kinds[combo[node[1]-'0']].ask(ctx, n)
				}, "")
				if recovers {
					assert.NoError(t, err, names)
				} else {
					assert.Error(t, err, names)
				}
				assert.LessOrEqual(t, time.Since(start), time.Duration(len(combo))*queryTimeout, names)
				if t.Failed() {
					return
				}
			}
		}
	})
}

// Every order of the replicas that can be asked is equally likely, so neither
// the first asks nor the failovers pile up on one of them.
func TestQueryReplicasSpreadsItsAsks(t *testing.T) {
	tests := []struct {
		name      string
		resolver  fakeNodeResolver
		schema    fakeSchema
		localNode string
		orders    int
	}{
		{"three replicas", newFakeResolver(0, 3), newFakeSchema(0, 3), "", 6},
		{"two replicas beside the local one", newFakeResolver(0, 3), newFakeSchema(0, 3), "N0", 2},
		{"two replicas beside an unresolvable one", newFakeResolver(0, 2), newFakeSchema(0, 3), "", 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			const searches = 6000
			rindex := Index{class: "C", leader: &tc.schema, local: &tc.schema, nodeResolver: &tc.resolver}
			seen := map[string]int{}
			for range searches {
				order := ""
				_, _, err := rindex.queryReplicas(context.Background(), "S", func(_ context.Context, node, _ string) (interface{}, error) {
					order += node
					return nil, errAny
				}, tc.localNode)
				require.Error(t, err)
				seen[order]++
			}
			require.Len(t, seen, tc.orders)
			for order, n := range seen {
				require.InDelta(t, 1/float64(tc.orders), float64(n)/searches, 0.05, order)
			}
		})
	}
}

func newFakeResolver(fromNode, toNode int) fakeNodeResolver {
	m := make(map[string]string, toNode-fromNode)
	for i := fromNode; i < toNode; i++ {
		m[fmt.Sprintf("N%d", i)] = fmt.Sprintf("H%d", i)
	}
	return fakeNodeResolver{m}
}

func newFakeSchema(fromNode, toNode int) fakeSchema {
	nodes := make([]string, 0, toNode-fromNode)
	for i := fromNode; i < toNode; i++ {
		nodes = append(nodes, fmt.Sprintf("N%d", i))
	}
	return fakeSchema{nodes: nodes}
}

type fakeNodeResolver struct {
	rTable map[string]string
}

func (r *fakeNodeResolver) AllHostnames() []string {
	hosts := make([]string, 0, len(r.rTable))

	for _, h := range r.rTable {
		hosts = append(hosts, h)
	}

	return hosts
}

func (f *fakeNodeResolver) NodeHostname(name string) (string, bool) {
	host, ok := f.rTable[name]
	return host, ok
}

// leaderShardReader lets fakeSchema embed both readers, whose embedded fields
// would otherwise have the same name.
type leaderShardReader = leader.ShardReader

type fakeSchema struct {
	leaderShardReader
	local.ShardReader
	nodes []string
}

func (f *fakeSchema) ShardOwnerFromLeader(class, shard string) (string, uint64, error) {
	return "", 0, nil
}

func (f *fakeSchema) ShardReplicas(class, shard string) ([]string, error) {
	return f.nodes, nil
}

func TestTimedOutPeers(t *testing.T) {
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	timedOut := fmt.Errorf("connect: %w", context.DeadlineExceeded)
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{name: "its own call timed out", ctx: t.Context(), err: timedOut, want: true},
		{name: "it answered an error", ctx: t.Context(), err: errors.New("status code: 500")},
		{name: "it answered", ctx: t.Context()},
		{name: "the listing ended", ctx: ended, err: timedOut},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var peers TimedOutPeers
			peers.Record(tc.ctx, "node1", tc.err)
			if got := peers.Has("node1"); got != tc.want {
				t.Errorf("Has(node1) = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestQueryAllReplicasConcurrentErrors fans out to several remote replicas at
// once, half of them failing. Every goroutine must report its own error
// without touching state shared with the others (run with -race).
func TestQueryAllReplicasConcurrentErrors(t *testing.T) {
	resolver, schema := newFakeResolver(0, 8), newFakeSchema(0, 8)
	rindex := Index{class: "C", leader: &schema, local: &schema, nodeResolver: &resolver}
	do := func(node, host string) (ReplicasSearchResult, error) {
		if node == "N1" || node == "N3" || node == "N5" || node == "N7" {
			return ReplicasSearchResult{}, errAny
		}
		return ReplicasSearchResult{Node: node}, nil
	}

	for range 20 {
		got, err := rindex.queryAllReplicas(context.Background(), logrus.New(), "S", do, "N0")
		if err != nil {
			t.Fatalf("partial failure must still return the healthy replicas, got error: %v", err)
		}
		if len(got) != 3 {
			t.Fatalf("want results from N2, N4 and N6 (N0 is local), got %d", len(got))
		}
	}
}

// The caller asks the other replicas only when its own cannot serve, so with
// no other replica the search must fail instead of returning nothing.
func TestQueryAllReplicasFailsWhenOnlyTheLocalReplicaExists(t *testing.T) {
	resolver, schema := newFakeResolver(0, 1), newFakeSchema(0, 1)
	rindex := Index{class: "C", leader: &schema, local: &schema, nodeResolver: &resolver}
	got, err := rindex.queryAllReplicas(context.Background(), logrus.New(), "S",
		func(node, _ string) (ReplicasSearchResult, error) {
			return ReplicasSearchResult{Node: node}, nil
		}, "N0")
	require.Empty(t, got)
	require.ErrorContains(t, err, "no replica to search besides the local one")
}

func TestQueryAllReplicasFailsWhenNoReplicaResolves(t *testing.T) {
	resolver, schema := newFakeResolver(0, 1), newFakeSchema(0, 3)
	rindex := Index{class: "C", leader: &schema, local: &schema, nodeResolver: &resolver}
	got, err := rindex.queryAllReplicas(context.Background(), logrus.New(), "S",
		func(node, _ string) (ReplicasSearchResult, error) {
			return ReplicasSearchResult{Node: node}, nil
		}, "N0")
	require.Empty(t, got)
	require.ErrorContains(t, err, `resolve node name "N1" to host`)
	require.ErrorContains(t, err, `resolve node name "N2" to host`)
}
