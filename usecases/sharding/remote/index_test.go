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
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

var errAny = errors.New("anyErr")

func TestQueryReplica(t *testing.T) {
	var (
		ctx                      = context.Background()
		canceledCtx, cancledFunc = context.WithCancel(ctx)
	)
	cancledFunc()
	doIf := func(targetNode string) func(node, host string, retry bool) (interface{}, error) {
		return func(node, host string, retry bool) (interface{}, error) {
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
		rindex := Index{"C", &test.schema, nil, nil, &test.resolver}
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

type replicaCall struct {
	node  string
	retry bool
}

func TestQueryReplicasRetryPlacement(t *testing.T) {
	all3 := []string{"N0", "N1", "N2"}
	tests := []struct {
		name      string
		resolver  fakeNodeResolver
		schema    fakeSchema
		localNode string
		retryable map[string]bool
		cancel    bool     // the search ends while the last replica is asked
		tried     []string // asked once each, in any order
	}{
		{"one replica", newFakeResolver(0, 1), newFakeSchema(0, 1), "", nil, false, []string{"N0"}},
		{"no replica can retry", newFakeResolver(0, 3), newFakeSchema(0, 3), "", nil, false, all3},
		{"an unresolvable replica is never asked", newFakeResolver(0, 2), newFakeSchema(0, 3), "", nil, false, []string{"N0", "N1"}},
		{"the local replica is left out", newFakeResolver(0, 3), newFakeSchema(0, 3), "N0", map[string]bool{"N0": true, "N1": true}, false, []string{"N1", "N2"}},
		{"the local replica is asked when no other can be", newFakeResolver(0, 1), newFakeSchema(0, 2), "N0", nil, false, []string{"N0"}},
		{"only an earlier replica can retry", newFakeResolver(0, 2), newFakeSchema(0, 2), "", map[string]bool{"N0": true}, false, []string{"N0", "N1"}},
		{"two of three replicas can retry", newFakeResolver(0, 3), newFakeSchema(0, 3), "", map[string]bool{"N0": true, "N1": true}, false, all3},
		{"every replica can retry", newFakeResolver(0, 3), newFakeSchema(0, 3), "", map[string]bool{"N0": true, "N1": true, "N2": true}, false, all3},
		{"the search ended", newFakeResolver(0, 2), newFakeSchema(0, 2), "", map[string]bool{"N0": true}, true, []string{"N0", "N1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rindex := Index{"C", &tc.schema, nil, nil, &tc.resolver}
			for range 50 {
				ctx, cancel := context.WithCancel(context.Background())
				var calls []replicaCall
				_, node, err := rindex.queryReplicas(ctx, "S", func(node, _ string, retry bool) (interface{}, error) {
					calls = append(calls, replicaCall{node, retry})
					if tc.cancel && len(calls) == len(tc.tried) {
						cancel()
					}
					if tc.retryable[node] {
						return nil, errRetryable{}
					}
					return nil, errAny
				}, tc.localNode)
				cancel()

				require.GreaterOrEqual(t, len(calls), len(tc.tried))
				round, rest := calls[:len(tc.tried)], calls[len(tc.tried):]
				var asked []string
				for k, c := range round {
					asked = append(asked, c.node)
					require.Equal(t, k == len(round)-1, c.retry, "only the last replica of the round retries itself")
				}
				require.ElementsMatch(t, tc.tried, asked)

				last := round[len(round)-1].node
				var want []replicaCall
				if !tc.retryable[last] {
					for k := len(round) - 1; k >= 0; k-- {
						if tc.retryable[round[k].node] {
							want = []replicaCall{{round[k].node, true}}
							break
						}
					}
				}
				switch {
				case tc.cancel:
					require.Empty(t, rest)
					if want != nil {
						require.ErrorIs(t, err, context.Canceled)
					}
				case want != nil:
					require.Equal(t, want, rest)
					require.Equal(t, want[0].node, node)
					require.ErrorIs(t, err, errRetryable{}, "the error of the replica that retried")
				case tc.retryable[last]:
					require.Empty(t, rest)
					require.ErrorIs(t, err, errRetryable{})
				default:
					require.Empty(t, rest)
					require.ErrorIs(t, err, errAny)
				}
			}
		})
	}
}

func TestQueryAllReplicasRetriesOnlyAnIrreplaceableReplica(t *testing.T) {
	tests := []struct {
		name      string
		resolver  fakeNodeResolver
		schema    fakeSchema
		localNode string
		retry     bool
	}{
		{"one remote replica", newFakeResolver(0, 1), newFakeSchema(0, 1), "", true},
		{"one remote replica beside the local one", newFakeResolver(0, 2), newFakeSchema(0, 2), "N0", true},
		{"one remote replica beside an unresolvable one", newFakeResolver(0, 1), newFakeSchema(0, 2), "", true},
		{"two remote replicas", newFakeResolver(0, 2), newFakeSchema(0, 2), "", false},
		{"two remote replicas beside the local one", newFakeResolver(0, 3), newFakeSchema(0, 3), "N0", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rindex := Index{"C", &tc.schema, nil, nil, &tc.resolver}
			var mu sync.Mutex
			retries := map[string]bool{}
			_, err := rindex.queryAllReplicas(context.Background(), logrus.New(), "S",
				func(node, _ string, retry bool) (ReplicasSearchResult, error) {
					mu.Lock()
					defer mu.Unlock()
					retries[node] = retry
					return ReplicasSearchResult{Node: node}, nil
				}, tc.localNode)
			require.NoError(t, err)
			require.NotEmpty(t, retries)
			for node, retry := range retries {
				require.Equal(t, tc.retry, retry, node)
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
	return fakeSchema{nodes}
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

type fakeSchema struct {
	nodes []string
}

func (f *fakeSchema) ShardOwner(class, shard string) (string, error) {
	return "", nil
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
	rindex := Index{"C", &schema, nil, nil, &resolver}
	do := func(node, host string, retry bool) (ReplicasSearchResult, error) {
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

func TestQueryAllReplicasFailsWhenNoReplicaResolves(t *testing.T) {
	resolver, schema := newFakeResolver(0, 1), newFakeSchema(0, 3)
	rindex := Index{"C", &schema, nil, nil, &resolver}
	got, err := rindex.queryAllReplicas(context.Background(), logrus.New(), "S",
		func(node, _ string, _ bool) (ReplicasSearchResult, error) {
			return ReplicasSearchResult{Node: node}, nil
		}, "N0")
	require.Empty(t, got)
	require.ErrorContains(t, err, `resolve node name "N1" to host`)
	require.ErrorContains(t, err, `resolve node name "N2" to host`)
}
