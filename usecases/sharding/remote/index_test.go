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

	"github.com/sirupsen/logrus"
)

var errAny = errors.New("anyErr")

func TestQueryReplica(t *testing.T) {
	var (
		ctx                      = context.Background()
		canceledCtx, cancledFunc = context.WithCancel(ctx)
	)
	cancledFunc()
	doIf := func(targetNode string) func(node, host string) (interface{}, error) {
		return func(node, host string) (interface{}, error) {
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
		got, lastNode, err := rindex.queryReplicas(test.ctx, "S", doIf(test.targetNode))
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
