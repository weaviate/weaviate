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

package vector_index_params

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
)

// slowQueryEntries returns the decoded slow-query log entries of the shared
// node (its log is JSON, one object per line). It returns the read error
// instead of failing the test, so a poll can retry a transient one.
func slowQueryEntries() ([]map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reader, err := singleNode.GetWeaviate().Container().Logs(ctx)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	logs, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for _, line := range strings.Split(string(logs), "\n") {
		i := strings.IndexByte(line, '{')
		if i < 0 || !strings.Contains(line, "Slow query detected") {
			continue
		}
		var entry map[string]any
		if json.Unmarshal([]byte(line[i:]), &entry) == nil {
			out = append(out, entry)
		}
	}
	return out, nil
}

// TestVectorIndexParamsSlowQueryLog pins the operator's trace: the shared
// node logs every query (QUERY_SLOW_LOG_THRESHOLD=1ns), and a request with
// params leaves the requested and the effective values in that line, so
// "why did ef have no effect" is answerable from the log.
func TestVectorIndexParamsSlowQueryLog(t *testing.T) {
	c := setupSingleNode(t)
	class, ds := hnswShared.get(t)

	// Values no other test sends, so the marker finds this test's lines.
	const (
		efAboveK = 123
		efBelowK = 3
		efTarget = 321
	)
	// logged waits for a slow-query entry whose fields match want: a value
	// is compared as a string (JSON numbers decode as float64, arrays as
	// []any), a func(any) bool is a predicate on the decoded value.
	logged := func(t *testing.T, want map[string]any) {
		t.Helper()
		matches := func(entry map[string]any) bool {
			for key, v := range want {
				got, ok := entry[key]
				if !ok {
					return false
				}
				if pred, isPred := v.(func(any) bool); isPred {
					if !pred(got) {
						return false
					}
				} else if fmt.Sprint(got) != fmt.Sprint(v) {
					return false
				}
			}
			return true
		}
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			entries, err := slowQueryEntries()
			if !assert.NoError(ct, err) {
				return
			}
			for _, e := range entries {
				if matches(e) {
					return
				}
			}
			// show the entries that carry the first wanted key, so a wrong
			// value is visible without re-running
			var near []map[string]any
			for _, e := range entries {
				for key := range want {
					if _, ok := e[key]; ok {
						near = append(near, e)
						break
					}
				}
			}
			assert.Fail(ct, "no slow-query entry matches", "want %v in %d entries; entries with a wanted key: %v", want, len(entries), near)
		}, 15*time.Second, 500*time.Millisecond)
	}

	t.Run("requested and effective ef", func(t *testing.T) {
		searchIDs(t, c, nearVectorRequest(class, ds.queries[0], k, u32(efAboveK)))
		logged(t, map[string]any{"vector_search_ef_requested": 123, "hnsw_ef_requested": 123, "hnsw_ef_effective": 123})
	})

	t.Run("ef below the limit is floored in the effective value", func(t *testing.T) {
		// The shard asks the index for the limit, or limit+1 when it
		// completes a tie group at the cut, so a floored request ef is
		// logged as k or k+1. Anything else (the collection ef of 100 in
		// particular) means the request ef was logged but not applied.
		kOrK1 := func(got any) bool { n, ok := got.(float64); return ok && (n == k || n == k+1) }
		searchIDs(t, c, nearVectorRequest(class, ds.queries[0], k, u32(efBelowK)))
		logged(t, map[string]any{"vector_search_ef_requested": 3, "hnsw_ef_requested": 3, "hnsw_ef_effective": kOrK1})
	})

	t.Run("per-target entries", func(t *testing.T) {
		// two HNSW targets with the same per-target ef: the distinct values
		// of a key collapse to one, so hnsw_ef_requested is the scalar
		// efTarget and vector_search_per_target lists both targets
		class, ds := distinctVectorShared.get(t)
		targets := []targetQuery{{leftTarget, ds.queries[0], 1}, {rightTarget, ds.queries[0], 1}}
		searchIDs(t, c, multiTargetRequest(class, k, manual, targets, nil,
			forTarget(leftTarget, efP(efTarget)), forTarget(rightTarget, efP(efTarget))))
		logged(t, map[string]any{"hnsw_ef_requested": efTarget, "hnsw_ef_effective": efTarget, "vector_search_per_target": []any{leftTarget, rightTarget}})
	})

	t.Run("filter strategy", func(t *testing.T) {
		// filterShared has flatSearchCutoff 0, so the filtered search walks
		// the graph and the strategy is the one the walk used, not a label
		// on a brute-force search
		class, ds := filterShared.get(t)
		filter, _ := bucketBelow(5)
		r := nearVectorRequest(class, ds.queries[0], k, u32(efAboveK))
		r.Filters = filter
		r.VectorIndexParams.FilterStrategy = pb.FilterStrategy_FILTER_STRATEGY_SWEEPING.Enum()
		searchIDs(t, c, r)
		logged(t, map[string]any{"vector_search_filter_strategy_requested": "sweeping", "hnsw_filter_strategy_requested": "sweeping", "hnsw_ef_requested": efAboveK})
	})
}
