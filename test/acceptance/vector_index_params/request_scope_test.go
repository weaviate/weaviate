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
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
)

// TestVectorIndexParamsEF_RequestScope pins that a per-request ef is exactly
// the collection ef for that one request: it returns what the collection
// returns once configured with it, it composes with the coordinator-side
// limit/offset/autocut like the collection ef does, and it never leaks into
// a concurrent request.
func TestVectorIndexParamsEF_RequestScope(t *testing.T) {
	c := setupSingleNode(t)
	class, ds := hnswShared.get(t)
	withEF := func(ef *uint32) func(q []float32) *pb.SearchRequest {
		return func(q []float32) *pb.SearchRequest { return nearVectorRequest(class, q, k, ef) }
	}

	// hnswShared is configured with ef=-1 (dynamic, 100 at k=10). The same
	// graph searched with the same beam returns the same ids, so a request
	// with ef=10 must return exactly what a request without params returns
	// after the collection is updated to ef=10, and a request ef must beat
	// the collection ef in both directions.
	t.Run("request ef equals the collection configured with it", func(t *testing.T) {
		setEF := func(ef int) {
			cls := helper.GetClass(t, class)
			cls.VectorIndexConfig.(map[string]any)["ef"] = ef
			helper.UpdateClass(t, cls)
		}
		// polls assert on ct: a transient search error is a retry, not a
		// FailNow from the polling goroutine
		eventuallyEqual := func(want [][]string, msg string) {
			t.Helper()
			require.EventuallyWithT(t, func(ct *assert.CollectT) {
				got, err := idsPerQueryErr(c, ds, withEF(nil))
				if assert.NoError(ct, err) {
					assert.Equal(ct, want, got)
				}
			}, 30*time.Second, 500*time.Millisecond, msg)
		}
		atDefault := idsPerQuery(t, c, ds, withEF(nil))
		t.Cleanup(func() {
			setEF(-1)
			eventuallyEqual(atDefault, "collection ef not restored for the next tests")
		})

		const ef = 10
		want := idsPerQuery(t, c, ds, withEF(u32(ef)))
		require.Positive(t, countDiffering(atDefault, want),
			"ef=%d never differs from the collection default, so the equality below proves nothing", ef)

		setEF(ef)
		eventuallyEqual(want, "no-params request must equal the request ef once the collection has it")

		// the other direction: the request still overrides a low collection ef
		wide := idsPerQuery(t, c, ds, withEF(u32(1000)))
		require.Positive(t, countDiffering(want, wide), "ef=1000 request must differ from the collection ef=%d", ef)
		require.Equal(t, want, idsPerQuery(t, c, ds, withEF(nil)))
	})

	t.Run("offset pages and autocut compose with ef", func(t *testing.T) {
		const total, page = 50, 10
		at := func(q []float32, limit, offset uint32, ef uint32) []string {
			r := nearVectorRequest(class, q, limit, u32(ef))
			r.Offset = offset
			return searchIDs(t, c, r)
		}
		for qi, q := range ds.queries[:numQueries] {
			single := at(q, total, 0, 1000)
			require.Len(t, single, total, "query %d", qi)

			// pages at the same beam walk the single call. Under RQ the
			// rescoring pool grows with the limit, so a page rescores fewer
			// compressed candidates than the single call; the equality also
			// says that the exact top 50 sits inside the smaller pools, which
			// holds on this dataset.
			var walked []string
			for off := uint32(0); off < total; off += page {
				walked = append(walked, at(q, page, off, 1000)...)
			}
			require.Equal(t, single, walked, "query %d: pages at ef=1000 must walk the single call", qi)

			// the beam is floored at limit+offset, so ef=10 on the last page
			// searches with beam 50, like ef=50 does
			require.Equal(t, at(q, page, total-page, total), at(q, page, total-page, 10),
				"query %d: ef below limit+offset must behave as ef=limit+offset", qi)

			// autocut trims the ef=1000 result, it does not reorder it
			r := nearVectorRequest(class, q, total, u32(1000))
			r.Autocut = 1
			cut := searchIDs(t, c, r)
			require.NotEmpty(t, cut, "query %d", qi)
			require.Equal(t, single[:len(cut)], cut, "query %d: autocut must return a prefix of the uncut result", qi)
		}

		// a stored vector as the query: distance 0 at rank 1, then a jump,
		// so autocut=1 must actually shorten the result (an ignored autocut
		// would return the whole page and still pass the prefix check above)
		for i := 0; i < 5; i++ {
			q := ds.vectors[i]
			single := at(q, total, 0, 1000)
			r := nearVectorRequest(class, q, total, u32(1000))
			r.Autocut = 1
			cut := searchIDs(t, c, r)
			require.Less(t, len(cut), total, "stored vector %d: autocut=1 did not cut the result", i)
			require.Equal(t, single[:len(cut)], cut, "stored vector %d: autocut must return a prefix", i)
		}
	})

	t.Run("concurrent requests keep their own ef", func(t *testing.T) {
		efs := []uint32{10, 1000}
		ref := map[uint32][][]string{}
		for _, ef := range efs {
			ref[ef] = idsPerQuery(t, c, ds, withEF(u32(ef)))
		}
		require.Positive(t, countDiffering(ref[10], ref[1000]), "the two beams never differ, so a leak would be invisible")

		// 8 workers interleave the two beams on the same queries over one
		// gRPC connection; every answer must be the sequential one for its ef.
		const workers = 8
		var (
			wg       sync.WaitGroup
			mu       sync.Mutex
			failures []string
		)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for qi, q := range ds.queries {
					ef := efs[(qi+w)%len(efs)]
					reply, err := c.Search(ctx, nearVectorRequest(class, q, k, u32(ef)))
					var got []string
					if err == nil {
						for _, r := range reply.Results {
							got = append(got, r.Metadata.Id)
						}
					}
					if err != nil || !assert.ObjectsAreEqual(ref[ef][qi], got) {
						mu.Lock()
						failures = append(failures, fmt.Sprintf("worker %d query %d ef=%d: err=%v got=%v want=%v", w, qi, ef, err, got, ref[ef][qi]))
						mu.Unlock()
					}
				}
			}(w)
		}
		wg.Wait()
		require.Empty(t, failures, "%d of %d concurrent answers used another request's ef", len(failures), workers*len(ds.queries))
	})
}
