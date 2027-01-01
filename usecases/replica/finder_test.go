//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package replica_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/storobj"
	clusterMocks "github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

// readTimeout is how long a Finder read keeps asking replicas that fail.
const readTimeout = 20 * time.Second

func genInputs(node, shard string, updateTime int64, ids []strfmt.UUID) ([]*storobj.Object, []types.RepairResponse) {
	xs := make([]*storobj.Object, len(ids))
	digestR := make([]types.RepairResponse, len(ids))
	for i, id := range ids {
		xs[i] = &storobj.Object{
			Object: models.Object{
				ID:                 id,
				LastUpdateTimeUnix: updateTime,
			},
			BelongsToShard: shard,
			BelongsToNode:  node,
		}
		digestR[i] = types.RepairResponse{ID: ids[i].String(), UpdateTime: updateTime}
	}
	return xs, digestR
}

func setObjectsConsistency(xs []*storobj.Object, isConsistent bool) []*storobj.Object {
	want := make([]*storobj.Object, len(xs))
	for i, x := range xs {
		cp := *x
		cp.IsConsistent = isConsistent
		want[i] = &cp
	}
	return want
}

func objectEx(id strfmt.UUID, lastTime int64, shard, node string) *storobj.Object {
	return &storobj.Object{
		Object: models.Object{
			ID:                 id,
			LastUpdateTimeUnix: lastTime,
		},
		BelongsToShard: shard,
		BelongsToNode:  node,
	}
}

func object(id strfmt.UUID, lastTime int64) *storobj.Object {
	return &storobj.Object{
		Object: models.Object{
			ID:                 id,
			LastUpdateTimeUnix: lastTime,
		},
	}
}

func objectWithVectors(id strfmt.UUID, lastTime int64, vectors map[string][]float32) *storobj.Object {
	vectors2 := make(models.Vectors, len(vectors))
	for k, vec := range vectors {
		vectors2[k] = vec
	}
	return &storobj.Object{
		Object: models.Object{
			ID:                 id,
			LastUpdateTimeUnix: lastTime,
			Vectors:            vectors2,
		},
		Vectors: vectors,
	}
}

func repl(id strfmt.UUID, lastTime int64, deleted bool) replica.Replica {
	x := replica.Replica{
		Deleted: deleted,
		Object: &storobj.Object{
			Object: models.Object{
				ID:                 id,
				LastUpdateTimeUnix: lastTime,
			},
		},
	}
	if !x.Deleted {
		x.ID = id
	}
	return x
}

func TestFinderCantReachEnoughReplicas(t *testing.T) {
	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("CantReachEnoughReplicas_%v", tc.variant), func(t *testing.T) {
			var (
				f      = newFakeFactory(t, "C1", "S", []string{}, tc.isMultiTenant)
				ctx    = context.Background()
				finder = f.newFinder("A")
			)

			finder.CheckConsistency(ctx, types.ConsistencyLevelAll, []*storobj.Object{objectEx("1", 1, "S", "N")})
			f.assertLogErrorContains(t, replicaerrors.ErrReplicas.Error())
		})
	}
}

func TestFinderNodeObject(t *testing.T) {
	var (
		id    = strfmt.UUID("123")
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		ctx   = context.Background()
		r     = replica.Replica{ID: id, Object: object(id, 3)}
		adds  = additional.Properties{}
		proj  = search.SelectProperties{}
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("Unresolved_%v", tc.variant), func(t *testing.T) {
			f := newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
			finder := f.newFinder("A")
			_, err := finder.NodeObject(ctx, "N", "S", "id", nil, additional.Properties{})
			assert.Contains(t, err.Error(), "N")
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			f := newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
			finder := f.newFinder("A")
			// Test that NodeObject works for each node
			for _, n := range nodes {
				f.RClient.EXPECT().FetchObject(anyVal, n, cls, shard, id, proj, adds, 9, mock.Anything).Return(r, nil)
				got, err := finder.NodeObject(ctx, n, shard, id, proj, adds)
				assert.Nil(t, err)
				assert.Equal(t, r.Object, got)
			}
		})
	}
}

func TestFinderGetOneWithConsistencyLevelALL(t *testing.T) {
	var (
		id        = strfmt.UUID("123")
		cls       = "C1"
		shard     = "SH1"
		nodes     = []string{"A", "B", "C"}
		ctx       = context.Background()
		adds      = additional.Properties{}
		proj      = search.SelectProperties{}
		nilObject *storobj.Object
		emptyItem = replica.Replica{}
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("AllButOne_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					item      = replica.Replica{ID: id, Object: object(id, 3)}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				// With ConsistencyLevelAll (level=3), all 3 workers try their initial nodes first:
				// - Worker 0: FetchObject on nodes[0] (succeeds)
				// - Worker 1: DigestObjects on nodes[1] (fails)
				// - Worker 2: DigestObjects on nodes[2] (succeeds)
				// After initial attempts, Worker 1 puts nodes[1] on the retry queue and retries it.
				// Since nodes[1] keeps failing, Worker 1 will retry it multiple times with backoff.
				// We get 2 successes but need 3, so the operation fails.
				f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
				// Worker 1 retries nodes[1] from the retry queue (may retry multiple times with backoff)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()

				start := time.Now()
				got, err := finder.GetOne(ctx, types.ConsistencyLevelAll, shard, id, proj, adds)
				assert.Equal(t, readTimeout, time.Since(start))

				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())

				assert.Equal(t, nilObject, got)
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				item      = replica.Replica{ID: id, Object: object(id, 3)}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelAll, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, item.Object, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 0}}
			)
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(emptyItem, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelAll, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, nilObject, got)
		})

		t.Run(fmt.Sprintf("ContextCancelledFastEnough_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinderWithTimings("A", time.Millisecond*128, time.Second*10)
					digestIDs = []strfmt.UUID{id}
					item      = replica.Replica{ID: id, Object: object(id, 3)}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
					ticker    = time.NewTicker(time.Millisecond * 100)
				)

				f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).WaitUntil(ticker.C).Return(item, errAny)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).WaitUntil(ticker.C).Return(digestR, errAny)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).WaitUntil(ticker.C).Return(digestR, errAny)

				ctxTimeout, cancel := context.WithTimeout(ctx, time.Millisecond*500)
				defer cancel()
				before := time.Now()
				got, err := finder.GetOne(ctxTimeout, types.ConsistencyLevelAll, shard, id, proj, adds)
				if s := time.Since(before); s > time.Second {
					assert.Failf(t, "GetOne took too long to return after context was cancelled", "took: %v", s)
				}
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				assert.Equal(t, nilObject, got)
				f.assertLogErrorContains(t, errAny.Error())

				// Workers still waiting on the ticker finish during this sleep, before the bubble ends.
				time.Sleep(time.Second)
			})
		})
	}

	// TODO investigate flakiness
	// t.Run("Fetch02Digest1Fails", func(t *testing.T) {
	// 	var (
	// 		f         = newFakeFactory("C1", shard, nodes)
	// 		finder    = f.newFinder("A")
	// 		digestIDs = []strfmt.UUID{id}
	// 		item      = replica.Replica{ID: id, Object: object(id, 3)}
	// 		digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
	// 	)
	// 	f.RClient.On("FetchObject", anyVal, nodes[0], cls, shard, id, proj, adds).Return(emptyItem, errAny)
	// 	f.RClient.On("FetchObject", anyVal, nodes[1], cls, shard, id, proj, adds).Return(item, nil)
	// 	f.RClient.On("FetchObject", anyVal, nodes[2], cls, shard, id, proj, adds).Return(emptyItem, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs).Return(digestR, nil)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs).Return(digestR, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs).Return(digestR, nil)

	// 	got, err := finder.GetOne(ctx, Quorum, shard, id, proj, adds)
	// 	assert.Nil(t, err)
	// 	assert.Equal(t, item.Object, got)
	// })
}

func TestFinderGetOneWithConsistencyLevelQuorum(t *testing.T) {
	var (
		id        = strfmt.UUID("123")
		cls       = "C1"
		shard     = "SH1"
		nodes     = []string{"A", "B", "C"}
		ctx       = context.Background()
		adds      = additional.Properties{}
		proj      = search.SelectProperties{}
		nilObject *storobj.Object
		emptyItem = replica.Replica{}
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("AllButOne_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					item      = replica.Replica{ID: id, Object: object(id, 3)}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()

				got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, nilObject, got)
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				item      = replica.Replica{ID: id, Object: object(id, 3)}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, item.Object, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				// obj       = object(id, 3)
				digestR = []types.RepairResponse{{ID: id.String(), UpdateTime: 0}}
			)
			// With ConsistencyLevelQuorum (level=2), only 2 workers run:
			// - Worker 0: FetchObject on nodes[0] (fullRead=true)
			// - Worker 1: DigestObjects on nodes[1] (fullRead=false)
			// nodes[2] is in retry queue but won't be called if quorum is reached
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(emptyItem, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, nilObject, got)
		})

		// succeeds via Fetch0+Digest1
		t.Run(fmt.Sprintf("Digest02Fail_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				item      = replica.Replica{ID: id, Object: object(id, 3)}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			// With ConsistencyLevelQuorum (level=2), only 2 workers run:
			// - Worker 0: FetchObject on nodes[0] (fullRead=true) - succeeds
			// - Worker 1: DigestObjects on nodes[1] (fullRead=false) - succeeds
			// This test name suggests DigestObjects on nodes[0] and nodes[2] fail, but
			// with Quorum, we only need 2 successes, and Worker 1 does DigestObjects on nodes[1]
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, item.Object, got)
		})

		// fails because only Node0 succeeds
		t.Run(fmt.Sprintf("Fetch12Digest12Fail_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					item      = replica.Replica{ID: id, Object: object(id, 3)}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				// With ConsistencyLevelQuorum (level=2), only 2 workers run:
				// - Worker 0: FetchObject on nodes[0] (fullRead=true) - succeeds
				// - Worker 1: DigestObjects on nodes[1] (fullRead=false) - fails
				// Worker 1 will retry from retry queue (nodes[2] is in retry queue), but it will also fail
				f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()
				// Worker 1 retries from retry queue (nodes[2])
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()

				got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)

				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, nilObject, got)
			})
		})

		// fails because only Node1 succeeds
		t.Run(fmt.Sprintf("Fetch02Digest02Fail_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					item      = replica.Replica{ID: id, Object: object(id, 3)}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				// With ConsistencyLevelQuorum (level=2), only 2 workers run:
				// - Worker 0: FetchObject on nodes[0] (fullRead=true) - fails
				// - Worker 1: DigestObjects on nodes[1] (fullRead=false) - succeeds
				// Worker 0 will retry from retry queue (nodes[2] is in retry queue), but it will also fail
				f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, errAny).Maybe()
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
				// Worker 0 retries from retry queue (nodes[2])
				f.RClient.EXPECT().FetchObject(anyVal, nodes[2], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, errAny).Maybe()

				got, err := finder.GetOne(ctx, types.ConsistencyLevelQuorum, shard, id, proj, adds)

				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, nilObject, got)
			})
		})
	}

	// TODO investigate flakiness
	// succeeds via Fetch2+Digest1
	// t.Run("Fetch01Digest02Fail", func(t *testing.T) {
	// 	var (
	// 		f         = newFakeFactory("C1", shard, nodes)
	// 		finder    = f.newFinder("A")
	// 		digestIDs = []strfmt.UUID{id}
	// 		item      = replica.Replica{ID: id, Object: object(id, 3)}
	// 		digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
	// 	)
	// 	f.RClient.On("FetchObject", anyVal, nodes[0], cls, shard, id, proj, adds).Return(item, errAny)
	// 	f.RClient.On("FetchObject", anyVal, nodes[1], cls, shard, id, proj, adds).Return(item, errAny)
	// 	f.RClient.On("FetchObject", anyVal, nodes[2], cls, shard, id, proj, adds).Return(item, nil)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs).Return(digestR, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs).Return(digestR, nil)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs).Return(digestR, errAny)

	// 	got, err := finder.GetOne(ctx, Quorum, shard, id, proj, adds)
	// 	assert.Nil(t, err)
	// 	assert.Equal(t, item.Object, got)
	// })

	// investigate flakiness
	// succeeds via Fetch1+Digest2
	// t.Run("Fetch02Digest01Fail", func(t *testing.T) {
	// 	var (
	// 		f         = newFakeFactory("C1", shard, nodes)
	// 		finder    = f.newFinder("A")
	// 		digestIDs = []strfmt.UUID{id}
	// 		item      = replica.Replica{ID: id, Object: object(id, 3)}
	// 		digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
	// 	)
	// 	f.RClient.On("FetchObject", anyVal, nodes[0], cls, shard, id, proj, adds).Return(emptyItem, errAny)
	// 	f.RClient.On("FetchObject", anyVal, nodes[1], cls, shard, id, proj, adds).Return(item, nil)
	// 	f.RClient.On("FetchObject", anyVal, nodes[2], cls, shard, id, proj, adds).Return(emptyItem, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs).Return(digestR, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs).Return(digestR, errAny)
	// 	f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs).Return(digestR, nil)

	// 	got, err := finder.GetOne(ctx, Quorum, shard, id, proj, adds)
	// 	assert.Nil(t, err)
	// 	assert.Equal(t, item.Object, got)
	// })
}

func TestFinderGetOneWithConsistencyLevelOne(t *testing.T) {
	var (
		id        = strfmt.UUID("123")
		cls       = "C1"
		shard     = "SH1"
		nodes     = []string{"A", "B", "C"}
		ctx       = context.Background()
		adds      = additional.Properties{}
		proj      = search.SelectProperties{}
		nilObject *storobj.Object
		emptyItem = replica.Replica{}
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("None_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder = f.newFinder("A")
				)
				for _, n := range nodes {
					f.RClient.EXPECT().FetchObject(anyVal, n, cls, shard, id, proj, adds, 0, mock.Anything).Return(emptyItem, errAny)
				}

				got, err := finder.GetOne(ctx, types.ConsistencyLevelOne, shard, id, proj, adds)
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, nilObject, got)
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder = f.newFinder(nodes[2])
				item   = replica.Replica{ID: id, Object: object(id, 3)}
			)
			f.RClient.EXPECT().FetchObject(anyVal, nodes[2], cls, shard, id, proj, adds, 0, mock.Anything).Return(item, nil)
			got, err := finder.GetOne(ctx, types.ConsistencyLevelOne, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, item.Object, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder = f.newFinder("A")
			)
			f.RClient.EXPECT().FetchObject(anyVal, nodes[0], cls, shard, id, proj, adds, 0, mock.Anything).Return(emptyItem, nil)

			got, err := finder.GetOne(ctx, types.ConsistencyLevelOne, shard, id, proj, adds)
			assert.Nil(t, err)
			assert.Equal(t, nilObject, got)
		})
	}
}

func TestFinderExistsWithConsistencyLevelALL(t *testing.T) {
	var (
		id       = strfmt.UUID("123")
		cls      = "C1"
		shard    = "SH1"
		nodes    = []string{"A", "B", "C"}
		ctx      = context.Background()
		nilReply = []types.RepairResponse(nil)
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("None_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(nilReply, errAny)
				f.RClient.EXPECT().DigestObjects(anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

				start := time.Now()
				got, err := finder.Exists(ctx, types.ConsistencyLevelAll, shard, id)
				assert.Equal(t, readTimeout, time.Since(start))
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, false, got)
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.Exists(ctx, types.ConsistencyLevelAll, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, true, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 0, Deleted: true}}
			)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.Exists(ctx, types.ConsistencyLevelAll, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, false, got)
		})
	}
}

func TestFinderExistsWithConsistencyLevelQuorum(t *testing.T) {
	var (
		id       = strfmt.UUID("123")
		cls      = "C1"
		shard    = "SH1"
		nodes    = []string{"A", "B", "C"}
		ctx      = context.Background()
		nilReply = []types.RepairResponse(nil)
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("AllButOne_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder    = f.newFinder("A")
					digestIDs = []strfmt.UUID{id}
					digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
				)
				f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
				f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(nilReply, errAny)
				f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny)

				got, err := finder.Exists(ctx, types.ConsistencyLevelQuorum, shard, id)
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				f.assertLogErrorContains(t, errAny.Error())
				assert.Equal(t, false, got)
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			// Note: With ConsistencyLevelQuorum (level=2), only 2 workers run.
			// If both nodes[0] and nodes[1] succeed, quorum is reached and nodes[2] is not called.
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()

			got, err := finder.Exists(ctx, types.ConsistencyLevelQuorum, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, true, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 0, Deleted: true}}
			)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)
			// Note: With ConsistencyLevelQuorum (level=2), only 2 workers run.
			// If both nodes[0] and nodes[1] succeed, quorum is reached and nodes[2] is not called.
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny).Maybe()

			got, err := finder.Exists(ctx, types.ConsistencyLevelQuorum, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, false, got)
		})
	}
}

func TestFinderExistsWithConsistencyLevelOne(t *testing.T) {
	var (
		id    = strfmt.UUID("123")
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B"}
		ctx   = context.Background()
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 3}}
			)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, errAny)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.Exists(ctx, types.ConsistencyLevelOne, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, true, got)
		})

		t.Run(fmt.Sprintf("NotFound_%v", tc.variant), func(t *testing.T) {
			var (
				f         = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder    = f.newFinder("A")
				digestIDs = []strfmt.UUID{id}
				digestR   = []types.RepairResponse{{ID: id.String(), UpdateTime: 0, Deleted: true}}
			)
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[0], cls, shard, digestIDs, 0, mock.Anything).Return(digestR, nil)

			got, err := finder.Exists(ctx, types.ConsistencyLevelOne, shard, id)
			assert.Nil(t, err)
			assert.Equal(t, false, got)
		})
	}
}

func TestFinderCheckConsistencyALL(t *testing.T) {
	var (
		ids    = []strfmt.UUID{"0", "1", "2", "3", "4", "5"}
		cls    = "C1"
		shards = []string{"S1", "S2", "S3"}
		nodes  = []string{"A", "B", "C"}
		ctx    = context.Background()
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("ExceptOne_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					shard       = shards[0]
					f           = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder      = f.newFinder("A")
					xs, digestR = genInputs("A", shard, 1, ids)
				)
				f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, ids, 0, mock.Anything).Return(digestR, nil)
				f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, ids, 0, mock.Anything).Return(digestR, errAny)

				start := time.Now()
				err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
				assert.Equal(t, readTimeout, time.Since(start))
				want := setObjectsConsistency(xs, false)
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				assert.ElementsMatch(t, want, xs)
				f.assertLogErrorContains(t, replicaerrors.ErrRead.Error())
			})
		})

		t.Run(fmt.Sprintf("OneShard_%v", tc.variant), func(t *testing.T) {
			var (
				shard       = shards[0]
				f           = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder      = f.newFinder("A")
				xs, digestR = genInputs("A", shard, 2, ids)
			)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, ids, 0, mock.Anything).Return(digestR, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, ids, 0, mock.Anything).Return(digestR, nil)

			want := setObjectsConsistency(xs, true)
			err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
			assert.Nil(t, err)
			assert.ElementsMatch(t, want, xs)
		})

		t.Run(fmt.Sprintf("TwoShards_%v", tc.variant), func(t *testing.T) {
			var (
				f             = newFakeFactory(t, "C1", shards[0], nodes, tc.isMultiTenant)
				finder        = f.newFinder("A")
				idSet1        = ids[:3]
				idSet2        = ids[3:6]
				xs1, digestR1 = genInputs("A", shards[0], 1, idSet1)
				xs2, digestR2 = genInputs("B", shards[1], 2, idSet2)
			)
			xs := make([]*storobj.Object, 0, len(xs1)+len(xs2))
			for i := 0; i < 3; i++ {
				xs = append(xs, xs1[i])
				xs = append(xs, xs2[i])
			}
			// first shard
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shards[0], idSet1, 0, mock.Anything).Return(digestR1, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[0], idSet1, 0, mock.Anything).Return(digestR1, nil)

			// second shard
			f.AddShard(shards[1], nodes)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shards[1], idSet2, 0, mock.Anything).Return(digestR2, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[1], idSet2, 0, mock.Anything).Return(digestR2, nil)

			want := setObjectsConsistency(xs, true)
			err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
			assert.Nil(t, err)
			assert.ElementsMatch(t, want, xs)
		})

		t.Run(fmt.Sprintf("ThreeShard_%v", tc.variant), func(t *testing.T) {
			var (
				f             = newFakeFactory(t, "C1", shards[0], nodes, tc.isMultiTenant)
				finder        = f.newFinder("A")
				ids1          = ids[:2]
				ids2          = ids[2:4]
				ids3          = ids[4:]
				xs1, digestR1 = genInputs("A", shards[0], 1, ids1)
				xs2, digestR2 = genInputs("B", shards[1], 2, ids2)
				xs3, digestR3 = genInputs("C", shards[2], 3, ids3)
			)
			xs := make([]*storobj.Object, 0, len(xs1)+len(xs2))
			for i := 0; i < 2; i++ {
				xs = append(xs, xs1[i])
				xs = append(xs, xs2[i])
				xs = append(xs, xs3[i])
			}
			// first shard
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shards[0], ids1, 0, mock.Anything).Return(digestR1, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[0], ids1, 0, mock.Anything).Return(digestR1, nil)

			// second shard
			f.AddShard(shards[1], nodes)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shards[1], ids2, 0, mock.Anything).Return(digestR2, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[1], ids2, 0, mock.Anything).Return(digestR2, nil)

			// third shard
			f.AddShard(shards[2], nodes)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shards[2], ids3, 0, mock.Anything).Return(digestR3, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shards[2], ids3, 0, mock.Anything).Return(digestR3, nil)

			want := setObjectsConsistency(xs, true)
			err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
			assert.Nil(t, err)
			assert.ElementsMatch(t, want, xs)
		})

		t.Run(fmt.Sprintf("TwoShardSingleNode_%v", tc.variant), func(t *testing.T) {
			var (
				f             = newFakeFactory(t, "C1", shards[0], nodes, tc.isMultiTenant)
				finder        = f.newFinder("A")
				ids1          = ids[:2]
				ids2          = ids[2:4]
				ids3          = ids[4:]
				xs1, digestR1 = genInputs("A", shards[0], 1, ids1)
				xs2, digestR2 = genInputs("B", shards[1], 1, ids2)
				xs3, digestR3 = genInputs("A", shards[2], 2, ids3)
			)
			xs := make([]*storobj.Object, 0, len(xs1)+len(xs2))
			for i := 0; i < 2; i++ {
				xs = append(xs, xs1[i])
				xs = append(xs, xs2[i])
				xs = append(xs, xs3[i])
			}
			// first shard
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shards[0], ids1, 0, mock.Anything).Return(digestR1, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[0], ids1, 0, mock.Anything).Return(digestR1, nil)

			// second shard
			f.AddShard(shards[1], nodes)
			f.RClient.On("DigestObjects", anyVal, nodes[0], cls, shards[1], ids2, 0, mock.Anything).Return(digestR2, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[1], ids2, 0, mock.Anything).Return(digestR2, nil)

			// third shard
			f.AddShard(shards[2], nodes)
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shards[2], ids3, 0, mock.Anything).Return(digestR3, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shards[2], ids3, 0, mock.Anything).Return(digestR3, nil)

			want := setObjectsConsistency(xs, true)
			err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
			assert.Nil(t, err)
			assert.ElementsMatch(t, want, xs)
		})
	}
}

func TestFinderCheckConsistencyQuorum(t *testing.T) {
	var (
		ids   = []strfmt.UUID{"10", "20", "30"}
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		ctx   = context.Background()
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("MalformedInputs_%v", tc.variant), func(t *testing.T) {
			var (
				ids    = []strfmt.UUID{"10", "20", "30"}
				shard  = "SH1"
				nodes  = []string{"A", "B", "C"}
				ctx    = context.Background()
				f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder = f.newFinder("A")
				xs1    = []*storobj.Object{
					objectEx(ids[0], 4, shard, "A"),
					nil,
					objectEx(ids[2], 6, shard, "A"),
				}
				// BelongToShard and BelongToNode are empty
				xs2 = []*storobj.Object{
					objectEx(ids[0], 4, shard, "A"),
					{Object: models.Object{ID: ids[1]}},
					objectEx(ids[2], 6, shard, "A"),
				}
			)

			assert.Nil(t, finder.CheckConsistency(ctx, types.ConsistencyLevelQuorum, nil))

			err := finder.CheckConsistency(ctx, types.ConsistencyLevelQuorum, xs1)
			assert.NotNil(t, err)

			err = finder.CheckConsistency(ctx, types.ConsistencyLevelQuorum, xs2)
			assert.NotNil(t, err)
		})

		t.Run(fmt.Sprintf("None_%v", tc.variant), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
					finder = f.newFinder("A")
					xs     = []*storobj.Object{
						objectEx(ids[0], 1, shard, "A"),
						objectEx(ids[1], 2, shard, "A"),
						objectEx(ids[2], 3, shard, "A"),
					}
					digestR = []types.RepairResponse{
						{ID: ids[0].String(), UpdateTime: 1},
						{ID: ids[1].String(), UpdateTime: 2},
						{ID: ids[2].String(), UpdateTime: 3},
					}
				)
				f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, ids, 0, mock.Anything).Return(digestR, errAny)
				f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, ids, 0, mock.Anything).Return(digestR, errAny)

				err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)
				want := setObjectsConsistency(xs, false)
				assert.ErrorIs(t, err, replicaerrors.ErrRead)
				assert.ElementsMatch(t, want, xs)
				f.assertLogErrorContains(t, replicaerrors.ErrRead.Error())
			})
		})

		t.Run(fmt.Sprintf("Success_%v", tc.variant), func(t *testing.T) {
			var (
				f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder = f.newFinder("A")
				xs     = []*storobj.Object{
					objectEx(ids[0], 1, shard, "A"),
					objectEx(ids[1], 2, shard, "A"),
					objectEx(ids[2], 3, shard, "A"),
				}
				digestR = []types.RepairResponse{
					{ID: ids[0].String(), UpdateTime: 1},
					{ID: ids[1].String(), UpdateTime: 2},
					{ID: ids[2].String(), UpdateTime: 3},
				}
				want = setObjectsConsistency(xs, true)
			)
			// With ConsistencyLevelQuorum (level=2), only 2 workers run:
			// - Worker 0: fullRead on nodes[0] (objects belong to "A" which is nodes[0]) - succeeds immediately
			// - Worker 1: DigestObjects on nodes[1] - succeeds
			// With 2 successes, quorum is reached, so nodes[2] is never called
			f.RClient.EXPECT().DigestObjects(anyVal, nodes[1], cls, shard, ids, 0, mock.Anything).Return(digestR, nil)

			err := finder.CheckConsistency(ctx, types.ConsistencyLevelQuorum, xs)
			assert.Nil(t, err)
			assert.ElementsMatch(t, want, xs)
		})
	}
}

// TestFinderCheckConsistencyRepairPreservesOriginalObject verifies that when
// CheckConsistency triggers read-repair (because replicas hold a newer version),
// the original objects in xs are NOT replaced with the newer versions. Callers
// that applied filter criteria to obtain xs must still see the objects they
// originally retrieved; the repair only propagates the newer version to stale
// replicas behind the scenes.
func TestFinderCheckConsistencyRepairPreservesOriginalObject(t *testing.T) {
	var (
		id    = strfmt.UUID("1")
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		ids   = []strfmt.UUID{id}
		ctx   = context.Background()
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("RepairDoesNotReplaceObject_%v", tc.variant), func(t *testing.T) {
			var (
				f           = newFakeFactory(t, cls, shard, nodes, tc.isMultiTenant)
				finder      = f.newFinder("A")
				staleObj    = objectEx(id, 1, shard, "A") // local object with stale version
				newerRepl   = repl(id, 2, false)          // newer version held by replicas
				digestNewer = []types.RepairResponse{{ID: id.String(), UpdateTime: 2}}
				overwriteR  = []types.RepairResponse{{ID: id.String(), UpdateTime: 2}}
			)

			// B and C both have the newer version in their digests
			f.RClient.On("DigestObjects", anyVal, nodes[1], cls, shard, ids, 0, mock.Anything).Return(digestNewer, nil)
			f.RClient.On("DigestObjects", anyVal, nodes[2], cls, shard, ids, 0, mock.Anything).Return(digestNewer, nil)

			// repair fetches the full newer object from whichever replica is selected
			// (routing order may differ between single-tenant and multi-tenant)
			f.RClient.On("FetchObjects", anyVal, nodes[1], cls, shard, ids, mock.Anything).Return([]replica.Replica{newerRepl}, nil).Maybe()
			f.RClient.On("FetchObjects", anyVal, nodes[2], cls, shard, ids, mock.Anything).Return([]replica.Replica{newerRepl}, nil).Maybe()

			// repair writes the newer object back to the stale local node (A)
			f.RClient.On("OverwriteObjects", anyVal, nodes[0], cls, shard, anyVal).Return(overwriteR, nil).Maybe()

			xs := []*storobj.Object{staleObj}
			err := finder.CheckConsistency(ctx, types.ConsistencyLevelAll, xs)

			assert.NoError(t, err)
			// The pointer must still refer to the original object – not replaced.
			assert.Same(t, staleObj, xs[0], "CheckConsistency must not replace original object pointer")
			// The original content must be unchanged.
			assert.Equal(t, int64(1), xs[0].LastUpdateTimeUnix(), "original LastUpdateTimeUnix must be preserved")
			// Consistency flag must be set.
			assert.True(t, xs[0].IsConsistent, "object must be marked as consistent after successful repair")
		})
	}
}

func TestFinderCheckConsistencyOne(t *testing.T) {
	var (
		ids   = []strfmt.UUID{"10", "20", "30"}
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		ctx   = context.Background()
	)

	testCases := []struct {
		variant       string
		isMultiTenant bool
	}{
		{"MultiTenant", true},
		{"SingleTenant", false},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("CheckConsistencyOne_%v", tc.variant), func(t *testing.T) {
			var (
				f      = newFakeFactory(t, "C1", shard, nodes, tc.isMultiTenant)
				finder = f.newFinder("A")
				xs     = []*storobj.Object{
					objectEx(ids[0], 4, shard, "A"),
					objectEx(ids[1], 5, shard, "A"),
					objectEx(ids[2], 6, shard, "A"),
				}
				want = setObjectsConsistency(xs, true)
			)

			err := finder.CheckConsistency(ctx, types.ConsistencyLevelOne, xs)
			assert.Nil(t, err)
			assert.Equal(t, want, xs)
		})
	}
}

func TestAsyncReplicationResolutionIsLocalOnly(t *testing.T) {
	const (
		class = "C"
		local = "A"
		shard = "s1"
	)
	ctx := context.Background()
	logger, _ := test.NewNullLogger()
	metrics, err := replica.NewMetrics(monitoring.GetMetrics())
	require.NoError(t, err)

	mr := types.NewMockRouter(t)
	mr.EXPECT().BuildRoutingPlanOptions(shard, shard, types.ConsistencyLevelOne, "").
		Return(types.RoutingPlanBuildOptions{Shard: shard, Tenant: shard, ConsistencyLevel: types.ConsistencyLevelOne})
	mr.EXPECT().
		BuildReadRoutingPlan(mock.MatchedBy(func(o types.RoutingPlanBuildOptions) bool { return o.LocalOnly })).
		Return(types.ReadRoutingPlan{}, nil)

	finder := replica.NewFinder(class, mr, clusterMocks.NewMockNodeSelector(local), local,
		replica.NewMockRClient(t),
		nil, metrics, logger, func() string { return "" })

	sites := map[string]func(){
		"PrefilterShardRoots": func() {
			finder.PrefilterShardRoots(ctx, map[string]hashtree.Digest{shard: {}})
		},
		"CollectShardDifferences": func() {
			finder.CollectShardDifferences(ctx, shard, nil, time.Second)
		},
		"BroadcastDeleteAsyncCheckpoint": func() {
			finder.BroadcastDeleteAsyncCheckpoint(ctx, []string{shard})
		},
	}
	for name, call := range sites {
		t.Run(name, func(t *testing.T) { call() })
	}
}

// CountObjects must query only as many replicas as the consistency level asks
// for — a node with no expectation set here fails the test if it is queried —
// and must report an error instead of a count of 0 when it reaches none.
func TestFinderCountObjects(t *testing.T) {
	var (
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		// text only, as a peer's error arrives
		corrupt = errors.New("gRPC CountObjects: Bucket::Count(): " + lsmkv.ErrCorruptIndex.Error())
	)

	for _, tt := range []struct {
		name     string
		cl       types.ConsistencyLevel
		counts   map[string]int
		errNodes []string
		nodeErr  error          // what errNodes answer; nil for errAny
		timeout  time.Duration  // caller deadline; zero for none
		slow     map[string]int // counts answered after 5s
		flaky    map[string]int // counts answered after one failure
		maxTook  time.Duration  // zero if not checked
		want     int
		wantErr  string // substring the call must fail with; empty if it must succeed
	}{
		{
			name:   "ONE queries the local replica only",
			cl:     types.ConsistencyLevelOne,
			counts: map[string]int{"A": 7},
			want:   7,
		},
		{
			name:   "QUORUM queries a majority",
			cl:     types.ConsistencyLevelQuorum,
			counts: map[string]int{"A": 92, "B": 92},
			want:   92,
		},
		{
			name:   "ALL queries every replica and reconciles",
			cl:     types.ConsistencyLevelAll,
			counts: map[string]int{"A": 92, "B": 13, "C": 92},
			want:   92,
		},
		{
			name:     "ONE falls back to another replica when the first fails",
			cl:       types.ConsistencyLevelOne,
			errNodes: []string{"A"},
			counts:   map[string]int{"B": 5},
			want:     5,
		},
		{
			name:     "every replica failing surfaces an error",
			cl:       types.ConsistencyLevelOne,
			errNodes: nodes,
			timeout:  100 * time.Millisecond,
			wantErr:  "no nodes reported object count",
		},
		{
			name:     "ALL drops a replica over a corrupt segment without retrying it",
			cl:       types.ConsistencyLevelAll,
			errNodes: []string{"B"},
			nodeErr:  corrupt,
			counts:   map[string]int{"A": 92, "C": 92},
			want:     92,
			timeout:  time.Second,
		},
		{
			name:     "every replica over a corrupt segment names the cause",
			cl:       types.ConsistencyLevelAll,
			errNodes: nodes,
			nodeErr:  corrupt,
			timeout:  time.Second,
			wantErr:  "corrupt segment index",
		},
		{
			name:     "ALL stops retrying a failing replica once a majority answered",
			cl:       types.ConsistencyLevelAll,
			errNodes: []string{"B"},
			counts:   map[string]int{"A": 92, "C": 92},
			want:     92,
			maxTook:  time.Second,
		},
		{
			name:     "ALL stops retrying a failing replica when the others disagree",
			cl:       types.ConsistencyLevelAll,
			errNodes: []string{"B"},
			counts:   map[string]int{"A": 92, "C": 13},
			want:     92,
			maxTook:  time.Second,
		},
		{
			name:   "ALL waits for a slow replica that has not failed",
			cl:     types.ConsistencyLevelAll,
			counts: map[string]int{"A": 100, "C": 92},
			slow:   map[string]int{"B": 92},
			want:   92,
		},
		{
			name:     "ALL ends a failing replica's backoff once a majority answered",
			cl:       types.ConsistencyLevelAll,
			errNodes: []string{"B"},
			slow:     map[string]int{"A": 92, "C": 92},
			want:     92,
			maxTook:  5 * time.Second,
		},
		{
			name:   "ALL asks a replica again after one failure",
			cl:     types.ConsistencyLevelAll,
			counts: map[string]int{"A": 100, "C": 92},
			flaky:  map[string]int{"B": 92},
			want:   92,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeFactory(t, cls, shard, nodes, false)
				finder := f.newFinder("A")
				for node, count := range tt.counts {
					f.RClient.EXPECT().CountObjects(anyVal, node, cls, shard).Return(count, nil)
				}
				for node, count := range tt.slow {
					f.RClient.EXPECT().CountObjects(anyVal, node, cls, shard).RunAndReturn(
						func(ctx context.Context, _, _, _ string) (int, error) {
							select {
							case <-ctx.Done():
								return 0, ctx.Err()
							case <-time.After(5 * time.Second):
								return count, nil
							}
						})
				}
				for node, count := range tt.flaky {
					f.RClient.EXPECT().CountObjects(anyVal, node, cls, shard).RunAndReturn(
						func(context.Context, string, string, string) (int, error) {
							time.Sleep(time.Millisecond) // fail after the others answered
							return 0, errAny
						}).Once()
					f.RClient.EXPECT().CountObjects(anyVal, node, cls, shard).Return(count, nil).Once()
				}
				// Maybe: which replicas the retry queue reaches before the deadline
				// is timing-dependent; the counts above carry the fan-out assertions.
				for _, node := range tt.errNodes {
					f.RClient.EXPECT().CountObjects(anyVal, node, cls, shard).Return(0, cmp.Or(tt.nodeErr, errAny)).Maybe()
				}

				collectionPlan, err := f.newRouter("A").BuildReadRoutingPlan(types.RoutingPlanBuildOptions{
					ConsistencyLevel: tt.cl,
				})
				require.NoError(t, err)

				shardPlans := collectionPlan.ShardPlans(tt.cl)
				require.Len(t, shardPlans, 1)
				plan := shardPlans[0]

				ctx := context.Background()
				if tt.timeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tt.timeout)
					defer cancel()
				}

				start := time.Now()
				got, err := finder.CountObjects(ctx, plan)
				if tt.maxTook > 0 {
					assert.LessOrEqual(t, time.Since(start), tt.maxTook)
				}
				if tt.nodeErr != nil {
					require.NoError(t, ctx.Err(), "retried until the caller's deadline")
				}

				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			})
		})
	}
}

func TestFinderFindUUIDs(t *testing.T) {
	var (
		cls   = "C1"
		shard = "SH1"
		nodes = []string{"A", "B", "C"}
		ctx   = context.Background()
	)

	tests := []struct {
		name            string
		uuidsPerReplica int
		// overlapping makes every replica return the same uuids, the way replicas of one
		// shard hold the same objects. Otherwise the union is the sum of the replies.
		overlapping bool
		limit       int
		want        int
	}{
		{name: "limit cuts the union", uuidsPerReplica: 5, limit: 5, want: 5},
		{name: "limit above the union keeps everything", uuidsPerReplica: 2, limit: 10, want: 6},
		{name: "no limit keeps everything", uuidsPerReplica: 2, limit: 0, want: 6},
		{name: "the same object on every replica is returned once", uuidsPerReplica: 5, overlapping: true, limit: 0, want: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFakeFactory(t, cls, shard, nodes, false)
			finder := f.newFinder("A")

			for i, node := range nodes {
				uuids := make([]strfmt.UUID, tt.uuidsPerReplica)
				for j := range uuids {
					replica := i
					if tt.overlapping {
						replica = 0
					}
					uuids[j] = strfmt.UUID(fmt.Sprintf("uuid-%d-%d", replica, j))
				}
				f.RClient.EXPECT().FindUUIDs(anyVal, node, cls, shard, anyVal, tt.limit).
					Return(uuids, nil)
			}

			got, err := finder.FindUUIDs(ctx, cls, shard, nil, types.ConsistencyLevelAll, tt.limit)
			require.NoError(t, err)
			require.Len(t, got, tt.want)
		})
	}
}
