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

package replica_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/replica"
)

func TestFinderCollectionObjectCount(t *testing.T) {
	const class = "C"
	logger, _ := test.NewNullLogger()
	metrics, err := replica.NewMetrics(nil)
	require.NoError(t, err)
	errNode := errors.New("node unavailable")

	// newFinder resolves each node to "<node>-host". Nodes in unresolved do not resolve.
	newFinder := func(t *testing.T, rc replica.RClient, classVersion func() uint64, unresolved ...string) *replica.Finder {
		resolver := cluster.NewMockNodeResolver(t)
		resolver.EXPECT().NodeHostname(mock.Anything).RunAndReturn(func(node string) (string, bool) {
			if slices.Contains(unresolved, node) {
				return "", false
			}
			return node + "-host", true
		}).Maybe()
		return replica.NewFinder(class, nil, resolver, "A", rc, classVersion, metrics, logger, func() string { return "" })
	}

	type call struct {
		host      string
		answering []string
		count     int64
		err       error
	}

	// A node returns a different count for each answering set, as a real node
	// does. So sending the wrong set, or summing counts from two rounds, gives a
	// different total.
	for _, tc := range []struct {
		name       string
		nodes      []string
		unresolved []string
		calls      []call
		want       int64
		wantErr    bool
	}{
		{
			name:  "One call per node",
			nodes: []string{"A", "B", "C"},
			calls: []call{
				{host: "A-host", answering: []string{"A", "B", "C"}, count: 10},
				{host: "B-host", answering: []string{"A", "B", "C"}, count: 20},
				{host: "C-host", answering: []string{"A", "B", "C"}, count: 30},
			},
			want: 60,
		},
		{
			name:  "Failed node",
			nodes: []string{"A", "B", "C"},
			calls: []call{
				{host: "A-host", answering: []string{"A", "B", "C"}, count: 10},
				{host: "B-host", answering: []string{"A", "B", "C"}, err: errNode},
				{host: "C-host", answering: []string{"A", "B", "C"}, count: 30},
				{host: "A-host", answering: []string{"A", "C"}, count: 15},
				{host: "C-host", answering: []string{"A", "C"}, count: 35},
			},
			want: 50,
		},
		{
			name:       "Unresolvable node",
			nodes:      []string{"A", "B", "C"},
			unresolved: []string{"B"},
			calls: []call{
				{host: "A-host", answering: []string{"A", "C"}, count: 15},
				{host: "C-host", answering: []string{"A", "C"}, count: 35},
			},
			want: 50,
		},
		{
			name:  "All nodes fail",
			nodes: []string{"A", "B"},
			calls: []call{
				{host: "A-host", answering: []string{"A", "B"}, err: errNode},
				{host: "B-host", answering: []string{"A", "B"}, err: errNode},
			},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc := replica.NewMockRClient(t)
			for _, c := range tc.calls {
				rc.EXPECT().LocalCollectionObjectCount(mock.Anything, c.host, class, c.answering, mock.Anything).
					Return(c.count, c.err).Once()
			}

			got, err := newFinder(t, rc, nil, tc.unresolved...).CollectionObjectCount(t.Context(), tc.nodes)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("Context done", func(t *testing.T) {
		// B's call waits this long only if the caller's cancellation never
		// reaches it.
		const guard = 10 * time.Second
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var guardHit atomic.Bool
		// B's call writes these. The test reads them only after
		// CollectionObjectCount returns, and that call waits for all its
		// goroutines to finish before it returns.
		var bCalled bool
		var bSaw error
		rc := replica.NewMockRClient(t)
		rc.EXPECT().LocalCollectionObjectCount(mock.Anything, "A-host", class, []string{"A", "B"}, mock.Anything).
			RunAndReturn(func(context.Context, string, string, []string, uint64) (int64, error) {
				cancel()
				return 0, context.Canceled
			}).Once()
		rc.EXPECT().LocalCollectionObjectCount(mock.Anything, "B-host", class, []string{"A", "B"}, mock.Anything).
			RunAndReturn(func(ctx context.Context, _, _ string, _ []string, _ uint64) (int64, error) {
				bCalled = true
				select {
				case <-ctx.Done():
					bSaw = ctx.Err()
					return 0, bSaw
				case <-time.After(guard):
					guardHit.Store(true)
					return 99, nil
				}
			}).Maybe()

		_, err := newFinder(t, rc, nil).CollectionObjectCount(ctx, []string{"A", "B"})
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, guardHit.Load(), "B's call must see the caller's cancellation")
		if bCalled {
			require.ErrorIs(t, bSaw, context.Canceled, "B's call must stop because the caller cancelled")
		}
	})

	t.Run("Panicking node", func(t *testing.T) {
		// B's first call waits this long for a cancellation that must not come.
		const cancelWindow = 100 * time.Millisecond
		rc := replica.NewMockRClient(t)
		rc.EXPECT().LocalCollectionObjectCount(mock.Anything, "A-host", class, []string{"A", "B"}, mock.Anything).
			RunAndReturn(func(context.Context, string, string, []string, uint64) (int64, error) {
				panic("node A")
			}).Once()
		rc.EXPECT().LocalCollectionObjectCount(mock.Anything, "B-host", class, []string{"A", "B"}, mock.Anything).
			RunAndReturn(func(ctx context.Context, _, _ string, _ []string, _ uint64) (int64, error) {
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-time.After(cancelWindow):
					return 20, nil
				}
			}).Once()
		rc.EXPECT().LocalCollectionObjectCount(mock.Anything, "B-host", class, []string{"B"}, mock.Anything).
			Return(25, nil).Once()

		got, err := newFinder(t, rc, nil).CollectionObjectCount(t.Context(), []string{"A", "B"})
		require.NoError(t, err)
		assert.Equal(t, int64(25), got)
	})

	t.Run("Carries class version", func(t *testing.T) {
		const version = uint64(42)
		rc := replica.NewMockRClient(t)
		for _, host := range []string{"A-host", "B-host"} {
			rc.EXPECT().LocalCollectionObjectCount(mock.Anything, host, class, []string{"A", "B"}, version).
				Return(1, nil).Once()
		}

		got, err := newFinder(t, rc, func() uint64 { return version }).CollectionObjectCount(t.Context(), []string{"A", "B"})
		require.NoError(t, err)
		assert.Equal(t, int64(2), got)
	})
}
