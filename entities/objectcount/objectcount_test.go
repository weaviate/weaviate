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

package objectcount

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOwner(t *testing.T) {
	t.Run("every node picks the same replica, whatever their order", func(t *testing.T) {
		for i := range 100 {
			shard := fmt.Sprintf("tenant-%d", i)
			owner := Owner(shard, []string{"node-0", "node-1", "node-2"})
			require.Equal(t, owner, Owner(shard, []string{"node-2", "", "node-0", "node-1"}))
		}
	})
	t.Run("without replicas there is no owner", func(t *testing.T) {
		require.Empty(t, Owner("s", nil))
		require.Empty(t, Owner("s", []string{""}))
		require.Equal(t, "node-1", Owner("s", []string{"", "node-1"}))
	})
	t.Run("shards spread evenly over their replicas", func(t *testing.T) {
		const shards = 30000
		nodes := []string{"weaviate-0", "weaviate-1", "weaviate-2"}
		owned := map[string]int{}
		for i := range shards {
			owned[Owner(fmt.Sprintf("tenant-%d", i), nodes)]++
		}
		for _, node := range nodes {
			require.InDelta(t, shards/len(nodes), owned[node], float64(shards/len(nodes)/10), "%v", owned)
		}
	})
}

func counts(n int, count func(i int) int64) []Entry {
	entries := make([]Entry, n)
	for i := range entries {
		entries[i] = Entry{Shard: fmt.Sprintf("tenant-%d", i), Count: count(i)}
	}
	return entries
}

func shards(b Buckets) map[string]int64 {
	all := map[string]int64{}
	for _, bucket := range b {
		for shard, count := range bucket.Shards {
			all[shard] = count
		}
	}
	return all
}

func TestBuckets(t *testing.T) {
	t.Run("about bucketSize shards per bucket, a power of two of them", func(t *testing.T) {
		for _, tc := range []struct{ shards, buckets int }{{0, 1}, {64, 1}, {65, 2}, {1000, 16}, {1 << 20, 1 << 14}} {
			b := NewBuckets(counts(tc.shards, func(int) int64 { return 1 }))
			require.Len(t, b, tc.buckets, "%d shards", tc.shards)
			if tc.shards == 1000 {
				for _, bucket := range b {
					require.InDelta(t, 1000/16, len(bucket.Shards), 30)
				}
			}
		}
	})
	t.Run("a shard's count is found in its bucket", func(t *testing.T) {
		b := NewBuckets(counts(1000, func(i int) int64 { return int64(i) }))
		count, ok := b.Count("tenant-777")
		require.True(t, ok)
		require.Equal(t, int64(777), count)
		_, ok = b.Count("tenant-1000")
		require.False(t, ok)
		_, ok = Buckets(nil).Count("tenant-1")
		require.False(t, ok)
	})
	t.Run("changes in one bucket do not cancel out", func(t *testing.T) {
		for i := range 1000 {
			a, b := fmt.Sprintf("tenant-%d", i), fmt.Sprintf("tenant-%d", i+1)
			for _, step := range []int64{1, 2, 255, 256} {
				for _, base := range []int64{4, 5, 1000} {
					before := countHash(a, base) + countHash(b, base)
					require.NotEqual(t, before, countHash(a, base+step)+countHash(b, base-step), "%s+%d, %s-%d", a, step, b, step)
				}
			}
		}
	})
	t.Run("an ETag changes with any count in its bucket, and is 0 when empty", func(t *testing.T) {
		before := NewBuckets(counts(1000, func(int) int64 { return 5 }))
		after := NewBuckets(counts(1000, func(i int) int64 { return 5 + int64(i/999) }))
		changed := before.Changed(after.ETags())
		require.Len(t, changed, 1)
		for _, bucket := range changed {
			require.Contains(t, bucket.Shards, "tenant-999")
		}
		require.Equal(t, []uint64{0}, NewBuckets(nil).ETags())
	})
}

// An owner that applies each answer to the ETags it sent holds the peer's counts.
func TestApply(t *testing.T) {
	pull := func(t *testing.T, had Buckets, peer Buckets) Buckets {
		t.Helper()
		answer := Counts{Buckets: len(peer), Changed: peer.Changed(had.ETags())}
		buf, err := json.Marshal(answer)
		require.NoError(t, err)
		var wire Counts
		require.NoError(t, json.Unmarshal(buf, &wire))
		got, err := had.Apply(wire)
		require.NoError(t, err)
		require.Equal(t, shards(peer), shards(got))
		require.Equal(t, peer.ETags(), got.ETags())
		return got
	}
	base := counts(1000, func(int) int64 { return 5 })

	held := pull(t, nil, NewBuckets(base))
	t.Run("nothing changed sends nothing", func(t *testing.T) {
		require.Empty(t, NewBuckets(base).Changed(held.ETags()))
		next := pull(t, held, NewBuckets(base))
		require.Equal(t, fmt.Sprintf("%p", held[3].Shards), fmt.Sprintf("%p", next[3].Shards), "unchanged buckets are shared")
	})
	t.Run("a changed count sends its bucket", func(t *testing.T) {
		changed := append([]Entry(nil), base...)
		changed[10].Count = 6
		pull(t, held, NewBuckets(changed))
	})
	t.Run("a removed shard and an emptied bucket are applied", func(t *testing.T) {
		few := NewBuckets(counts(64, func(int) int64 { return 5 }))
		had := pull(t, nil, few)
		pull(t, had, NewBuckets(counts(63, func(int) int64 { return 5 })))
		pull(t, had, NewBuckets(nil))
	})
	t.Run("another number of buckets sends them all", func(t *testing.T) {
		pull(t, held, NewBuckets(counts(2000, func(int) int64 { return 5 })))
		pull(t, held, NewBuckets(counts(10, func(int) int64 { return 5 })))
	})
	t.Run("a broken answer is an error", func(t *testing.T) {
		for _, c := range []Counts{
			{Buckets: 0},
			{Buckets: 3},
			{Buckets: maxBuckets * 2},
			{Buckets: 2, Changed: map[int]Bucket{2: {}}},
			{Buckets: 2, Changed: map[int]Bucket{-1: {}}},
		} {
			_, err := held.Apply(c)
			require.Error(t, err, "%+v", c)
		}
	})
}
