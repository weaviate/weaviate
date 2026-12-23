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

// Package objectcount holds what a shard's owner, one of its replicas, pulls
// from the other replicas to take the max of their object counts.
package objectcount

import (
	"fmt"
	"math/bits"

	"github.com/cespare/xxhash/v2"
)

// Path is where a node answers a pull, on the internal cluster API.
const Path = "/cluster/object_counts"

// TotalPath is where a node answers for its part of a collection's total, on
// the internal cluster API.
const TotalPath = "/cluster/object_count_total"

const (
	// bucketSize is about how many shards a bucket holds.
	bucketSize = 64
	// maxBuckets bounds the buckets an owner accepts from a peer.
	maxBuckets = 1 << 20
)

// Request asks a peer for its counts of the shards Owner owns, of Collection
// only if set. ETags holds, by collection, the ETag of each bucket of counts
// the asking node already has from it.
type Request struct {
	Owner      string              `json:"owner"`
	Collection string              `json:"collection,omitempty"`
	ETags      map[string][]uint64 `json:"etags,omitempty"`
}

// TotalRequest asks a node for its Total of a collection.
type TotalRequest struct {
	Collection string `json:"collection"`
}

// Total is a node's distinct count of the shards of a collection it owns: of
// each, the max count over its replicas, as of the node's last pull.
type Total struct {
	Count int64 `json:"count"`
	// Counted are the shards with a count from at least one replica.
	Counted int `json:"counted"`
	// Uncounted are the shards no replica has a count of yet.
	Uncounted int `json:"uncounted"`
}

// Response is a peer's counts by collection. A collection is left out when the
// peer holds none of its shards that the owner owns.
type Response map[string]Counts

// Counts is a peer's exact count of a collection's shards the owner owns, as
// of its last count, split into buckets by shard name: a one-level Merkle
// tree, so a pull carries only the buckets that changed.
type Counts struct {
	// Buckets is how many buckets the peer splits the shards into.
	Buckets int `json:"buckets"`
	// Changed are, by index, the buckets whose ETag differs from the one the
	// owner sent: every non-empty one when it sent another number of them.
	Changed map[int]Bucket `json:"changed,omitempty"`
}

// Bucket is the exact count of each counted shard in it. ETag is the sum of a
// hash of each shard's name and count, so an empty bucket's is 0 and it does
// not depend on the order of the shards.
type Bucket struct {
	ETag   uint64           `json:"etag"`
	Shards map[string]int64 `json:"shards,omitempty"`
}

// Entry is one shard's count.
type Entry struct {
	Shard string
	Count int64
}

// Buckets are a collection's counts, each shard in the bucket bucketOf picks.
type Buckets []Bucket

// NewBuckets splits counts into a power of two of buckets, about bucketSize
// shards each.
func NewBuckets(counts []Entry) Buckets {
	n := 1
	for n*bucketSize < len(counts) {
		n *= 2
	}
	buckets := make(Buckets, n)
	for _, c := range counts {
		b := &buckets[bucketOf(c.Shard, n)]
		if b.Shards == nil {
			b.Shards = map[string]int64{}
		}
		b.Shards[c.Shard] = c.Count
		b.ETag += countHash(c.Shard, c.Count)
	}
	return buckets
}

// Count is shard's count, if counted.
func (b Buckets) Count(shard string) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	count, ok := b[bucketOf(shard, len(b))].Shards[shard]
	return count, ok
}

// ETags are the ETag of each bucket.
func (b Buckets) ETags() []uint64 {
	etags := make([]uint64, len(b))
	for i := range b {
		etags[i] = b[i].ETag
	}
	return etags
}

// Changed are, by index, the buckets whose ETag differs from etags: every
// non-empty one when etags has another length.
func (b Buckets) Changed(etags []uint64) map[int]Bucket {
	var changed map[int]Bucket
	for i, bucket := range b {
		had := uint64(0)
		if len(etags) == len(b) {
			had = etags[i]
		}
		if bucket.ETag == had {
			continue
		}
		if changed == nil {
			changed = map[int]Bucket{}
		}
		changed[i] = bucket
	}
	return changed
}

// Apply is b with a peer's answer to b's ETags applied. It shares the buckets
// that did not change with b.
func (b Buckets) Apply(c Counts) (Buckets, error) {
	if c.Buckets < 1 || c.Buckets > maxBuckets || c.Buckets&(c.Buckets-1) != 0 {
		return nil, fmt.Errorf("%d buckets: not a power of two up to %d", c.Buckets, maxBuckets)
	}
	next := make(Buckets, c.Buckets)
	if len(b) == c.Buckets {
		copy(next, b)
	}
	for i, bucket := range c.Changed {
		if i < 0 || i >= len(next) {
			return nil, fmt.Errorf("bucket %d of %d", i, c.Buckets)
		}
		next[i] = bucket
	}
	return next, nil
}

// Owner is the replica that owns shard: the one a rendezvous hash of the
// shard's name with each replica's picks, so shards spread evenly over their
// replicas and every node picks the same one. It is "" without replicas.
func Owner(shard string, replicas []string) string {
	var owner string
	var best uint64
	for _, replica := range replicas {
		if replica == "" {
			continue
		}
		h := mix(xxhash.Sum64String(shard) ^ xxhash.Sum64String(replica))
		if owner == "" || h > best || (h == best && replica < owner) {
			owner, best = replica, h
		}
	}
	return owner
}

// bucketOf is the bucket of n, a power of two, that holds shard.
func bucketOf(shard string, n int) int {
	return int(xxhash.Sum64String(shard) >> (64 - bits.TrailingZeros(uint(n))))
}

// countHash hashes a shard's name and count, differently for every count of
// one name. Its mix keeps changes from cancelling out in an ETag's sum, as
// one count's increment and another's decrement would with a hash that is
// close to linear in the count, such as FNV.
func countHash(shard string, count int64) uint64 {
	return mix(xxhash.Sum64String(shard) ^ uint64(count))
}

// mix is splitmix64's finalizer: a bijection whose every output bit depends
// on every input bit.
func mix(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
