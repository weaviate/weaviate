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

package db

import (
	"context"
	"slices"
	"strings"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/storobj"
)

// maxTieDepth bounds how many hits a shard reads to complete a tie group at
// the limit. A tie group that reaches past it is cut where the index cut it.
const maxTieDepth = 10_000

// searchWholeTies returns the limit closest hits plus every further hit at the
// same distance as the last of them, so the caller can cut that tie group by a
// key that is the same on every shard and replica. search must return hits
// ordered by distance.
func searchWholeTies(limit int, search func(k int) ([]uint64, []float32, error)) ([]uint64, []float32, error) {
	k := limit + 1
	for {
		ids, dists, err := search(k)
		if err != nil || len(ids) <= limit {
			return ids, dists, err
		}
		end := limit
		for end < len(ids) && dists[end] == dists[limit-1] {
			end++
		}
		// the group is whole once a hit past it came back or the index ran out
		if end < len(ids) || len(ids) < k || k >= maxTieDepth {
			return ids[:end], dists[:end], nil
		}
		k = min(2*k, maxTieDepth)
	}
}

// cutBoundaryTie trims hits to limit. Hits at the same distance as the hit at
// limit-1 are ordered by uuid first, with doc IDs that have no object last, so
// every shard and replica keeps the same members of the group. uuidsOf returns
// one uuid per doc ID, empty where the object is gone.
func cutBoundaryTie(ids []uint64, dists []float32, limit int,
	uuidsOf func([]uint64) ([]strfmt.UUID, error),
) ([]uint64, []float32, error) {
	if len(ids) <= limit {
		return ids, dists, nil
	}
	tie := dists[limit-1]
	start := limit - 1
	for start > 0 && dists[start-1] == tie {
		start--
	}
	end := limit
	for end < len(ids) && dists[end] == tie {
		end++
	}
	group := ids[start:end]
	uuids, err := uuidsOf(group)
	if err != nil {
		return nil, nil, err
	}
	order := make([]int, len(group))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		ua, ub := uuids[a], uuids[b]
		switch {
		case ua == "" && ub == "":
			return 0
		case ua == "":
			return 1
		case ub == "":
			return -1
		}
		return strings.Compare(string(ua), string(ub))
	})
	sorted := make([]uint64, len(group))
	for i, j := range order {
		sorted[i] = group[j]
	}
	copy(group, sorted)
	return ids[:limit], dists[:limit], nil
}

// uuidsByDocID resolves doc IDs to uuids through the objects bucket.
func uuidsByDocID(ctx context.Context, bucket *lsmkv.Bucket) func([]uint64) ([]strfmt.UUID, error) {
	return func(ids []uint64) ([]strfmt.UUID, error) {
		return storobj.UUIDsByDocID(ctx, bucket, ids)
	}
}
