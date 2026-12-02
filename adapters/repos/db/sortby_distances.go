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
	"sort"

	"github.com/weaviate/weaviate/entities/storobj"
)

type sortByDistances struct {
	objects []*storobj.Object
	scores  []float32
}

func (sbd *sortByDistances) Len() int {
	return len(sbd.objects)
}

func (sbd *sortByDistances) Less(i, j int) bool {
	return sbd.scores[i] < sbd.scores[j]
}

func (sbd *sortByDistances) Swap(i, j int) {
	sbd.scores[i], sbd.scores[j] = sbd.scores[j], sbd.scores[i]
	sbd.objects[i], sbd.objects[j] = sbd.objects[j], sbd.objects[i]
}

type sortObjectsByDistance struct{}

func newDistancesSorter() *sortObjectsByDistance {
	return &sortObjectsByDistance{}
}

// sort orders the hits of several shards by distance and keeps the input
// order among equal distances. The caller lists the shards in a fixed order,
// each in the order its index returned, so the merged list is a stable merge:
// the cut for offset+limit extends the cut for offset, and a paged search
// never repeats or skips a tied object. Re-sorting ties by any key the shard
// did not use, such as the uuid, breaks that for the tie partner the shard
// cut off at the smaller depth.
func (s *sortObjectsByDistance) sort(objects []*storobj.Object, distances []float32) ([]*storobj.Object, []float32) {
	sbd := &sortByDistances{objects, distances}
	sort.Stable(sbd)
	return sbd.objects, sbd.scores
}
