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

package postingedge

import (
	"testing"
)

// An index that heals by blocks lists its far vectors as one that searches
// for the edges of every insert does: a far vector that arrives without a
// search is in the list from its arrival, while it is recent, and stays in
// it once it is healed and after a restart; and every far vector finds
// itself from a posting that does not hold it. Arrivals that skipped the
// list left the far vectors that came after the histogram knew its
// threshold out of it, and those could not be found from another posting.
//
// Not parallel: it lifts the limit of loads (checkFar).
func TestPersistentHealFarVectorsListed(t *testing.T) {
	const (
		n     = 1300
		early = 60 // before the histogram tells
		late  = 1200
		count = 4
	)
	f := newHealFixture(t, n, healConfig{brakeEvery: -1}, nil)
	farIDs := plantFar(f, persistentDims, 37, count, early, late)
	f.add(t, 0, n)

	deleted := map[uint64]bool{}
	checkFar(t, f, farIDs, deleted, "after the arrivals, recent", farFromFile)

	f.healed(t, "after the arrivals")
	checkFar(t, f, farIDs, deleted, "once healed", farFromFile)

	f.restart(t)
	checkFar(t, f, farIDs, deleted, "after a restart", farFromFile)
}
