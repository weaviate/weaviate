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

	"github.com/stretchr/testify/assert"
)

// RED, escalated (found while fixing B1-B3 of the code check of the
// diagnosis; no fix written): a merge of the cleanup moves the members of a
// posting into another (growClean.join, growHeal.merged). Whoever had crossed
// with the posting that receives them, and not with the one they come from,
// has not crossed with them: its recent vectors never ranked them, nor did
// they get its recent vectors as inverse edges. Today nothing changes on its
// side: the posting that receives them is still crossed for it, directly or
// by the lineage of the splits, so it is never crossed with them, and a
// completion that waits takes it for crossed too. Only when the members that
// moved bring recent vectors is the receiving posting opened, and then it
// crosses from its own side only if its votes choose the other.
//
// Posting 1 is open, its recent vector 5 has crossed with posting 2 and not
// with posting 3; a completion of posting 6 waits, having crossed with 2; and
// posting 4 was split into 40 and 41, which 1 crossed by crossing 4. Posting
// 3, of old vectors only, is merged into 2, and another posting of old vectors
// into 40. The expectation: 1 and the completion count neither 2 nor 40 as
// crossed any more; 41, whose members did not change, may stay crossed.
func TestHealMergeIntoACrossedPostingIsNotCrossed(t *testing.T) {
	t.Parallel()
	h := newMemoryHeal(64)
	h.live = 6
	h.state[5] = healRecentBit
	hp := h.open(1)
	hp.recent = 1
	h.recents[5] = &healRecent{since: hp.change}
	hp.cross(2)
	hp.cross(4)
	c := &healCompletion{p: 6, crossed: []uint32{2, 4}, docs: []uint32{7}}
	h.completions = append(h.completions, c)
	h.split(4, 40, &[2][]uint64{{42}, {43}})

	// Posting 3 is retired by the merge, its old members 30 and 31 now in 2;
	// posting 9, its old member 60, into 40.
	h.retired(3)
	h.merged(2, []uint64{30, 31})
	h.retired(9)
	h.merged(40, []uint64{60})

	assert.False(t, h.crossedWith(hp, 2), "posting 1 has crossed with the members that came into posting 2")
	assert.False(t, h.crossedWith(hp, 40), "posting 1 has crossed with the member that came into posting 40")
	assert.False(t, h.crossedIn(c.crossed, 2), "the completion counts posting 2 as crossed")
	assert.False(t, h.crossedIn(c.crossed, 40), "the completion counts posting 40 as crossed")
}
