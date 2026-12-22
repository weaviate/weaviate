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

func TestHealBlockFindActive(t *testing.T) {
	old := &healOld{}
	tests := []struct {
		name string
		flag []uint8
		work []*healOld
		want []int32
	}{
		{name: "no members"},
		{name: "none active", flag: []uint8{0, healRanks, healIsGone}, work: make([]*healOld, 3), want: []int32{}},
		{
			name: "recent only",
			flag: []uint8{0, healIsRecent, 0, healIsRecent | healRanks},
			work: make([]*healOld, 4),
			want: []int32{1, 3},
		},
		{
			name: "work only",
			flag: []uint8{0, 0, healIsBad, 0},
			work: []*healOld{old, nil, old, nil},
			want: []int32{0, 2},
		},
		{
			name: "both",
			flag: []uint8{healIsRecent, 0, healIsRecent, 0, 0},
			work: []*healOld{nil, old, old, nil, nil},
			want: []int32{0, 1, 2},
		},
		{
			name: "work shorter than the members",
			flag: []uint8{0, healIsRecent, 0, healIsRecent},
			work: []*healOld{old},
			want: []int32{0, 1, 3},
		},
		{name: "work missing", flag: []uint8{healIsRecent, 0}, want: []int32{0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &healBlock{flag: tt.flag, work: tt.work}
			b.findActive()
			assert.ElementsMatch(t, tt.want, b.active)
			assert.Equal(t, len(tt.want), len(b.active))
			assert.IsIncreasing(t, b.active)
		})
	}

	t.Run("reuse of a longer one", func(t *testing.T) {
		b := &healBlock{
			flag: []uint8{healIsRecent, healIsRecent, healIsRecent, healIsRecent},
			work: make([]*healOld, 4),
		}
		b.findActive()
		assert.Equal(t, []int32{0, 1, 2, 3}, b.active)

		b.reset()
		assert.Empty(t, b.active)

		b.flag, b.work = []uint8{0, healIsRecent}, make([]*healOld, 2)
		b.findActive()
		assert.Equal(t, []int32{1}, b.active)

		b.flag, b.work = []uint8{0, 0}, make([]*healOld, 2)
		b.findActive()
		assert.Empty(t, b.active)
	})
}
