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

package geopoints

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
)

// Layout of a serialized sroar bitmap, in uint16 units:
//
//	key node: [size, numKeys, (key, offset) × numKeys, spare capacity], as uint64 words
//	containers: [size, type, cardinality (2 words), payload]
//
// sroar validates none of it, and its read paths index with what they find:
// they panic, abort the process or loop on a corrupt buffer.
const (
	bitmapNodeHeaderWords = 2        // size, numKeys
	bitmapContainerHeader = 4        // size, type, cardinality
	bitmapContainerSize   = 4 + 4096 // a bitmap container always spans 2^16 bits
	bitmapMaxCardinality  = 1 << 16
	bitmapTypeArray       = 0
	bitmapTypeBitmap      = 1
)

// validateDeletions checks that buf is a serialized sroar bitmap whose key node
// and containers lie inside it without overlapping, so that Contains, AndNot, Or,
// Clone, ToArray, IsEmpty and GetCardinality can read it without leaving the
// buffer.
// It reads the key node and one header per container, not the payloads: a
// corrupt payload yields wrong doc IDs, never an out-of-range access.
func validateDeletions(buf []byte) error {
	if len(buf)%2 != 0 {
		return fmt.Errorf("geopoints deletions of %d bytes are not a serialized bitmap: odd length", len(buf))
	}
	if len(buf) < 8 {
		return fmt.Errorf("geopoints deletions of %d bytes are shorter than a bitmap's key node", len(buf))
	}
	total := uint64(len(buf) / 2)
	u16 := func(i uint64) uint64 { return uint64(binary.LittleEndian.Uint16(buf[2*i:])) }
	u64 := func(w uint64) uint64 { return binary.LittleEndian.Uint64(buf[8*w:]) }

	nodeSize := u64(0)
	if nodeSize > total {
		return fmt.Errorf("geopoints deletions declare a key node of %d words in a buffer of %d", nodeSize, total)
	}
	// the node is read as uint64 words; its size need not be a multiple of 4
	words := nodeSize / 4
	numKeys := uint64(0)
	if words >= bitmapNodeHeaderWords {
		numKeys = u64(1)
	}
	if words < bitmapNodeHeaderWords+2 || numKeys == 0 || numKeys > (words-bitmapNodeHeaderWords)/2 {
		return fmt.Errorf("geopoints deletions declare %d keys in a key node of %d words", numKeys, nodeSize)
	}

	type span struct{ idx, off, size uint64 }
	spans := make([]span, numKeys)
	var prev uint64
	for i := uint64(0); i < numKeys; i++ {
		key, off := u64(2+2*i), u64(3+2*i)
		if key&0xFFFF != 0 || (i > 0 && key <= prev) {
			return fmt.Errorf("geopoints deletions key %d is %#x after %#x: keys must ascend and have 16 low bits clear",
				i, key, prev)
		}
		prev = key

		if off < nodeSize || off > total || total-off < bitmapContainerHeader {
			return fmt.Errorf("geopoints deletions container %d at offset %d is outside the %d..%d words after the key node",
				i, off, nodeSize, total)
		}
		size, typ, card := u16(off), u16(off+1), u16(off+2)+u16(off+3)
		if size < bitmapContainerHeader || size > total-off {
			return fmt.Errorf("geopoints deletions container %d at offset %d has size %d, want %d to %d",
				i, off, size, bitmapContainerHeader, total-off)
		}
		spans[i] = span{i, off, size}
		switch typ {
		case bitmapTypeArray:
			if card > size-bitmapContainerHeader {
				return fmt.Errorf("geopoints deletions array container %d holds %d values in %d words", i, card, size)
			}
		case bitmapTypeBitmap:
			if size != bitmapContainerSize || card > bitmapMaxCardinality {
				return fmt.Errorf("geopoints deletions bitmap container %d has size %d and cardinality %d, want size %d and at most %d",
					i, size, card, bitmapContainerSize, bitmapMaxCardinality)
			}
		default:
			return fmt.Errorf("geopoints deletions container %d has unknown type %d", i, typ)
		}
	}
	// keys are in order, their containers need not be
	slices.SortFunc(spans, func(a, b span) int { return cmp.Compare(a.off, b.off) })
	for i := 1; i < len(spans); i++ {
		if a, b := spans[i-1], spans[i]; a.off+a.size > b.off {
			return fmt.Errorf("geopoints deletions container %d at offset %d with size %d overlaps container %d at offset %d",
				a.idx, a.off, a.size, b.idx, b.off)
		}
	}
	return nil
}
