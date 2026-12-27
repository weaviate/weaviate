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

package inverted

import (
	"math"
	"reflect"
	"time"

	"github.com/weaviate/weaviate/entities/filters"
)

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211

	// smallClauseDedupThreshold is the operand count up to which a zero-alloc
	// linear scan is faster than allocating a hash map.
	smallClauseDedupThreshold = 8
)

// deduplicateClauses removes structurally identical sibling clauses while
// preserving first-seen order. It is intended for idempotent boolean operators
// (OperatorAnd, OperatorOr) so repeated identical subtrees are extracted and
// evaluated only once.
//
// When no duplicates are present, the original slice is returned without
// allocating a copy.
func deduplicateClauses(operands []filters.Clause) []filters.Clause {
	n := len(operands)
	if n <= 1 {
		return operands
	}
	if n == 2 {
		if clausesEqual(&operands[0], &operands[1]) {
			return operands[:1:1]
		}
		return operands
	}
	if n <= smallClauseDedupThreshold {
		return deduplicateClausesLinear(operands)
	}

	seen := make(map[uint64]int, n)
	var collisions map[uint64][]int
	var deduped []filters.Clause

	for i := range operands {
		h := hashClause(&operands[i])
		dup := false
		firstIdx, hasSeen := seen[h]
		if hasSeen {
			if clausesEqual(&operands[firstIdx], &operands[i]) {
				dup = true
			} else if collisions != nil {
				for _, prevIdx := range collisions[h] {
					if clausesEqual(&operands[prevIdx], &operands[i]) {
						dup = true
						break
					}
				}
			}
		}
		if dup {
			if deduped == nil {
				deduped = make([]filters.Clause, i)
				copy(deduped, operands[:i])
			}
			continue
		}
		if !hasSeen {
			seen[h] = i
		} else {
			if collisions == nil {
				collisions = make(map[uint64][]int)
			}
			collisions[h] = append(collisions[h], i)
		}
		if deduped != nil {
			deduped = append(deduped, operands[i])
		}
	}

	if deduped == nil {
		return operands
	}
	return deduped
}

func deduplicateClausesLinear(operands []filters.Clause) []filters.Clause {
	var deduped []filters.Clause
	for i := 1; i < len(operands); i++ {
		dup := false
		if deduped == nil {
			for j := range i {
				if clausesEqual(&operands[j], &operands[i]) {
					dup = true
					break
				}
			}
		} else {
			for j := range deduped {
				if clausesEqual(&deduped[j], &operands[i]) {
					dup = true
					break
				}
			}
		}
		if dup {
			if deduped == nil {
				deduped = make([]filters.Clause, i)
				copy(deduped, operands[:i])
			}
			continue
		}
		if deduped != nil {
			deduped = append(deduped, operands[i])
		}
	}
	if deduped == nil {
		return operands
	}
	return deduped
}

func clausesEqual(a, b *filters.Clause) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Operator != b.Operator {
		return false
	}
	if !pathsEqual(a.On, b.On) {
		return false
	}
	if !filterValuesEqual(a.Value, b.Value) {
		return false
	}
	if (a.Operands == nil) != (b.Operands == nil) || len(a.Operands) != len(b.Operands) {
		return false
	}
	for i := range a.Operands {
		if !clausesEqual(&a.Operands[i], &b.Operands[i]) {
			return false
		}
	}
	return true
}

func pathsEqual(a, b *filters.Path) bool {
	for a != nil && b != nil {
		if a == b {
			return true
		}
		if a.Class != b.Class || a.Property != b.Property {
			return false
		}
		a = a.Child
		b = b.Child
	}
	return a == nil && b == nil
}

// filterValuesEqual compares exported fields of filters.Value explicitly so
// unexported runtime caches (such as containsKeys) are never inspected.
func filterValuesEqual(a, b *filters.Value) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Type != b.Type {
		return false
	}
	return rawValuesEqual(a.Value, b.Value)
}

func rawValuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch va := a.(type) {
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case int:
		vb, ok := b.(int)
		return ok && va == vb
	case int64:
		vb, ok := b.(int64)
		return ok && va == vb
	case int32:
		vb, ok := b.(int32)
		return ok && va == vb
	case float64:
		vb, ok := b.(float64)
		return ok && va == vb
	case float32:
		vb, ok := b.(float32)
		return ok && va == vb
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case time.Time:
		vb, ok := b.(time.Time)
		return ok && va.Equal(vb)
	default:
		return reflect.DeepEqual(a, b)
	}
}

func hashClause(c *filters.Clause) uint64 {
	h := fnvOffset64
	if c == nil {
		return fnvMixByte(h, 0)
	}
	h = fnvMixByte(h, 1)
	h = fnvMixUint64(h, uint64(c.Operator))
	h = hashPath(h, c.On)
	h = hashFilterValue(h, c.Value)
	if c.Operands == nil {
		h = fnvMixByte(h, 0)
	} else {
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(c.Operands)))
		for i := range c.Operands {
			h = fnvMixUint64(h, hashClause(&c.Operands[i]))
		}
	}
	return h
}

func hashPath(h uint64, p *filters.Path) uint64 {
	for p != nil {
		h = fnvMixByte(h, 1)
		h = fnvMixString(h, string(p.Class))
		h = fnvMixString(h, string(p.Property))
		p = p.Child
	}
	return fnvMixByte(h, 0)
}

func hashFilterValue(h uint64, v *filters.Value) uint64 {
	if v == nil {
		return fnvMixByte(h, 0)
	}
	h = fnvMixByte(h, 1)
	h = fnvMixString(h, string(v.Type))
	return hashRawValue(h, v.Value)
}

func hashRawValue(h uint64, v any) uint64 {
	if v == nil {
		return fnvMixByte(h, 0)
	}
	switch val := v.(type) {
	case string:
		h = fnvMixByte(h, 1)
		return fnvMixString(h, val)
	case int:
		h = fnvMixByte(h, 2)
		return fnvMixUint64(h, uint64(val))
	case int64:
		h = fnvMixByte(h, 3)
		return fnvMixUint64(h, uint64(val))
	case int32:
		h = fnvMixByte(h, 4)
		return fnvMixUint64(h, uint64(val))
	case float64:
		h = fnvMixByte(h, 5)
		return hashFloat64(h, val)
	case float32:
		h = fnvMixByte(h, 6)
		return hashFloat32(h, val)
	case bool:
		h = fnvMixByte(h, 7)
		return hashBool(h, val)
	case time.Time:
		h = fnvMixByte(h, 8)
		u := val.UTC()
		h = fnvMixUint64(h, uint64(u.Unix()))
		return fnvMixUint64(h, uint64(u.Nanosecond()))
	case []string:
		h = fnvMixByte(h, 9)
		if val == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(val)))
		for _, s := range val {
			h = fnvMixString(h, s)
		}
		return h
	case []int:
		h = fnvMixByte(h, 10)
		if val == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(val)))
		for _, x := range val {
			h = fnvMixUint64(h, uint64(x))
		}
		return h
	case []float64:
		h = fnvMixByte(h, 11)
		if val == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(val)))
		for _, f := range val {
			h = hashFloat64(h, f)
		}
		return h
	case []bool:
		h = fnvMixByte(h, 12)
		if val == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(val)))
		for _, b := range val {
			h = hashBool(h, b)
		}
		return h
	case []any:
		h = fnvMixByte(h, 13)
		if val == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = fnvMixUint64(h, uint64(len(val)))
		for _, elem := range val {
			h = hashRawValue(h, elem)
		}
		return h
	case filters.GeoRange:
		h = fnvMixByte(h, 14)
		h = hashFloat32(h, val.Distance)
		if val.GeoCoordinates == nil {
			return fnvMixByte(h, 0)
		}
		h = fnvMixByte(h, 1)
		h = hashFloat32Ptr(h, val.GeoCoordinates.Latitude)
		return hashFloat32Ptr(h, val.GeoCoordinates.Longitude)
	default:
		h = fnvMixByte(h, 255)
		return fnvMixString(h, reflect.TypeOf(v).String())
	}
}

func hashFloat64(h uint64, v float64) uint64 {
	if v == 0 {
		v = 0
	}
	return fnvMixUint64(h, math.Float64bits(v))
}

func hashFloat32(h uint64, v float32) uint64 {
	if v == 0 {
		v = 0
	}
	return fnvMixUint64(h, uint64(math.Float32bits(v)))
}

func hashFloat32Ptr(h uint64, p *float32) uint64 {
	if p == nil {
		return fnvMixByte(h, 0)
	}
	h = fnvMixByte(h, 1)
	return hashFloat32(h, *p)
}

func hashBool(h uint64, b bool) uint64 {
	if b {
		return fnvMixByte(h, 1)
	}
	return fnvMixByte(h, 0)
}

func fnvMixByte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	h *= fnvPrime64
	return h
}

func fnvMixUint64(h, v uint64) uint64 {
	for range 8 {
		h ^= v & 0xff
		h *= fnvPrime64
		v >>= 8
	}
	return h
}

func fnvMixString(h uint64, s string) uint64 {
	h = fnvMixUint64(h, uint64(len(s)))
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= fnvPrime64
	}
	return h
}
