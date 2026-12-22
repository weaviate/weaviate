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

package distancer

import (
	"math"

	"github.com/tphakala/simd/f32"
)

// normalize writes the unit vector to dst, which may be v itself.
func normalize(dst, v []float32) {
	if len(v) == 0 {
		return
	}
	norm2 := dotProductImplementation(v, v)
	const minNormalFloat32 = 0x1p-126
	if norm2 >= minNormalFloat32 && norm2 <= math.MaxFloat32 {
		f32.Scale(dst, v, float32(1/math.Sqrt(float64(norm2))))
		return
	}

	// A finite vector's squared norm can overflow or underflow float32.
	// Keep the reciprocal in float64 too, as it may itself be out of range.
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		clear(dst)
		return
	}
	scale := 1 / math.Sqrt(sum)
	for i, x := range v {
		dst[i] = float32(float64(x) * scale)
	}
}

// Normalize returns v scaled to unit length as a new slice. A zero vector
// normalizes to the zero vector. The norm is applied as a multiplication by
// the reciprocal, which is substantially faster than per-element division
// and differs from it by at most one ulp per element.
func Normalize(v []float32) []float32 {
	out := make([]float32, len(v))
	normalize(out, v)
	return out
}

// NormalizeInPlace normalizes a vector in-place without allocating.
// Use this when you own the vector and don't need to preserve the original.
// A zero vector is left unchanged.
func NormalizeInPlace(v []float32) {
	normalize(v, v)
}

// NormalizeInto normalizes v into the caller-provided buffer dst, growing it
// if needed, and returns the buffer sliced to len(v). dst must not alias v.
// Use this on hot paths that pool their allocations; the zero-vector case
// fills dst with zeros to match Normalize.
func NormalizeInto(dst, v []float32) []float32 {
	if cap(dst) < len(v) {
		dst = make([]float32, len(v))
	}
	dst = dst[:len(v)]
	normalize(dst, v)
	return dst
}
