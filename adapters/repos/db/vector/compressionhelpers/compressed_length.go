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

package compressionhelpers

// fixedLengthQuantizer is implemented by the quantizers that know the length
// of their codes up front. It is not part of the quantizer interface because
// not every quantizer does: the binary quantizer keeps no state and derives
// the length of a code from the vector it is given.
type fixedLengthQuantizer interface {
	// compressedLen returns the length in bytes that every code of the
	// quantizer has in the compressed bucket, that is the length of the
	// output of CompressedBytes. It returns zero if the length is not known.
	compressedLen() int
}

// expectedCompressedLen returns the length in bytes that the compressed
// vectors of this compressor have in the compressed bucket, or zero if its
// quantizer can not tell. A compressed vector of any other length was not
// written by this quantizer.
func (compressor *quantizedVectorsCompressor[T]) expectedCompressedLen() int {
	if q, ok := compressor.quantizer.(fixedLengthQuantizer); ok {
		return q.compressedLen()
	}
	return 0
}

// One byte per segment, see Encode.
func (pq *ProductQuantizer) compressedLen() int {
	if pq == nil {
		return 0
	}
	return pq.m
}

// One byte per dimension, followed by the sum and the sum of squares of
// those bytes as two uint32, see Encode.
func (sq *ScalarQuantizer) compressedLen() int {
	if sq == nil || sq.dimensions <= 0 {
		return 0
	}
	return sq.dimensions + 8
}

// The metadata followed by one byte per rotated dimension, see NewRQCode.
func (rq *RotationalQuantizer) compressedLen() int {
	if rq == nil || rq.rotation == nil {
		return 0
	}
	return RQMetadataSize + rq.OutputDimension()
}

// The metadata, whose size depends on the layout, followed by one nibble per
// rotated dimension, see newCode.
func (rq *FourBitRotationalQuantizer) compressedLen() int {
	if rq == nil || rq.rotation == nil {
		return 0
	}
	return rq.metaSize + rq.OutputDimension()/2
}

// The metadata word followed by one bit per rotated dimension, each word
// taking eight bytes in the bucket, see NewRQOneBitCode and CompressedBytes.
func (rq *BinaryRotationalQuantizer) compressedLen() int {
	if rq == nil || rq.rotation == nil {
		return 0
	}
	return 8 * (oneBitFieldWords + int(rq.rotation.OutputDim)/64)
}
