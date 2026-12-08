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

// Package byteops provides helper functions to (un-) marshal objects from or into a buffer
package byteops

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	Uint64Len = 8
	Uint32Len = 4
	Uint16Len = 2
	Uint8Len  = 1
)

type ReadWriter struct {
	Position uint64
	Buffer   []byte
}

func NewReadWriter(buf []byte) ReadWriter {
	rw := ReadWriter{Buffer: buf}
	return rw
}

func NewReadWriterWithPosition(buf []byte, pos uint64) ReadWriter {
	return ReadWriter{Buffer: buf, Position: pos}
}

func (bo *ReadWriter) ResetBuffer(buf []byte) {
	bo.Buffer = buf
	bo.Position = 0
}

func (bo *ReadWriter) ReadUint64() uint64 {
	bo.Position += Uint64Len
	return binary.LittleEndian.Uint64(bo.Buffer[bo.Position-Uint64Len : bo.Position])
}

func (bo *ReadWriter) ReadUint16() uint16 {
	bo.Position += Uint16Len
	return binary.LittleEndian.Uint16(bo.Buffer[bo.Position-Uint16Len : bo.Position])
}

func (bo *ReadWriter) ReadUint32() uint32 {
	bo.Position += Uint32Len
	return binary.LittleEndian.Uint32(bo.Buffer[bo.Position-Uint32Len : bo.Position])
}

func (bo *ReadWriter) ReadUint8() uint8 {
	bo.Position += Uint8Len
	return bo.Buffer[bo.Position-Uint8Len]
}

func (bo *ReadWriter) CopyBytesFromBuffer(length uint64, out []byte) ([]byte, error) {
	if out == nil {
		out = make([]byte, length)
	}
	bo.Position += length
	numCopiedBytes := copy(out, bo.Buffer[bo.Position-length:bo.Position])
	if numCopiedBytes != int(length) {
		return nil, errors.New("could not copy data from buffer")
	}
	return out, nil
}

func (bo *ReadWriter) ReadBytesFromBuffer(length uint64) []byte {
	subslice := bo.Buffer[bo.Position : bo.Position+length]
	bo.Position += length
	return subslice
}

func (bo *ReadWriter) ReadBytesFromBufferWithUint64LengthIndicator() []byte {
	bo.Position += Uint64Len
	bufLen := binary.LittleEndian.Uint64(bo.Buffer[bo.Position-Uint64Len : bo.Position])

	bo.Position += bufLen
	subslice := bo.Buffer[bo.Position-bufLen : bo.Position]
	return subslice
}

func (bo *ReadWriter) DiscardBytesFromBufferWithUint64LengthIndicator() uint64 {
	bo.Position += Uint64Len
	bufLen := binary.LittleEndian.Uint64(bo.Buffer[bo.Position-Uint64Len : bo.Position])

	bo.Position += bufLen
	return bufLen
}

func (bo *ReadWriter) ReadBytesFromBufferWithUint32LengthIndicator() []byte {
	bo.Position += Uint32Len
	bufLen := uint64(binary.LittleEndian.Uint32(bo.Buffer[bo.Position-Uint32Len : bo.Position]))

	bo.Position += bufLen
	subslice := bo.Buffer[bo.Position-bufLen : bo.Position]
	return subslice
}

func (bo *ReadWriter) DiscardBytesFromBufferWithUint32LengthIndicator() uint32 {
	bo.Position += Uint32Len
	bufLen := binary.LittleEndian.Uint32(bo.Buffer[bo.Position-Uint32Len : bo.Position])

	bo.Position += uint64(bufLen)
	return bufLen
}

// ErrBufferOverrun signals that a length or offset decoded out of a buffer runs
// past that buffer's end.
//
// The unchecked readers above slice as Buffer[Position : Position+n], which Go
// bounds against capacity rather than length. A buffer here is routinely a
// subslice of a larger allocation — an mmapped segment, a pooled read buffer —
// so an overrun that stays within capacity does not panic: it yields whatever
// bytes follow the value. Any decoder whose lengths come from the data it is
// decoding must use the checked readers.
var ErrBufferOverrun = errors.New("read exceeds buffer")

// Remaining saturates at 0 once Position has run past the end of the buffer.
func (bo *ReadWriter) Remaining() uint64 {
	length := uint64(len(bo.Buffer))
	if bo.Position >= length {
		return 0
	}
	return length - bo.Position
}

// canRead carries no error formatting, which keeps it and its callers under the
// inline budget: the checked readers cost a compare and a branch on the hot path,
// and callers name the field that failed. The cursor needs a test of its own,
// because a zero-length read would otherwise be satisfied past the end of the
// buffer and then slice at the invalid position; Position == len(Buffer) is the
// legitimate end-of-value cursor and still admits a zero-length read.
func (bo *ReadWriter) canRead(length uint64) bool {
	pos, size := bo.Position, uint64(len(bo.Buffer))
	return pos <= size && length <= size-pos
}

func (bo *ReadWriter) ReadUint16Checked() (uint16, error) {
	if !bo.canRead(Uint16Len) {
		return 0, ErrBufferOverrun
	}
	return bo.ReadUint16(), nil
}

func (bo *ReadWriter) ReadUint32Checked() (uint32, error) {
	if !bo.canRead(Uint32Len) {
		return 0, ErrBufferOverrun
	}
	return bo.ReadUint32(), nil
}

func (bo *ReadWriter) ReadBytesFromBufferChecked(length uint64) ([]byte, error) {
	if !bo.canRead(length) {
		return nil, ErrBufferOverrun
	}
	return bo.ReadBytesFromBuffer(length), nil
}

func (bo *ReadWriter) CopyBytesFromBufferChecked(length uint64, out []byte) ([]byte, error) {
	if !bo.canRead(length) {
		return nil, ErrBufferOverrun
	}
	return bo.CopyBytesFromBuffer(length, out)
}

func (bo *ReadWriter) ReadBytesFromBufferWithUint32LengthIndicatorChecked() ([]byte, error) {
	length, err := bo.ReadUint32Checked()
	if err != nil {
		return nil, err
	}
	return bo.ReadBytesFromBufferChecked(uint64(length))
}

// SkipChecked bounds MoveBufferPositionForward, so a length read out of the data
// cannot park the cursor past the buffer.
func (bo *ReadWriter) SkipChecked(length uint64) error {
	if !bo.canRead(length) {
		return ErrBufferOverrun
	}
	bo.Position += length
	return nil
}

func (bo *ReadWriter) WriteUint64(value uint64) {
	bo.Position += Uint64Len
	binary.LittleEndian.PutUint64(bo.Buffer[bo.Position-Uint64Len:bo.Position], value)
}

func (bo *ReadWriter) WriteUint32(value uint32) {
	bo.Position += Uint32Len
	binary.LittleEndian.PutUint32(bo.Buffer[bo.Position-Uint32Len:bo.Position], value)
}

func (bo *ReadWriter) WriteUint16(value uint16) {
	bo.Position += Uint16Len
	binary.LittleEndian.PutUint16(bo.Buffer[bo.Position-Uint16Len:bo.Position], value)
}

func (bo *ReadWriter) CopyBytesToBuffer(copyBytes []byte) error {
	lenCopyBytes := uint64(len(copyBytes))
	bo.Position += lenCopyBytes
	numCopiedBytes := copy(bo.Buffer[bo.Position-lenCopyBytes:bo.Position], copyBytes)
	if numCopiedBytes != int(lenCopyBytes) {
		return errors.New("could not copy data into buffer")
	}
	return nil
}

// for io.Writer interface
func (bo *ReadWriter) Write(p []byte) (int, error) {
	lenCopyBytes := uint64(len(p))
	bo.Position += lenCopyBytes
	if bo.Position > uint64(len(bo.Buffer)) {
		return 0, io.EOF
	}
	numCopiedBytes := copy(bo.Buffer[bo.Position-lenCopyBytes:bo.Position], p)
	return numCopiedBytes, nil
}

// Writes a uint64 length indicator about the buffer that's about to follow,
// then writes the buffer itself
func (bo *ReadWriter) CopyBytesToBufferWithUint64LengthIndicator(copyBytes []byte) error {
	lenCopyBytes := uint64(len(copyBytes))
	bo.Position += Uint64Len
	binary.LittleEndian.PutUint64(bo.Buffer[bo.Position-Uint64Len:bo.Position], lenCopyBytes)
	bo.Position += lenCopyBytes
	numCopiedBytes := copy(bo.Buffer[bo.Position-lenCopyBytes:bo.Position], copyBytes)
	if numCopiedBytes != int(lenCopyBytes) {
		return errors.New("could not copy data into buffer")
	}
	return nil
}

// Writes a uint32 length indicator about the buffer that's about to follow,
// then writes the buffer itself
func (bo *ReadWriter) CopyBytesToBufferWithUint32LengthIndicator(copyBytes []byte) error {
	lenCopyBytes := uint32(len(copyBytes))
	bo.Position += Uint32Len
	binary.LittleEndian.PutUint32(bo.Buffer[bo.Position-Uint32Len:bo.Position], lenCopyBytes)
	bo.Position += uint64(lenCopyBytes)
	numCopiedBytes := copy(bo.Buffer[bo.Position-uint64(lenCopyBytes):bo.Position], copyBytes)
	if numCopiedBytes != int(lenCopyBytes) {
		return errors.New("could not copy data into buffer")
	}
	return nil
}

func (bo *ReadWriter) MoveBufferPositionForward(length uint64) {
	bo.Position += length
}

func (bo *ReadWriter) MoveBufferToAbsolutePosition(pos uint64) {
	bo.Position = pos
}

func (bo *ReadWriter) WriteByte(b byte) {
	bo.Buffer[bo.Position] = b
	bo.Position += 1
}

func Fp32SliceToBytes(slice []float32) []byte {
	if len(slice) == 0 {
		return []byte{}
	}
	vector := make([]byte, len(slice)*Uint32Len)
	CopySliceToBytes(vector, slice)
	return vector
}

// Fp32SliceOfSlicesToBytes converts a slice of slices of float64 to a byte slice
//
// Within the byte slice, it encodes the first two bytes as the number of dimensions with uint16 type
// The rest of the bytes are the float32 values.
//
// If the outer slice is empty, it returns an empty byte slice.
// If the first slice is empty, it returns an empty byte slice.
func Fp32SliceOfSlicesToBytes(slices [][]float32) []byte {
	if len(slices) == 0 {
		return []byte{}
	}
	if len(slices[0]) == 0 {
		return []byte{}
	}
	dimensions := len(slices[0])
	// make a byte slice with size 2 and capacity 2 + (number of slices * number of floats * 4)
	bytes := make([]byte, Uint16Len, Uint16Len+len(slices)*dimensions*Uint32Len)
	// write the number of dimensions to the first 2 bytes
	binary.LittleEndian.PutUint16(bytes[:Uint16Len], uint16(dimensions))
	// append the rest of the bytes by looping over the slices and converting them to bytes
	for _, slice := range slices {
		bytes = append(bytes, Fp32SliceToBytes(slice)...)
	}
	return bytes
}

func Fp64SliceToBytes(floats []float64) []byte {
	vector := make([]byte, len(floats)*Uint64Len)
	CopySliceToBytes(vector, floats)
	return vector
}

// Fp32SliceFromBytesChecked decodes little-endian float32 values. It rejects a
// length that is not a whole number of values.
func Fp32SliceFromBytesChecked(vector []byte) ([]float32, error) {
	if len(vector)%Uint32Len != 0 {
		return nil, fmt.Errorf("float32 vector of %d bytes is not a multiple of %d", len(vector), Uint32Len)
	}
	floats := make([]float32, len(vector)/Uint32Len)
	CopyBytesToSlice(floats, vector)
	return floats, nil
}

// Fp64SliceFromBytesChecked decodes little-endian float64 values. It rejects a
// length that is not a whole number of values.
func Fp64SliceFromBytesChecked(vector []byte) ([]float64, error) {
	if len(vector)%Uint64Len != 0 {
		return nil, fmt.Errorf("float64 array of %d bytes is not a multiple of %d", len(vector), Uint64Len)
	}
	floats := make([]float64, len(vector)/Uint64Len)
	CopyBytesToSlice(floats, vector)
	return floats, nil
}

// Fp32SliceFromBytes is Fp32SliceFromBytesChecked for input known to be
// well formed; it returns nil if it is not.
func Fp32SliceFromBytes(vector []byte) []float32 {
	floats, _ := Fp32SliceFromBytesChecked(vector)
	return floats
}

// Fp32SliceOfSlicesFromBytes decodes a header-prefixed byte slice into float32 vectors.
//
// The first two bytes are the little-endian uint16 dimension of every inner vector;
// the rest are the float32 values.
//
// An empty input returns an empty slice of slices. It returns an error if the
// dimension is 0, the input is shorter than the header, or the values are not a
// whole number of vectors.
func Fp32SliceOfSlicesFromBytes(bytes []byte) ([][]float32, error) {
	if len(bytes) == 0 {
		return [][]float32{}, nil
	}
	if len(bytes) < Uint16Len {
		return nil, fmt.Errorf("multi-vector input of %d bytes is shorter than the %d-byte dimension header", len(bytes), Uint16Len)
	}
	// read the first 2 bytes to get the dimension of the internal slices
	dimension := int(binary.LittleEndian.Uint16(bytes[:Uint16Len]))
	if dimension == 0 {
		return nil, errors.New("dimension cannot be 0")
	}
	// discard the first 2 bytes
	bytes = bytes[Uint16Len:]
	if len(bytes)%(dimension*Uint32Len) != 0 {
		return nil, fmt.Errorf("multi-vector values of %d bytes are not a whole number of %d-dimensional float32 vectors", len(bytes), dimension)
	}
	// calculate how many slices there are
	howMany := len(bytes) / (dimension * Uint32Len)
	vectors := make([][]float32, howMany)
	// loop through the bytes pulling out the slices based on the dimension
	for i := 0; i < howMany; i++ {
		vectors[i] = Fp32SliceFromBytes(bytes[i*dimension*Uint32Len : (i+1)*dimension*Uint32Len])
	}
	return vectors, nil
}

// Fp64SliceFromBytes is Fp64SliceFromBytesChecked for input known to be
// well formed; it returns nil if it is not.
func Fp64SliceFromBytes(vector []byte) []float64 {
	floats, _ := Fp64SliceFromBytesChecked(vector)
	return floats
}

func IntsToByteVector(ints []float64) []byte {
	vector := make([]byte, len(ints)*Uint64Len)
	for i, val := range ints {
		intVal := int64(val)
		binary.LittleEndian.PutUint64(vector[i*Uint64Len:(i+1)*Uint64Len], uint64(intVal))
	}
	return vector
}

func IntsFromByteVector(vector []byte) []int64 {
	ints := make([]int64, len(vector)/Uint64Len)
	CopyBytesToSlice(ints, vector)
	return ints
}

// Resize returns buf with length n, reallocating only when its capacity cannot
// hold n. The returned bytes are whatever buf already held, so a caller reusing
// one buffer across writes must overwrite every byte it means to be read back.
// n below len(buf) shortens it, which is how a caller sheds a previous, larger
// write.
func Resize(buf []byte, n int) []byte {
	if cap(buf) < n {
		return make([]byte, n)
	}
	return buf[:n]
}
