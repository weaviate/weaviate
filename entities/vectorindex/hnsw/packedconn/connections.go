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

package packedconn

import (
	"errors"
	"fmt"
	"math"
	"unsafe"
)

const (
	InitialCapacity    = 16
	DefaultMaxCapacity = 64
	// MaxLayerCount is the maximum number of layers a node may have. With the
	// minimum allowed MaxConnections=4, the theoretical peak level from
	// generateLevel() is 31 (needing 32 layers). 64 gives 2x headroom;
	// anything above is almost certainly corrupt WAL data.
	MaxLayerCount = 64
	// Simple encoding schemes - trade some compression for speed
	SCHEME_2BYTE = 0 // 2 bytes per value (0-65535)
	SCHEME_3BYTE = 1 // 3 bytes per value (0-16777215)
	SCHEME_4BYTE = 2 // 4 bytes per value (0-4294967295)
	SCHEME_5BYTE = 3 // 5 bytes per value (0-1099511627775)
	SCHEME_8BYTE = 4 // 8 bytes per value (full uint64)
)

const (
	// MaxLayerLinks is the largest count the 12 bits in packed can hold. A
	// layer stores no bytes for links past it: they could never be read.
	MaxLayerLinks = 4095
	// maxLayerBytes is the largest encoded layer the 16-bit length can hold.
	// MaxLayerLinks links of at most 8 bytes are 32760 bytes.
	maxLayerBytes = math.MaxUint16
)

func schemeWidth(scheme uint8) int {
	switch scheme {
	case SCHEME_2BYTE:
		return 2
	case SCHEME_3BYTE:
		return 3
	case SCHEME_4BYTE:
		return 4
	case SCHEME_5BYTE:
		return 5
	default:
		return 8
	}
}

// LayerData is one layer's encoded links. The bytes are kept as a pointer with
// a 16-bit length and capacity, not as a slice, so that the struct is 16 bytes.
type LayerData struct {
	data *byte
	len  uint16
	cap  uint16
	// Packed scheme (4 bits) and count (12 bits)
	// scheme is in lower 4 bits, count in upper 12 bits
	packed uint16
	// extra fills the struct to 16 bytes. Connections keeps its layer count and
	// owner byte in the extra of layer 0, so set and clear must not touch it.
	extra [2]uint8
}

const (
	extraLayerCount = 0
	extraOwnerByte  = 1
)

func (layer *LayerData) bytes() []byte {
	return unsafe.Slice(layer.data, layer.len)
}

func (layer *LayerData) bytesWithCapacity() []byte {
	return unsafe.Slice(layer.data, layer.cap)[:layer.len]
}

func (layer *LayerData) setBytes(encoded []byte) {
	if len(encoded) > maxLayerBytes {
		panic("packedconn: layer does not fit its 16-bit length")
	}
	layer.data = unsafe.SliceData(encoded)
	layer.len = uint16(len(encoded))
	// spare capacity past the limit cannot be recorded and is not used
	layer.cap = uint16(min(cap(encoded), maxLayerBytes))
}

func (layer *LayerData) set(encoded []byte, packed uint16) {
	layer.setBytes(encoded)
	layer.packed = packed
}

func (layer *LayerData) clear() {
	layer.set(nil, 0)
}

// Connections holds a node's neighbours per layer. Layer 0 is stored in the
// struct itself; the upper layers, which few nodes have, sit behind a pointer.
type Connections struct {
	// a copy would carry or drop the owner byte: go vet reports most copies,
	// not one of a call's result (*f()) or a fresh value; hnsw tests catch those
	_      noCopy
	layer0 LayerData
	upper  *[]LayerData // layers 1 and up, nil for single-layer nodes
}

// noCopy makes the copylocks check of go vet report most copies of a struct
// that holds it. It has no size.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

func (c *Connections) OwnerByte() uint8 {
	return c.layer0.extra[extraOwnerByte]
}

// SetOwnerByte stores one byte for the struct that embeds the Connections.
// Data() does not write it, TakeFrom keeps it, and the lock of the embedding
// struct must guard it.
func (c *Connections) SetOwnerByte(b uint8) {
	c.layer0.extra[extraOwnerByte] = b
}

// TakeFrom makes c hold the layers of src and keeps the owner byte of c. The
// two share the layers afterwards, so src must not be used again.
func (c *Connections) TakeFrom(src *Connections) {
	owner := c.OwnerByte()
	c.layer0 = src.layer0
	c.upper = src.upper
	c.SetOwnerByte(owner)
}

func (c *Connections) layer(i uint8) *LayerData {
	if i == 0 {
		return &c.layer0
	}
	return &(*c.upper)[i-1]
}

// setLayerCount sizes the upper layers for n layers in total, keeping any
// existing layer data.
func (c *Connections) setLayerCount(n uint8) {
	if n > 1 {
		if c.upper == nil {
			s := make([]LayerData, n-1)
			c.upper = &s
		} else if int(n-1) > len(*c.upper) {
			*c.upper = append(*c.upper, make([]LayerData, int(n-1)-len(*c.upper))...)
		}
	}
	c.layer0.extra[extraLayerCount] = n
}

func NewWithMaxLayer(maxLayer uint8) (*Connections, error) {
	if int(maxLayer)+1 > math.MaxUint8 {
		return nil, fmt.Errorf("max supported layer is %d", math.MaxUint8-1)
	}

	var c Connections
	c.setLayerCount(maxLayer + 1)
	return &c, nil
}

// ValidateData returns an error when data has a layer that NewWithData drops
// or misreads (a header or byte span past the end of the data, an unknown
// scheme), that panics when read (a count needing more bytes than are stored),
// or whose bytes past its count would be read back after an insert.
func ValidateData(data []byte) error {
	if len(data) == 0 {
		return nil
	}

	layerCount := int(data[0])
	offset := 1
	for i := 0; i < layerCount; i++ {
		h, err := readLayerHeader(data, offset)
		if err == nil {
			err = h.check()
		}
		if err != nil {
			return fmt.Errorf("layer %d of %d: %w", i, layerCount, err)
		}
		offset += 6 + h.dataLen
	}
	return nil
}

// RepairData returns data whose layers can all be read, and an error naming
// each layer it changed, or nil when data needed no change. A count that does
// not match the stored bytes keeps the whole links both cover; an unknown scheme
// empties its layer; a header or byte span past the end empties its layer and
// the ones after it.
func RepairData(data []byte) ([]byte, error) {
	if ValidateData(data) == nil {
		return data, nil
	}

	layerCount := int(data[0])
	out := make([]byte, 1, len(data)+6*layerCount)
	out[0] = data[0]
	var errs []error
	offset := 1
	for i := 0; i < layerCount; i++ {
		h, err := readLayerHeader(data, offset)
		if err != nil {
			errs = append(errs, fmt.Errorf("layer %d of %d: %w: emptied it and the layers after it", i, layerCount, err))
			for ; i < layerCount; i++ {
				out = appendLayer(out, 0, nil)
			}
			break
		}
		layerBytes := data[offset+6 : offset+6+h.dataLen]
		offset += 6 + h.dataLen

		err = h.check()
		switch {
		case err == nil:
			out = appendLayer(out, h.packed, layerBytes)
		case h.width == 0:
			errs = append(errs, fmt.Errorf("layer %d of %d: %w: emptied it", i, layerCount, err))
			out = appendLayer(out, 0, nil)
		default:
			kept := min(int(unpackCount(h.packed)), h.dataLen/h.width)
			errs = append(errs, fmt.Errorf("layer %d of %d: %w: kept %d links", i, layerCount, err, kept))
			out = appendLayer(out, packSchemeAndCount(unpackScheme(h.packed), uint32(kept)), layerBytes[:kept*h.width])
		}
	}
	return out, errors.Join(errs...)
}

type layerHeader struct {
	packed  uint16
	dataLen int
	width   int // bytes per link, 0 for an unknown scheme
}

// readLayerHeader reads the header of the layer at offset and checks that the
// header and the bytes it names fit in data.
func readLayerHeader(data []byte, offset int) (layerHeader, error) {
	if offset+6 > len(data) {
		return layerHeader{}, fmt.Errorf("header ends past the %d bytes of data", len(data))
	}
	packed := uint16(data[offset]) | uint16(data[offset+1])<<8
	dataLen := uint64(data[offset+2]) | uint64(data[offset+3])<<8 |
		uint64(data[offset+4])<<16 | uint64(data[offset+5])<<24
	if left := len(data) - offset - 6; dataLen > uint64(left) {
		return layerHeader{}, fmt.Errorf("%d bytes stored, only %d left in the data", dataLen, left)
	}

	h := layerHeader{packed: packed, dataLen: int(dataLen)}
	switch unpackScheme(packed) {
	case SCHEME_2BYTE:
		h.width = 2
	case SCHEME_3BYTE:
		h.width = 3
	case SCHEME_4BYTE:
		h.width = 4
	case SCHEME_5BYTE:
		h.width = 5
	case SCHEME_8BYTE:
		h.width = 8
	}
	return h, nil
}

// check reports a scheme or count that does not match the stored bytes. An
// insert appends after all of them, so bytes past the count would be read back
// as links; only a count stopped at 4095 may have more.
func (h layerHeader) check() error {
	if h.width == 0 {
		return fmt.Errorf("unknown scheme %d", unpackScheme(h.packed))
	}
	count := int(unpackCount(h.packed))
	if count*h.width > h.dataLen || (count*h.width < h.dataLen && count < 4095) {
		return fmt.Errorf("%d links need %d bytes, %d stored", count, count*h.width, h.dataLen)
	}
	return nil
}

func appendLayer(out []byte, packed uint16, layerBytes []byte) []byte {
	n := len(layerBytes)
	out = append(out, byte(packed), byte(packed>>8), byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
	return append(out, layerBytes...)
}

// NewWithData does not check data: a reader of untrusted data calls
// RepairData or ValidateData first.
func NewWithData(data []byte) *Connections {
	var c Connections
	if len(data) == 0 {
		return &c
	}

	offset := 0
	layerCount := data[offset]
	offset++

	c.setLayerCount(layerCount)

	for i := uint8(0); i < layerCount; i++ {
		if offset+6 > len(data) { // 2 for packed, 4 for dataLen
			break // Malformed data
		}

		// Read packed (2 bytes, little endian)
		packed := uint16(data[offset]) | uint16(data[offset+1])<<8
		offset += 2

		// Read data length (4 bytes, little endian)
		dataLen := uint32(data[offset]) |
			uint32(data[offset+1])<<8 |
			uint32(data[offset+2])<<16 |
			uint32(data[offset+3])<<24
		offset += 4

		if offset+int(dataLen) > len(data) {
			break // Malformed data
		}

		// A stored layer can be longer than its count says, because the count
		// stops at MaxLayerLinks. Only the bytes of the counted links are used.
		used := min(int(dataLen), int(unpackCount(packed))*schemeWidth(unpackScheme(packed)))

		// empty layers are nil, the same as layers built in memory
		var layerData []byte
		if used > 0 {
			// View into the caller's blob rather than a copy. cap==len forces any
			// later append on this layer to reallocate instead of writing into the
			// blob and corrupting the neighboring layer's bytes.
			layerData = data[offset : offset+used : offset+used]
		}
		offset += int(dataLen)

		c.layer(i).set(layerData, packed)
	}

	return &c
}

func NewWithElements(elements [][]uint64) (*Connections, error) {
	c, err := NewWithMaxLayer(uint8(len(elements)) - 1)
	if err != nil {
		return nil, err
	}

	for index, conns := range elements {
		c.ReplaceLayer(uint8(index), conns)
	}
	return c, nil
}

func (c *Connections) AddLayer() {
	c.setLayerCount(c.Layers() + 1)
}

func (c *Connections) GrowLayersTo(newLayers uint8) {
	targetCount := newLayers + 1
	if targetCount <= c.Layers() {
		return
	}
	c.setLayerCount(targetCount)
}

// determineOptimalScheme analyzes values to pick the most efficient encoding
func determineOptimalScheme(values []uint64) uint8 {
	if len(values) == 0 {
		return SCHEME_2BYTE
	}

	maxVal := uint64(0)
	for _, val := range values {
		if val > maxVal {
			maxVal = val
		}
	}

	if maxVal <= 65535 {
		return SCHEME_2BYTE
	} else if maxVal <= 16777215 {
		return SCHEME_3BYTE
	} else if maxVal <= 4294967295 {
		return SCHEME_4BYTE
	} else if maxVal <= 1099511627775 {
		return SCHEME_5BYTE
	}
	return SCHEME_8BYTE
}

// encodeValues encodes values using the specified scheme
func encodeValues(values []uint64, scheme uint8) []byte {
	switch scheme {
	case SCHEME_2BYTE:
		data := make([]byte, len(values)*2)
		for i, val := range values {
			data[i*2] = byte(val)
			data[i*2+1] = byte(val >> 8)
		}
		return data

	case SCHEME_3BYTE:
		data := make([]byte, len(values)*3)
		for i, val := range values {
			data[i*3] = byte(val)
			data[i*3+1] = byte(val >> 8)
			data[i*3+2] = byte(val >> 16)
		}
		return data

	case SCHEME_4BYTE:
		data := make([]byte, len(values)*4)
		for i, val := range values {
			data[i*4] = byte(val)
			data[i*4+1] = byte(val >> 8)
			data[i*4+2] = byte(val >> 16)
			data[i*4+3] = byte(val >> 24)
		}
		return data

	case SCHEME_5BYTE:
		data := make([]byte, len(values)*5)
		for i, val := range values {
			data[i*5] = byte(val)
			data[i*5+1] = byte(val >> 8)
			data[i*5+2] = byte(val >> 16)
			data[i*5+3] = byte(val >> 24)
			data[i*5+4] = byte(val >> 32)
		}
		return data

	case SCHEME_8BYTE:
		data := make([]byte, len(values)*8)
		for i, val := range values {
			for j := 0; j < 8; j++ {
				data[i*8+j] = byte(val >> (j * 8))
			}
		}
		return data

	default:
		return encodeValues(values, SCHEME_8BYTE)
	}
}

// decodeInto decodes values directly into the provided slice using the specified scheme
//
//go:inline
func decodeInto(data []byte, scheme uint8, count uint32, result []uint64) {
	switch scheme {
	case SCHEME_2BYTE:
		for i := uint32(0); i < count; i++ {
			result[i] = uint64(data[i*2]) | uint64(data[i*2+1])<<8
		}

	case SCHEME_3BYTE:
		for i := uint32(0); i < count; i++ {
			result[i] = uint64(data[i*3]) | uint64(data[i*3+1])<<8 | uint64(data[i*3+2])<<16
		}

	case SCHEME_4BYTE:
		for i := uint32(0); i < count; i++ {
			result[i] = uint64(data[i*4]) |
				uint64(data[i*4+1])<<8 |
				uint64(data[i*4+2])<<16 |
				uint64(data[i*4+3])<<24
		}

	case SCHEME_5BYTE:
		for i := uint32(0); i < count; i++ {
			result[i] = uint64(data[i*5]) |
				uint64(data[i*5+1])<<8 |
				uint64(data[i*5+2])<<16 |
				uint64(data[i*5+3])<<24 |
				uint64(data[i*5+4])<<32
		}

	case SCHEME_8BYTE:
		for i := uint32(0); i < count; i++ {
			val := uint64(0)
			for j := uint32(0); j < 8; j++ {
				val |= uint64(data[i*8+j]) << (j * 8)
			}
			result[i] = val
		}
	}
}

// decodeValues decodes values using the specified scheme
func decodeValues(data []byte, scheme uint8, count uint32) []uint64 {
	result := make([]uint64, count)
	decodeInto(data, scheme, count, result)
	return result
}

// Helper functions for packed scheme and count
func packSchemeAndCount(scheme uint8, count uint32) uint16 {
	return uint16(scheme) | uint16(min(count, MaxLayerLinks))<<4
}

func unpackScheme(packed uint16) uint8 {
	return uint8(packed & 0xF)
}

func unpackCount(packed uint16) uint32 {
	return uint32(packed >> 4)
}

func (c *Connections) ReplaceLayer(layer uint8, conns []uint64) {
	if layer >= c.Layers() {
		c.GrowLayersTo(layer)
	}

	if len(conns) == 0 {
		c.layer(layer).clear()
		return
	}

	scheme := determineOptimalScheme(conns)
	conns = conns[:min(len(conns), MaxLayerLinks)]
	c.layer(layer).set(encodeValues(conns, scheme), packSchemeAndCount(scheme, uint32(len(conns))))
}

// Fast insertion optimized for append-only operations
func (c *Connections) InsertAtLayer(conn uint64, layer uint8) {
	if layer >= c.Layers() {
		c.GrowLayersTo(layer)
	}

	layerData := c.layer(layer)

	// If layer is empty, start with optimal scheme for this value
	if layerData.packed == 0 {
		scheme := determineOptimalScheme([]uint64{conn})
		layerData.packed = packSchemeAndCount(scheme, 1)
		layerData.setBytes(encodeValues([]uint64{conn}, scheme))
		return
	}

	// Check if current scheme can handle the new value
	requiredScheme := determineOptimalScheme([]uint64{conn})
	currentScheme := unpackScheme(layerData.packed)
	if requiredScheme > currentScheme {
		// Need to upgrade scheme - decode, append, re-encode
		values := decodeValues(layerData.bytes(), currentScheme, unpackCount(layerData.packed))
		values = append(values, conn)
		values = values[:min(len(values), MaxLayerLinks)]
		layerData.packed = packSchemeAndCount(requiredScheme, uint32(len(values)))
		layerData.setBytes(encodeValues(values, requiredScheme))
		return
	}

	// Can use current scheme - just append encoded bytes
	c.appendToLayer(conn, layer)
}

// appendToLayer appends a single value using the current scheme
func (c *Connections) appendToLayer(conn uint64, layer uint8) {
	layerData := c.layer(layer)
	scheme := unpackScheme(layerData.packed)
	count := unpackCount(layerData.packed)
	if count >= MaxLayerLinks {
		return
	}

	data := layerData.bytesWithCapacity()
	bytesNeeded := schemeWidth(scheme)

	// Smart capacity management in limits - grow more conservatively than Go's default doubling
	if len(data)+bytesNeeded > cap(data) && len(data)+bytesNeeded <= DefaultMaxCapacity*bytesNeeded {

		currentLen := len(data)
		// We can assume this due to previous check
		maxCapacity := DefaultMaxCapacity * bytesNeeded

		// Use growth strategy based on quantile data from real world data
		// p25=0.39, p50=0.52, p75=0.69, p90=0.84, p95=0.92, p99=0.98
		ratio := float64(currentLen) / float64(maxCapacity)
		var target int

		switch {
		case ratio < 0.25:
			target = int(0.25 * float64(maxCapacity))
		case ratio < 0.52:
			target = int(0.52 * float64(maxCapacity))
		case ratio < 0.84:
			target = int(0.84 * float64(maxCapacity))
		default:
			target = maxCapacity
		}

		if target < currentLen+bytesNeeded {
			target = currentLen + bytesNeeded
		}

		// Cap at maximum capacity
		if target > maxCapacity {
			target = maxCapacity
		}

		newData := make([]byte, currentLen, target)
		copy(newData, data)
		data = newData
	}

	switch scheme {
	case SCHEME_2BYTE:
		data = append(data,
			byte(conn),
			byte(conn>>8))

	case SCHEME_3BYTE:
		data = append(data,
			byte(conn),
			byte(conn>>8),
			byte(conn>>16))

	case SCHEME_4BYTE:
		data = append(data,
			byte(conn),
			byte(conn>>8),
			byte(conn>>16),
			byte(conn>>24))

	case SCHEME_5BYTE:
		data = append(data,
			byte(conn),
			byte(conn>>8),
			byte(conn>>16),
			byte(conn>>24),
			byte(conn>>32))

	case SCHEME_8BYTE:
		for j := 0; j < 8; j++ {
			data = append(data, byte(conn>>(j*8)))
		}
	}

	layerData.set(data, packSchemeAndCount(scheme, count+1))
}

func (c *Connections) BulkInsertAtLayer(conns []uint64, layer uint8) {
	if layer >= c.Layers() {
		c.GrowLayersTo(layer)
	}

	if len(conns) == 0 {
		return
	}

	layerData := c.layer(layer)

	if layerData.packed == 0 {
		// Empty layer - just encode all values
		scheme := determineOptimalScheme(conns)
		conns = conns[:min(len(conns), MaxLayerLinks)]
		layerData.packed = packSchemeAndCount(scheme, uint32(len(conns)))
		layerData.setBytes(encodeValues(conns, scheme))
		return
	}

	// Check if current scheme can handle the new values
	currentScheme := unpackScheme(layerData.packed)
	requiredScheme := determineOptimalScheme(conns)

	if requiredScheme <= currentScheme {
		// Current scheme is sufficient - just append encoded bytes
		currentCount := unpackCount(layerData.packed)
		conns = conns[:min(len(conns), MaxLayerLinks-int(currentCount))]
		if len(conns) == 0 {
			return
		}
		newCount := currentCount + uint32(len(conns))

		// Encode new values using current scheme and append
		newData := encodeValues(conns, currentScheme)
		layerData.setBytes(append(layerData.bytesWithCapacity(), newData...))
		layerData.packed = packSchemeAndCount(currentScheme, newCount)
		return
	}

	// Need to upgrade scheme - decode existing, merge, and re-encode
	existing := decodeValues(layerData.bytes(), currentScheme, unpackCount(layerData.packed))
	all := append(existing, conns...)

	scheme := determineOptimalScheme(all)
	all = all[:min(len(all), MaxLayerLinks)]
	layerData.packed = packSchemeAndCount(scheme, uint32(len(all)))
	layerData.setBytes(encodeValues(all, scheme))
}

func (c *Connections) Data() []byte {
	if c.Layers() == 0 {
		return []byte{0}
	}

	// Calculate total size
	totalSize := 1 // layer count
	for i := uint8(0); i < c.Layers(); i++ {
		totalSize += 2                   // packed scheme and count
		totalSize += 4                   // data length
		totalSize += int(c.layer(i).len) // data
	}

	data := make([]byte, totalSize)
	offset := 0

	data[offset] = c.Layers()
	offset++

	for i := uint8(0); i < c.Layers(); i++ {
		layer := c.layer(i)

		// Write packed scheme and count (2 bytes, little endian)
		data[offset] = byte(layer.packed)
		data[offset+1] = byte(layer.packed >> 8)
		offset += 2

		// Write data length (4 bytes, little endian)
		dataLen := uint32(layer.len)
		data[offset] = byte(dataLen)
		data[offset+1] = byte(dataLen >> 8)
		data[offset+2] = byte(dataLen >> 16)
		data[offset+3] = byte(dataLen >> 24)
		offset += 4

		// Write data
		copy(data[offset:], layer.bytes())
		offset += int(layer.len)
	}

	return data
}

func (c *Connections) LenAtLayer(layer uint8) int {
	if layer >= c.Layers() {
		return 0
	}
	return int(unpackCount(c.layer(layer).packed))
}

// emptyConnections is a shared empty slice to avoid nil returns
var emptyConnections = []uint64{}

func (c *Connections) GetLayer(layer uint8) []uint64 {
	if layer >= c.Layers() || c.layer(layer).packed == 0 {
		return emptyConnections
	}

	layerData := c.layer(layer)
	return decodeValues(layerData.bytes(), unpackScheme(layerData.packed), unpackCount(layerData.packed))
}

func (c *Connections) CopyLayer(conns []uint64, layer uint8) []uint64 {
	if layer >= c.Layers() || c.layer(layer).packed == 0 {
		return conns[:0]
	}

	layerData := c.layer(layer)
	count := int(unpackCount(layerData.packed))

	if cap(conns) < count {
		conns = make([]uint64, count)
	} else {
		conns = conns[:count]
	}

	decodeInto(layerData.bytes(), unpackScheme(layerData.packed), uint32(count), conns)
	return conns
}

func (c *Connections) Layers() uint8 {
	return c.layer0.extra[extraLayerCount]
}

func (c *Connections) IterateOnLayers(f func(layer uint8, conns []uint64)) {
	for layer := uint8(0); layer < c.Layers(); layer++ {
		conns := c.GetLayer(layer)
		f(layer, conns)
	}
}

func (c *Connections) GetAllLayers() [][]uint64 {
	result := make([][]uint64, c.Layers())
	for i := uint8(0); i < c.Layers(); i++ {
		result[i] = c.GetLayer(i)
	}
	return result
}

// LayerIterator provides iteration over connection layers
type LayerIterator struct {
	connections  *Connections
	currentLayer uint8
	maxLayers    uint8
}

func (c *Connections) Iterator() *LayerIterator {
	return &LayerIterator{
		connections:  c,
		currentLayer: 0,
		maxLayers:    c.Layers(),
	}
}

func (iter *LayerIterator) Next() bool {
	return iter.currentLayer < iter.maxLayers
}

func (iter *LayerIterator) Current() (uint8, []uint64) {
	if iter.currentLayer >= iter.maxLayers {
		return 0, nil
	}

	index := iter.currentLayer
	connections := iter.connections.GetLayer(index)
	iter.currentLayer++

	return index, connections
}

func (iter *LayerIterator) Reset() {
	iter.currentLayer = 0
}

// Element iterator for a specific layer
type LayerElementIterator struct {
	connections *Connections
	layer       uint8
	index       int
	maxIndex    int
	values      []uint64 // cached decoded values for performance
}

func (c *Connections) ElementIterator(layer uint8) *LayerElementIterator {
	maxIndex := 0
	var values []uint64

	if layer < c.Layers() && c.layer(layer).packed != 0 {
		maxIndex = int(unpackCount(c.layer(layer).packed))
		// Decode values once for the iterator's lifetime
		layerData := c.layer(layer)
		values = decodeValues(layerData.bytes(), unpackScheme(layerData.packed), uint32(maxIndex))
	}

	return &LayerElementIterator{
		connections: c,
		layer:       layer,
		index:       0,
		maxIndex:    maxIndex,
		values:      values,
	}
}

func (iter *LayerElementIterator) Next() bool {
	if iter.index >= iter.maxIndex {
		return false
	}
	iter.index++
	return true
}

func (iter *LayerElementIterator) Current() (index int, value uint64) {
	if iter.index <= 0 || iter.index > iter.maxIndex {
		return -1, 0
	}

	currentIndex := iter.index - 1
	value = iter.values[currentIndex]

	return currentIndex, value
}

func (iter *LayerElementIterator) Value() uint64 {
	_, value := iter.Current()
	return value
}

func (iter *LayerElementIterator) Index() int {
	return iter.index - 1
}

func (iter *LayerElementIterator) Reset() {
	iter.index = 0
}

func (iter *LayerElementIterator) HasElements() bool {
	return iter.maxIndex > 0
}

func (iter *LayerElementIterator) Count() int {
	return iter.maxIndex
}

func (c *Connections) ClearLayer(layer uint8) {
	if layer < c.Layers() {
		c.layer(layer).clear()
	}
}
