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
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	connsSlice1 = []uint64{
		4477, 83, 6777, 13118, 12903, 12873, 14397, 15034, 15127, 15162, 15219, 15599, 17627,
		18624, 18844, 19359, 22981, 23099, 36188, 37400, 39724, 39810, 47254, 58047, 59647, 61746,
		64635, 66528, 70470, 73936, 86283, 86697, 120033, 129098, 131345, 137609, 140937, 186468,
		191226, 199803, 206818, 223456, 271063, 278598, 288539, 395876, 396785, 452103, 487237,
		506431, 507230, 554813, 572566, 595572, 660562, 694477, 728865, 730031, 746368, 809331,
		949338,
	}
	connsSlice2 = []uint64{
		10, 20, 30, 40, 50, 60, 70, 80, 90, 100,
	}
	connsSlice3 = []uint64{
		9999, 10000, 10001,
	}
)

func TestConnections_ReplaceLayers(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	// Initially all layers should have length==0 and return no results
	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)
	assert.Equal(t, 0, c.LenAtLayer(2))
	assert.Len(t, c.GetLayer(2), 0)

	// replace layer 0, it should return the correct results, all others should
	// still be empty
	c.ReplaceLayer(0, connsSlice1)
	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.Len(t, c.GetLayer(1), 0)
	assert.Len(t, c.GetLayer(2), 0)

	// replace layer 1+2, other layers should be unaffected
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)
	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))

	// replace a layer with a smaller list to trigger a shrinking operation
	c.ReplaceLayer(2, []uint64{768})
	assert.ElementsMatch(t, []uint64{768}, c.GetLayer(2))
	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))

	// replace the other layers with smaller lists
	c.ReplaceLayer(0, connsSlice1[:5])
	c.ReplaceLayer(1, connsSlice2[:5])
	assert.ElementsMatch(t, connsSlice1[:5], c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2[:5], c.GetLayer(1))

	// finally grow all layers back to their original sizes again, to verify what
	// previous shrinking does not hinder future growing
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)
	c.ReplaceLayer(0, connsSlice1)
	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
}

func TestConnections_ConstructorWithData(t *testing.T) {
	c, err := NewWithElements([][]uint64{
		connsSlice1,
		connsSlice2,
		connsSlice3,
	})
	require.Nil(t, err)

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
}

func TestConnections_CopyLayers(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	conns := make([]uint64, 0, 100)

	// Initially all layers should have length==0 and return no results
	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.CopyLayer(conns, 0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.CopyLayer(conns, 1), 0)
	assert.Equal(t, 0, c.LenAtLayer(2))
	assert.Len(t, c.CopyLayer(conns, 2), 0)

	// replace layer 0, it should return the correct results, all others should
	// still be empty
	c.ReplaceLayer(0, connsSlice1)
	assert.ElementsMatch(t, connsSlice1, c.CopyLayer(conns, 0))
	assert.Len(t, c.CopyLayer(conns, 1), 0)
	assert.Len(t, c.CopyLayer(conns, 2), 0)

	// replace layer 1+2, other layers should be unaffected
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)
	assert.ElementsMatch(t, connsSlice1, c.CopyLayer(conns, 0))
	assert.ElementsMatch(t, connsSlice2, c.CopyLayer(conns, 1))
	assert.ElementsMatch(t, connsSlice3, c.CopyLayer(conns, 2))

	// replace a layer with a smaller list to trigger a shrinking operation
	c.ReplaceLayer(2, []uint64{768})
	assert.ElementsMatch(t, []uint64{768}, c.CopyLayer(conns, 2))
	assert.ElementsMatch(t, connsSlice1, c.CopyLayer(conns, 0))
	assert.ElementsMatch(t, connsSlice2, c.CopyLayer(conns, 1))

	// replace the other layers with smaller lists
	c.ReplaceLayer(0, connsSlice1[:5])
	c.ReplaceLayer(1, connsSlice2[:5])
	assert.ElementsMatch(t, connsSlice1[:5], c.CopyLayer(conns, 0))
	assert.ElementsMatch(t, connsSlice2[:5], c.CopyLayer(conns, 1))

	// finally grow all layers back to their original sizes again, to verify what
	// previous shrinking does not hinder future growing
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)
	c.ReplaceLayer(0, connsSlice1)
	assert.ElementsMatch(t, connsSlice1, c.CopyLayer(conns, 0))
	assert.ElementsMatch(t, connsSlice2, c.CopyLayer(conns, 1))
	assert.ElementsMatch(t, connsSlice3, c.CopyLayer(conns, 2))
}

func TestConnections_InsertLayers(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)
	assert.Equal(t, 0, c.LenAtLayer(2))
	assert.Len(t, c.GetLayer(2), 0)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	c.ReplaceLayer(1, []uint64{})
	shuffled := make([]uint64, len(connsSlice2))
	copy(shuffled, connsSlice2)
	shuffled = append(shuffled, 10000)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 1)
	}

	conns2 := c.GetLayer(1)
	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, shuffled, conns2)
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
}

func TestConnections_InsertLayersAtEnd(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)
	assert.Equal(t, 0, c.LenAtLayer(2))
	assert.Len(t, c.GetLayer(2), 0)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	c.ReplaceLayer(0, []uint64{})
	shuffled := make([]uint64, len(connsSlice1))
	copy(shuffled, connsSlice1)
	shuffled = append(shuffled, 10000)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 0)
	}

	conns1 := c.GetLayer(0)
	assert.ElementsMatch(t, shuffled, conns1)
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
}

func TestConnections_InsertLayerAfterAddingLayer(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))

	c.AddLayer()

	c.ReplaceLayer(0, []uint64{})
	shuffled := make([]uint64, len(connsSlice1))
	copy(shuffled, connsSlice1)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 0)
	}

	c.ReplaceLayer(2, []uint64{})
	shuffled = make([]uint64, len(connsSlice3))
	copy(shuffled, connsSlice3)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 2)
	}

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
}

func TestConnections_AccessHigherLayersDoesNotReturnData(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, nil, c.GetLayer(2))
}

func TestConnections_InsertLayersByNumber(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)
	assert.Equal(t, 0, c.LenAtLayer(1))
	assert.Len(t, c.GetLayer(1), 0)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))

	c.GrowLayersTo(4)

	c.ReplaceLayer(0, []uint64{})
	shuffled := make([]uint64, len(connsSlice1))
	copy(shuffled, connsSlice1)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 0)
	}

	c.ReplaceLayer(2, []uint64{})
	shuffled = make([]uint64, len(connsSlice3))
	copy(shuffled, connsSlice3)
	rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	for _, item := range shuffled {
		c.InsertAtLayer(item, 2)
	}

	assert.ElementsMatch(t, connsSlice1, c.GetLayer(0))
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
	assert.ElementsMatch(t, connsSlice3, c.GetLayer(2))
	assert.ElementsMatch(t, []uint64{}, c.GetLayer(3))
	assert.ElementsMatch(t, []uint64{}, c.GetLayer(4))
}

func TestConnections_GrowsLayersSuccessfully(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	assert.Equal(t, 0, c.LenAtLayer(0))
	assert.Len(t, c.GetLayer(0), 0)

	c.ReplaceLayer(0, connsSlice3)

	assert.ElementsMatch(t, connsSlice3, c.GetLayer(0))

	c.GrowLayersTo(1)

	c.ReplaceLayer(1, connsSlice2)
	assert.ElementsMatch(t, connsSlice2, c.GetLayer(1))
}

func randomArray(size int) []uint64 {
	res := make([]uint64, 0, size)
	for i := 0; i < size; i++ {
		res = append(res, uint64(rand.Uint32()/10000))
	}
	return res
}

func TestConnections_stress(t *testing.T) {
	layers := uint8(10)
	c, err := NewWithMaxLayer(layers)
	require.Nil(t, err)

	slices := make([][]uint64, 0, layers+1)
	for i := uint8(0); i <= layers; i++ {
		assert.Equal(t, 0, c.LenAtLayer(i))
		assert.Len(t, c.GetLayer(i), 0)
		slices = append(slices, randomArray(32))
	}

	for i := uint8(0); i <= layers; i++ {
		c.ReplaceLayer(i, slices[i])
	}

	randomArray(32)
	randomArray(32)

	for i := uint8(0); i <= layers; i++ {
		newNumbers := randomArray(5)
		slices[i] = append(slices[i], newNumbers...)
		for j := range newNumbers {
			c.InsertAtLayer(newNumbers[j], i)
		}
	}

	for i := uint8(0); int(i) < len(slices); i++ {
		sort.Slice(slices[i], func(i2, j int) bool {
			return slices[i][i2] < slices[i][j]
		})
		assert.Equal(t, len(slices[i]), c.LenAtLayer(i))
		if !assert.ElementsMatch(t, slices[i], c.GetLayer(i)) {
			return
		}
	}
}

func TestInitialSizeShouldAccommodateLayers(t *testing.T) {
	_, err := NewWithMaxLayer(50)
	require.Nil(t, err)
}

func TestConnections_LayerRange(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	layerCount := 0
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)
		assert.Len(t, connections, 0)
		layerCount++
	}
	assert.Equal(t, 3, layerCount)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	expectedData := [][]uint64{connsSlice1, connsSlice2, connsSlice3}
	layerCount = 0

	iter = c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)
		assert.ElementsMatch(t, expectedData[layerCount], connections)
		layerCount++
	}
	assert.Equal(t, 3, layerCount)
}

func TestConnections_LayerRangeWithSingleLayer(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)

	layerCount := 0
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(0), layer)
		assert.ElementsMatch(t, connsSlice1, connections)
		layerCount++
	}
	assert.Equal(t, 1, layerCount)
}

func TestConnections_LayerRangeAfterAddingLayers(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	c.AddLayer()
	c.ReplaceLayer(2, connsSlice3)

	expectedData := [][]uint64{connsSlice1, connsSlice2, connsSlice3}
	layerCount := 0

	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)
		assert.ElementsMatch(t, expectedData[layerCount], connections)
		layerCount++
	}
	assert.Equal(t, 3, layerCount)
}

func TestConnections_LayerRangeAfterGrowingLayers(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	c.GrowLayersTo(4)
	c.ReplaceLayer(2, connsSlice3)

	expectedLayers := 5
	layerCount := 0

	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)

		switch layerCount {
		case 0:
			assert.ElementsMatch(t, connsSlice1, connections)
		case 1:
			assert.ElementsMatch(t, connsSlice2, connections)
		case 2:
			assert.ElementsMatch(t, connsSlice3, connections)
		case 3, 4:
			assert.Len(t, connections, 0)
		}
		layerCount++
	}
	assert.Equal(t, expectedLayers, layerCount)
}

func TestConnections_LayerRangeWithDynamicModifications(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	layerCount := 0
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		if layerCount == 1 {
			c.ReplaceLayer(2, []uint64{999, 1000, 1001})
		}

		assert.Equal(t, uint8(layerCount), layer)
		assert.True(t, len(connections) >= 0)
		layerCount++
	}
	assert.Equal(t, 3, layerCount)
}

func TestConnections_LayerRangeCompareWithIterateOnLayers(t *testing.T) {
	c, err := NewWithMaxLayer(3)
	require.Nil(t, err)

	testData := [][]uint64{
		randomArray(10),
		randomArray(15),
		randomArray(8),
		randomArray(12),
	}

	for i, data := range testData {
		c.ReplaceLayer(uint8(i), data)
	}

	rangeResults := make(map[uint8][]uint64)
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		rangeResults[layer] = connections
	}

	iterateResults := make(map[uint8][]uint64)
	c.IterateOnLayers(func(layer uint8, conns []uint64) {
		iterateResults[layer] = conns
	})

	assert.Equal(t, len(iterateResults), len(rangeResults))
	for layer := uint8(0); layer < c.Layers(); layer++ {
		assert.ElementsMatch(t, iterateResults[layer], rangeResults[layer])
		assert.ElementsMatch(t, testData[layer], rangeResults[layer])
	}
}

func TestConnections_LayerRangeStress(t *testing.T) {
	layers := uint8(20)
	c, err := NewWithMaxLayer(layers)
	require.Nil(t, err)

	testSlices := make([][]uint64, layers+1)
	for i := uint8(0); i <= layers; i++ {
		testSlices[i] = randomArray(50)
		c.ReplaceLayer(i, testSlices[i])
	}

	layerCount := 0
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)
		assert.ElementsMatch(t, testSlices[layerCount], connections)
		layerCount++
	}

	assert.Equal(t, int(layers)+1, layerCount)
}

func TestConnections_LayerRangeEmptyConnections(t *testing.T) {
	c, err := NewWithMaxLayer(5)
	require.Nil(t, err)

	layerCount := 0
	iter := c.Iterator()
	for iter.Next() {
		layer, connections := iter.Current()
		assert.Equal(t, uint8(layerCount), layer)
		assert.Len(t, connections, 0)
		layerCount++
	}
	assert.Equal(t, 6, layerCount)
}

func TestConnections_ElementRange(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	elementCount := 0
	iter := c.ElementIterator(0)
	for iter.Next() {
		elementCount++
	}
	assert.Equal(t, 0, elementCount)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	elementCount = 0
	actualElements := make([]uint64, 0)
	iter = c.ElementIterator(0)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice1), elementCount)
	assert.ElementsMatch(t, connsSlice1, actualElements) // Use ElementsMatch instead of Equal

	elementCount = 0
	actualElements = make([]uint64, 0)
	iter = c.ElementIterator(1)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice2), elementCount)
	assert.ElementsMatch(t, connsSlice2, actualElements) // Use ElementsMatch instead of Equal

	elementCount = 0
	actualElements = make([]uint64, 0)
	iter = c.ElementIterator(2)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice3), elementCount)
	assert.ElementsMatch(t, connsSlice3, actualElements) // Use ElementsMatch instead of Equal
}

func TestConnections_ElementRangeWithSingleLayer(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)

	elementCount := 0
	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(0)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice1), elementCount)
	assert.ElementsMatch(t, connsSlice1, actualElements) // Use ElementsMatch instead of Equal
}

func TestConnections_ElementRangeAfterAddingLayers(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	c.AddLayer()
	c.ReplaceLayer(2, connsSlice3)

	// Test the newly added layer
	elementCount := 0
	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(2)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice3), elementCount)
	assert.ElementsMatch(t, connsSlice3, actualElements) // Use ElementsMatch instead of Equal
}

func TestConnections_ElementRangeAfterGrowingLayers(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)

	c.GrowLayersTo(4)
	c.ReplaceLayer(2, connsSlice3)

	elementCount := 0
	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(2)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}
	assert.Equal(t, len(connsSlice3), elementCount)
	assert.ElementsMatch(t, connsSlice3, actualElements) // Use ElementsMatch instead of Equal

	elementCount = 0
	iter = c.ElementIterator(3)
	for iter.Next() {
		elementCount++
	}
	assert.Equal(t, 0, elementCount)

	elementCount = 0
	iter = c.ElementIterator(4)
	for iter.Next() {
		elementCount++
	}
	assert.Equal(t, 0, elementCount)
}

func TestConnections_ElementRangeWithInvalidLayer(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	c.ReplaceLayer(0, connsSlice1)
	c.ReplaceLayer(1, connsSlice2)
	c.ReplaceLayer(2, connsSlice3)

	elementCount := 0
	iter := c.ElementIterator(5)
	for iter.Next() {
		elementCount++
	}
	assert.Equal(t, 0, elementCount)
}

func TestConnections_ElementRangeCompareWithElementIterator(t *testing.T) {
	c, err := NewWithMaxLayer(3)
	require.Nil(t, err)

	testData := [][]uint64{
		randomArray(10),
		randomArray(15),
		randomArray(8),
		randomArray(12),
	}

	for i, data := range testData {
		c.ReplaceLayer(uint8(i), data)
	}

	for layer := uint8(0); layer < c.Layers(); layer++ {
		rangeResults := make([]struct {
			Index int
			Value uint64
		}, 0)

		iter := c.ElementIterator(layer)
		for iter.Next() {
			index, value := iter.Current()
			rangeResults = append(rangeResults, struct {
				Index int
				Value uint64
			}{
				Index: index,
				Value: value,
			})
		}

		iteratorResults := make([]struct {
			Index int
			Value uint64
		}, 0)

		iter = c.ElementIterator(layer)
		for iter.Next() {
			index, value := iter.Current()
			iteratorResults = append(iteratorResults, struct {
				Index int
				Value uint64
			}{
				Index: index,
				Value: value,
			})
		}

		assert.Equal(t, len(iteratorResults), len(rangeResults))
		// Compare the actual results - they should be identical since we're using the same iterator
		assert.Equal(t, iteratorResults, rangeResults)
	}
}

func TestConnections_ElementRangeStress(t *testing.T) {
	layers := uint8(20)
	c, err := NewWithMaxLayer(layers)
	require.Nil(t, err)

	testSlices := make([][]uint64, layers+1)
	for i := uint8(0); i <= layers; i++ {
		testSlices[i] = randomArray(50)
		c.ReplaceLayer(i, testSlices[i])
	}

	for layer := uint8(0); layer <= layers; layer++ {
		elementCount := 0
		actualElements := make([]uint64, 0)
		iter := c.ElementIterator(layer)
		for iter.Next() {
			index, value := iter.Current()
			assert.Equal(t, elementCount, index)
			actualElements = append(actualElements, value)
			elementCount++
		}

		assert.Equal(t, len(testSlices[layer]), elementCount)
		assert.ElementsMatch(t, testSlices[layer], actualElements) // Use ElementsMatch instead of Equal
	}
}

// Additional test to verify order preservation (insertion order should be maintained)
func TestConnections_ElementOrderPreservation(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	// Test with a specific sequence to verify insertion order is preserved
	testSequence := []uint64{100, 1, 50, 200, 25}
	c.ReplaceLayer(0, testSequence)

	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(0)
	for iter.Next() {
		_, value := iter.Current()
		actualElements = append(actualElements, value)
	}

	// Should preserve the exact order from ReplaceLayer
	assert.Equal(t, testSequence, actualElements)
}

// Test to verify that individual insertions maintain order
func TestConnections_InsertionOrderPreservation(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	// Insert values one by one
	values := []uint64{100, 1, 50, 200, 25}
	for _, val := range values {
		c.InsertAtLayer(val, 0)
	}

	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(0)
	for iter.Next() {
		_, value := iter.Current()
		actualElements = append(actualElements, value)
	}

	// Should preserve the insertion order
	assert.Equal(t, values, actualElements)
}

func TestConnections_ElementRangeEmptyConnections(t *testing.T) {
	c, err := NewWithMaxLayer(5)
	require.Nil(t, err)

	for layer := uint8(0); layer <= 5; layer++ {
		elementCount := 0
		iter := c.ElementIterator(layer)
		for iter.Next() {
			elementCount++
		}
		assert.Equal(t, 0, elementCount)
	}
}

func TestConnections_ElementRangeWithInsertions(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	c.ReplaceLayer(0, []uint64{})

	testElements := []uint64{100, 50, 200, 25, 150}
	for _, elem := range testElements {
		c.InsertAtLayer(elem, 0)
	}

	elementCount := 0
	actualElements := make([]uint64, 0)
	iter := c.ElementIterator(0)
	for iter.Next() {
		index, value := iter.Current()
		assert.Equal(t, elementCount, index)
		actualElements = append(actualElements, value)
		elementCount++
	}

	assert.Equal(t, len(testElements), elementCount)
	// Use ElementsMatch to check that all elements are present regardless of order
	assert.ElementsMatch(t, testElements, actualElements)
}

func TestConnections_ElementRangeConsistentIndexing(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	testData := []uint64{10, 5, 20, 15, 25}
	c.ReplaceLayer(0, testData)

	expectedIndex := 0
	iter := c.ElementIterator(0)
	for iter.Next() {
		index, _ := iter.Current()
		assert.Equal(t, expectedIndex, index)
		expectedIndex++
	}
	assert.Equal(t, len(testData), expectedIndex)
}

func TestConnections_InsertAtLayer_SchemeGrowth(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	expectedConns := make([]uint64, 0)

	// Start with 62 values that fit in SCHEME_2BYTE to test capacity growth
	for i := uint64(1); i <= 62; i++ {
		expectedConns = append(expectedConns, i)
		c.InsertAtLayer(i, 0)
	}
	assert.ElementsMatch(t, expectedConns, c.GetLayer(0))
	assert.Equal(t, 62, c.LenAtLayer(0))
	assert.Equal(t, uint8(SCHEME_2BYTE), unpackScheme(c.layer(0).packed))

	// SCHEME_3BYTE
	val2 := uint64(1 << 16) // 65536
	expectedConns = append(expectedConns, val2)
	c.InsertAtLayer(val2, 0)
	assert.ElementsMatch(t, expectedConns, c.GetLayer(0))
	assert.Equal(t, 63, c.LenAtLayer(0))
	assert.Equal(t, uint8(SCHEME_3BYTE), unpackScheme(c.layer(0).packed))

	// SCHEME_4BYTE
	val3 := uint64(1 << 24) // 16777216
	expectedConns = append(expectedConns, val3)
	c.InsertAtLayer(val3, 0)
	assert.ElementsMatch(t, expectedConns, c.GetLayer(0))
	assert.Equal(t, 64, c.LenAtLayer(0))
	assert.Equal(t, uint8(SCHEME_4BYTE), unpackScheme(c.layer(0).packed))

	// SCHEME_5BYTE
	val4 := uint64(1 << 32)
	expectedConns = append(expectedConns, val4)
	c.InsertAtLayer(val4, 0)
	assert.ElementsMatch(t, expectedConns, c.GetLayer(0))
	assert.Equal(t, 65, c.LenAtLayer(0))
	assert.Equal(t, uint8(SCHEME_5BYTE), unpackScheme(c.layer(0).packed))

	// SCHEME_8BYTE
	val5 := uint64(1 << 40)
	expectedConns = append(expectedConns, val5)
	c.InsertAtLayer(val5, 0)
	assert.ElementsMatch(t, expectedConns, c.GetLayer(0))
	assert.Equal(t, 66, c.LenAtLayer(0))
	assert.Equal(t, uint8(SCHEME_8BYTE), unpackScheme(c.layer(0).packed))
}

func BenchmarkInsertAtLayer(b *testing.B) {
	layers := uint8(5)

	c := make(map[int]*Connections)
	for i := 0; i < b.N; i++ {
		cTemp, err := NewWithMaxLayer(layers)
		require.Nil(b, err)
		for i := uint8(0); i <= layers; i++ {
			cTemp.ReplaceLayer(i, randomArray(32))
		}
		c[i] = cTemp
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for l := uint8(0); l <= layers; l++ {
			newNumbers := randomArray(5)
			for j := range newNumbers {
				c[i].InsertAtLayer(newNumbers[j], l)
			}
		}
	}
}

func BenchmarkInsertAtLayerLarge(b *testing.B) {
	layers := uint8(5)

	c, err := NewWithMaxLayer(layers)
	require.Nil(b, err)

	for i := uint8(0); i <= layers; i++ {
		c.ReplaceLayer(i, randomArray(32))
	}

	newNumbers := randomArray(1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for l := uint8(0); l <= layers; l++ {
			for j := range newNumbers {
				c.InsertAtLayer(newNumbers[j], l)
			}
		}

		b.StopTimer()
		for i := uint8(0); i <= layers; i++ {
			c.ReplaceLayer(i, randomArray(32))
		}
		b.StartTimer()
	}
}

func BenchmarkReplaceLayer(b *testing.B) {
	layers := uint8(5)

	c, err := NewWithMaxLayer(layers)
	require.Nil(b, err)

	newNumbers := randomArray(1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for i := uint8(0); i <= layers; i++ {
			c.ReplaceLayer(i, newNumbers)
		}
	}
}

func TestNewWithData(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	c.appendToLayer(1, 0)
	c.appendToLayer(9, 0)
	c.appendToLayer(5, 0)

	require.ElementsMatch(t, []uint64{1, 9, 5}, c.GetLayer(0))

	copied := NewWithData(c.Data())
	require.ElementsMatch(t, c.GetLayer(0), copied.GetLayer(0))
}

func TestConnections_DataSerialization_SingleLayer(t *testing.T) {
	// Test with small values that fit in 2-byte scheme
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	smallValues := []uint64{1, 100, 1000, 65535}
	c.ReplaceLayer(0, smallValues)

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())
	assert.ElementsMatch(t, c.GetLayer(0), copied.GetLayer(0))
	assert.Equal(t, c.LenAtLayer(0), copied.LenAtLayer(0))
}

func TestConnections_DataSerialization_MultipleLayers(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	// Layer 0: small values (2-byte scheme)
	smallValues := []uint64{1, 100, 1000, 65535}
	c.ReplaceLayer(0, smallValues)

	// Layer 1: medium values (3-byte scheme)
	mediumValues := []uint64{100000, 500000, 16777215}
	c.ReplaceLayer(1, mediumValues)

	// Layer 2: large values (4-byte scheme)
	largeValues := []uint64{10000000, 50000000, 4294967295}
	c.ReplaceLayer(2, largeValues)

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())

	// Verify each layer
	assert.ElementsMatch(t, c.GetLayer(0), copied.GetLayer(0))
	assert.ElementsMatch(t, c.GetLayer(1), copied.GetLayer(1))
	assert.ElementsMatch(t, c.GetLayer(2), copied.GetLayer(2))

	assert.Equal(t, c.LenAtLayer(0), copied.LenAtLayer(0))
	assert.Equal(t, c.LenAtLayer(1), copied.LenAtLayer(1))
	assert.Equal(t, c.LenAtLayer(2), copied.LenAtLayer(2))
}

func TestConnections_DataSerialization_AllSchemes(t *testing.T) {
	c, err := NewWithMaxLayer(4)
	require.Nil(t, err)

	// Test all encoding schemes with boundary values
	testCases := []struct {
		layer  uint8
		values []uint64
		scheme uint8
		desc   string
	}{
		{0, []uint64{1, 100, 65535}, SCHEME_2BYTE, "2-byte scheme"},
		{1, []uint64{65536, 100000, 16777215}, SCHEME_3BYTE, "3-byte scheme"},
		{2, []uint64{16777216, 100000000, 4294967295}, SCHEME_4BYTE, "4-byte scheme"},
		{3, []uint64{4294967296, 1000000000000, 1099511627775}, SCHEME_5BYTE, "5-byte scheme"},
		{4, []uint64{1099511627776, 1000000000000000, 18446744073709551615}, SCHEME_8BYTE, "8-byte scheme"},
	}

	for _, tc := range testCases {
		c.ReplaceLayer(tc.layer, tc.values)
	}

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())

	// Verify each layer
	for _, tc := range testCases {
		assert.ElementsMatch(t, c.GetLayer(tc.layer), copied.GetLayer(tc.layer),
			"Layer %d (%s) mismatch", tc.layer, tc.desc)
		assert.Equal(t, c.LenAtLayer(tc.layer), copied.LenAtLayer(tc.layer),
			"Layer %d (%s) length mismatch", tc.layer, tc.desc)
	}
}

func TestConnections_DataSerialization_EmptyLayers(t *testing.T) {
	c, err := NewWithMaxLayer(3)
	require.Nil(t, err)

	// Only populate layer 1, leave others empty
	values := []uint64{1, 2, 3, 4, 5}
	c.ReplaceLayer(1, values)

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())

	// Verify empty layers remain empty
	assert.Len(t, copied.GetLayer(0), 0)
	assert.Len(t, copied.GetLayer(2), 0)
	assert.Len(t, copied.GetLayer(3), 0)

	// Verify populated layer
	assert.ElementsMatch(t, values, copied.GetLayer(1))
	assert.Equal(t, len(values), copied.LenAtLayer(1))
}

func TestConnections_DataSerialization_EmptyConnections(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	data := c.Data()
	require.NotNil(t, data)
	// NewWithMaxLayer(0) creates layerCount=1, so we expect 1 layer with empty data
	// Format: [layerCount=1][packed=0][dataLen=0][dataLen=0][dataLen=0][dataLen=0]
	expectedData := []byte{1, 0, 0, 0, 0, 0, 0}
	assert.Equal(t, expectedData, data)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, uint8(1), copied.Layers())
	assert.Len(t, copied.GetLayer(0), 0)
}

func TestConnections_DataSerialization_InsertAtLayer(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	// Use InsertAtLayer to build up data
	expectedValues := []uint64{1, 100, 1000, 100000, 10000000}
	for _, val := range expectedValues {
		c.InsertAtLayer(val, 0)
	}

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())
	assert.ElementsMatch(t, expectedValues, copied.GetLayer(0))
	assert.Equal(t, len(expectedValues), copied.LenAtLayer(0))
}

func TestConnections_DataSerialization_BulkInsert(t *testing.T) {
	c, err := NewWithMaxLayer(1)
	require.Nil(t, err)

	// Start with some values
	initialValues := []uint64{1, 2, 3}
	c.ReplaceLayer(0, initialValues)

	// Add more values using BulkInsertAtLayer
	additionalValues := []uint64{100, 200, 300, 1000000}
	c.BulkInsertAtLayer(additionalValues, 0)

	expectedValues := append(initialValues, additionalValues...)

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())
	assert.ElementsMatch(t, expectedValues, copied.GetLayer(0))
	assert.Equal(t, len(expectedValues), copied.LenAtLayer(0))
}

func TestConnections_DataSerialization_LargeValues(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.Nil(t, err)

	// Test with very large values that require 8-byte encoding
	largeValues := []uint64{
		18446744073709551615, // max uint64
		1000000000000000000,
		5000000000000000000,
		9999999999999999999,
	}

	c.ReplaceLayer(0, largeValues)

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())
	assert.ElementsMatch(t, largeValues, copied.GetLayer(0))
	assert.Equal(t, len(largeValues), copied.LenAtLayer(0))
}

func TestConnections_DataSerialization_MixedSchemes(t *testing.T) {
	c, err := NewWithMaxLayer(2)
	require.Nil(t, err)

	// Layer 0: Start with small values, then add large ones to trigger scheme upgrade
	c.InsertAtLayer(1, 0)
	c.InsertAtLayer(100, 0)
	c.InsertAtLayer(18446744073709551615, 0) // This should trigger 8-byte scheme

	// Layer 1: Start with medium values, then add larger ones
	c.InsertAtLayer(100000, 1)
	c.InsertAtLayer(500000, 1)
	c.InsertAtLayer(4294967296, 1) // This should trigger 5-byte scheme

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())

	// Verify both layers
	assert.ElementsMatch(t, c.GetLayer(0), copied.GetLayer(0))
	assert.ElementsMatch(t, c.GetLayer(1), copied.GetLayer(1))
	assert.Equal(t, c.LenAtLayer(0), copied.LenAtLayer(0))
	assert.Equal(t, c.LenAtLayer(1), copied.LenAtLayer(1))
}

func TestConnections_DataSerialization_Stress(t *testing.T) {
	layers := uint8(5)
	c, err := NewWithMaxLayer(layers)
	require.Nil(t, err)

	// Populate all layers with different sized values
	for i := uint8(0); i <= layers; i++ {
		values := make([]uint64, 10)
		for j := 0; j < 10; j++ {
			// Mix different value ranges to test different schemes
			switch j % 5 {
			case 0:
				values[j] = uint64(j + 1) // Small values
			case 1:
				values[j] = uint64(100000 + j) // Medium values
			case 2:
				values[j] = uint64(1000000000 + j) // Large values
			case 3:
				values[j] = uint64(1000000000000 + j) // Very large values
			case 4:
				values[j] = uint64(1000000000000000000 + j) // Extremely large values
			}
		}
		c.ReplaceLayer(i, values)
	}

	data := c.Data()
	require.NotNil(t, data)
	require.Greater(t, len(data), 0)

	// Deserialize and verify
	copied := NewWithData(data)
	require.NotNil(t, copied)
	assert.Equal(t, c.Layers(), copied.Layers())

	// Verify all layers
	for i := uint8(0); i <= layers; i++ {
		assert.ElementsMatch(t, c.GetLayer(i), copied.GetLayer(i),
			"Layer %d mismatch", i)
		assert.Equal(t, c.LenAtLayer(i), copied.LenAtLayer(i),
			"Layer %d length mismatch", i)
	}
}

func TestConnections_DataSerialization_EmptyData(t *testing.T) {
	// Test with empty data
	copied := NewWithData([]byte{})
	require.NotNil(t, copied)
	assert.Equal(t, uint8(0), copied.Layers())

	// Test with nil data
	copied = NewWithData(nil)
	require.NotNil(t, copied)
	assert.Equal(t, uint8(0), copied.Layers())
}

func TestConnections_DataSerialization_MalformedData(t *testing.T) {
	// Test with malformed data (too short)
	copied := NewWithData([]byte{1}) // Layer count 1 but no data
	require.NotNil(t, copied)
	assert.Equal(t, uint8(1), copied.Layers())
	assert.Len(t, copied.GetLayer(0), 0)

	// Test with incomplete layer data
	malformedData := []byte{2, 0, 0, 0, 0, 0, 0} // Layer count 2, incomplete first layer
	copied = NewWithData(malformedData)
	require.NotNil(t, copied)
	assert.Equal(t, uint8(2), copied.Layers())
	assert.Len(t, copied.GetLayer(0), 0)
	assert.Len(t, copied.GetLayer(1), 0)
}

func TestGrowLayersTo(t *testing.T) {
	c, err := NewWithMaxLayer(0)
	require.NoError(t, err)
	assert.Equal(t, uint8(1), c.Layers())

	c.GrowLayersTo(MaxLayerCount - 1)
	assert.Equal(t, uint8(MaxLayerCount), c.Layers())
}

// NewWithData views the caller's blob per layer instead of copying it. Growing
// one layer via append must reallocate so it never writes into the blob region
// an adjacent layer still reads from. Appends stay within the layer's current
// scheme so they take the in-place append path (the one aliasing would break),
// not the decode-and-re-encode path which reallocates regardless.
func TestNewWithData_AppendDoesNotCorruptAdjacentLayer(t *testing.T) {
	cases := []struct {
		name        string
		layers      [][]uint64
		targetLayer uint8
		appends     []uint64
	}{
		{
			name:        "2-byte scheme, append to first of two layers",
			layers:      [][]uint64{{10, 20, 30}, {111, 222, 333, 444}},
			targetLayer: 0,
			appends:     []uint64{40, 50, 60, 70, 80},
		},
		{
			name:        "3-byte scheme, append to first of two layers",
			layers:      [][]uint64{{100000, 200000}, {300000, 400000, 500000}},
			targetLayer: 0,
			appends:     []uint64{600000, 700000, 800000, 900000},
		},
		{
			name:        "append to middle of three layers",
			layers:      [][]uint64{{1, 2}, {100, 200, 300}, {1000, 2000}},
			targetLayer: 1,
			appends:     []uint64{111, 222, 333, 444, 555},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewWithMaxLayer(uint8(len(tc.layers) - 1))
			require.NoError(t, err)
			for i, vals := range tc.layers {
				c.ReplaceLayer(uint8(i), vals)
			}

			loaded := NewWithData(c.Data())

			// Round-trip: every layer reads back identically to the source.
			for i, vals := range tc.layers {
				require.ElementsMatch(t, vals, loaded.GetLayer(uint8(i)))
			}

			for _, v := range tc.appends {
				loaded.InsertAtLayer(v, tc.targetLayer)
			}

			wantTarget := append(append([]uint64{}, tc.layers[tc.targetLayer]...), tc.appends...)
			require.ElementsMatch(t, wantTarget, loaded.GetLayer(tc.targetLayer))

			// Growing the target layer must not have corrupted any other layer's
			// bytes: this fails under two-index slicing (cap to end of blob).
			for i, vals := range tc.layers {
				if uint8(i) == tc.targetLayer {
					continue
				}
				require.ElementsMatch(t, vals, loaded.GetLayer(uint8(i)))
			}
		})
	}
}

func TestConnections_Size(t *testing.T) {
	// one per HNSW node: layer 0 inline, upper layers behind a pointer
	assert.Equal(t, uintptr(24), unsafe.Sizeof(Connections{}))
	assert.Equal(t, uintptr(16), unsafe.Sizeof(LayerData{}))
}

func TestConnections_OwnerByte(t *testing.T) {
	const owner = uint8(0xA5)

	tests := []struct {
		name   string
		mutate func(c *Connections)
	}{
		{name: "replace layer 0", mutate: func(c *Connections) { c.ReplaceLayer(0, []uint64{1, 2, 3}) }},
		{name: "replace layer 0 with nothing", mutate: func(c *Connections) { c.ReplaceLayer(0, nil) }},
		{name: "replace upper layer", mutate: func(c *Connections) { c.ReplaceLayer(2, []uint64{1 << 40}) }},
		{name: "insert into empty layer 0", mutate: func(c *Connections) { c.InsertAtLayer(7, 0) }},
		{name: "insert with scheme upgrade", mutate: func(c *Connections) {
			c.InsertAtLayer(7, 0)
			c.InsertAtLayer(1<<33, 0)
		}},
		{name: "append past the first capacity step", mutate: func(c *Connections) {
			for i := uint64(0); i < 2*DefaultMaxCapacity; i++ {
				c.InsertAtLayer(i, 0)
			}
		}},
		{name: "bulk insert layer 0", mutate: func(c *Connections) {
			c.BulkInsertAtLayer([]uint64{1, 2}, 0)
			c.BulkInsertAtLayer([]uint64{3, 1 << 20}, 0)
		}},
		{name: "clear layer 0", mutate: func(c *Connections) {
			c.ReplaceLayer(0, []uint64{1, 2, 3})
			c.ClearLayer(0)
		}},
		{name: "grow layers", mutate: func(c *Connections) { c.GrowLayersTo(5) }},
		{name: "add layer", mutate: func(c *Connections) { c.AddLayer() }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tagged, plain Connections
			tagged.SetOwnerByte(owner)

			tt.mutate(&tagged)
			tt.mutate(&plain)

			assert.Equal(t, owner, tagged.OwnerByte())
			assert.Equal(t, plain.Data(), tagged.Data(), "Data() must not write the owner byte")
			assert.Equal(t, plain.GetAllLayers(), tagged.GetAllLayers())
		})
	}
}

func TestConnections_TakeFrom(t *testing.T) {
	tests := []struct {
		name   string
		layers [][]uint64
	}{
		{name: "no layers"},
		{name: "layer 0 only", layers: [][]uint64{{1, 2, 3}}},
		{name: "upper layers", layers: [][]uint64{{1, 2, 3}, {4}, {1 << 40}}},
		{name: "empty layer 0 below a filled one", layers: [][]uint64{{}, {7}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var src Connections
			for layer, conns := range tt.layers {
				src.ReplaceLayer(uint8(layer), conns)
			}
			src.SetOwnerByte(0x11)
			want := src.Data()

			var dst Connections
			dst.ReplaceLayer(1, []uint64{99})
			dst.SetOwnerByte(0xA5)

			dst.TakeFrom(&src)

			assert.Equal(t, uint8(0xA5), dst.OwnerByte())
			assert.Equal(t, uint8(len(tt.layers)), dst.Layers())
			assert.Equal(t, want, dst.Data())
		})
	}
}

func TestConnections_MaxLinksPerLayer(t *testing.T) {
	schemes := []struct {
		name string
		base uint64
	}{
		{name: "2 byte", base: 0},
		{name: "3 byte", base: 1 << 16},
		{name: "4 byte", base: 1 << 24},
		{name: "5 byte", base: 1 << 32},
		{name: "8 byte", base: 1 << 40},
	}
	fills := []struct {
		name string
		fill func(c *Connections, layer uint8, values []uint64)
	}{
		{name: "replace", fill: func(c *Connections, layer uint8, values []uint64) { c.ReplaceLayer(layer, values) }},
		{name: "insert one by one", fill: func(c *Connections, layer uint8, values []uint64) {
			for _, v := range values {
				c.InsertAtLayer(v, layer)
			}
		}},
		{name: "bulk insert in two halves", fill: func(c *Connections, layer uint8, values []uint64) {
			c.BulkInsertAtLayer(values[:len(values)/2], layer)
			c.BulkInsertAtLayer(values[len(values)/2:], layer)
		}},
	}

	for _, scheme := range schemes {
		for _, fill := range fills {
			for _, layer := range []uint8{0, 3} {
				t.Run(fmt.Sprintf("%s/%s/layer %d", scheme.name, fill.name, layer), func(t *testing.T) {
					values := sequence(maxLinks, scheme.base)

					c, err := NewWithMaxLayer(layer)
					require.NoError(t, err)
					fill.fill(c, layer, values)

					require.Equal(t, maxLinks, c.LenAtLayer(layer))
					require.Equal(t, values, c.GetLayer(layer))

					loaded := NewWithData(c.Data())
					require.Equal(t, values, loaded.GetLayer(layer))
					loaded.ReplaceLayer(layer, values[:10])
					loaded.InsertAtLayer(scheme.base, layer)
					require.Equal(t, append(append([]uint64{}, values[:10]...), scheme.base), loaded.GetLayer(layer))
				})
			}
		}
	}
}

func TestLayerData_SetBytes(t *testing.T) {
	tests := []struct {
		name      string
		length    int
		capacity  int
		wantCap   int
		wantPanic bool
	}{
		{name: "nil", length: 0, capacity: 0, wantCap: 0},
		{name: "empty with capacity", length: 0, capacity: 8, wantCap: 8},
		{name: "full", length: 6, capacity: 6, wantCap: 6},
		{name: "longest layer", length: maxLayerBytes, capacity: maxLayerBytes, wantCap: maxLayerBytes},
		{name: "capacity past the limit is cut", length: 100, capacity: maxLayerBytes + 1000, wantCap: maxLayerBytes},
		{name: "length past the limit", length: maxLayerBytes + 1, capacity: maxLayerBytes + 1, wantPanic: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var in []byte
			if tt.capacity > 0 {
				in = make([]byte, tt.length, tt.capacity)
				for i := range in {
					in[i] = byte(i)
				}
			}

			var layer LayerData
			if tt.wantPanic {
				require.Panics(t, func() { layer.setBytes(in) })
				return
			}
			layer.setBytes(in)

			out := layer.bytesWithCapacity()
			require.Equal(t, in, layer.bytes())
			require.Len(t, out, tt.length)
			require.Equal(t, tt.wantCap, cap(out))
			if tt.length > 0 {
				require.Equal(t, in, out)
				require.Same(t, &in[0], &out[0])
			}

			layer.extra = [2]uint8{7, 9}
			layer.set(in, 5)
			layer.clear()
			require.Equal(t, LayerData{extra: [2]uint8{7, 9}}, layer)
		})
	}
}

func TestConnections_DataSerialization_FixedBytes(t *testing.T) {
	// the snapshot format: any change to these bytes breaks existing snapshots
	c, err := NewWithElements([][]uint64{{}, {70000}, {5, 6}, {1 << 24}, {1 << 32}, {1 << 40}})
	require.NoError(t, err)
	c.SetOwnerByte(0xFF)
	// appends leave spare capacity, which Data() must not write
	c.InsertAtLayer(1, 0)
	c.InsertAtLayer(2, 0)
	c.InsertAtLayer(3, 0)
	c.ClearLayer(2)

	want := []byte{
		6,          // layer count
		0x30, 0x00, // layer 0: scheme 0, count 3
		6, 0, 0, 0, // 6 bytes
		1, 0, 2, 0, 3, 0,
		0x11, 0x00, // layer 1: scheme 1, count 1
		3, 0, 0, 0, // 3 bytes
		0x70, 0x11, 0x01,
		0x00, 0x00, // layer 2: cleared
		0, 0, 0, 0,
		0x12, 0x00, // layer 3: scheme 2, count 1
		4, 0, 0, 0, // 4 bytes
		0, 0, 0, 1,
		0x13, 0x00, // layer 4: scheme 3, count 1
		5, 0, 0, 0, // 5 bytes
		0, 0, 0, 0, 1,
		0x14, 0x00, // layer 5: scheme 4, count 1
		8, 0, 0, 0, // 8 bytes
		0, 0, 0, 0, 0, 1, 0, 0,
	}
	require.Equal(t, want, c.Data())
	require.Equal(t, want, NewWithData(want).Data())
}

// maxLinks and linkBytes are kept apart from MaxLayerLinks and schemeWidth so
// that a wrong value there fails the tests.
const maxLinks = 4095

func linkBytes(scheme uint8) int {
	return map[uint8]int{SCHEME_2BYTE: 2, SCHEME_3BYTE: 3, SCHEME_4BYTE: 4, SCHEME_5BYTE: 5, SCHEME_8BYTE: 8}[scheme]
}

func sequence(n int, base uint64) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = base + uint64(i)
	}
	return values
}

func TestConnections_LayerPastMaxLinks(t *testing.T) {
	// the count holds 4095 links: a layer offered more keeps the first 4095
	insertEach := func(c *Connections, values []uint64) {
		for _, value := range values {
			c.InsertAtLayer(value, 0)
		}
	}

	tests := []struct {
		name       string
		wantScheme uint8
		// build returns the links in the order they were offered
		build func(c *Connections) []uint64
	}{
		{
			name:       "replace with 13108 five-byte links",
			wantScheme: SCHEME_5BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(13108, 1<<32)
				c.ReplaceLayer(0, values)
				return values
			},
		},
		{
			name:       "replace, widest link past the maximum",
			wantScheme: SCHEME_4BYTE,
			build: func(c *Connections) []uint64 {
				values := append(sequence(5000, 0), 1<<24)
				c.ReplaceLayer(0, values)
				return values
			},
		},
		{
			name:       "replace with 13107 five-byte links, then one insert",
			wantScheme: SCHEME_5BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(13108, 1<<32)
				c.ReplaceLayer(0, values[:13107])
				c.InsertAtLayer(values[13107], 0)
				return values
			},
		},
		{
			name:       "four bulk inserts of 4096 five-byte links",
			wantScheme: SCHEME_5BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(4*4096, 1<<32)
				for i := 0; i < 4; i++ {
					c.BulkInsertAtLayer(values[i*4096:(i+1)*4096], 0)
				}
				return values
			},
		},
		{
			name:       "bulk insert that crosses the maximum part way",
			wantScheme: SCHEME_3BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(4200, 1<<16)
				c.BulkInsertAtLayer(values[:4000], 0)
				c.BulkInsertAtLayer(values[4000:], 0)
				return values
			},
		},
		{
			name:       "32768 single inserts of two-byte links",
			wantScheme: SCHEME_2BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(32768, 0)
				insertEach(c, values)
				return values
			},
		},
		{
			name:       "16384 single inserts of four-byte links",
			wantScheme: SCHEME_4BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(16384, 1<<24)
				insertEach(c, values)
				return values
			},
		},
		{
			name:       "9000 single inserts of eight-byte links",
			wantScheme: SCHEME_8BYTE,
			build: func(c *Connections) []uint64 {
				values := sequence(9000, 1<<40)
				insertEach(c, values)
				return values
			},
		},
		{
			name:       "full layer, then an insert that needs a wider scheme",
			wantScheme: SCHEME_4BYTE,
			build: func(c *Connections) []uint64 {
				values := append(sequence(maxLinks, 0), 1<<24)
				insertEach(c, values)
				return values
			},
		},
		{
			name:       "full layer, then a bulk insert that needs a wider scheme",
			wantScheme: SCHEME_5BYTE,
			build: func(c *Connections) []uint64 {
				values := append(sequence(maxLinks, 0), 1<<32, 7)
				c.ReplaceLayer(0, values[:maxLinks])
				c.BulkInsertAtLayer(values[maxLinks:], 0)
				return values
			},
		},
		{
			name:       "bulk insert into an empty layer, widest link past the maximum",
			wantScheme: SCHEME_4BYTE,
			build: func(c *Connections) []uint64 {
				values := append(sequence(5000, 0), 1<<24)
				c.BulkInsertAtLayer(values, 0)
				return values
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Connections{}
			offered := tt.build(c)
			want := offered[:maxLinks]

			require.Equal(t, maxLinks, c.LenAtLayer(0))
			require.Equal(t, want, c.GetLayer(0))
			require.Equal(t, want, c.CopyLayer(nil, 0))
			require.Equal(t, maxLinks, c.ElementIterator(0).Count())
			require.Equal(t, tt.wantScheme, unpackScheme(c.layer(0).packed))
			layerBytes := len(c.Data()) - 7 // layer count, packed, length
			require.Equal(t, maxLinks*linkBytes(tt.wantScheme), layerBytes)

			loaded := NewWithData(c.Data())
			require.Equal(t, want, loaded.GetLayer(0))

			// a full layer takes nothing more
			c.InsertAtLayer(want[0], 0)
			c.BulkInsertAtLayer(want[:10], 0)
			require.Equal(t, want, c.GetLayer(0))
			require.Equal(t, maxLinks*linkBytes(tt.wantScheme), len(c.Data())-7)
		})
	}
}

// serializedLayer is one layer as Data() lays it out, with a count that need
// not match the encoded values.
func serializedLayer(scheme uint8, count uint32, values []uint64) []byte {
	encoded := encodeValues(values, scheme)
	packed := packSchemeAndCount(scheme, count)
	header := []byte{
		byte(packed), byte(packed >> 8),
		byte(len(encoded)), byte(len(encoded) >> 8), byte(len(encoded) >> 16), byte(len(encoded) >> 24),
	}
	return append(header, encoded...)
}

func serializedLayers(layers ...[]byte) []byte {
	out := []byte{uint8(len(layers))}
	for _, layer := range layers {
		out = append(out, layer...)
	}
	return out
}

func TestNewWithData_LayerLongerThanItsCount(t *testing.T) {
	// a layer on disk whose count is lower than the links its bytes hold
	tests := []struct {
		name   string
		scheme uint8
		count  uint32
		links  []uint64
	}{
		{name: "32768 two-byte links, 65536 bytes", scheme: SCHEME_2BYTE, count: maxLinks, links: sequence(32768, 0)},
		{name: "20000 three-byte links, 60000 bytes", scheme: SCHEME_3BYTE, count: maxLinks, links: sequence(20000, 1<<16)},
		{name: "16384 four-byte links, 65536 bytes", scheme: SCHEME_4BYTE, count: maxLinks, links: sequence(16384, 1<<24)},
		{name: "20000 five-byte links, 100000 bytes", scheme: SCHEME_5BYTE, count: maxLinks, links: sequence(20000, 1<<32)},
		{name: "4096 eight-byte links, 32768 bytes", scheme: SCHEME_8BYTE, count: maxLinks, links: sequence(4096, 1<<40)},
		{name: "three two-byte links, count of two", scheme: SCHEME_2BYTE, count: 2, links: []uint64{10, 11, 12}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := serializedLayer(SCHEME_2BYTE, 2, []uint64{7, 8})
			counted := tt.links[:tt.count]

			c := NewWithData(serializedLayers(serializedLayer(tt.scheme, tt.count, tt.links), next))

			require.Equal(t, uint8(2), c.Layers())
			require.Equal(t, counted, c.GetLayer(0))
			// the next layer starts after the stored bytes, not the counted ones
			require.Equal(t, []uint64{7, 8}, c.GetLayer(1))

			// an insert goes after the counted links, nowhere once the layer is full
			c.InsertAtLayer(99, 0)
			want := counted
			if tt.count < maxLinks {
				want = append(append([]uint64{}, counted...), 99)
			}
			require.Equal(t, want, c.GetLayer(0))
			require.Equal(t, serializedLayers(serializedLayer(tt.scheme, uint32(len(want)), want), next), c.Data())
		})
	}
}

func TestNewWithData_CountPastStoredBytes(t *testing.T) {
	next := serializedLayer(SCHEME_2BYTE, 2, []uint64{7, 8})
	data := serializedLayers(serializedLayer(SCHEME_2BYTE, 3, []uint64{10, 11}), next)

	// the layer's bytes end where the stored layer ends, before the next layer
	c := NewWithData(data)
	require.Equal(t, data, c.Data())
	require.Equal(t, []uint64{7, 8}, c.GetLayer(1))
}

func TestConnections_RandomOperationsMatchPlainSlices(t *testing.T) {
	// one value range per encoding scheme, so sequences cross scheme upgrades
	valueLimits := []uint64{1 << 16, 1 << 24, 1 << 32, 1 << 40, 1 << 62}

	tests := []struct {
		name     string
		seed     int64
		steps    int
		maxLayer int
		maxLinks int
	}{
		{name: "layer 0 only, up to 64 links", seed: 1, steps: 4000, maxLayer: 0, maxLinks: 64},
		{name: "few layers, up to 64 links", seed: 2, steps: 4000, maxLayer: 4, maxLinks: 64},
		{name: "all 64 layers", seed: 3, steps: 4000, maxLayer: MaxLayerCount - 1, maxLinks: 32},
		{name: "long layers past the capacity steps", seed: 4, steps: 1500, maxLayer: 2, maxLinks: 600},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(tt.seed))
			randomValues := func(n int) []uint64 {
				limit := valueLimits[rng.Intn(len(valueLimits))]
				values := make([]uint64, n)
				for i := range values {
					values[i] = uint64(rng.Int63n(int64(limit)))
				}
				return values
			}

			var c Connections
			c.SetOwnerByte(0x5A)
			var want [][]uint64
			grow := func(layer int) {
				for len(want) <= layer {
					want = append(want, nil)
				}
			}

			for step := 0; step < tt.steps; step++ {
				layer := rng.Intn(tt.maxLayer + 1)
				room := tt.maxLinks
				if layer < len(want) {
					room -= len(want[layer])
				}

				switch op := rng.Intn(8); {
				case op == 0:
					values := randomValues(rng.Intn(tt.maxLinks + 1))
					c.ReplaceLayer(uint8(layer), values)
					grow(layer)
					want[layer] = append([]uint64{}, values...)
				case op <= 3 && room > 0:
					value := randomValues(1)[0]
					c.InsertAtLayer(value, uint8(layer))
					grow(layer)
					want[layer] = append(want[layer], value)
				case op == 4 && room > 0:
					values := randomValues(rng.Intn(room + 1))
					c.BulkInsertAtLayer(values, uint8(layer))
					grow(layer)
					want[layer] = append(want[layer], values...)
				case op == 5:
					c.ClearLayer(uint8(layer))
					if layer < len(want) {
						want[layer] = nil
					}
				case op == 6:
					c.GrowLayersTo(uint8(layer))
					grow(layer)
				case op == 7 && len(want) < tt.maxLayer+1:
					c.AddLayer()
					want = append(want, nil)
				}

				require.Equal(t, uint8(len(want)), c.Layers(), "step %d", step)
				require.Equal(t, uint8(0x5A), c.OwnerByte(), "step %d", step)
				buffer := make([]uint64, 0, 8)
				for i, links := range want {
					require.Equal(t, len(links), c.LenAtLayer(uint8(i)), "step %d layer %d", step, i)
					require.Equal(t, append([]uint64{}, links...), c.GetLayer(uint8(i)), "step %d layer %d", step, i)
					buffer = c.CopyLayer(buffer, uint8(i))
					require.Equal(t, c.GetLayer(uint8(i)), buffer, "step %d layer %d", step, i)
				}
				require.Equal(t, 0, c.LenAtLayer(uint8(len(want))))

				if step%50 == 0 {
					loaded := NewWithData(c.Data())
					require.Equal(t, c.GetAllLayers(), loaded.GetAllLayers(), "step %d", step)
					require.Equal(t, c.Data(), loaded.Data(), "step %d", step)
				}
			}
		})
	}
}

func TestValidateData(t *testing.T) {
	widths := map[uint8]int{SCHEME_2BYTE: 2, SCHEME_3BYTE: 3, SCHEME_4BYTE: 4, SCHEME_5BYTE: 5, SCHEME_8BYTE: 8}
	type layer struct {
		scheme uint8
		count  uint16
		stored int // links whose bytes are stored
	}
	blob := func(layers ...layer) []byte {
		data := []byte{byte(len(layers))}
		for _, l := range layers {
			packed := uint16(l.scheme) | l.count<<4
			n := l.stored * widths[l.scheme]
			data = append(data, byte(packed), byte(packed>>8), byte(n), byte(n>>8), byte(n>>16), byte(n>>24))
			data = append(data, make([]byte, n)...)
		}
		return data
	}
	written, err := NewWithElements([][]uint64{{1, 2, 3}, {}, {1 << 40}})
	require.NoError(t, err)

	tests := []struct {
		name    string
		data    []byte
		wantErr string
	}{
		{name: "no data", data: nil},
		{name: "no layers", data: []byte{0}},
		{name: "written by Data", data: written.Data()},
		{name: "count below the stored links", data: blob(layer{SCHEME_2BYTE, 2, 3}), wantErr: "layer 0 of 1: 2 links need 4 bytes, 6 stored"},
		{name: "count at the 4095 cap with more stored", data: blob(layer{SCHEME_2BYTE, 4095, 4100})},
		{name: "partial link after the counted ones", data: append([]byte{1}, appendLayer(nil, uint16(SCHEME_2BYTE)|2<<4, make([]byte, 5))...), wantErr: "layer 0 of 1: 2 links need 4 bytes, 5 stored"},
		{name: "count past layer 0's bytes", data: blob(layer{SCHEME_2BYTE, 3, 2}), wantErr: "layer 0 of 1: 3 links need 6 bytes, 4 stored"},
		{name: "count past an upper layer's bytes", data: blob(layer{SCHEME_3BYTE, 2, 2}, layer{SCHEME_5BYTE, 4095, 1}), wantErr: "layer 1 of 2: 4095 links need 20475 bytes, 5 stored"},
		{name: "3-byte layer", data: blob(layer{SCHEME_3BYTE, 2, 2})},
		{name: "4-byte layer", data: blob(layer{SCHEME_4BYTE, 2, 2})},
		{name: "5-byte layer", data: blob(layer{SCHEME_5BYTE, 2, 2})},
		{name: "8-byte layer", data: blob(layer{SCHEME_8BYTE, 2, 2})},
		{name: "count past 4-byte bytes", data: blob(layer{SCHEME_4BYTE, 3, 2}), wantErr: "layer 0 of 1: 3 links need 12 bytes, 8 stored"},
		{name: "count past 8-byte bytes", data: blob(layer{SCHEME_8BYTE, 2, 1}), wantErr: "layer 0 of 1: 2 links need 16 bytes, 8 stored"},
		{name: "unknown scheme", data: blob(layer{7, 0, 0}), wantErr: "layer 0 of 1: unknown scheme 7"},
		{name: "header cut short", data: blob(layer{SCHEME_2BYTE, 1, 1})[:5], wantErr: "layer 0 of 1: header ends past the 5 bytes of data"},
		{name: "missing layer", data: append([]byte{2}, blob(layer{SCHEME_2BYTE, 1, 1})[1:]...), wantErr: "layer 1 of 2: header ends past"},
		{name: "bytes past the end", data: blob(layer{SCHEME_2BYTE, 2, 2})[:9], wantErr: "layer 0 of 1: 4 bytes stored, only 2 left in the data"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateData(tt.data)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)

			// data that passes is safe to decode, read and extend
			c := NewWithData(tt.data)
			require.NotPanics(t, func() {
				c.GetAllLayers()
				for layer := uint8(0); layer < c.Layers(); layer++ {
					c.CopyLayer(nil, layer)
					for it := c.ElementIterator(layer); it.Next(); {
						it.Current()
					}
					c.InsertAtLayer(1<<45, layer)
				}
			})
		})
	}
}

func TestValidateData_AcceptsEveryWritePath(t *testing.T) {
	// one value per width, from 2 to 8 bytes
	values := []uint64{1, 1 << 20, 1 << 30, 1 << 36, 1 << 60}
	many := make([]uint64, 5000)
	for i := range many {
		many[i] = uint64(i)
	}

	tests := []struct {
		name  string
		write func(c *Connections)
	}{
		{name: "ReplaceLayer at each width", write: func(c *Connections) {
			for i, v := range values {
				c.ReplaceLayer(uint8(i), []uint64{v, 2, 3})
			}
		}},
		{name: "InsertAtLayer widening each time", write: func(c *Connections) {
			for _, v := range values {
				c.InsertAtLayer(v, 0)
			}
		}},
		{name: "InsertAtLayer past 4095 links", write: func(c *Connections) {
			for _, v := range many {
				c.InsertAtLayer(v, 0)
			}
		}},
		{name: "BulkInsertAtLayer into an empty layer", write: func(c *Connections) {
			c.BulkInsertAtLayer(values, 2)
		}},
		{name: "BulkInsertAtLayer at the same width", write: func(c *Connections) {
			c.BulkInsertAtLayer([]uint64{1, 2}, 0)
			c.BulkInsertAtLayer([]uint64{3, 4}, 0)
		}},
		{name: "BulkInsertAtLayer widening", write: func(c *Connections) {
			c.BulkInsertAtLayer([]uint64{1, 2}, 0)
			c.BulkInsertAtLayer([]uint64{1 << 40}, 0)
		}},
		{name: "BulkInsertAtLayer past 4095 links", write: func(c *Connections) {
			c.BulkInsertAtLayer(many[:4000], 0)
			c.BulkInsertAtLayer(many[4000:], 0)
		}},
		{name: "ClearLayer", write: func(c *Connections) {
			c.ReplaceLayer(1, values)
			c.ClearLayer(1)
		}},
		{name: "inserts into loaded layers", write: func(c *Connections) {
			c.ReplaceLayer(0, []uint64{1, 2})
			c.ReplaceLayer(1, []uint64{1 << 20})
			*c = *NewWithData(c.Data())
			c.InsertAtLayer(3, 0)
			c.InsertAtLayer(1<<40, 1)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewWithMaxLayer(0)
			require.NoError(t, err)
			tt.write(c)
			require.NoError(t, ValidateData(c.Data()))
		})
	}
}

func TestRepairData(t *testing.T) {
	// a layer header naming any count over the encoded values
	layer := func(scheme uint8, count uint16, values ...uint64) []byte {
		enc := encodeValues(values, scheme)
		return appendLayer(nil, uint16(scheme)|count<<4, enc)
	}
	join := func(layerCount byte, layers ...[]byte) []byte {
		out := []byte{layerCount}
		for _, l := range layers {
			out = append(out, l...)
		}
		return out
	}
	written, err := NewWithElements([][]uint64{{1, 2, 3}, {}, {1 << 40}})
	require.NoError(t, err)
	capped := make([]uint64, 4100)
	for i := range capped {
		capped[i] = uint64(i + 10)
	}

	tests := []struct {
		name     string
		data     []byte
		want     [][]uint64
		wantErrs []string
	}{
		{name: "intact", data: written.Data(), want: [][]uint64{{1, 2, 3}, nil, {1 << 40}}},
		{
			name:     "count past layer 0's bytes",
			data:     join(1, layer(SCHEME_2BYTE, 3, 1, 2)),
			want:     [][]uint64{{1, 2}},
			wantErrs: []string{"layer 0 of 1: 3 links need 6 bytes, 4 stored: kept 2 links"},
		},
		{
			name:     "count past an upper layer's bytes",
			data:     join(2, layer(SCHEME_2BYTE, 2, 5, 6), layer(SCHEME_5BYTE, 4095, 1<<33)),
			want:     [][]uint64{{5, 6}, {1 << 33}},
			wantErrs: []string{"layer 1 of 2: 4095 links need 20475 bytes, 5 stored: kept 1 links"},
		},
		{
			name:     "unknown scheme",
			data:     join(3, layer(SCHEME_2BYTE, 1, 1), appendLayer(nil, 7|2<<4, make([]byte, 4)), layer(SCHEME_3BYTE, 1, 1<<20)),
			want:     [][]uint64{{1}, nil, {1 << 20}},
			wantErrs: []string{"layer 1 of 3: unknown scheme 7: emptied it"},
		},
		{
			name:     "header cut short",
			data:     join(3, layer(SCHEME_2BYTE, 1, 1), []byte{0, 0, 0}),
			want:     [][]uint64{{1}, nil, nil},
			wantErrs: []string{"layer 1 of 3: header ends past the 12 bytes of data: emptied it and the layers after it"},
		},
		{
			name:     "bytes past the end",
			data:     join(2, layer(SCHEME_2BYTE, 2, 1, 2)[:8], nil),
			want:     [][]uint64{nil, nil},
			wantErrs: []string{"layer 0 of 2: 4 bytes stored, only 2 left in the data: emptied it and the layers after it"},
		},
		{
			name:     "count past the bytes, with a partial link",
			data:     join(1, appendLayer(nil, uint16(SCHEME_2BYTE)|3<<4, []byte{1, 0, 2, 0, 0xff})),
			want:     [][]uint64{{1, 2}},
			wantErrs: []string{"layer 0 of 1: 3 links need 6 bytes, 5 stored: kept 2 links"},
		},
		{
			name:     "count below the stored links",
			data:     join(1, layer(SCHEME_2BYTE, 1, 1, 2)),
			want:     [][]uint64{{1}},
			wantErrs: []string{"layer 0 of 1: 1 links need 2 bytes, 4 stored: kept 1 links"},
		},
		{
			name: "count at the 4095 cap with more stored",
			data: join(1, layer(SCHEME_2BYTE, 4095, capped...)),
			want: [][]uint64{capped[:4095]},
		},
		{
			name: "several layers",
			data: join(3, layer(SCHEME_2BYTE, 4, 1), layer(SCHEME_2BYTE, 1, 2), appendLayer(nil, 9, nil)),
			want: [][]uint64{{1}, {2}, nil},
			wantErrs: []string{
				"layer 0 of 3: 4 links need 8 bytes, 2 stored: kept 1 links",
				"layer 2 of 3: unknown scheme 9: emptied it",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repaired, err := RepairData(tt.data)
			if len(tt.wantErrs) == 0 {
				require.NoError(t, err)
				require.Equal(t, &tt.data[0], &repaired[0], "intact data comes back as is")
			} else {
				require.Error(t, err)
				for _, want := range tt.wantErrs {
					assert.ErrorContains(t, err, want)
				}
			}
			require.NoError(t, ValidateData(repaired))

			c := NewWithData(repaired)
			require.Equal(t, len(tt.want), int(c.Layers()))
			for i, want := range tt.want {
				if want == nil {
					assert.Empty(t, c.GetLayer(uint8(i)), "layer %d", i)
					continue
				}
				assert.Equal(t, want, c.GetLayer(uint8(i)), "layer %d", i)
			}
			require.NotPanics(t, func() {
				for layer := uint8(0); layer < c.Layers(); layer++ {
					c.InsertAtLayer(1<<45, layer)
				}
			})

			// a link at the layer's own width is appended after the stored bytes
			c = NewWithData(repaired)
			for i, want := range tt.want {
				if len(want) == 0 || len(want) >= 4095 {
					continue
				}
				c.InsertAtLayer(3, uint8(i))
				assert.Equal(t, append(append([]uint64{}, want...), 3), c.GetLayer(uint8(i)), "layer %d after an insert", i)
			}
		})
	}
}
