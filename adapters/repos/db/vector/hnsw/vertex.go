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

package hnsw

import (
	"sync"

	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw/packedconn"
)

const (
	vertexMaintenanceBit = uint8(1 << 7)
	vertexMaxLevel       = int(vertexMaintenanceBit - 1)
)

// vertex is 32 bytes because the level (low 7 bits) and the maintenance flag
// (top bit) are kept in the connections' owner byte, not in fields of their
// own. Valid levels are below packedconn.MaxLayerCount.
type vertex struct {
	// connections first so the GC scans only the pointer-bearing prefix
	connections packedconn.Connections
	sync.Mutex
}

func newVertex(level int) *vertex {
	v := &vertex{}
	v.setLevelNoLock(level)
	return v
}

func vertexWithConnections(level int, connections *packedconn.Connections) *vertex {
	// the level is stored in the connections, so they are copied first
	v := &vertex{connections: *connections}
	v.setLevelNoLock(level)
	return v
}

func (v *vertex) levelNoLock() int {
	return int(v.connections.OwnerByte() &^ vertexMaintenanceBit)
}

// setLevelNoLock stores levels outside 0 to vertexMaxLevel as the nearest
// bound. No valid graph has one.
func (v *vertex) setLevelNoLock(level int) {
	level = max(0, min(level, vertexMaxLevel))
	v.connections.SetOwnerByte(v.connections.OwnerByte()&vertexMaintenanceBit | uint8(level))
}

func (v *vertex) maintenanceNoLock() bool {
	return v.connections.OwnerByte()&vertexMaintenanceBit != 0
}

func (v *vertex) markAsMaintenance() {
	v.Lock()
	v.connections.SetOwnerByte(v.connections.OwnerByte() | vertexMaintenanceBit)
	v.Unlock()
}

func (v *vertex) unmarkAsMaintenance() {
	v.Lock()
	v.connections.SetOwnerByte(v.connections.OwnerByte() &^ vertexMaintenanceBit)
	v.Unlock()
}

func (v *vertex) isUnderMaintenance() bool {
	v.Lock()
	m := v.maintenanceNoLock()
	v.Unlock()
	return m
}

func (v *vertex) connectionsAtLevelNoLock(level int) []uint64 {
	return v.connections.GetLayer(uint8(level))
}

func (v *vertex) upgradeToLevelNoLock(level int) {
	v.setLevelNoLock(level)
	v.connections.GrowLayersTo(uint8(level))
}

func (v *vertex) setConnectionsAtLevel(level int, connections []uint64) {
	v.Lock()
	defer v.Unlock()
	v.connections.ReplaceLayer(uint8(level), connections)
}

func (v *vertex) appendConnectionAtLevelNoLock(level int, connection uint64, maxConns int) {
	v.connections.InsertAtLayer(connection, uint8(level))
}

func (v *vertex) appendConnectionsAtLevelNoLock(level int, connections []uint64, maxConns int) {
	v.connections.BulkInsertAtLayer(connections, uint8(level))
}

func (v *vertex) resetConnectionsAtLevelNoLock(level int) {
	v.connections.ReplaceLayer(uint8(level), []uint64{})
}

func (v *vertex) connectionsAtLowerLevelsNoLock(level int, visitedNodes map[nodeLevel]bool) []nodeLevel {
	var connections []nodeLevel
	for i := level; i >= 0; i-- {
		for _, nodeId := range v.connections.GetLayer(uint8(i)) {
			if !visitedNodes[nodeLevel{nodeId, i}] {
				connections = append(connections, nodeLevel{nodeId, i})
			}
		}
	}
	return connections
}

// convertEntityNodes converts entity Vertex slice to internal vertex slice.
// This is used when loading state from compact which uses the shared entity types.
func convertEntityNodes(entNodes []*ent.Vertex) []*vertex {
	nodes := make([]*vertex, len(entNodes))
	for i, en := range entNodes {
		if en != nil {
			nodes[i] = &vertex{}
			if en.Connections != nil {
				nodes[i].connections = *en.Connections
			}
			nodes[i].setLevelNoLock(en.Level)
		}
	}
	return nodes
}
