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
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw/packedconn"
)

func TestVertex_SetConnections(t *testing.T) {
	type test struct {
		name        string
		initial     []uint64
		updated     []uint64
		expectedCap int
	}

	tests := []test{
		{
			name:        "no connections set before",
			initial:     nil,
			updated:     makeConnections(7, 7),
			expectedCap: 7,
		},
		{
			name:    "connections had a slightly higher cap before",
			initial: makeConnections(24, 24),
			updated: makeConnections(22, 22),
			// we don't expect any downsizing, since it's a small diff
			expectedCap: 24,
		},
		{
			name:    "connections had a considerably higher cap before",
			initial: makeConnections(24, 24),
			updated: makeConnections(10, 10),
			// large diff, we expect downsizing
			expectedCap: 10,
		},
		{
			name:        "connections had a lower cap before",
			initial:     makeConnections(10, 10),
			updated:     makeConnections(24, 24),
			expectedCap: 24,
		},
		{
			name:        "connections had the same length and cap",
			initial:     makeConnections(13, 13),
			updated:     makeConnections(13, 13),
			expectedCap: 13,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connections, _ := packedconn.NewWithMaxLayer(0)
			v := vertexWithConnections(0, connections)
			v.connections.ReplaceLayer(0, tc.initial)

			v.setConnectionsAtLevel(0, tc.updated)

			assert.Equal(t, tc.updated, v.connections.GetLayer(0))
		})
	}
}

func TestVertex_AppendConnection(t *testing.T) {
	type test struct {
		name        string
		initial     []uint64
		expectedCap int
	}

	tests := []test{
		{
			name:    "no connections set before, expect 1/4 of max",
			initial: nil,
		},
		{
			name:    "less than 1/4, expect 1/4 of max",
			initial: makeConnections(15, 15),
		},
		{
			name:    "less than 1/2, expect 1/2 of max",
			initial: makeConnections(31, 31),
		},
		{
			name:    "less than 3/4, expect 3/4 of max",
			initial: makeConnections(42, 42),
		},
		{
			name:        "more than 3/4, expect full size",
			initial:     makeConnections(53, 53),
			expectedCap: 64,
		},
		{
			name:    "enough capacity to not require growing",
			initial: makeConnections(17, 53),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connections, _ := packedconn.NewWithMaxLayer(0)
			v := vertexWithConnections(0, connections)
			v.connections.ReplaceLayer(0, tc.initial)

			v.appendConnectionAtLevelNoLock(0, 18, 64)

			newConns := make([]uint64, len(tc.initial)+1)
			copy(newConns, tc.initial)
			newConns[len(newConns)-1] = 18

			assert.ElementsMatch(t, newConns, v.connectionsAtLevelNoLock(0))
		})
	}
}

func TestVertex_AppendConnection_NotCleanlyDivisible(t *testing.T) {
	type test struct {
		name    string
		initial []uint64
	}

	tests := []test{
		{
			name:    "no connections set before, expect 1/4 of max",
			initial: nil,
		},
		{
			name:    "less than 1/4, expect 1/4 of max",
			initial: makeConnections(15, 15),
		},
		{
			name:    "less than 1/2, expect 1/2 of max",
			initial: makeConnections(31, 31),
		},
		{
			name:    "less than 3/4, expect 3/4 of max",
			initial: makeConnections(42, 42),
		},
		{
			name:    "more than 3/4, expect full size",
			initial: makeConnections(53, 53),
		},
		{
			name:    "enough capacity to not require growing",
			initial: makeConnections(17, 53),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connections, _ := packedconn.NewWithMaxLayer(1)
			v := vertexWithConnections(0, connections)
			v.connections.ReplaceLayer(0, tc.initial)

			v.appendConnectionAtLevelNoLock(0, 18, 63)

			newConns := make([]uint64, len(tc.initial)+1)
			copy(newConns, tc.initial)
			newConns[len(newConns)-1] = 18

			assert.ElementsMatch(t, newConns, v.connectionsAtLevelNoLock(0))
		})
	}
}

func TestVertex_ResetConnections(t *testing.T) {
	connections, _ := packedconn.NewWithMaxLayer(1)
	v := vertexWithConnections(0, connections)
	v.connections.ReplaceLayer(0, makeConnections(4, 4))

	v.resetConnectionsAtLevelNoLock(0)
	assert.Equal(t, 0, len(v.connections.GetLayer(0)))
}

func makeConnections(length, capacity int) []uint64 {
	out := make([]uint64, length, capacity)
	for i := 0; i < length; i++ {
		out[i] = uint64(i)
	}
	return out
}

func TestVertex_LevelAndMaintenance(t *testing.T) {
	tests := []struct {
		name      string
		level     int
		wantLevel int
	}{
		{name: "negative", level: -1, wantLevel: 0},
		{name: "layer 0 only", level: 0, wantLevel: 0},
		{name: "one upper layer", level: 1, wantLevel: 1},
		{name: "highest valid level", level: packedconn.MaxLayerCount - 1, wantLevel: packedconn.MaxLayerCount - 1},
		{name: "highest level that fits", level: vertexMaxLevel, wantLevel: vertexMaxLevel},
		{name: "one past what fits", level: vertexMaxLevel + 1, wantLevel: vertexMaxLevel},
		{name: "far past what fits", level: 70000, wantLevel: vertexMaxLevel},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newVertex(tt.level)
			require.Equal(t, tt.wantLevel, v.levelNoLock())
			require.False(t, v.isUnderMaintenance())

			v.markAsMaintenance()
			require.True(t, v.isUnderMaintenance())
			require.Equal(t, tt.wantLevel, v.levelNoLock())

			// neither the level nor connection changes may clear the flag
			v.setLevelNoLock(tt.level)
			v.connections.GrowLayersTo(uint8(tt.wantLevel))
			v.setConnectionsAtLevel(0, []uint64{1, 2, 3})
			v.resetConnectionsAtLevelNoLock(0)
			v.appendConnectionAtLevelNoLock(tt.wantLevel, 1<<33, 64)
			require.True(t, v.isUnderMaintenance())
			require.Equal(t, tt.wantLevel, v.levelNoLock())
			require.Equal(t, []uint64{1 << 33}, v.connectionsAtLevelNoLock(tt.wantLevel))

			v.unmarkAsMaintenance()
			require.False(t, v.isUnderMaintenance())
			require.Equal(t, tt.wantLevel, v.levelNoLock())

			v.markAsMaintenance()
			v.upgradeToLevelNoLock(tt.wantLevel)
			require.True(t, v.isUnderMaintenance())
			require.Equal(t, tt.wantLevel, v.levelNoLock())
		})
	}
}

func TestVertex_MaintenanceToggledDuringWrites(t *testing.T) {
	const (
		rounds    = 2000
		linkLimit = 64
	)
	v := newVertex(0)

	var wg sync.WaitGroup
	wg.Go(func() {
		for range rounds {
			v.markAsMaintenance()
			v.unmarkAsMaintenance()
		}
	})
	wg.Go(func() {
		for i := range rounds {
			v.Lock()
			if v.connections.LenAtLayer(0) >= linkLimit {
				v.resetConnectionsAtLevelNoLock(0)
			}
			v.appendConnectionAtLevelNoLock(0, uint64(i), linkLimit)
			v.Unlock()
		}
	})
	wg.Go(func() {
		for level := 1; level < packedconn.MaxLayerCount; level++ {
			v.Lock()
			v.upgradeToLevelNoLock(level)
			v.Unlock()
		}
	})
	wg.Go(func() {
		last := 0
		for range rounds {
			v.isUnderMaintenance()
			level := levelOfNode(v)
			assert.GreaterOrEqual(t, level, last, "level went backwards")
			last = level
		}
	})
	wg.Wait()

	assert.False(t, v.isUnderMaintenance())
	assert.Equal(t, packedconn.MaxLayerCount-1, v.levelNoLock())
	assert.Equal(t, uint8(packedconn.MaxLayerCount), v.connections.Layers())
	wantLinks := make([]uint64, 0, linkLimit)
	for i := rounds - rounds%linkLimit; i < rounds; i++ {
		wantLinks = append(wantLinks, uint64(i))
	}
	assert.Equal(t, wantLinks, v.connectionsAtLevelNoLock(0))
}

func TestConvertEntityNodes(t *testing.T) {
	withLayers := func() *packedconn.Connections {
		connections, err := packedconn.NewWithElements([][]uint64{{1, 2}, {3}})
		require.NoError(t, err)
		return connections
	}

	withOwnerByte := func() *packedconn.Connections {
		connections := withLayers()
		connections.SetOwnerByte(0xFF)
		return connections
	}

	tests := []struct {
		name       string
		node       *ent.Vertex
		wantLevel  int
		wantLayers [][]uint64
	}{
		{name: "level and connections", node: &ent.Vertex{Level: 1, Connections: withLayers()}, wantLevel: 1, wantLayers: [][]uint64{{1, 2}, {3}}},
		{name: "owner byte of the loaded connections", node: &ent.Vertex{Level: 1, Connections: withOwnerByte()}, wantLevel: 1, wantLayers: [][]uint64{{1, 2}, {3}}},
		{name: "nil node"},
		{name: "level without connections", node: &ent.Vertex{Level: 3}, wantLevel: 3, wantLayers: [][]uint64{}},
		{name: "empty connections", node: &ent.Vertex{Connections: &packedconn.Connections{}}, wantLayers: [][]uint64{}},
		{name: "level past what fits", node: &ent.Vertex{Level: 200, Connections: withLayers()}, wantLevel: vertexMaxLevel, wantLayers: [][]uint64{{1, 2}, {3}}},
	}

	entNodes := make([]*ent.Vertex, len(tests))
	for i, tt := range tests {
		entNodes[i] = tt.node
	}
	nodes := convertEntityNodes(entNodes)
	require.Len(t, nodes, len(tests))

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.node == nil {
				require.Nil(t, nodes[i])
				return
			}
			require.Equal(t, tt.wantLevel, nodes[i].levelNoLock())
			require.Equal(t, tt.wantLayers, nodes[i].connections.GetAllLayers())
			require.False(t, nodes[i].isUnderMaintenance())
		})
	}
}

func TestNewFromJSONDump_KeepsLevelsAndLinks(t *testing.T) {
	// the level lives in the connections, so building a vertex from a dump
	// must keep it whatever order the layers are filled in
	want := []struct {
		id     uint64
		level  int
		layers [][]uint64
	}{
		{id: 0, level: 0, layers: [][]uint64{{1, 2}}},
		{id: 1, level: 1, layers: [][]uint64{{0}, {2}}},
		{id: 2, level: 3, layers: [][]uint64{{0}, {1}, {}, {}}},
	}
	vecForID := func(context.Context, uint64) ([]float32, error) { return []float32{1, 0}, nil }

	tests := []struct {
		name string
		load func() (*hnsw, error)
	}{
		{name: "NewFromJSONDump", load: func() (*hnsw, error) {
			return NewFromJSONDump([]byte(`{"id":"dump","entrypoint":2,"currentMaximumLayer":3,"nodes":[
				{"id":0,"level":0,"connections":[[1,2]]},
				{"id":1,"level":1,"connections":[[0],[2]]},
				{"id":2,"level":3,"connections":[[0],[1],[],[]]}]}`), vecForID)
		}},
		{name: "NewFromJSONDumpMap", load: func() (*hnsw, error) {
			return NewFromJSONDumpMap([]byte(`{"id":"dump","entrypoint":2,"currentMaximumLayer":3,"nodes":[
				{"id":0,"level":0,"connections":{"0":[1,2]}},
				{"id":1,"level":1,"connections":{"0":[0],"1":[2]}},
				{"id":2,"level":3,"connections":{"0":[0],"1":[1],"2":[],"3":[]}}]}`), vecForID)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index, err := tt.load()
			require.NoError(t, err)
			for _, n := range want {
				node := index.nodes[n.id]
				require.NotNil(t, node, "node %d", n.id)
				assert.Equal(t, n.level, node.levelNoLock(), "node %d", n.id)
				assert.False(t, node.isUnderMaintenance(), "node %d", n.id)
				assert.Equal(t, n.layers, node.connections.GetAllLayers(), "node %d", n.id)
			}
		})
	}
}

func TestVertex_NoConnectionsCopy(t *testing.T) {
	// copying a Connections into a vertex resets its level and maintenance flag;
	// go vet misses a copy of a call's result such as *packedconn.NewWithData(b)
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)

	fset := token.NewFileSet()
	var copies []string
	for _, name := range files {
		f, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)

		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.AssignStmt:
				for i, lhs := range n.Lhs {
					sel, ok := lhs.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "connections" || i >= len(n.Rhs) {
						continue
					}
					if _, ok := n.Rhs[i].(*ast.StarExpr); ok {
						copies = append(copies, fset.Position(n.Pos()).String())
					}
				}
			case *ast.KeyValueExpr:
				key, ok := n.Key.(*ast.Ident)
				if !ok || key.Name != "connections" {
					return true
				}
				if _, ok := n.Value.(*ast.StarExpr); ok {
					copies = append(copies, fset.Position(n.Pos()).String())
				}
			}
			return true
		})
	}

	assert.Empty(t, copies, "use vertexWithConnections or Connections.TakeFrom")
}

func TestVertex_Size(t *testing.T) {
	// one allocation per node: level and flag live in the connections' owner byte
	assert.Equal(t, uintptr(32), unsafe.Sizeof(vertex{}))
}
