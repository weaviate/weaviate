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
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/visited"
	"github.com/weaviate/weaviate/entities/storobj"
)

func (h *hnsw) reconnectNeighboursOf(ctx context.Context, nodeID uint64, node *vertex,
	entryPointID uint64, nodeVec []float32, distancer compressionhelpers.CompressorDistancer, targetLevel, currentMaxLevel int,
	denyList helpers.AllowList, processedIDs *sync.Map,
) error {
	nfc := newNeighborFinderConnector(h, nodeID, node, entryPointID, nodeVec, distancer, targetLevel,
		currentMaxLevel, denyList, true, processedIDs)

	return nfc.Do(ctx)
}

type neighborFinderConnector struct {
	ctx             context.Context
	graph           *hnsw
	nodeID          uint64
	node            *vertex
	entryPointID    uint64
	entryPointDist  float32
	nodeVec         []float32
	distancer       compressionhelpers.CompressorDistancer
	targetLevel     int
	currentMaxLevel int
	denyList        helpers.AllowList
	// bufLinksLog     BufferedLinksLogger
	tombstoneCleanupNodes bool
	bootstrapped          bool // node became the entrypoint, nothing to connect to
	processedIDs          *sync.Map
	connectionsBuf        []uint64 // reusable buffer to avoid allocations in CopyLayer
	pendingBuf            []uint64 // reusable buffer for accumulating pending IDs
	snapshotBuf           []uint64 // the node's links when the current level started (rewiring only)
}

func newNeighborFinderConnector(graph *hnsw, nodeID uint64, node *vertex, entryPointID uint64,
	nodeVec []float32, distancer compressionhelpers.CompressorDistancer, targetLevel, currentMaxLevel int,
	denyList helpers.AllowList, tombstoneCleanupNodes bool, processedIDs *sync.Map,
) *neighborFinderConnector {
	return &neighborFinderConnector{
		ctx:                   graph.shutdownCtx,
		graph:                 graph,
		nodeID:                nodeID,
		node:                  node,
		entryPointID:          entryPointID,
		nodeVec:               nodeVec,
		distancer:             distancer,
		targetLevel:           targetLevel,
		currentMaxLevel:       currentMaxLevel,
		denyList:              denyList,
		tombstoneCleanupNodes: tombstoneCleanupNodes,
		processedIDs:          processedIDs,
	}
}

func (n *neighborFinderConnector) Do(ctx context.Context) error {
	for level := min(n.targetLevel, n.currentMaxLevel); level >= 0; level-- {
		err := n.doAtLevel(ctx, level)
		if err != nil {
			return errors.Wrapf(err, "at level %d", level)
		}
		if n.bootstrapped {
			return nil
		}
	}

	return nil
}

func (n *neighborFinderConnector) processNode(id uint64) (float32, error) {
	var dist float32
	var err error

	if n.distancer == nil {
		dist, err = n.graph.distToNode(n.distancer, id, n.nodeVec)
	} else {
		dist, err = n.distancer.DistanceToNode(id)
	}
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			n.graph.handleDeletedNode(e.DocID, "processNode")
			return math.MaxFloat32, nil
		}
		return math.MaxFloat32, fmt.Errorf(
			"calculate distance between insert node and entrypoint: %w", err)
	}
	return dist, nil
}

func (n *neighborFinderConnector) processRecursively(from uint64, results *priorityqueue.Queue[any], visited *visited.SparseSet, level, top int) error {
	if top <= 0 {
		return nil
	}
	if err := n.ctx.Err(); err != nil {
		return err
	}

	n.graph.RLock()
	nodesLen := uint64(len(n.graph.nodes))
	n.graph.RUnlock()
	// Check if already completed (not just started)
	if n.processedIDs != nil {
		if _, alreadyProcessed := n.processedIDs.Load(from); alreadyProcessed {
			return nil
		}
	}

	// lock the nodes slice
	n.graph.shardedNodeLocks.Lock(from)
	// Double-check after acquiring lock
	if n.processedIDs != nil {
		if _, alreadyProcessed := n.processedIDs.Load(from); alreadyProcessed {
			n.graph.shardedNodeLocks.Unlock(from)
			return nil
		}
	}
	if nodesLen < from || n.graph.nodes[from] == nil {
		n.graph.handleDeletedNode(from, "processRecursively")
		if n.processedIDs != nil {
			n.processedIDs.Store(from, struct{}{})
		}
		n.graph.shardedNodeLocks.Unlock(from)
		return nil
	}
	// lock the node itself
	n.graph.nodes[from].Lock()
	if level >= int(n.graph.nodes[from].connections.Layers()) {
		n.graph.nodes[from].Unlock()
		n.graph.shardedNodeLocks.Unlock(from)
		return nil
	}
	// Reuse connectionsBuf to avoid allocations. Safe despite recursion because
	// we complete the first loop over connections before any recursive calls.
	n.connectionsBuf = n.graph.nodes[from].connections.CopyLayer(n.connectionsBuf[:0], uint8(level))
	connections := n.connectionsBuf
	n.graph.nodes[from].Unlock()
	n.graph.shardedNodeLocks.Unlock(from)
	pending := make([]uint64, 0, min(16, len(connections)))
	for _, id := range connections {
		if visited.CheckAndVisit(id) {
			continue
		}
		if n.denyList.Contains(id) {
			pending = append(pending, id)
			continue
		}

		dist, err := n.processNode(id)
		if err != nil {
			var e storobj.ErrNotFound
			if errors.As(err, &e) {
				// node was deleted in the meantime
				continue
			} else {
				return err
			}
		}
		if results.Len() >= top && dist < results.Top().Dist {
			results.Pop()
			results.Insert(id, dist)
		} else if results.Len() < top {
			results.Insert(id, dist)
		}
	}
	for _, id := range pending {
		if results.Len() >= top {
			dist, err := n.processNode(id)
			if err != nil {
				var e storobj.ErrNotFound
				if errors.As(err, &e) {
					// node was deleted in the meantime
					continue
				}
				return err
			}
			if dist > results.Top().Dist {
				continue
			}
		}
		err := n.processRecursively(id, results, visited, level, top)
		if err != nil {
			return err
		}
	}
	return nil
}

func (n *neighborFinderConnector) doAtLevel(ctx context.Context, level int) error {
	before := time.Now()

	var results *priorityqueue.Queue[any]
	extraIDs := make([]uint64, 0, n.graph.maximumConnections)
	total := 0
	maxConnections := n.graph.maximumConnections
	n.snapshotBuf = n.snapshotBuf[:0]

	if n.tombstoneCleanupNodes {
		results = n.graph.pools.pqResults.GetMax(n.graph.efConstruction)

		visited := n.graph.pools.visitedLists.Borrow()
		n.node.Lock()
		n.connectionsBuf = n.node.connections.CopyLayer(n.connectionsBuf[:0], uint8(level))
		connections := n.connectionsBuf
		n.node.Unlock()
		n.snapshotBuf = append(n.snapshotBuf, connections...)
		visited.Visit(n.nodeID)
		top := n.graph.efConstruction
		// Reuse pendingBuf for accumulation
		n.pendingBuf = n.pendingBuf[:0]

		for _, id := range connections {
			visited.Visit(id)
			if n.denyList.Contains(id) {
				n.pendingBuf = append(n.pendingBuf, id)
				continue
			}
			extraIDs = append(extraIDs, id)
			top--
			total++
		}
		for _, id := range n.pendingBuf {
			visited.Visit(id)
			err := n.processRecursively(id, results, visited, level, top)
			if err != nil {
				n.graph.pools.visitedLists.Return(visited)
				return err
			}
		}
		n.graph.pools.visitedLists.Return(visited)
		// use dynamic max connections only during tombstone cleanup
		maxConnections = n.maximumConnections(level)
	} else {
		for {
			if err := n.ctx.Err(); err != nil {
				return err
			}
			if err := n.pickEntrypoint(ctx, level); err != nil {
				return errors.Wrap(err, "pick entrypoint at level beginning")
			}
			if n.bootstrapped {
				return nil
			}
			eps := priorityqueue.NewMin[any](1)
			eps.Insert(n.entryPointID, n.entryPointDist)
			var err error

			results, err = n.graph.searchLayerByVectorWithDistancer(ctx, n.nodeVec, eps, n.graph.efConstruction,
				level, nil, n.distancer)
			if err != nil {
				return errors.Wrapf(err, "search layer at level %d", level)
			}

			if level > 0 || results.Len() > 0 {
				break
			}

			n.graph.pools.pqResults.Put(results)
			if err := n.leaveTombstones(); err != nil {
				return err
			}
			if n.bootstrapped {
				return nil
			}
		}

		n.graph.insertMetrics.findAndConnectSearch(before)
		before = time.Now()
	}

	if err := n.graph.selectNeighborsHeuristic(results, maxConnections-total, n.denyList); err != nil {
		return errors.Wrap(err, "heuristic")
	}

	n.graph.insertMetrics.findAndConnectHeuristic(before)
	before = time.Now()

	// // for distributed spike
	// neighborsAtLevel[level] = neighbors

	neighbors := make([]uint64, total, total+results.Len())
	copy(neighbors, extraIDs)
	for results.Len() > 0 {
		id := results.Pop().ID
		if id == n.nodeID {
			// the heuristic denies the node itself but is skipped when the
			// search returned fewer results than the layer holds
			continue
		}
		neighbors = append(neighbors, id)
	}

	n.graph.pools.pqResults.Put(results)

	if err := n.writeLayer(level, neighbors); err != nil {
		return err
	}
	neighborsCpy := neighbors

	if !n.tombstoneCleanupNodes {
		for _, neighborID := range neighborsCpy {
			if err := n.connectNeighborAtLevel(neighborID, level); err != nil {
				return errors.Wrapf(err, "connect neighbor %d", neighborID)
			}
		}
	}

	if len(neighbors) > 0 {
		// there could be no neighbors left, if all are marked deleted, in this
		// case, don't change the entrypoint
		nextEntryPointID := neighborsCpy[len(neighbors)-1]
		if nextEntryPointID == n.nodeID {
			return nil
		}

		n.entryPointID = nextEntryPointID
	}

	n.graph.insertMetrics.findAndConnectUpdateConnections(before)
	return nil
}

// writeLayer replaces the node's links at level with neighbors, keeping the
// links concurrent inserts appended to the node since the level started: all
// of them for a new node, the ones outside snapshotBuf for a rewired one. The
// appended links fill the layer up to its capacity in the order they arrived;
// a link that does not fit is dropped, its node still links to this one. The
// write and the commit log entry happen under the node lock, so the log
// replays in the order the links were made.
func (n *neighborFinderConnector) writeLayer(level int, neighbors []uint64) error {
	n.node.Lock()
	defer n.node.Unlock()

	links := neighbors
	if room := n.maximumConnections(level) - len(neighbors); room > 0 &&
		n.node.connections.LenAtLayer(uint8(level)) > 0 {
		n.connectionsBuf = n.node.connections.CopyLayer(n.connectionsBuf[:0], uint8(level))
		copied := false
		for _, id := range n.connectionsBuf {
			if id == n.nodeID || n.denyList.Contains(id) ||
				containsID(n.snapshotBuf, id) || containsID(links, id) {
				continue
			}
			if !copied {
				links = append(make([]uint64, 0, len(neighbors)+room), neighbors...)
				copied = true
			}
			links = append(links, id)
			if room--; room == 0 {
				break
			}
		}
	}

	n.node.connections.ReplaceLayer(uint8(level), links)
	if err := n.graph.commitLog.ReplaceLinksAtLevel(n.nodeID, level, links); err != nil {
		return errors.Wrapf(err, "ReplaceLinksAtLevel node %d at level %d", n.nodeID, level)
	}
	return nil
}

func containsID(ids []uint64, needle uint64) bool {
	for _, id := range ids {
		if id == needle {
			return true
		}
	}
	return false
}

func (n *neighborFinderConnector) connectNeighborAtLevel(neighborID uint64,
	level int,
) error {
	neighbor := n.graph.nodeByID(neighborID)
	if skip := n.skipNeighbor(neighborID, neighbor); skip {
		return nil
	}

	neighbor.Lock()
	defer neighbor.Unlock()
	if level > neighbor.levelNoLock() {
		// upgrade neighbor level if the level is out of sync due to a delete re-assign
		neighbor.upgradeToLevelNoLock(level)
	}
	// Reuse connectionsBuf to avoid allocations
	n.connectionsBuf = neighbor.connections.CopyLayer(n.connectionsBuf[:0], uint8(level))
	currentConnections := n.connectionsBuf
	if containsID(currentConnections, n.nodeID) {
		// the neighbor joined meanwhile and already linked to this node
		return nil
	}

	maximumConnections := n.maximumConnections(level)
	if len(currentConnections) >= maximumConnections {
		return n.pruneNeighborAtLevel(neighbor, neighborID, level, currentConnections, maximumConnections)
	}

	// we can simply append
	// updatedConnections = append(currentConnections, n.nodeID)
	neighbor.appendConnectionAtLevelNoLock(level, n.nodeID, maximumConnections)
	return n.graph.commitLog.AddLinkAtLevel(neighborID, level, n.nodeID)
}

// pruneNeighborAtLevel makes room for the node in a full list of connections. The
// caller holds the lock of the neighbor.
func (n *neighborFinderConnector) pruneNeighborAtLevel(neighbor *vertex, neighborID uint64,
	level int, currentConnections []uint64, maximumConnections int,
) error {
	// we need to run the heuristic

	candidates := priorityqueue.NewMax[any](len(currentConnections) + 1)

	// tombstones don't compete with live nodes for a slot: pruned down to them, a
	// node leaves the live part of the graph behind. They only get what's left,
	// until cleanup they can still be the one way to reach another node. That goes
	// for this node too, if its delete has overtaken its insert.
	live, tombstoned := n.graph.splitOffTombstones(currentConnections)
	if n.graph.hasTombstone(n.nodeID) {
		tombstoned = append(tombstoned, n.nodeID)
	} else {
		dist, found, err := n.distToNeighbor(n.nodeID, neighborID)
		if err != nil {
			return err
		}
		if !found {
			// there is nothing we can do now
			return nil
		}
		candidates.Insert(n.nodeID, dist)
	}

	for _, existingConnection := range live {
		dist, found, err := n.distToNeighbor(existingConnection, neighborID)
		if err != nil {
			return err
		}
		if found {
			candidates.Insert(existingConnection, dist)
		}
	}

	// no deny list: the inserting node is a candidate here and denies
	// itself in n.denyList
	err := n.graph.selectNeighborsHeuristic(candidates, maximumConnections, nil)
	if err != nil {
		return errors.Wrap(err, "connect neighbors")
	}

	neighbor.resetConnectionsAtLevelNoLock(level)
	if err := n.graph.commitLog.ClearLinksAtLevel(neighborID, uint16(level)); err != nil {
		return err
	}

	ids := make([]uint64, 0, candidates.Len()+len(tombstoned))
	for candidates.Len() > 0 {
		ids = append(ids, candidates.Pop().ID)
	}
	ids = append(ids, tombstoned[:min(len(tombstoned), maximumConnections-len(ids))]...)
	for _, id := range ids {
		if err := n.graph.commitLog.AddLinkAtLevel(neighborID, level, id); err != nil {
			return err
		}
	}
	neighbor.appendConnectionsAtLevelNoLock(level, ids, maximumConnections)

	return nil
}

// distToNeighbor reports found=false if one of the two was deleted in the meantime.
func (n *neighborFinderConnector) distToNeighbor(id, neighborID uint64) (dist float32, found bool, err error) {
	dist, err = n.graph.distBetweenNodes(id, neighborID)
	if err == nil {
		return dist, true, nil
	}

	var e storobj.ErrNotFound
	if errors.As(err, &e) {
		n.graph.handleDeletedNode(e.DocID, "connectNeighborAtLevel")
		return 0, false, nil
	}
	return 0, false, errors.Wrapf(err, "dist between %d and %d", id, neighborID)
}

func (n *neighborFinderConnector) skipNeighbor(neighborID uint64, neighbor *vertex) bool {
	if neighbor == n.node {
		// don't connect to self
		return true
	}

	if neighbor == nil || n.graph.hasTombstone(neighborID) {
		// don't connect to tombstoned nodes. This would only increase the
		// cleanup that needs to be done. Even worse: A tombstoned node can be
		// cleaned up at any time, also while we are connecting to it. So,
		// while the node still exists right now, it might already be nil in
		// the next line, which would lead to a nil-pointer panic.
		return true
	}

	return false
}

func (n *neighborFinderConnector) maximumConnections(level int) int {
	if level == 0 {
		return n.graph.maximumConnectionsLayerZero
	}

	return n.graph.maximumConnections
}

// pickEntrypoint makes n.entryPointID a node the search at level can start
// from. A candidate that is gone from the graph or from the object store is
// tombstoned by tryEpCandidate, and the global entrypoint is repaired past
// every node found unusable so far, so each round rules out a node until one
// is usable or none is left, when the inserting node becomes the entrypoint
// itself. A node under maintenance is usable: writeLayer keeps the links it
// receives meanwhile. One without links at the level yet is skipped as long
// as another node can be found, since a search from it finds nothing.
func (n *neighborFinderConnector) pickEntrypoint(ctx context.Context, level int) error {
	candidate := n.entryPointID
	var deny helpers.AllowList
	acceptUnlinked := false
	for {
		ok, err := n.tryEpCandidate(candidate, level, acceptUnlinked)
		if err != nil || ok {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := n.ctx.Err(); err != nil {
			return err
		}

		if deny == nil {
			deny = n.denyList.WrapOnWrite()
		}
		deny.Insert(candidate)
		next, err := n.graph.repairGlobalEntrypoint(candidate, deny)
		if err == nil {
			candidate = next
			continue
		}
		if !errors.Is(err, errNoUsableEntrypoint) {
			return fmt.Errorf("global entrypoint repair: %w", err)
		}

		bootstrapped, err := n.graph.bootstrapEntrypoint(n.nodeID, n.node, n.nodeVec)
		if err != nil {
			return err
		}
		if bootstrapped {
			n.bootstrapped = true
			return nil
		}
		// another node is live but was not found: it is unlinked and under
		// maintenance, or it joined after the scan passed it. Start over
		// accepting whatever is live.
		deny = nil
		acceptUnlinked = true
		candidate = n.graph.getEntrypoint()
	}
}

// leaveTombstones gets an insert out of a part of the graph with nothing but
// tombstones in reach. It can't link to any of them, and a node without edges is
// out of reach of every search for good: tombstone cleanup only visits nodes that
// have tombstoned neighbors. So the node takes over from the dead entrypoint or, if
// a concurrent insert was first, starts over from that one. The search may have come
// from a local entrypoint, in which case the global one gets its turn first.
func (n *neighborFinderConnector) leaveTombstones() error {
	if global := n.graph.getEntrypoint(); global != n.entryPointID {
		n.entryPointID = global
		return nil
	}

	tookOver, err := n.graph.takeOverDeadEntrypoint(n.nodeID, n.node, n.nodeVec)
	if err != nil {
		return err
	}
	n.bootstrapped = tookOver
	n.entryPointID = n.graph.getEntrypoint()
	return nil
}

func (n *neighborFinderConnector) tryEpCandidate(candidate uint64, level int, acceptUnlinked bool) (bool, error) {
	if candidate == n.nodeID {
		// a leftover of an earlier attempt at this id has no links
		return false, nil
	}

	node := n.graph.nodeByID(candidate)
	if node == nil {
		return false, nil
	}

	if !acceptUnlinked {
		// a node being inserted has no links at the levels it has not reached
		// yet: a search from it finds nothing, the global entrypoint is better
		node.Lock()
		unlinked := node.maintenanceNoLock() && node.connections.LenAtLayer(uint8(level)) == 0
		node.Unlock()
		if unlinked {
			return false, nil
		}
	}

	var dist float32
	var err error
	if n.distancer == nil {
		dist, err = n.graph.distToNode(n.distancer, candidate, n.nodeVec)
	} else {
		dist, err = n.distancer.DistanceToNode(candidate)
	}
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			n.graph.handleDeletedNode(e.DocID, "tryEpCandidate")
			return false, nil
		}
		return false, fmt.Errorf("calculate distance between insert node and entrypoint: %w", err)
	}

	// we were able to calculate a distance, we're good
	n.entryPointDist = dist
	n.entryPointID = candidate
	return true, nil
}
