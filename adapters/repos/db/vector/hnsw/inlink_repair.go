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
	"math"
	"slices"
	"sync"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/priorityqueue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/entities/storobj"
)

// A search reaches a node at layer 0 only through a link pointing at it. The
// neighbor heuristic gives no node such an in-link: a neighbor whose list is
// full can prune the node on insert, and tombstone cleanup removes deleted
// nodes without replacing the in-links they held, since it only rewires the
// links of the nodes it visits. An outlier often holds a single in-link, so
// either path can leave a live node that no search finds, while the object
// stays readable by id (weaviate/weaviate#14418).
//
// The code below checks the nodes that lost a layer 0 in-link and gives each
// one that has none left a link from a node a search for its vector reaches
// from the entrypoint, so the node becomes reachable again, not just linked.
// It proves an in-link only through the node's own neighbors linking back,
// which holds for most nodes as links are mostly mutual. A node with an
// in-link from elsewhere may get one more than it needs. The repair only adds
// links, or replaces a link to a node that is gone, so it never cuts off
// another node.

// inLinkCandidates collects the nodes that lost a layer 0 in-link during a
// tombstone cleanup cycle
type inLinkCandidates struct {
	sync.Mutex
	ids map[uint64]struct{}
}

func newInLinkCandidates() *inLinkCandidates {
	return &inLinkCandidates{ids: map[uint64]struct{}{}}
}

func (c *inLinkCandidates) add(ids ...uint64) {
	if len(ids) == 0 {
		return
	}
	c.Lock()
	defer c.Unlock()
	for _, id := range ids {
		c.ids[id] = struct{}{}
	}
}

func (c *inLinkCandidates) list() []uint64 {
	c.Lock()
	defer c.Unlock()
	out := make([]uint64, 0, len(c.ids))
	for id := range c.ids {
		out = append(out, id)
	}
	return out
}

// repairInLinksBeforeRemoval runs before the nodes in deleteList leave the
// graph. Besides the nodes rewiring dropped, it checks every node a deleted
// node links to, as that link goes with it.
func (h *hnsw) repairInLinksBeforeRemoval(deleteList helpers.AllowList,
	candidates *inLinkCandidates, shouldStop func() bool,
) (bool, error) {
	var buf []uint64
	it := deleteList.Iterator()
	for id, ok := it.Next(); ok; id, ok = it.Next() {
		if shouldStop() {
			it.Stop()
			return false, nil
		}
		if node := h.nodeByID(id); node != nil {
			buf = layerZeroOf(node, buf)
			candidates.add(buf...)
		}
	}
	it.Stop()

	h.resetLock.RLock()
	defer h.resetLock.RUnlock()
	return h.ensureInLinks(candidates.list(), deleteList, shouldStop)
}

// liveNode returns the node with id unless it is gone, tombstoned or in dead.
// Links from such a node do not count, it leaves the graph.
func (h *hnsw) liveNode(id uint64, dead helpers.AllowList) *vertex {
	if dead != nil && dead.Contains(id) {
		return nil
	}
	if h.hasTombstone(id) {
		return nil
	}
	return h.nodeByID(id)
}

func layerZeroOf(node *vertex, buf []uint64) []uint64 {
	node.Lock()
	defer node.Unlock()
	if node.connections.Layers() == 0 {
		return buf[:0]
	}
	return node.connections.CopyLayer(buf[:0], 0)
}

// hasLiveBackLink reports whether a live node in outs other than exclude
// links to id at layer 0. buf is scratch space for the links it reads.
func (h *hnsw) hasLiveBackLink(id uint64, outs []uint64, exclude uint64,
	dead helpers.AllowList, buf *[]uint64,
) bool {
	for _, out := range outs {
		if out == id || out == exclude {
			continue
		}
		node := h.liveNode(out, dead)
		if node == nil {
			continue
		}
		*buf = layerZeroOf(node, *buf)
		if containsID(*buf, id) {
			return true
		}
	}
	return false
}

// inLinkScratch holds the buffers one ensureInLinks call reuses for every
// node it checks, as inserts run it on their hot path
type inLinkScratch struct {
	outs  []uint64
	links []uint64
}

// ensureInLinks gives each live node in ids that has no proven layer 0 in-link
// one from a nearby live node. Nodes in dead count as gone. It sorts ids.
func (h *hnsw) ensureInLinks(ids []uint64, dead helpers.AllowList,
	shouldStop func() bool,
) (ok bool, err error) {
	if len(ids) == 0 {
		return true, nil
	}
	slices.Sort(ids)
	var scratch inLinkScratch
	for i, id := range ids {
		if shouldStop != nil && shouldStop() {
			return false, nil
		}
		if i > 0 && ids[i-1] == id {
			continue
		}
		if err := h.ensureInLink(id, dead, &scratch); err != nil {
			return false, errors.Wrapf(err, "ensure in-link of node %d", id)
		}
	}
	return true, nil
}

func (h *hnsw) ensureInLink(id uint64, dead helpers.AllowList, scratch *inLinkScratch) error {
	node := h.liveNode(id, dead)
	if node == nil {
		return nil
	}
	scratch.outs = layerZeroOf(node, scratch.outs)
	outs := scratch.outs
	if h.hasLiveBackLink(id, outs, math.MaxUint64, dead, &scratch.links) {
		return nil
	}
	if h.isOnlyLiveNode(id, outs, dead) {
		return nil
	}

	hosts, err := h.reachableHosts(id)
	if err != nil {
		return err
	}
	for _, host := range hosts {
		if host == id {
			continue
		}
		linked, err := h.linkFromHost(host, id, dead)
		if err != nil {
			return err
		}
		if linked {
			return nil
		}
	}

	h.logger.WithFields(logrus.Fields{
		"action": "hnsw_inlink_repair",
		"class":  h.className,
		"shard":  h.shardName,
		"node":   id,
	}).Warnf("class %s: shard %s: node %d has no in-link and no node near it has room for one",
		h.className, h.shardName, id)
	return nil
}

// isOnlyLiveNode reports whether id has no live neighbor and is the
// entrypoint, as in a graph that holds a single live node
func (h *hnsw) isOnlyLiveNode(id uint64, outs []uint64, dead helpers.AllowList) bool {
	if h.getEntrypoint() != id {
		return false
	}
	for _, out := range outs {
		if out != id && h.liveNode(out, dead) != nil {
			return false
		}
	}
	return true
}

// reachableHosts searches layer 0 for the vector of id the way an insert does
// and returns the nodes it reached, closest first. Every one of them is
// reachable from the entrypoint, so a link from it makes id reachable.
func (h *hnsw) reachableHosts(id uint64) ([]uint64, error) {
	var (
		vec       []float32
		distancer compressionhelpers.CompressorDistancer
		err       error
	)
	if h.compressed.Load() {
		distancer, err = h.compressor.NewDistancerFromID(id)
	} else {
		vec, err = h.cache.Get(context.Background(), id)
	}
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			h.handleDeletedNode(e.DocID, "reachableHosts")
			return nil, nil
		}
		return nil, errors.Wrapf(err, "get vector of node %d", id)
	}

	h.RLock()
	entrypoint := h.entryPointID
	maxLayer := h.currentMaximumLayer
	h.RUnlock()

	ctx := h.shutdownCtx
	entrypoint, err = h.findBestEntrypointForNode(ctx, maxLayer, 0, entrypoint, vec, distancer)
	if err != nil {
		return nil, errors.Wrap(err, "find entrypoint at layer 0")
	}
	dist, err := h.distToNode(distancer, entrypoint, vec)
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			return nil, nil
		}
		return nil, errors.Wrapf(err, "distance to entrypoint %d", entrypoint)
	}
	eps := priorityqueue.NewMin[any](1)
	eps.Insert(entrypoint, dist)
	results, err := h.searchLayerByVectorWithDistancer(ctx, vec, eps, h.efConstruction, 0, nil, distancer)
	if err != nil {
		return nil, errors.Wrap(err, "search layer 0")
	}
	hosts := make([]uint64, results.Len())
	for i := len(hosts) - 1; i >= 0; i-- {
		hosts[i] = results.Pop().ID
	}
	h.pools.pqResults.Put(results)
	return hosts, nil
}

// linkFromHost adds a layer 0 link from host to id. A full host only gives up
// a link to a node that is gone.
func (h *hnsw) linkFromHost(hostID, id uint64, dead helpers.AllowList) (bool, error) {
	host := h.liveNode(hostID, dead)
	if host == nil {
		return false, nil
	}
	links := layerZeroOf(host, nil)
	if containsID(links, id) {
		return true, nil
	}
	victim, hasVictim := uint64(0), false
	if len(links) >= h.maximumConnectionsLayerZero {
		for _, link := range links {
			if h.liveNode(link, dead) == nil {
				victim, hasVictim = link, true
				break
			}
		}
		if !hasVictim {
			return false, nil
		}
	}

	host.Lock()
	defer host.Unlock()
	if host.connections.Layers() == 0 {
		return false, nil
	}
	current := host.connections.CopyLayer(nil, 0)
	if containsID(current, id) {
		return true, nil
	}
	if len(current) < h.maximumConnectionsLayerZero {
		host.connections.InsertAtLayer(id, 0)
		if err := h.commitLog.AddLinkAtLevel(hostID, 0, id); err != nil {
			return false, errors.Wrapf(err, "add link %d -> %d", hostID, id)
		}
		return true, nil
	}
	pos := slices.Index(current, victim)
	if !hasVictim || pos < 0 {
		// the host filled up, or the gone node left its list, since its links
		// were read
		return false, nil
	}
	current[pos] = id
	host.connections.ReplaceLayer(0, current)
	if err := h.commitLog.ReplaceLinksAtLevel(hostID, 0, current); err != nil {
		return false, errors.Wrapf(err, "replace links of %d", hostID)
	}
	return true, nil
}
