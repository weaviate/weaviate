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

package postingedge

// persistentMemHeap is what the index keeps in memory, by part, as counted
// from its tables and not measured: what a heap measure is split by
// (memedges-diag, the harness of the prototype). Bytes are of capacities.
type persistentMemHeap struct {
	Live     int `json:"live"`
	Keys     int `json:"keys"`
	Postings int `json:"postingsGivenOut"`
	// The routing codes (sidecar.codes), by doc id: RoutingCodeWords words a
	// doc id the index has room for.
	RoutingCodeWords int   `json:"routingCodeWords"`
	RoutingCodeBytes int64 `json:"routingCodeBytes"`
	// What an index in memory keeps there (grow_mem.go): the scan codes, the
	// lists with their distances and degrees, by page, and the members.
	ScanCodeWords int          `json:"scanCodeWords"`
	Mem           memHeapStats `json:"mem"`
	// The tables by doc id: the posting map and the slots (4 B each), and
	// live, deleted and the byte of the healing (1 B each); the tables by
	// posting (PostingArrayBytes): sizes, retired, the counts of writes, the
	// halo counts, the marked postings.
	PostingOfBytes    int64 `json:"postingOfBytes"`
	SlotOfBytes       int64 `json:"slotOfBytes"`
	FlagBytes         int64 `json:"flagBytes"`
	PostingArrayBytes int64 `json:"postingArrayBytes"`
	// What the healing keeps: the recent vectors and their deposits, counted,
	// with their heap estimated at healRecentHeap and healDepositHeap each;
	// the estimators kept with their vectors, now and at most; the members
	// the healing keeps of the postings in the rows mode (KeptBytes).
	Recents                int   `json:"recents"`
	RecentBytes            int64 `json:"recentBytesEstimated"`
	Deposits               int   `json:"deposits"`
	DepositBytes           int64 `json:"depositBytesEstimated"`
	KeptEstimatorBytes     int64 `json:"keptEstimatorBytes"`
	KeptEstimatorPeakBytes int64 `json:"keptEstimatorPeakBytes"`
	KeptBytes              int64 `json:"keptMembersBytes"`
	// The index of the deposits by member (healHolders): its heap, counted
	// from its capacities, and the entries of deposits it holds.
	DepositIndexBytes   int64 `json:"depositIndexBytes"`
	DepositIndexEntries int   `json:"depositIndexEntries"`
	// The blocks the healing keeps for the next ones, and the heap of their
	// largest buffers (growHeal.poolBytes).
	PoolBlocks int   `json:"poolBlocks"`
	PoolBytes  int64 `json:"poolBytes"`
	// What waits of the rows of an index in rows (one switched from memory
	// too): the changes, and their heap as the index estimates it
	// (pendingHeap).
	PendingMembers int64 `json:"pendingMembers"`
	PendingBytes   int64 `json:"pendingBytesEstimated"`
	// What the index read: of its store (lsmkv), and exact vectors from
	// their file, since it opened.
	StoreReads     int64 `json:"storeReads"`
	StoreReadBytes int64 `json:"storeReadBytes"`
	VectorReads    int64 `json:"vectorReads"`
}

// The heap a recent vector takes in the healing (a healRecent of 112 B, its
// entry in the map of the recent vectors and its place in the line), and a
// deposit (its two slices of 16 entries and its header): estimates, by
// count.
const (
	healRecentHeap  = 140
	healDepositHeap = 176
)

// memHeap counts what the index keeps in memory, by part. An index with no
// base counts nothing but its doc ids.
func (p *Persistent) memHeap() persistentMemHeap {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var h persistentMemHeap
	g := p.g
	if g == nil {
		return h
	}
	h.Live, h.Keys, h.Postings = g.meta.Live, g.meta.Keys, g.meta.Postings
	h.RoutingCodeWords, h.ScanCodeWords = g.meta.RoutingCodeWords, g.meta.ScanCodeWords
	if side := g.st.side; side != nil {
		h.RoutingCodeBytes = int64(8 * cap(side.codes))
		h.PostingOfBytes = int64(4 * cap(side.postingOf))
	}
	if g.mem != nil {
		h.Mem = g.mem.heap()
	}
	h.SlotOfBytes = int64(4 * cap(g.slotOf))
	h.FlagBytes = int64(cap(g.live) + cap(g.deleted))
	h.PostingArrayBytes = int64(4*cap(g.size)+cap(g.retired)+8*cap(g.rowSeq)+8*cap(g.memberSeq)+8*cap(g.listSeq)+
		4*cap(g.haloAdded)+8*cap(g.haloWholeSeq)+cap(g.markedPostings)) + int64(24*cap(g.st.centroids.vectors))
	if heal := g.heal; heal != nil {
		s := heal.snapshot()
		h.FlagBytes += int64(cap(heal.state))
		h.Recents, h.Deposits = s.RecentVectors, s.Deposits
		h.RecentBytes, h.DepositBytes = int64(s.RecentVectors)*healRecentHeap, int64(s.Deposits)*healDepositHeap
		h.KeptEstimatorBytes, h.KeptEstimatorPeakBytes = s.KeptEstimatorBytes, s.KeptEstimatorPeakBytes
		h.KeptBytes = s.KeptBytes
		h.DepositIndexBytes, h.DepositIndexEntries = s.DepositIndexBytes, s.DepositIndexEntries
		h.PoolBlocks, h.PoolBytes = heal.poolBytes()
	}
	if g.pending != nil {
		h.PendingMembers, h.PendingBytes = g.pendingMembers, g.pendingHeap()
	}
	h.StoreReads, h.StoreReadBytes = g.storeReadN.Load(), g.storeReadBytes.Load()
	h.VectorReads = g.vectorReads.Load()
	return h
}
