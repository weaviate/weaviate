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

import (
	"slices"

	"github.com/pkg/errors"
)

// healHolders indexes the deposits the healing keeps by member (D2 of the
// audit of the index in memory, the user's order of 4 December): for every
// doc id, the recent vectors whose deposit holds it. A vector the cleanup
// takes out of the index is taken out of those deposits and of no other
// (growHeal.forget), where it was taken out of every recent vector's.
//
// A node is one entry of one deposit, the one a recent vector keeps
// (healRecent.dep), and is in two chains: that of its member, both ways, from
// head by doc id, and that of its owner, one way, from healRecent.held. Nodes
// are numbered from 1, 0 for none, in an arena whose free nodes are chained
// by next. Dense by doc id, no Go map: 4 bytes a doc id (head), healHolderBytes
// an entry of a deposit, 16 times that a full deposit, and nothing more a
// recent vector (held sits in what healRecent pads). The arena is let go once
// no vector is recent (growHeal.heal), the most a backlog held.
//
// Only the writer changes it, with the index held for writing or growHeal.mu
// (writeHeld, heal, forget), as it changes what the healing keeps of the
// deposits; nobody else reads it.
type healHolders struct {
	head  []int32
	nodes []healHolder
	free  int32
	used  int
}

// healHolder is a node of healHolders: member is in the deposit of owner;
// next and prev chain the nodes of member, and nextOwn those of owner.
type healHolder struct {
	member, owner uint32
	next, prev    int32
	nextOwn       int32
}

// healHolderBytes is the heap of a node of healHolders.
const healHolderBytes = 20

// grow gives the index room for the doc ids [0, keys).
func (hs *healHolders) grow(keys int) {
	if keys > len(hs.head) {
		hs.head = append(hs.head, make([]int32, keys-len(hs.head))...)
	}
}

// node returns node n, which is not 0.
func (hs *healHolders) node(n int32) *healHolder { return &hs.nodes[n-1] }

// link notes that member is in the deposit of recent vector owner, r.
func (hs *healHolders) link(owner uint32, r *healRecent, member uint32) {
	hs.grow(int(member) + 1)
	n := hs.free
	if n != 0 {
		hs.free = hs.node(n).next
	} else {
		hs.nodes = append(hs.nodes, healHolder{})
		n = int32(len(hs.nodes))
	}
	first := hs.head[member]
	*hs.node(n) = healHolder{member: member, owner: owner, next: first, nextOwn: r.held}
	if first != 0 {
		hs.node(first).prev = n
	}
	hs.head[member], r.held = n, n
	hs.used++
}

// unlinkMember takes node n out of the chain of its member.
func (hs *healHolders) unlinkMember(n int32) {
	x := hs.node(n)
	if x.prev != 0 {
		hs.node(x.prev).next = x.next
	} else {
		hs.head[x.member] = x.next
	}
	if x.next != 0 {
		hs.node(x.next).prev = x.prev
	}
}

// release frees node n, out of both its chains.
func (hs *healHolders) release(n int32) {
	*hs.node(n) = healHolder{next: hs.free}
	hs.free = n
	hs.used--
}

// set notes that the deposit of recent vector owner, r, is dep now, nil for
// none: what its old deposit held and dep does not goes, and what dep holds
// and it did not comes. It looks at the entries of the two deposits and at
// nothing else.
func (hs *healHolders) set(owner uint32, r *healRecent, dep *healDeposit) {
	var ids []uint32
	if dep != nil {
		ids = dep.ids
	}
	prev := int32(0)
	for n := r.held; n != 0; {
		x := hs.node(n)
		next := x.nextOwn
		if slices.Contains(ids, x.member) {
			prev, n = n, next
			continue
		}
		hs.unlinkMember(n)
		if prev != 0 {
			hs.node(prev).nextOwn = next
		} else {
			r.held = next
		}
		hs.release(n)
		n = next
	}
	for _, u := range ids {
		if !hs.holds(r, u) {
			hs.link(owner, r, u)
		}
	}
}

// holds tells whether the chain of recent vector r has member u.
func (hs *healHolders) holds(r *healRecent, u uint32) bool {
	for n := r.held; n != 0; n = hs.node(n).nextOwn {
		if hs.node(n).member == u {
			return true
		}
	}
	return false
}

// take takes member out of the index, and calls f with every recent vector
// whose deposit held it, in no order: f takes it out of the deposit. It
// returns how many there were.
func (hs *healHolders) take(member uint32, recents map[uint32]*healRecent, f func(owner uint32, r *healRecent)) (int64, error) {
	if int(member) >= len(hs.head) {
		return 0, nil
	}
	took := int64(0)
	for n := hs.head[member]; n != 0; n = hs.head[member] {
		x := *hs.node(n)
		// Out of the chain of the member first, so that a break found below
		// leaves no node of it behind.
		hs.head[member] = x.next
		if x.next != 0 {
			hs.node(x.next).prev = 0
		}
		r := recents[x.owner]
		if r == nil {
			hs.release(n)
			return took, errors.Errorf("doc %d is in the deposit of doc %d, which is not recent", member, x.owner)
		}
		// Out of the chain of the owner, at most as long as its deposit.
		prev := int32(0)
		at := r.held
		for at != 0 && at != n {
			prev, at = at, hs.node(at).nextOwn
		}
		if at == 0 {
			hs.release(n)
			return took, errors.Errorf("doc %d is in the deposit of doc %d, whose chain does not have it", member, x.owner)
		}
		if prev != 0 {
			hs.node(prev).nextOwn = x.nextOwn
		} else {
			r.held = x.nextOwn
		}
		hs.release(n)
		f(x.owner, r)
		took++
	}
	return took, nil
}

// letGo lets go of the arena once nothing is in it, as when no vector is
// recent: the most a backlog held does not stay. The chains by doc id are
// all empty, and stay.
func (hs *healHolders) letGo() {
	if hs.used == 0 {
		hs.nodes, hs.free = nil, 0
	}
}

// bytes returns the heap of the index.
func (hs *healHolders) bytes() int64 {
	return int64(4*cap(hs.head)) + int64(healHolderBytes*cap(hs.nodes))
}
