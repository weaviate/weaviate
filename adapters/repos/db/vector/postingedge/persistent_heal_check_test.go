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
	"testing"
	"time"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// A worker lets go of the postings of its block (growHeal.done) with pickMu
// held and not the index: a block may still be in flight once the check has
// the index to itself, and the check waits for it.
func TestPersistentHealCheckWaitsForTheBlockInFlight(t *testing.T) {
	t.Parallel()
	f := newHealFixture(t, persistentBase, healConfig{brakeEvery: -1}, nil)
	f.add(t, 0, persistentBase)
	h := f.index.g.heal
	const p = 0
	h.pickMu.Lock()
	h.busy[p] = struct{}{}
	h.pickMu.Unlock()
	freed := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(freed)
		time.Sleep(20 * time.Millisecond)
		h.pickMu.Lock()
		delete(h.busy, p)
		h.pickMu.Unlock()
	}, testLogger())
	f.healChecked(t, "with a block in flight")
	<-freed
}
