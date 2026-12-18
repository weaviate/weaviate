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
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// A seed that settles by a block crossed by code reads the deposits of its
// recent vectors into their lists once the last hold of its reading ended,
// with no lock of the index held (healBlock.flush): it must read nothing of
// the index there, which a writer changes meanwhile. An arrival whose doc id
// is past the room of the index gives the index a new state
// (growIndex.extend) while the first such block flushes: under the race
// detector, a read of the index there is a race. The healing then ends as it
// does with no arrival there, the arrival healed too.
func TestPersistentHealFlushReadsNothingOfTheIndex(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const base, arrivals = 900, 150
	const total = base + arrivals
	var (
		index   *Persistent
		far     uint64
		vector  []float32
		once    sync.Once
		flushes atomic.Int64
	)
	writers := enterrors.NewErrorGroupWrapper(testLogger())
	heal := healConfig{blockPostings: 3}
	heal.beforeFlush = func(context.Context) {
		flushes.Add(1)
		once.Do(func() {
			writers.Go(func() error {
				return index.AddBatch(ctx, []uint64{far}, [][]float32{vector})
			})
			// Nothing tells this block when the arrival is in: it flushes
			// next to it, or after it with nothing in between.
			time.Sleep(300 * time.Millisecond)
		})
	}
	f := newVotesFixture(t, total, base, heal)
	index = f.index
	f.add(t, 0, total)
	f.index.mu.RLock()
	far = uint64(f.index.g.meta.Keys) + 7
	f.index.mu.RUnlock()
	vector = near(f.vectors[0], 1, far)[0]

	_, err := f.index.healAll(ctx)
	require.NoError(t, err)
	require.NoError(t, writers.Wait())
	require.Positive(t, flushes.Load(), "seeds settled by blocks that read their deposits")
	require.True(t, f.index.ContainsDoc(far), "the arrival is held")
	f.healed(t, "healed")
}
