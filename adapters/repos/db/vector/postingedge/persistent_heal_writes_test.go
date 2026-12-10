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

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// A worker of the healing applies its block while the applier of a batch of
// inserts holds writeMu with the index let go: here, while the batch reads
// ahead the vectors of its splits, before it takes the index for its first
// insert. The batch then goes in whole, and the index is whole and healed.
// When every apply of a block took writeMu, as the one writer, the worker
// waited for the whole batch.
func TestPersistentHealAppliesWhileABatchHoldsWriteMu(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const batch = 8
	const total = brakeBase + 160
	heal := healConfig{form: healFormCentroids, blockPostings: 2, loose: true}
	f := newHealFixture(t, total+batch, heal, func(cfg *PersistentConfig) { cfg.BaseSize = brakeBase })
	f.add(t, 0, total)
	stats, on := f.index.healStats()
	require.True(t, on)
	require.Positive(t, stats.OpenPostings, "open postings for a block")
	plans := f.planned(t, total, total+batch)

	type stepped struct {
		worked bool
		err    error
	}
	steps := make(chan stepped, 1)
	var during *stepped
	f.index.batches.onPrefetch = func(map[uint64][]float32) {
		enterrors.GoWrapper(func() {
			worked, err := f.index.healStep(ctx)
			steps <- stepped{worked: worked, err: err}
		}, testLogger())
		select {
		case s := <-steps:
			during = &s
		case <-time.After(30 * time.Second):
		}
	}
	f.index.applyBatch(ctx, plans)
	f.index.batches.onPrefetch = nil
	for _, e := range plans {
		require.NoError(t, e.err, "doc %d", e.id)
	}
	if during == nil {
		// Wait for it, not to leave it running past the test.
		select {
		case <-steps:
		case <-time.After(time.Minute):
		}
		require.FailNow(t, "the worker did not apply its block while the batch held writeMu")
	}
	require.NoError(t, during.err)
	require.True(t, during.worked, "the worker crossed a block")

	stats, _ = f.index.healStats()
	require.Positive(t, stats.Blocks, "the block was applied")
	f.covered(t, "after the batch")
	f.healChecked(t, "after the batch")
	f.healed(t, "healed")
}
