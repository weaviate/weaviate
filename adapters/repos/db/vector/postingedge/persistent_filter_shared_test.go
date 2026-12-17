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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The flat search of a filter reads the byte of live of every allowed doc id,
// with the index held for reading only: of doc ids it did not find in a
// posting. An insert of a batch that writes next to the searches sets the
// byte of the doc id it gives a vector under liveMu, and its code and slot
// before it (grow_insert_shared.go): the flat search takes liveMu for reading
// around its read of the bytes, as the readers of every doc id do
// (ContainsDoc, Iterate), and reads the codes and slots of the doc ids it
// found live after it. Without it the race detector met the read of a byte
// and the write of the insert.
//
// What it answers is of the allowed doc ids only, whatever of them the index
// holds when it reads them, and every allowed doc id, once inserted.
func TestPersistentFlatSearchNextToSharedInserts(t *testing.T) {
	t.Parallel()
	ctx := concurrentCtx()
	const (
		total = sharedBase + 300
		k     = 10
	)
	f := newHealFixture(t, total, healConfig{form: healFormCentroids, blockPostings: 4, loose: true},
		func(cfg *PersistentConfig) {
			cfg.BaseSize = sharedBase
			// Every filter of the test is searched flat.
			withCutoff(2 * total)(cfg)
		})
	f.add(t, 0, sharedBase)
	f.healed(t, "the base")

	// The filter allows every other doc id of the base and every doc id the
	// inserts give a vector: what the flat search reads of them is what the
	// inserts write.
	allowed := make([]uint64, 0, total)
	for id := range uint64(total) {
		if id >= sharedBase || id%2 == 0 {
			allowed = append(allowed, id)
		}
	}
	allow := helpers.NewAllowList(allowed...)
	isAllowed := func(id uint64) bool { return id >= sharedBase || id%2 == 0 }

	var stop atomic.Bool
	var searches atomic.Int64
	readers := enterrors.NewErrorGroupWrapper(testLogger())
	for searcher := range 2 {
		readers.Go(func() error {
			for q := searcher; !stop.Load(); q++ {
				ids, _, err := f.index.SearchByVector(ctx, f.queries[q%len(f.queries)], k, allow, nil)
				if err != nil {
					return errors.Wrapf(err, "query %d", q)
				}
				if len(ids) != k {
					return errors.Errorf("query %d found %d of %d", q, len(ids), k)
				}
				for _, id := range ids {
					if !isAllowed(id) {
						return errors.Errorf("query %d found doc %d, which the filter does not allow", q, id)
					}
				}
				searches.Add(1)
				time.Sleep(readerPause)
			}
			return nil
		})
	}
	writers := enterrors.NewErrorGroupWrapper(testLogger())
	for writer := range 2 {
		writers.Go(func() error {
			for from := sharedBase + 10*writer; from < total; from += 20 {
				to := min(from+10, total)
				if err := f.index.AddBatch(ctx, sequentialIDs(to-from, uint64(from)), f.vectors[from:to]); err != nil {
					return errors.Wrapf(err, "add docs [%d, %d)", from, to)
				}
			}
			return nil
		})
	}
	require.NoError(t, writers.Wait())
	stop.Store(true)
	require.NoError(t, readers.Wait())

	f.index.mu.RLock()
	shared := f.index.g.stats.SharedInserts
	f.index.mu.RUnlock()
	require.Positive(t, shared, "inserts written next to the searches")
	require.Positive(t, searches.Load(), "flat searches next to them")

	// Once inserted, every allowed vector is found by the flat search: each
	// one is the nearest to itself.
	for id := uint64(sharedBase); id < total; id += 7 {
		ids, _, err := f.index.SearchByVector(ctx, f.vectors[id], 1, allow, nil)
		require.NoError(t, err)
		require.Equal(t, []uint64{id}, ids, "doc %d", id)
	}
}
