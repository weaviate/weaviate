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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// insertSearchSources runs the searches of the inserts of the doc ids from
// from on, none of them applied, over the index as it is, and returns how
// many members were sources in them and the postings they loaded. The doc
// ids are of vectors the index does not hold.
func (f *persistentFixture) insertSearchSources(t *testing.T, from, planned int) (sources, loads int) {
	t.Helper()
	ctx := persistentCtx()
	p := f.index
	var err error
	p.mu.RLock()
	for i := 0; i < planned && err == nil; i++ {
		var work SearchStats
		plan := newGrowPlan()
		plan.work = &work
		err = p.g.plan(ctx, plan, uint64(from+i), distancer.Normalize(f.vectors[from+i]))
		sources += work.VectorsScanned - work.SourcesCut
		loads += work.PostingsLoaded
	}
	p.mu.RUnlock()
	require.NoError(t, err)
	require.Positive(t, loads, "the searches of the inserts loaded postings")
	return sources, loads
}

// The limit of sources of the search of an insert a node sets (InsertSources,
// from POSTINGEDGE_INSERT_SOURCES) over copies of one index in memory laid
// out by posting, the node's default. Unset, it is the default of the index,
// DefaultInsertSources; a positive number is the limit, and with a small one
// the searches of the inserts follow the edges of fewer members a posting; a
// negative number is no limit, and so is one no posting reaches: the searches
// are those with none. What a test set for itself stays whatever the node
// says. The index tells its limit, 0 for none, in the line it logs when it
// opens, and it is the one of the setting once it is opened again.
func TestPersistentInsertSourcesFromTheNode(t *testing.T) {
	t.Parallel()
	const planned = 8
	const limit = 4
	const held = persistentBase + 100
	f := memFixture(t, held+planned, func(cfg *PersistentConfig) { cfg.noMaintenance = true })
	f.add(t, 0, held)
	require.NoError(t, f.index.Flush())

	limitOf := func(c *persistentFixture) int {
		c.index.mu.RLock()
		defer c.index.mu.RUnlock()
		return c.index.g.insertSources
	}
	// With no limit, by the switch of the tests: what every copy is compared
	// with.
	none := f.copiedWith(t, func(cfg *PersistentConfig) { cfg.insertSources = -1 })
	wantSources, wantLoads := none.insertSearchSources(t, held, planned)
	require.Greater(t, wantSources, 2*limit*wantLoads,
		"the postings have more sources a search of an insert than the limit of the test")

	tests := []struct {
		name string
		// node is the setting of the node and own what a test set for itself.
		node, own int
		// want is the limit the index searches its inserts with, and told
		// what it says of it: 0 for none.
		want, told int
		// cut tells that the searches follow the edges of fewer members, and
		// same that they are those with no limit.
		cut, same bool
	}{
		{name: "unset: the default of the index", want: DefaultInsertSources, told: DefaultInsertSources},
		{name: "a limit", node: limit, want: limit, told: limit, cut: true},
		{name: "one no posting reaches", node: 1 << 20, want: 1 << 20, told: 1 << 20, same: true},
		{name: "no limit", node: -1, want: -1, told: 0, same: true},
		{name: "what a test set stays", node: 1 << 20, own: limit, want: limit, told: limit, cut: true},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			watched, hook := watchedBy(t, fmt.Sprintf("InsertSourcesOfTheNode%d", i))
			c := f.copiedWith(t, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.InsertSources, cfg.insertSources = tt.node, tt.own
			})
			check := func(at string) {
				t.Helper()
				require.Equal(t, tt.want, limitOf(c), "%s: the limit of the search of an insert", at)
				require.Equal(t, tt.told, c.index.InsertSources(), "%s: what the index says its limit is", at)
				on := healLines(hook, "postingedge_mode")
				require.NotEmpty(t, on, at)
				require.Equal(t, tt.told, on[len(on)-1].Data["insert_sources"], "%s: the line of the index", at)
				sources, loads := c.insertSearchSources(t, held, planned)
				switch {
				case tt.cut:
					require.Less(t, sources*wantLoads, wantSources*loads,
						"%s: the searches of the inserts follow the edges of fewer members a posting", at)
				case tt.same:
					require.Equal(t, wantSources, sources, "%s: the searches of the inserts are those with no limit", at)
					require.Equal(t, wantLoads, loads, at)
				default:
					require.LessOrEqual(t, sources*wantLoads, wantSources*loads, "%s: the default limit adds no source", at)
				}
			}
			check("opened")
			c.restart(t)
			check("opened again")
		})
	}
}
