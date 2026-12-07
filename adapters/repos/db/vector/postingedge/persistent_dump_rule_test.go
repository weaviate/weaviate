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
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// The rule of the dump in the background of an index that dumps its lists to
// its rows (rowDump, which only the tests ask for: an index of a node keeps
// the log of its lists instead) is the config's (DumpInsertsPercent and
// DumpSeconds, which the server sets from POSTINGEDGE_DUMP_INSERTS_PERCENT
// and POSTINGEDGE_DUMP_SECONDS): 5 % of the live vectors inserted since the
// last dump, or 60 s, by default. The index says it in its one line when it
// opens (postingedge_mode), before its base too, with its mode, its
// efConstruction and its insert sources; an index that neither logs nor
// dumps its lists (rows, or healing by blocks) says so in the same line, one
// switched to rows says that it was, and an index of the default config says
// it keeps the log of its lists and does not dump them.
func TestPersistentDumpRuleAsGiven(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name                     string
		percent                  float64
		seconds                  int
		wantPercent, wantSeconds float64
	}{
		{name: "the default", wantPercent: 5, wantSeconds: 60},
		{name: "given", percent: 2.5, seconds: 30, wantPercent: 2.5, wantSeconds: 30},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			class := "DumpRule" + strings.ReplaceAll(tt.name, " ", "")
			watched, hook := watchedBy(t, class)
			f := memFixture(t, persistentBase+20, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.rowDump = true
				cfg.DumpInsertsPercent, cfg.DumpSeconds = tt.percent, tt.seconds
			})
			check := func(line *logrus.Entry, mode string) {
				t.Helper()
				assert.Equal(t, logrus.InfoLevel, line.Level)
				assert.Equal(t, mode, line.Data["mode"])
				assert.Equal(t, mode == modeRAMBlocks, line.Data["dumps"])
				assert.Equal(t, false, line.Data["edge_log"])
				assert.Equal(t, DefaultInsertSources, line.Data["insert_sources"])
				assert.Equal(t, tt.wantPercent, line.Data["inserts_percent"])
				assert.Equal(t, tt.wantSeconds, line.Data["seconds"])
				assert.Equal(t, f.uc.EFConstruction, line.Data["ef_construction"])
				assert.Equal(t, false, line.Data["block_heal"])
			}
			on := healLines(hook, "postingedge_mode")
			require.Len(t, on, 1, "one line says the mode, before the index has a base")
			check(on[0], modeRAMBlocks)

			f.add(t, 0, persistentBase+20)
			f.restart(t)
			on = healLines(hook, "postingedge_mode")
			require.Len(t, on, 2, "and again when it opens with its base")
			check(on[1], modeRAMBlocks)

			f.switched(t)
			f.restart(t)
			on = healLines(hook, "postingedge_mode")
			require.Len(t, on, 3, "and again when it opens switched to rows")
			check(on[2], modeRowsSwitched)
		})
	}

	t.Run("the default: the log of the lists", func(t *testing.T) {
		t.Parallel()
		watched, hook := watchedBy(t, "DumpRuleEdgeLog")
		f := memFixture(t, persistentBase+20, watched)
		check := func(line *logrus.Entry, mode string) {
			t.Helper()
			assert.Equal(t, mode, line.Data["mode"])
			assert.Equal(t, mode == modeRAMBlocks, line.Data["edge_log"])
			assert.Equal(t, false, line.Data["dumps"])
			assert.Equal(t, f.uc.EFConstruction, line.Data["ef_construction"])
			assert.Equal(t, DefaultInsertSources, line.Data["insert_sources"])
			assert.Equal(t, false, line.Data["block_heal"])
		}
		on := healLines(hook, "postingedge_mode")
		require.Len(t, on, 1, "one line says the mode, before the index has a base")
		check(on[0], modeRAMBlocks)
		f.add(t, 0, persistentBase+20)
		f.restart(t)
		on = healLines(hook, "postingedge_mode")
		require.Len(t, on, 2, "and again when it opens with its base")
		check(on[1], modeRAMBlocks)
		f.switched(t)
		f.restart(t)
		on = healLines(hook, "postingedge_mode")
		require.Len(t, on, 3, "and again when it opens switched to rows")
		check(on[2], modeRowsSwitched)
	})

	t.Run("an index that does not dump", func(t *testing.T) {
		t.Parallel()
		for _, mode := range []string{modeRows, modeRAMPages} {
			watched, hook := watchedBy(t, "DumpRuleNone"+mode)
			newPersistentFixtureWith(t, persistentBase, func(cfg *PersistentConfig) {
				watched(cfg)
				if mode == modeRAMPages {
					cfg.rowEdges, cfg.BlockHeal = false, true
				}
			})
			on := healLines(hook, "postingedge_mode")
			require.Len(t, on, 1, mode)
			assert.Equal(t, mode, on[0].Data["mode"])
			assert.Equal(t, false, on[0].Data["dumps"], mode)
			assert.Equal(t, false, on[0].Data["edge_log"], mode)
			assert.Equal(t, mode == modeRAMPages, on[0].Data["block_heal"], mode)
		}
	})

	t.Run("refused", func(t *testing.T) {
		t.Parallel()
		f := memFixture(t, persistentBase, nil)
		f.close(t)
		for _, tt := range []struct {
			name    string
			percent float64
			seconds int
			want    string
		}{
			{name: "a negative percentage", percent: -1, want: "dumpInsertsPercent"},
			{name: "a percentage over 100", percent: 101, want: "dumpInsertsPercent"},
			{name: "not a number", percent: math.NaN(), want: "dumpInsertsPercent"},
			{name: "negative seconds", seconds: -1, want: "dumpSeconds"},
		} {
			cfg := f.cfg
			cfg.DumpInsertsPercent, cfg.DumpSeconds = tt.percent, tt.seconds
			store, err := lsmkv.New(filepath.Join(f.root, "lsm"), f.root, testLogger(), nil, nil,
				cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop())
			require.NoError(t, err)
			_, err = Open(cfg, f.uc, store)
			require.ErrorContains(t, err, tt.want, tt.name)
			require.NoError(t, store.Shutdown(context.Background()))
		}
	})
}

// The rule at work, in the background: none while neither the share of the
// inserts nor the seconds are reached; and one once the seconds pass, with
// the share out of reach.
func TestPersistentDumpRuleInTheBackground(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		percent float64
		seconds int
		dumps   bool
	}{
		{name: "neither", percent: 100, seconds: 3600, dumps: false},
		{name: "the seconds", percent: 100, seconds: 1, dumps: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 40
			f := memFixture(t, total, func(cfg *PersistentConfig) {
				cfg.rowDump = true
				cfg.DumpInsertsPercent, cfg.DumpSeconds = tt.percent, tt.seconds
			})
			f.add(t, 0, persistentBase)
			require.NoError(t, f.index.Settle(persistentCtx()))
			before, _, _ := f.dumpState(t)
			// 40 inserts on a base of 200: 20 %, over 10 % and under 100 %.
			f.add(t, persistentBase, total)
			if tt.dumps {
				require.Eventually(t, func() bool {
					stats, _, _ := f.dumpState(t)
					return stats.Rounds > before.Rounds
				}, 30*time.Second, 10*time.Millisecond, "a dump in the background")
				return
			}
			time.Sleep(3 * dumpCheckEvery)
			stats, _, dirty := f.dumpState(t)
			require.Equal(t, before.Rounds, stats.Rounds, "no dump in the background")
			require.Positive(t, dirty, "postings dirty all along")
		})
	}
}

// The share of the inserts counts every insert since the index opened, or
// since its last dump: those that come before the dump in the background
// first looks count too. Inserted at once right after the open, 20 % of the
// vectors are a dump with a rule of 10 %, whatever the seconds.
func TestPersistentDumpRuleShareSinceOpen(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 40
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		cfg.rowDump = true
		cfg.DumpInsertsPercent, cfg.DumpSeconds = 10, 3600
	})
	f.add(t, 0, persistentBase)
	f.restart(t)
	before, _, _ := f.dumpState(t)
	require.NoError(t, f.index.AddBatch(persistentCtx(), sequentialIDs(total-persistentBase, persistentBase),
		f.vectors[persistentBase:total]))
	require.Eventually(t, func() bool {
		stats, _, _ := f.dumpState(t)
		return stats.Rounds > before.Rounds
	}, 30*time.Second, 10*time.Millisecond, "a dump in the background, by the share of the inserts")
}

// The line an index in memory says when it opens with its lists says where it
// read them from: its last checkpoint and the log since it (the default),
// with nothing repaired; or the dump to its rows, where it dumps to them.
func TestPersistentOpenSaysWhereItsListsCameFrom(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		rowDump bool
		from    string
	}{
		{name: "the log", from: loadedFromEdgeLog},
		{name: "the dump", rowDump: true, from: loadedFromDump},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			watched, hook := watchedBy(t, "OpenFrom"+strings.ReplaceAll(tt.name, " ", ""))
			const total = persistentBase + 60
			f := memFixture(t, total, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.rowDump = tt.rowDump
			})
			f.add(t, 0, persistentBase+20)
			if !tt.rowDump {
				require.NoError(t, f.index.checkpointNow(persistentCtx()))
			}
			// Changes after the checkpoint, which only the log holds.
			f.add(t, persistentBase+20, total)
			f.restart(t)
			on := healLines(hook, "postingedge_dump_load")
			require.Len(t, on, 1)
			line := on[0]
			assert.Equal(t, tt.from, line.Data["from"])
			assert.Equal(t, true, line.Data["dump_valid"])
			assert.EqualValues(t, 0, line.Data["vectors_repaired"], "nothing repaired with a search")
			assert.EqualValues(t, total, line.Data["lists_loaded"])
			assert.Positive(t, line.Data["postings_read"])
			assert.Positive(t, line.Data["bytes_read"])
			assert.Contains(t, line.Message, "read from "+tt.from)
		})
	}
}
