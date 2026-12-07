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
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

// The healing by blocks turned on for a node (POSTINGEDGE_BLOCK_HEAL=true)
// that has an index in memory laid out by posting with its lists on disk: in
// the log of its lists, from its last checkpoint, which is the default of a
// node, or dumped to its rows, as one of feat/posting-edge-ram-switch has
// them. Healing by blocks keeps the lists in pages by doc id, with no log and
// no dump: such an index, opened to heal, dropped every list it had on disk
// and healed every vector again in the background, its answers other
// meanwhile (15 of 20 through a server), and opened again with the default it
// built every list again with a search (found by the test through a server of
// edgelog-handoff.md).
//
// The user's decision of 7 December: it must not drop them. It opens as it
// was created, laid out by posting, with every list it had and nothing healed
// or repaired, and says that the setting is ignored for this index.
func TestPersistentHealingTurnedOnLeavesAnIndexWithItsListsAsItWas(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		rowDump bool
	}{
		// The default of a node: the log of the lists and its checkpoints.
		{name: "the log"},
		// An index that dumped its lists to its rows.
		{name: "the dump", rowDump: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := persistentCtx()
			const grown, total, k = persistentBase + 60, persistentBase + 120, 10
			watched, hook := watchedBy(t, "HealToggle"+map[bool]string{false: "Log", true: "Dump"}[tt.rowDump])
			f := memFixture(t, total, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.rowDump = tt.rowDump
			})
			f.add(t, 0, grown)
			if tt.rowDump {
				require.NoError(t, f.index.dumpNow(ctx))
			} else {
				require.NoError(t, f.index.checkpointNow(ctx))
			}
			require.Equal(t, modeRAMBlocks, f.index.mode())
			view := f.healView(t)
			ids, dists := f.answersWithDists(t, k)
			f.close(t)
			logs := edgeLogPaths(t, f.root)
			require.Equal(t, !tt.rowDump, len(logs) > 0, "the log and the checkpoint of the lists are on disk: %v", logs)

			// same checks that the index is the one it was: in memory laid out
			// by posting, with every posting, list, distance and answer, the
			// lists read from where they were and none repaired or healed.
			same := func(at string) {
				t.Helper()
				require.Equal(t, modeRAMBlocks, f.index.mode(), "%s: it opens as it was created", at)
				_, load, _ := f.dumpState(t)
				require.True(t, load.Valid, "%s: its lists are read whole from where they were", at)
				require.Zero(t, load.Repaired, "%s: vectors repaired with the search of the insert", at)
				require.Zero(t, load.ListsDropped(), "%s: lists dropped", at)
				require.EqualValues(t, grown, load.ListsLoaded, "%s: lists read", at)
				again := f.healView(t)
				require.Equal(t, view.posting, again.posting, "%s: the postings", at)
				require.Equal(t, view.edges, again.edges, "%s: the lists", at)
				require.Equal(t, view.dists, again.dists, "%s: the distances", at)
				require.Empty(t, again.state, "%s: nothing waits to be healed", at)
				gotIDs, gotDists := f.answersWithDists(t, k)
				require.Equal(t, ids, gotIDs, "%s: the answers", at)
				require.Equal(t, dists, gotDists, "%s: the distances of the answers", at)
				require.Equal(t, logs, edgeLogPaths(t, f.root), "%s: the files of the log and of its checkpoint", at)
			}

			before := len(hook.AllEntries())
			f.cfg.BlockHeal = true
			f.open(t)
			same("opened with the healing on")
			said := 0
			for _, entry := range hook.AllEntries()[before:] {
				require.NotEqual(t, "postingedge_lists_dropped", entry.Data["action"], "no list is dropped: %s", entry.Message)
				if entry.Data["action"] == "postingedge_block_heal_ignored" {
					said++
					require.Equal(t, logrus.WarnLevel, entry.Level)
					require.Equal(t, grown, entry.Data["vectors"], "how many vectors have their list on disk")
					require.Contains(t, entry.Message, "POSTINGEDGE_BLOCK_HEAL")
					t.Logf("said: %s", entry.Message)
				}
			}
			require.Equal(t, 1, said, "the index says that the setting is ignored for it, once")

			// Opened again with the default it is still the index it was, and
			// it goes on.
			f.close(t)
			f.cfg.BlockHeal = false
			f.open(t)
			same("opened again with the default")
			f.add(t, grown, total)
			f.covered(t, "grown after the two opens")
			require.Greater(t, f.recall(t, total, k, nil), 0.9)
		})
	}
}

// An index that was created healing by blocks, with its lists in pages by doc
// id, has none on disk: the setting is what it opens with, as before, and no
// line says it is ignored.
func TestPersistentHealingOfAnIndexCreatedWithItIsNotIgnored(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 60
	watched, hook := watchedBy(t, "HealToggleCreatedHealing")
	f := memFixture(t, total, func(cfg *PersistentConfig) {
		watched(cfg)
		cfg.BlockHeal = true
	})
	f.add(t, 0, total)
	require.Equal(t, modeRAMPages, f.index.mode())
	f.restart(t)
	require.Equal(t, modeRAMPages, f.index.mode(), "it opens healing by blocks, as it was created")
	for _, entry := range hook.AllEntries() {
		require.NotEqual(t, "postingedge_block_heal_ignored", entry.Data["action"], entry.Message)
	}
}

// What a process that died left, opened with the healing on: the meta file is
// the one of its last flush, which may be from before the index had a
// checkpoint, and what says that it has its lists on disk is the journal. The
// index reads the meta as it opens with it, the journal applied, and stays as
// it was created all the same.
func TestPersistentHealingTurnedOnAfterAKillLeavesTheListsToo(t *testing.T) {
	t.Parallel()
	ctx := persistentCtx()
	const total, k = persistentBase + 60, 10
	watched, hook := watchedBy(t, "HealToggleKilled")
	f := memFixture(t, total, watched)
	f.add(t, 0, total)
	require.NoError(t, f.index.checkpointNow(ctx))
	view := f.healView(t)
	ids, dists := f.answersWithDists(t, k)
	// The files as they are, with nothing flushed: what a kill leaves.
	killed := rootCopy(t, f.root)

	before := len(hook.AllEntries())
	f.cfg.BlockHeal = true
	c := f.openedFrom(t, killed)
	f.cfg.BlockHeal = false
	require.Equal(t, modeRAMBlocks, c.index.mode(), "it opens as it was created")
	c.edgeLogSame(t, "killed, and opened with the healing on", view, ids, dists)
	said := 0
	for _, entry := range hook.AllEntries()[before:] {
		if entry.Data["action"] == "postingedge_block_heal_ignored" {
			said++
		}
	}
	require.Equal(t, 1, said, "the index says that the setting is ignored for it, once")
}

// An index opened to dump its lists to its rows (rowDump, which no node sets)
// does not go on with a log it had: it drops it, and says so before it does,
// as an index never loses its lists or sets out to build them all again
// without a word (growIndex.listsDropped).
func TestPersistentOpenedToDumpSaysItDropsTheLogItHad(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 60
	watched, hook := watchedBy(t, "HealToggleDumpOverLog")
	f := memFixture(t, total, watched)
	f.add(t, 0, total)
	require.NoError(t, f.index.checkpointNow(persistentCtx()))
	f.close(t)
	require.NotEmpty(t, edgeLogPaths(t, f.root))

	before := len(hook.AllEntries())
	f.cfg.rowDump = true
	f.open(t)
	require.Empty(t, edgeLogPaths(t, f.root), "the log is dropped")
	said := 0
	for _, entry := range hook.AllEntries()[before:] {
		if entry.Data["action"] == "postingedge_lists_dropped" {
			said++
			require.Equal(t, logrus.WarnLevel, entry.Level)
			require.Equal(t, total, entry.Data["vectors"])
		}
	}
	require.Equal(t, 1, said, "the index says that it drops the lists it had on disk, once")
	f.covered(t, "opened to dump")
}

// An index whose drop did not end is not one that has its lists on disk: it
// is dropped, and the new index that opens heals by blocks as its node asks,
// with no line that says the setting is ignored.
func TestPersistentHealingIsNotIgnoredForAnIndexThatIsBeingDropped(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 60
	watched, hook := watchedBy(t, "HealToggleDropped")
	f := memFixture(t, total, watched)
	f.add(t, 0, total)
	require.NoError(t, f.index.checkpointNow(persistentCtx()))
	f.close(t)
	// The mark of a drop that got no further.
	require.NoError(t, os.WriteFile(filepath.Join(f.indexDir(f.root), dropMarkFile), nil, 0o644))

	before := len(hook.AllEntries())
	f.cfg.BlockHeal = true
	f.open(t)
	f.isNew(t, "opened after a drop that did not end")
	for _, entry := range hook.AllEntries()[before:] {
		require.NotEqual(t, "postingedge_block_heal_ignored", entry.Data["action"], entry.Message)
	}
	f.add(t, 0, total)
	require.Equal(t, modeRAMPages, f.index.mode(), "the new index heals by blocks")
}
