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

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

// RED, pinned and not fixed (found by the test through a server of
// edgelog-handoff.md): an index in memory laid out by posting, with the log
// of its lists and its checkpoints (the default of a node), opened once with
// the healing by blocks on (POSTINGEDGE_BLOCK_HEAL=true) drops every list it
// had: the meta forgets the log, the files of the log and of the checkpoint
// are removed, and the index heals every vector again in the background, its
// answers other meanwhile (15 of 20 through the server). It says nothing of
// it: its only line is that it heals by blocks. Opened again with the
// default, it has no list on disk and builds every one again with a search,
// which it does say. An index that dumped its lists to its rows (as one of
// feat/posting-edge-ram-switch did) loses them the same way: the meta stops
// saying the rows hold them.
//
// What it must do is the user's call (refuse the mode, or keep the lists);
// what this pins is that it is not silent: before it drops the lists it says
// so, at warning level, with how many vectors lose their list and why
// (growIndex.listsDropped), as an index that is about to build every list
// again does (postingedge_lists_rebuild).
func TestPersistentHealingTurnedOnDoesNotDropTheListsSilently(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		rowDump bool
	}{
		// The default of a node: the log of the lists and its checkpoints.
		{name: "the log"},
		// An index that dumped its lists to its rows, as one of
		// feat/posting-edge-ram-switch did: the meta forgets that its rows
		// hold them.
		{name: "the dump", rowDump: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const total = persistentBase + 60
			watched, hook := watchedBy(t, "HealToggleSilent"+map[bool]string{false: "Log", true: "Dump"}[tt.rowDump])
			f := memFixture(t, total, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.rowDump = tt.rowDump
			})
			f.add(t, 0, total)
			if !tt.rowDump {
				require.NoError(t, f.index.checkpointNow(persistentCtx()))
			}
			f.close(t)
			if !tt.rowDump {
				require.NotEmpty(t, edgeLogPaths(t, f.root), "the log and the checkpoint of the lists are on disk")
			}
			before := len(hook.AllEntries())

			f.cfg.BlockHeal = true
			f.open(t)
			require.Equal(t, modeRAMPages, f.index.mode(), "it opens healing by blocks")
			t.Logf("the files of the log and the checkpoint left after the open: %v", edgeLogPaths(t, f.root))

			said := 0
			for _, entry := range hook.AllEntries()[before:] {
				if entry.Level <= logrus.WarnLevel && entry.Data["action"] == "postingedge_lists_dropped" {
					said++
					require.Equal(t, total, entry.Data["vectors"], "how many vectors lose their list")
					require.Contains(t, entry.Message, "heal by blocks", "why")
					t.Logf("said: %s", entry.Message)
				}
			}
			require.Equal(t, 1, said, "the index dropped every list it had on disk, and said so once, before it did")
		})
	}
}
