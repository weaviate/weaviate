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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// healWatchShard is the shard of the indexes of the tests of the watch: each
// test has a class of its own, so their series are apart.
const healWatchShard = "shard"

// watchedBy has an index publish its series in the metrics of the node under
// a class of its own, and log to a logger whose lines the test reads. The
// series of the class go when the test ends.
func watchedBy(t *testing.T, class string) (func(cfg *PersistentConfig), *logrustest.Hook) {
	t.Helper()
	logger, hook := logrustest.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	t.Cleanup(func() {
		require.NoError(t, monitoring.GetMetrics().DeleteShard(class, healWatchShard))
	})
	return func(cfg *PersistentConfig) {
		cfg.PrometheusMetrics = monitoring.GetMetrics()
		cfg.ClassName, cfg.ShardName = class, healWatchShard
		cfg.Logger = logger
	}, hook
}

// healSeries reads the three series of the healing of a class: what is left
// that can change an edge, the vectors inserted, and the recent vectors that
// settled.
func healSeries(class string) (pending, inserted, settled float64) {
	m := monitoring.GetMetrics()
	op := func(name string) prometheus.Labels {
		return prometheus.Labels{"operation": name, "class_name": class, "shard_name": healWatchShard}
	}
	return testutil.ToFloat64(m.VectorIndexPendingBackgroundOperations.With(op("heal"))),
		testutil.ToFloat64(m.VectorIndexOperations.With(op("create"))),
		testutil.ToFloat64(m.VectorIndexBackgroundOperationsCount.With(op("heal")))
}

// healLines returns the lines of the given action the index logged.
func healLines(hook *logrustest.Hook, action string) []*logrus.Entry {
	var lines []*logrus.Entry
	for _, entry := range hook.AllEntries() {
		if entry.Data["action"] == action {
			lines = append(lines, entry)
		}
	}
	return lines
}

// healWatchCheck looks at the healing of an index that crosses its blocks in
// the goroutine of the test, look after look, and checks the series against
// the counts of the healing.
type healWatchCheck struct {
	f     *persistentFixture
	class string
	// What the counts were at the last look, and when the index opened: the
	// series of the node outlive an index of the test that closes, and the
	// counts of the healing start again with it.
	inserted, settled             float64
	insertedAtOpen, settledAtOpen float64
	recentAtOpen                  int
	looks                         int
	recentFell, pendFell          int
	wasRecent, wasPend            bool
}

func newHealWatchCheck(t *testing.T, f *persistentFixture, class string) *healWatchCheck {
	t.Helper()
	c := &healWatchCheck{f: f, class: class, recentFell: -1, pendFell: -1}
	c.opened(t)
	return c
}

// opened takes the counts of an index that has just opened: with no base
// it has no healing yet, and nothing recent.
func (c *healWatchCheck) opened(t *testing.T) {
	t.Helper()
	stats, _ := c.f.index.healStats()
	_, c.inserted, c.settled = healSeries(c.class)
	c.insertedAtOpen, c.settledAtOpen, c.recentAtOpen = c.inserted, c.settled, stats.RecentVectors
}

// look has the index look at its healing once, and checks what it published:
// the pending gauge is what is left of every kind, 0 exactly when nothing is
// left, as healStats tells; the counts only grow; and every vector that came
// recent since the index opened is recent still or counted as settled.
func (c *healWatchCheck) look(t *testing.T, at string) (float64, growHealStats) {
	t.Helper()
	c.f.index.observeHeal()
	pend := c.f.index.healPending()
	stats, on := c.f.index.healStats()
	require.True(t, on, at)
	pending, inserted, settled := healSeries(c.class)
	require.Equal(t, float64(pend.total()), pending, "%s: the gauge is what is left (%+v)", at, pend)
	require.Equal(t, stats.RecentVectors, pend.recent, at)
	require.Equal(t, stats.CompletionsWaiting, pend.completionsWaiting, at)
	require.Equal(t, stats.CompletionsInFlight, pend.completionsInFlight, at)
	require.Equal(t, stats.BusyPostings, pend.busyPostings, at)
	nothing := stats.RecentVectors == 0 && stats.OpenPostings == 0 && stats.CompletionsWaiting == 0 &&
		stats.CompletionsInFlight == 0 && stats.BusyPostings == 0 && stats.RecordsWaiting == 0 &&
		pend.aside == 0 && pend.cleanup == 0
	require.Equal(t, nothing, pending == 0, "%s: 0 exactly when nothing is left (%+v)", at, pend)
	if pending == 0 {
		require.False(t, c.f.index.healOn(), "%s: the gauge is 0 with a block to cross", at)
	}
	require.GreaterOrEqual(t, inserted, c.inserted, "%s: the vectors inserted only grow", at)
	require.GreaterOrEqual(t, settled, c.settled, "%s: the vectors settled only grow", at)
	c.inserted, c.settled = inserted, settled
	require.Equal(t, int64(c.recentAtOpen)+stats.Arrivals+stats.Requeued,
		int64(settled-c.settledAtOpen)+int64(stats.RecentVectors),
		"%s: every vector that came recent is recent or settled", at)

	if c.wasRecent && stats.RecentVectors == 0 && c.recentFell < 0 {
		c.recentFell = c.looks
	}
	if c.wasPend && pending == 0 && c.pendFell < 0 {
		c.pendFell = c.looks
	}
	c.wasRecent, c.wasPend = stats.RecentVectors > 0, pending > 0
	c.looks++
	return pending, stats
}

// healToTheEnd crosses blocks in the goroutine of the test until none is
// left, looking after every one.
func (c *healWatchCheck) healToTheEnd(t *testing.T, at string) {
	t.Helper()
	ctx := persistentCtx()
	for step := 0; ; step++ {
		worked, err := c.f.index.healStep(ctx)
		require.NoError(t, err)
		c.look(t, at)
		if !worked {
			return
		}
		require.Less(t, step, 100_000, "%s: the healing never ends", at)
	}
}

// The watch of the healing, with nothing in the background: the tests cross
// the blocks one at a time and look between two. The pending gauge rises with
// the arrivals, is what healStats tells is left at every look, falls to 0
// exactly when nothing is left, after the recent vectors do (the completions
// of the last postings to settle run after their last recent vector became
// old), and stays 0 at rest. The vectors inserted and those settled only
// grow, and every vector that came recent is either. A line is logged at
// each fall, once, and none at rest. By journey: arrivals; deletes of recent
// and old vectors, and the merges of their cleanup, whose members come recent
// again and drain; a restart in the middle of the healing.
func TestPersistentHealWatchFollowsTheHealing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		run  func(t *testing.T, class string)
	}{
		{name: "arrivals", run: healWatchArrivals},
		{name: "deletes and merges", run: healWatchDeletes},
		{name: "a restart in the middle", run: healWatchRestart},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			test.run(t, "HealWatch"+strings.ReplaceAll(test.name, " ", ""))
		})
	}
}

// healWatchArrivals: the base, then arrivals with no brake, healed to the
// end.
func healWatchArrivals(t *testing.T, class string) {
	const total = persistentBase + 160
	watched, hook := watchedBy(t, class)
	// With no brake the arrivals wait recent until the test heals them.
	f := newHealFixture(t, total, healConfig{brakeEvery: -1}, watched)
	c := newHealWatchCheck(t, f, class)

	f.add(t, 0, persistentBase)
	pending, _ := c.look(t, "the base")
	require.Zero(t, pending, "the vectors of the base are old")
	require.Equal(t, float64(persistentBase), c.inserted)

	f.add(t, persistentBase, total)
	pending, stats := c.look(t, "the arrivals")
	require.Equal(t, float64(total), c.inserted)
	require.EqualValues(t, total-persistentBase, stats.Arrivals)
	require.Equal(t, float64(total-persistentBase), pending, "every arrival is recent, and nothing else waits")

	c.healToTheEnd(t, "the healing")
	stats, _ = f.index.healStats()
	pending, _ = c.look(t, "the end")
	require.Zero(t, pending)
	require.Greater(t, c.pendFell, c.recentFell,
		"the completion of the last posting to settle runs after its last recent vector became old")
	t.Logf("the recent vectors fell to 0 at look %d, the gauge at look %d; %d completions applied, %d with "+
		"nobody badly covered", c.recentFell, c.pendFell, stats.Completions, stats.CompleteNoneBad)
	require.Equal(t, float64(stats.SettledVectors), c.settled, "every recent vector settled with its posting")
	require.EqualValues(t, stats.Arrivals, stats.SettledVectors)
	f.healChecked(t, "the end")
	// The line of the end says the most the healing kept in memory, which it
	// lets go once nothing is left.
	done := healLines(hook, "postingedge_heal_done")
	require.Len(t, done, 1)
	require.Positive(t, stats.KeptPeakBytes)
	require.Positive(t, stats.DistsPeakBytes)
	require.EqualValues(t, stats.KeptPeakBytes, done[0].Data["kept_peak_bytes"], "the most kept of the postings")
	require.EqualValues(t, stats.DistsPeakBytes, done[0].Data["dists_peak_bytes"], "the most kept of the distances")
	require.EqualValues(t, stats.DistsRead.N, done[0].Data["dists_read"], "the distances read from their bucket")
	require.EqualValues(t, stats.DistsKept.N, done[0].Data["dists_kept"], "the distances taken from memory")
	// And the times the backlog emptied and what was kept for it was let go,
	// each with a line that says the reads up to then (countLetGo): once
	// here, at the end.
	require.EqualValues(t, 1, stats.LetGoes, "the backlog emptied once, at the end")
	require.EqualValues(t, stats.LetGoes, done[0].Data["let_goes"])
	letGo := healLines(hook, "postingedge_heal_let_go")
	require.Len(t, letGo, 1, "a line when what was kept is let go")
	require.EqualValues(t, 1, letGo[0].Data["let_goes"])
	require.EqualValues(t, 1, letGo[0].Data["since_last_line"])
	require.EqualValues(t, stats.Arrivals, letGo[0].Data["arrivals"])
	require.Positive(t, letGo[0].Data["kept_bytes"])
	require.Positive(t, letGo[0].Data["dists_bytes"])
	require.EqualValues(t, stats.DistsRead.N, letGo[0].Data["dists_read"], "the reads up to the let-go: none after")
	require.EqualValues(t, stats.DistsKept.N, letGo[0].Data["dists_kept"])
	require.EqualValues(t, stats.KeptMisses, letGo[0].Data["kept_misses"])
	require.EqualValues(t, stats.KeptHits, letGo[0].Data["kept_hits"])

	healWatchAtRest(t, c, hook)
}

// healWatchAtRest checks that an index that has nothing left keeps its gauge
// at 0 and logs nothing more, however often it looks and settles, and that
// it logged one line at each fall.
func healWatchAtRest(t *testing.T, c *healWatchCheck, hook *logrustest.Hook) {
	t.Helper()
	recentLines := healLines(hook, "postingedge_heal_settled")
	doneLines := healLines(hook, "postingedge_heal_done")
	require.Len(t, recentLines, 1, "one line when the recent vectors fell to 0")
	require.Len(t, doneLines, 1, "one line when the gauge fell to 0")
	for _, line := range append(recentLines, doneLines...) {
		at, err := time.Parse(time.RFC3339Nano, line.Data["at"].(string))
		require.NoError(t, err)
		require.False(t, at.IsZero())
		require.EqualValues(t, int64(c.inserted-c.insertedAtOpen), line.Data["inserted"])
		require.EqualValues(t, int64(c.settled-c.settledAtOpen), line.Data["settled"])
	}
	recentAt, _ := time.Parse(time.RFC3339Nano, recentLines[0].Data["at"].(string))
	doneAt, _ := time.Parse(time.RFC3339Nano, doneLines[0].Data["at"].(string))
	require.False(t, doneAt.Before(recentAt), "the gauge falls to 0 after the recent vectors")
	require.Contains(t, doneLines[0].Data, "after_recent_settled")

	for i := range 5 {
		pending, _ := c.look(t, "at rest")
		require.Zero(t, pending, "look %d at rest", i)
		require.NoError(t, c.f.index.Settle(persistentCtx()))
	}
	assert.Len(t, healLines(hook, "postingedge_heal_settled"), 1, "no line at rest")
	assert.Len(t, healLines(hook, "postingedge_heal_done"), 1, "no line at rest")
}

// healWatchDeletes: arrivals, a delete of some of them while recent and of
// two in five of the base, whose cleanup merges postings and makes their
// members recent again, all of it healed to the end.
func healWatchDeletes(t *testing.T, class string) {
	const (
		arrivals = 60
		total    = brakeBase + arrivals
	)
	watched, hook := watchedBy(t, class)
	f := newHealFixture(t, total, healConfig{brakeEvery: -1}, func(cfg *PersistentConfig) {
		watched(cfg)
		cfg.BaseSize = brakeBase
	})
	c := newHealWatchCheck(t, f, class)
	f.add(t, 0, brakeBase)
	f.add(t, brakeBase, total)
	pending, stats := c.look(t, "the arrivals")
	require.Equal(t, arrivals, stats.RecentVectors)
	require.Equal(t, float64(arrivals), pending)

	// Ten of the arrivals go while recent, and two in five of the base.
	var gone []uint64
	for docID := uint64(brakeBase); docID < brakeBase+10; docID++ {
		gone = append(gone, docID)
	}
	for docID := uint64(0); docID < brakeBase; docID += 5 {
		gone = append(gone, docID, docID+1)
	}
	// The delete pays its share of the cleanup it makes due, in line: the
	// pass may have begun, and merged.
	require.NoError(t, f.index.Delete(gone...))
	_, stats = c.look(t, "the deletes")
	require.Equal(t, arrivals-10+int(stats.Requeued), stats.RecentVectors,
		"a recent vector that is deleted is old, a member a merge made recent again is recent")
	require.Equal(t, float64(10), c.settled-c.settledAtOpen, "a recent vector deleted counts as settled")
	if pend := f.index.healPending(); stats.Requeued == 0 {
		require.Equal(t, 1, pend.cleanup, "the cleanup that is due")
	}

	require.NoError(t, f.index.clean(persistentCtx()))
	pending, stats = c.look(t, "the cleanup")
	require.Positive(t, stats.Requeued, "the merges made members recent again")
	require.Equal(t, arrivals-10+int(stats.Requeued), stats.RecentVectors)
	require.Equal(t, float64(stats.RecentVectors), pending, "the members made recent again count at once")
	t.Logf("%d merges made %d members recent again", stats.Merges, stats.Requeued)

	c.healToTheEnd(t, "the healing")
	pending, stats = c.look(t, "the end")
	require.Zero(t, pending)
	require.Zero(t, stats.RecentVectors)
	require.Equal(t, stats.Requeued, stats.RequeuedHealed, "every member made recent again settled")
	require.Equal(t, float64(stats.Arrivals+stats.Requeued), c.settled-c.settledAtOpen)
	require.Equal(t, float64(stats.SettledVectors+10), c.settled-c.settledAtOpen,
		"those that settled with their postings, and those deleted while recent")
	require.Greater(t, c.pendFell, c.recentFell)
	f.healChecked(t, "the end")

	healWatchAtRest(t, c, hook)
}

// healWatchRestart: arrivals, half healed, a restart, and the rest healed by
// the index that opens again: its recent vectors come back from disk, and
// its counts start from them.
func healWatchRestart(t *testing.T, class string) {
	const total = persistentBase + 160
	watched, hook := watchedBy(t, class)
	f := newHealFixture(t, total, healConfig{brakeEvery: -1}, watched)
	c := newHealWatchCheck(t, f, class)
	f.add(t, 0, total)
	ctx := persistentCtx()
	for {
		_, stats := c.look(t, "before the restart")
		if stats.RecentVectors <= (total-persistentBase)/2 {
			break
		}
		worked, err := f.index.healStep(ctx)
		require.NoError(t, err)
		require.True(t, worked)
	}
	pending, _ := c.look(t, "before the restart")
	require.Positive(t, pending)

	f.close(t)
	pending, _, _ = healSeries(class)
	require.Zero(t, pending, "nothing of a closed index is pending")
	f.open(t)
	c.opened(t)
	pending, stats := c.look(t, "after the restart")
	require.Positive(t, stats.RecentVectors, "the recent vectors come back from disk")
	require.Equal(t, float64(stats.RecentVectors), pending)

	c.healToTheEnd(t, "after the restart")
	pending, stats = c.look(t, "the end")
	require.Zero(t, pending)
	require.Equal(t, float64(c.recentAtOpen), c.settled-c.settledAtOpen,
		"what came back recent settled in the index that opened again")
	require.EqualValues(t, c.recentAtOpen, stats.SettledVectors)
	healWatchAtRest(t, c, hook)
}

// The index a shard opens with BlockHeal heals by blocks with the defaults of
// the form that worked, and says so; workers in the background heal what the
// callers add, and the gauge the shard publishes falls to 0 once nothing is
// left, with the recent vectors at 0, no completion waiting or in flight and
// no posting taken, after the line of the recent vectors and with a line of
// its own, and stays there. The two counts are the vectors added and those
// that came recent.
func TestPersistentHealWatchWithWorkers(t *testing.T) {
	t.Parallel()
	const (
		class = "HealWatchWorkers"
		total = persistentBase + 400
	)
	watched, hook := watchedBy(t, class)
	f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
		watched(cfg)
		cfg.BlockHeal = true
	})

	on := healLines(hook, "postingedge_block_heal")
	require.Len(t, on, 1, "one line says the index heals")
	assert.Equal(t, logrus.InfoLevel, on[0].Level)
	for field, want := range map[string]any{
		"class": class, "shard": healWatchShard, "form": "votes", "block_postings": DefaultHealVotesBlock,
		"threshold": 0.0, "completion": "16/1", "deposit": DefaultHealDeposit, "keep_estimators": true,
		"workers": DefaultHealWorkers, "brake_every": DefaultHealBrakeEvery, "refresh_edges": false,
	} {
		assert.Equal(t, want, on[0].Data[field], field)
	}

	f.add(t, 0, total)
	// The gauge is published by the goroutine of the watch: until its look
	// after the last block it may still be what it was.
	require.Eventually(t, func() bool {
		pending, _, _ := healSeries(class)
		return pending == 0 && !f.index.healOn()
	}, 2*time.Minute, time.Millisecond, "the gauge falls to 0")
	stats, healing := f.index.healStats()
	require.True(t, healing)
	assert.Zero(t, stats.RecentVectors)
	assert.Zero(t, stats.OpenPostings)
	assert.Zero(t, stats.CompletionsWaiting)
	assert.Zero(t, stats.CompletionsInFlight)
	assert.Zero(t, stats.BusyPostings)
	assert.False(t, f.index.healOn())
	_, inserted, settled := healSeries(class)
	assert.Equal(t, float64(total), inserted)
	assert.Equal(t, float64(stats.Arrivals), settled, "every arrival settled")
	assert.EqualValues(t, stats.Arrivals, stats.SettledVectors)

	// The lines of the falls come from the goroutine of the watch, at most
	// one a second of each: with the brake at B, the recent vectors fall to 0
	// and rise again with every arrival the ingest lets in, and the last fall
	// is logged once its second has passed, at a look of the watch.
	time.Sleep(healSettledLogEvery + 2*healWatchEvery)
	recentLines := healLines(hook, "postingedge_heal_settled")
	doneLines := healLines(hook, "postingedge_heal_done")
	require.NotEmpty(t, recentLines, "a line when the recent vectors fell to 0")
	require.NotEmpty(t, doneLines, "a line when the gauge fell to 0")
	recentAt, err := time.Parse(time.RFC3339Nano, recentLines[len(recentLines)-1].Data["at"].(string))
	require.NoError(t, err)
	doneAt, err := time.Parse(time.RFC3339Nano, doneLines[len(doneLines)-1].Data["at"].(string))
	require.NoError(t, err)
	assert.False(t, doneAt.Before(recentAt), "the gauge falls to 0 after the recent vectors")
	t.Logf("%d and %d lines; the gauge fell to 0 %s after the recent vectors (%v), %d completions",
		len(recentLines), len(doneLines), doneAt.Sub(recentAt), doneLines[len(doneLines)-1].Data["after_recent_settled"],
		stats.Completions)

	// At rest: the gauge stays at 0 and nothing more is logged of it.
	require.Never(t, func() bool {
		pending, _, _ := healSeries(class)
		return pending != 0
	}, 2500*time.Millisecond, 10*time.Millisecond, "the gauge stays at 0 at rest")
	assert.Len(t, healLines(hook, "postingedge_heal_settled"), len(recentLines), "no line at rest")
	assert.Len(t, healLines(hook, "postingedge_heal_done"), len(doneLines), "no line at rest")
}

// BlockHeal off, the index does not heal, publishes no series of a healing,
// and says nothing of it; on with no codes in memory, it opens without the
// healing and says why. It counts what it inserts either way.
func TestPersistentHealWatchWithNoHealing(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		cacheMode string
		blockHeal bool
		says      string
	}{
		{name: "off", cacheMode: ent.CacheModeRouting},
		{name: "on with no codes in memory", cacheMode: ent.CacheModeNone, blockHeal: true, says: "rq.cacheMode none"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			class := "HealWatchNoHealing" + strings.ReplaceAll(test.name, " ", "")
			watched, hook := watchedBy(t, class)
			f := newPersistentFixtureMode(t, persistentBase+40, test.cacheMode, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.BlockHeal = test.blockHeal
			})
			f.add(t, 0, persistentBase+40)
			_, healing := f.index.healStats()
			assert.False(t, healing)
			assert.Empty(t, healLines(hook, "postingedge_heal_settled"))
			assert.Empty(t, healLines(hook, "postingedge_heal_done"))
			lines := healLines(hook, "postingedge_block_heal")
			if test.says == "" {
				assert.Empty(t, lines)
			} else {
				require.Len(t, lines, 1)
				assert.Contains(t, lines[0].Message, test.says)
			}
			m := monitoring.GetMetrics()
			label := prometheus.Labels{"class_name": class, "shard_name": healWatchShard}
			assert.Zero(t, m.VectorIndexPendingBackgroundOperations.DeletePartialMatch(label), "no pending gauge")
			assert.Zero(t, m.VectorIndexBackgroundOperationsCount.DeletePartialMatch(label), "no count of settled")
			_, inserted, _ := healSeries(class)
			assert.Equal(t, float64(persistentBase+40), inserted)
		})
	}
}

// The index a shard opens with BlockHeal heals with as many workers as
// HealWorkers says (POSTINGEDGE_HEAL_WORKERS through the server), the default
// when 0, and says how many in its line: they all run, and heal what the
// callers add to the end. A negative number is refused.
func TestPersistentHealWorkersAsGiven(t *testing.T) {
	t.Parallel()
	const total = persistentBase + 120
	for _, tt := range []struct {
		name    string
		given   int
		workers int
	}{
		{name: "the default", given: 0, workers: DefaultHealWorkers},
		{name: "one", given: 1, workers: 1},
		{name: "three", given: 3, workers: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			class := "HealWorkers" + strings.ReplaceAll(tt.name, " ", "")
			watched, hook := watchedBy(t, class)
			f := newPersistentFixtureWith(t, total, func(cfg *PersistentConfig) {
				watched(cfg)
				cfg.BlockHeal = true
				cfg.HealWorkers = tt.given
			})

			on := healLines(hook, "postingedge_block_heal")
			require.Len(t, on, 1)
			assert.Equal(t, tt.workers, on[0].Data["workers"], "the line says how many workers heal")
			require.Eventually(t, func() bool { return int(f.index.healWorkers.Load()) == tt.workers },
				time.Minute, time.Millisecond, "every worker runs")

			f.add(t, 0, total)
			require.Eventually(t, func() bool {
				pending, _, _ := healSeries(class)
				return pending == 0 && !f.index.healOn()
			}, 2*time.Minute, time.Millisecond, "the workers heal it all")
			stats, healing := f.index.healStats()
			require.True(t, healing)
			assert.Zero(t, stats.RecentVectors)
			assert.Equal(t, tt.workers, int(f.index.healWorkers.Load()))
		})
	}

	t.Run("a negative number", func(t *testing.T) {
		t.Parallel()
		f := newPersistentFixtureWith(t, persistentBase, func(cfg *PersistentConfig) { cfg.BlockHeal = true })
		f.close(t)
		cfg := f.cfg
		cfg.HealWorkers = -1
		lsmDir := filepath.Join(f.root, "lsm")
		store, err := lsmkv.New(lsmDir, f.root, testLogger(), nil, nil,
			cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop())
		require.NoError(t, err)
		defer func() { require.NoError(t, store.Shutdown(context.Background())) }()
		_, err = Open(cfg, f.uc, store)
		require.ErrorContains(t, err, "workers of the healing")
	})
}
