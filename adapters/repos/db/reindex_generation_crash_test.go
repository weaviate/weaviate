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

package db

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

const (
	genCompleted = api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_UNIT_COMPLETED
	genProgress  = api.ApplyRequest_TYPE_DISTRIBUTED_TASK_UPDATE_UNIT_PROGRESS
	genPrepAck   = api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_PREPARATION_COMPLETE_ACK
	genMarker    = "crash-marker"
)

func (c *genCluster) buildFolder(root, shard, indexType string, gen uint64) string {
	return filepath.Join(shardPathLSM(filepath.Join(root, indexID(schema.ClassName(c.class))), shard),
		reindexBucketName(genProp, indexType, gen))
}

func unprepend(t *testing.T, dir string) {
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var segments []string
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".db" {
			segments = append(segments, e.Name())
		}
	}
	require.NotEmpty(t, segments, dir)
	slices.Sort(segments)
	prefix, _, _ := strings.Cut(segments[0], ".")
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix+".") {
			p := filepath.Join(dir, e.Name())
			require.NoError(t, os.Rename(p, p+".tmp"))
		}
	}
}

func (c *genCluster) markBuild(t *testing.T, root, shard string) {
	require.NoError(t, os.WriteFile(filepath.Join(c.buildFolder(root, shard, indexTypeFilterable, 1), genMarker), nil, 0o644))
}

func (c *genCluster) marked(root, shard string) bool {
	_, err := os.Stat(filepath.Join(c.buildFolder(root, shard, indexTypeFilterable, 1), genMarker))
	return err == nil
}

func (c *genCluster) unmark(t *testing.T, root, shard string) {
	require.NoError(t, os.Remove(filepath.Join(c.buildFolder(root, shard, indexTypeFilterable, 1), genMarker)))
}

func fromNode(node string) func(raw []byte) bool {
	return func(raw []byte) bool {
		var r struct {
			NodeID string `json:"node_id"`
		}
		return json.Unmarshal(raw, &r) == nil && r.NodeID == node
	}
}

func anyEntry([]byte) bool { return true }

func requireNoRefusedCompletion(t *testing.T, n *genNode) {
	require.False(t, n.hasError("already terminal"), "a completion counted as a failure on %s", n.name)
	require.False(t, n.hasError("unit failed"), "a unit failed on %s", n.name)
}

func unitFailures(c *genCluster, unit string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, e := range c.log {
		var r api.RecordDistributedTaskUnitCompletionRequest
		if e.Type == genCompleted && json.Unmarshal(e.SubCommand, &r) == nil && r.UnitId == unit && r.Error != "" {
			n++
		}
	}
	return n
}

func unitError(c *genCluster, unit string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.log {
		var r api.RecordDistributedTaskUnitCompletionRequest
		if e.Type == genCompleted && json.Unmarshal(e.SubCommand, &r) == nil && r.UnitId == unit && r.Error != "" {
			return r.Error
		}
	}
	return ""
}

func unitStatus(t *testing.T, c *genCluster, unit string) distributedtask.UnitStatus {
	tasks, err := c.leader().dtm.ListDistributedTasks(c.ctx)
	require.NoError(t, err)
	require.Len(t, tasks[ReindexNamespace], 1)
	return tasks[ReindexNamespace][0].Units[unit].Status
}

func TestReindexGenerationCrash_Points(t *testing.T) {
	unit2 := MigrationUnitID("t1", "node2")
	for _, point := range []struct {
		name  string
		typ   api.ApplyRequest_Type // the crash waits until node2's entry of typ that matches is held
		match func(raw []byte) bool
		at    func(t *testing.T, c *genCluster, id string)
		// commitHeld lets what node2 proposed before the crash reach the log; otherwise it is lost.
		commitHeld bool
		edit       func(t *testing.T, c *genCluster, root string, types []string)
	}{
		{name: "while its unit builds", typ: genCompleted, match: aboutUnit(unit2)},
		{
			name: "in the middle of the prepend", typ: genCompleted, match: aboutUnit(unit2),
			edit: func(t *testing.T, c *genCluster, root string, types []string) {
				for _, it := range types {
					unprepend(t, c.buildFolder(root, "t1", it, 1))
				}
			},
		},
		{
			name: "while its build is moved aside", typ: genCompleted, match: aboutUnit(unit2),
			edit: func(t *testing.T, c *genCluster, root string, types []string) {
				for _, it := range types {
					dir := c.buildFolder(root, "t1", it, 1)
					require.NoError(t, os.Rename(dir, dir+".gone"))
				}
			},
		},
		{name: "its unit done, before the decision", typ: genPrepAck, match: fromNode("node2")},
		{
			name: "decided, the flip missing from its log", typ: api.ApplyRequest_TYPE_REINDEX_FLIP, match: anyEntry,
			commitHeld: true,
			at:         func(t *testing.T, c *genCluster, id string) { c.waitStatus(id, distributedtask.TaskStatusSwapping) },
		},
		{name: "after the flip", at: func(t *testing.T, c *genCluster, id string) { c.waitGone(id) }},
	} {
		for _, tc := range []struct {
			mt   ReindexMigrationType
			opts genClassOpts
			want genReads
		}{
			{mt: ReindexTypeChangeTokenization, opts: genDefaultOpts(), want: genFieldReads},
			{
				mt: ReindexTypeEnableFilterable, want: genWordReads,
				opts: genClassOpts{searchable: true, tokenization: models.PropertyTokenizationWord},
			},
		} {
			t.Run(string(tc.mt)+" "+point.name, func(t *testing.T) {
				c := newGenCluster(t, tc.opts, 2)
				c.addTenants("t1")
				c.write("t1", 5)
				for i := range 15 {
					c.put("t1", genObject(c.class, "t1", "other words", int64(100+i)))
				}
				types, _ := ReindexIndexTypes(tc.mt)
				release := func() {}
				if point.match != nil {
					release = c.hold(point.typ, point.match)
				}
				id, err := c.submit(tc.mt, models.PropertyTokenizationField)
				require.NoError(t, err)
				if point.at != nil {
					point.at(t, c, id)
				}
				if point.match != nil {
					c.awaitHeld(point.typ, point.match, 1)
				}
				c.crash(1)
				if point.commitHeld {
					release()
				}
				var o genRestart
				if point.edit != nil {
					o.edit = func(root string) { point.edit(t, c, root, types) }
				}
				c.restart(1, o)
				release()
				c.waitGone(id)
				c.waitServed("t1", genProp, 1, types...)
				c.requireReads("t1", tc.want, "after the restart")
				requireSameScores(t, c)
				for _, it := range types {
					require.NoDirExists(t, c.buildFolder(c.nodes[1].root, "t1", it, 1)+".gone")
				}
			})
		}
	}
}

// A view held since the load holds up the reset's retire, so each row starts after the relaunch marked its reset.
func TestReindexGenerationCrash_Reset(t *testing.T) {
	unit2 := MigrationUnitID("t1", "node2")
	types := []string{indexTypeFilterable, indexTypeSearchable}
	for _, tc := range []struct {
		name string
		// run ends with node2's reset recovered, or returns false when the unit must fail
		run func(t *testing.T, c *genCluster, n *genNode, held *shardView, lsm string) bool
	}{
		{
			name: "crash after the reset was marked, before the retire",
			run: func(t *testing.T, c *genCluster, n *genNode, held *shardView, _ string) bool {
				c.crash(1)
				c.restart(1, genRestart{})
				held.release()
				return true
			},
		},
		{
			name: "the folder cannot be moved aside once",
			run: func(t *testing.T, c *genCluster, n *genNode, held *shardView, lsm string) bool {
				reopened := sampleReopenedBuilds(n.shard("t1"), held)
				lockFolder(t, lsm)
				held.release()
				c.waitFor("the move aside to fail", func() bool { return stagingFails(n) })
				require.NoError(t, os.Chmod(lsm, 0o755))
				c.waitFor("the builds to reopen", func() bool { return len(n.shard("t1").loadView().staged) == len(types) })
				for name, count := range reopened() {
					require.LessOrEqual(t, count, 1, "%s was retired more than once", name)
				}
				return true
			},
		},
		{
			name: "the folder cannot be moved aside at all",
			run: func(t *testing.T, c *genCluster, n *genNode, held *shardView, lsm string) bool {
				reopened := sampleReopenedBuilds(n.shard("t1"), held)
				lockFolder(t, lsm)
				held.release()
				c.waitFor("the unit to fail", func() bool { return unitError(c, unit2) != "" })
				require.Contains(t, unitError(c, unit2), "permission denied")
				require.Empty(t, reopened(), "a build was reopened over a folder it could not move aside")
				return false
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, genDefaultOpts(), 2)
			c.addTenants("t1")
			c.write("t1", 5)
			for i := range 15 {
				c.put("t1", genObject(c.class, "t1", "other words", int64(100+i)))
			}
			release := c.holdUnit(genCompleted, unit2)
			id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
			require.NoError(t, err)
			c.awaitHeld(genCompleted, aboutUnit(unit2), 1)
			c.crash(1)
			var held *shardView
			n := c.restart(1, genRestart{loaded: func(n *genNode) {
				n.db.config.ReindexStagingFailureTimeout = 2 * time.Second
				held = n.shard("t1").acquireView()
			}})
			release()
			c.waitFor("the relaunch to mark its reset", func() bool {
				return !slices.ContainsFunc(types, func(it string) bool {
					return !n.shard("t1").resetting(reindexBucketName(genProp, it, 1))
				})
			})
			if !tc.run(t, c, n, held, n.shard("t1").pathLSM()) {
				return
			}
			c.waitGone(id)
			c.waitServed("t1", genProp, 1, types...)
			c.requireReads("t1", genFieldReads, "after the reset")
			requireSameScores(t, c)
		})
	}
}

func stagingFails(n *genNode) bool {
	w := &n.shard("t1").view.wait
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failingErr != nil
}

// sampleReopenedBuilds counts the buckets each build of s is served from, other than the ones held serves, until the
// returned call.
func sampleReopenedBuilds(s *Shard, held *shardView) func() map[string]int {
	seen := map[string]map[*lsmkv.Bucket]bool{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			for _, b := range s.loadView().staged {
				if slices.Contains(held.staged, b) {
					continue
				}
				if seen[b.name] == nil {
					seen[b.name] = map[*lsmkv.Bucket]bool{}
				}
				seen[b.name][b.bucket] = true
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	return func() map[string]int {
		close(stop)
		<-done
		out := map[string]int{}
		for name, buckets := range seen {
			out[name] = len(buckets)
		}
		return out
	}
}

// requireSameScores compares absolute scores, where a second scan layer on node2 skews the idf.
func requireSameScores(t *testing.T, c *genCluster) {
	t.Helper()
	for _, query := range []string{genValue, "other words"} {
		want, got := genScores(t, c.nodes[0], "t1", query), genScores(t, c.nodes[1], "t1", query)
		require.Len(t, got, len(want), query)
		for num, score := range want {
			require.InEpsilon(t, score, got[num], 0.01, "%q object %v on node2", query, num)
		}
	}
}

func TestReindexGenerationCrash_LateCompletion(t *testing.T) {
	unit2 := MigrationUnitID("t1", "node2")
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, c *genCluster)
	}{
		{
			name: "committed on the leader, missing from the crashed node's log",
			run: func(t *testing.T, c *genCluster) {
				release := c.holdUnit(genCompleted, unit2)
				c.awaitHeld(genCompleted, aboutUnit(unit2), 1)
				c.crash(1)
				c.commit(release, genCompleted, unit2, 1)
				c.restart(1, genRestart{})
			},
		},
		{
			name: "committed before a lagging relaunch: its claim is refused before any scan or prepend",
			run: func(t *testing.T, c *genCluster) {
				release := c.holdUnit(genCompleted, unit2)
				c.awaitHeld(genCompleted, aboutUnit(unit2), 1)
				c.crash(1)
				c.commit(release, genCompleted, unit2, 1)
				relaunched := c.holdUnit(genCompleted, unit2)
				starts := c.unitEntries(genProgress, unit2)
				n := c.restart(1, genRestart{lag: true})
				c.waitFor("the relaunch to propose its start", func() bool { return c.unitEntries(genProgress, unit2) > starts })
				require.Never(t, func() bool {
					if slices.ContainsFunc(n.shard("t1").loadView().staged, func(b *stagedBuild) bool { return b.scanned.Load() }) {
						return true
					}
					c.gateMu.Lock()
					defer c.gateMu.Unlock()
					return slices.ContainsFunc(c.waiting, func(w *genWaiting) bool { return w.typ == genCompleted && aboutUnit(unit2)(w.raw) })
				}, time.Second, 10*time.Millisecond, "the relaunch scanned, prepended or reported a unit the leader completed")
				c.catchUp(1)
				relaunched()
				require.Zero(t, unitFailures(c, unit2), "the refused claim was recorded as a failure")
				require.Equal(t, distributedtask.UnitStatusCompleted, unitStatus(t, c, unit2))
				require.Equal(t, 1, c.unitEntries(genCompleted, unit2))
			},
		},
		{
			name: "the start proposed, then a crash before it applied locally: the folder is emptied",
			run: func(t *testing.T, c *genCluster) {
				release := c.holdUnit(genProgress, unit2)
				c.awaitHeld(genProgress, aboutUnit(unit2), 1)
				c.crash(1)
				c.commit(release, genProgress, unit2, 1)
				c.restart(1, genRestart{
					edit: func(root string) { c.markBuild(t, root, "t1") },
					loaded: func(n *genNode) {
						n.awaitStaged("t1")
						require.False(t, c.marked(n.root, "t1"), "a PENDING unit's folder is kept")
					},
				})
			},
		},
		{
			name: "the reply lost in one process, the completion proposed again",
			run: func(t *testing.T, c *genCluster) {
				var lost atomic.Pointer[api.RecordDistributedTaskUnitCompletionRequest]
				c.nodes[1].lose = func(r *api.RecordDistributedTaskUnitCompletionRequest) bool {
					return r.UnitId == unit2 && lost.CompareAndSwap(nil, r)
				}
				release := c.hold(genCompleted, func(raw []byte) bool {
					var r api.RecordDistributedTaskUnitCompletionRequest
					l := lost.Load()
					return json.Unmarshal(raw, &r) == nil && r.UnitId == unit2 && (l == nil || r.FinishedAtUnixMillis != l.FinishedAtUnixMillis)
				})
				c.awaitHeld(genCompleted, aboutUnit(unit2), 1)
				require.NoError(t, c.apply(genCompleted, "", lost.Load()))
				c.commit(release, genCompleted, unit2, 2)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, genDefaultOpts(), 2)
			c.addTenants("t1")
			c.write("t1", 5)
			// Node1's unit stays open, so a re-sent completion meets its own unit already done, not a finished task.
			releaseNode1 := c.holdUnit(genCompleted, MigrationUnitID("t1", "node1"))
			id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
			require.NoError(t, err)
			tc.run(t, c)
			releaseNode1()
			c.waitGone(id)
			c.waitServed("t1", genProp, 1, indexTypeFilterable, indexTypeSearchable)
			c.requireReads("t1", genFieldReads, "after the late completion")
			requireNoRefusedCompletion(t, c.nodes[1])
		})
	}
}

func recoveredPanics(n *genNode, value string) int {
	count := 0
	for _, e := range n.logs.AllEntries() {
		if strings.HasPrefix(e.Message, "Recovered from panic: "+value) {
			count++
		}
	}
	return count
}

func TestReindexGenerationCrash_PanickingUnitFails(t *testing.T) {
	// The integration job re-raises recovered panics, which would crash the binary.
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")
	const startPanic = "start claim panicked"
	for _, tc := range []struct {
		name          string
		failurePanics bool
		// terminate ends the handle before the unit panics, which also stops the FAILED write.
		terminate bool
	}{
		{name: "unit panics"},
		{name: "unit panics, failure write panics too", failurePanics: true},
		{name: "handle terminated, then unit panics", terminate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, genDefaultOpts(), 1)
			c.addTenants("t1")
			c.write("t1", 3)
			unit := MigrationUnitID("t1", "node1")
			n := c.nodes[0]
			n.panicOnFailure = tc.failurePanics
			var panics atomic.Int32
			n.panicOnStart = func(u string) bool {
				if u != unit || (tc.terminate && panics.Load() > 0) {
					return false
				}
				panics.Add(1)
				if tc.terminate {
					n.prov.mu.Lock()
					for _, h := range n.prov.runningHandles {
						h.Terminate()
					}
					n.prov.mu.Unlock()
				}
				return true
			}
			id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
			require.NoError(t, err)
			if tc.failurePanics || tc.terminate {
				require.Never(t, func() bool { return unitFailures(c, unit) > 0 }, 2*time.Second, 20*time.Millisecond,
					"no FAILED record lands")
				require.Zero(t, recoveredPanics(n, "failure write panicked"), "GoWrapper reports the unit's own panic")
			}
			require.Eventually(t, func() bool { return recoveredPanics(n, startPanic) > 0 },
				10*time.Second, 10*time.Millisecond, "the unit's panic never reached GoWrapper")
			if tc.failurePanics || tc.terminate {
				return
			}
			require.Eventually(t, func() bool {
				task := c.task(id)
				return task != nil && task.Status == distributedtask.TaskStatusFailed
			}, 10*time.Second, 10*time.Millisecond, "the run never failed")
			require.Equal(t, 1, unitFailures(c, unit))
			require.True(t, n.hasError("unit failed: panic"))
			require.Equal(t, int32(1), panics.Load())
			require.Equal(t, 1, recoveredPanics(n, startPanic))
		})
	}
}

func TestReindexGenerationCrash_StartAfterStaging(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	c.addTenants("t1", "t2")
	c.write("t1", 3)
	c.write("t2", 3)
	unit := MigrationUnitID("t2", "node1")
	releaseT2 := c.holdUnit(genCompleted, unit)
	id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	c.waitSwitched(id, "t1")
	c.awaitHeld(genCompleted, aboutUnit(unit), 1)
	held := c.nodes[0].shard("t2").acquireView()
	require.NoError(t, c.cancel(id))
	releaseT2()
	next, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	require.Equal(t, uint64(1), c.generation(next))
	require.Never(t, func() bool { return c.task(next).Units[unit].Status != distributedtask.UnitStatusPending },
		3*time.Second, 10*time.Millisecond, "the unit started before its folder was staged")

	c.crash(0)
	c.restart(0, genRestart{
		edit: func(root string) { c.markBuild(t, root, "t2") },
		loaded: func(n *genNode) {
			n.awaitStaged("t2")
			require.False(t, c.marked(n.root, "t2"), "the dead run's folder is kept")
		},
	})
	held.release()
	c.waitGone(next)
	c.waitServed("t2", genProp, 1, indexTypeFilterable, indexTypeSearchable)
	c.requireReads("t2", genReads{0, 3, 0, 3}, "t2 after the takeover")
}

func TestReindexGenerationCrash_UnitStartedPerShard(t *testing.T) {
	o := genDefaultOpts()
	o.singleTenantShards = 2
	c := newGenCluster(t, o, 1)
	started, pending := c.shards[0], c.shards[1]
	for _, s := range c.shards {
		c.write(s, 3)
	}
	releaseDone := c.holdUnit(genCompleted, MigrationUnitID(started, "node1"))
	releaseStart := c.holdUnit(genProgress, MigrationUnitID(pending, "node1"))
	id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	c.awaitHeld(genCompleted, aboutUnit(MigrationUnitID(started, "node1")), 1)
	c.awaitHeld(genProgress, aboutUnit(MigrationUnitID(pending, "node1")), 1)

	c.crash(0)
	c.restart(0, genRestart{
		edit: func(root string) {
			c.markBuild(t, root, started)
			c.markBuild(t, root, pending)
		},
		loaded: func(n *genNode) {
			n.awaitStaged(started)
			n.awaitStaged(pending)
			require.True(t, c.marked(n.root, started), "the started unit's folder is emptied")
			require.False(t, c.marked(n.root, pending), "the PENDING unit's folder is kept")
			c.unmark(t, n.root, started)
		},
	})
	releaseDone()
	releaseStart()
	c.waitGone(id)
	for _, s := range c.shards {
		c.waitServed(s, genProp, 1, indexTypeFilterable, indexTypeSearchable)
		c.requireReads(s, genReads{0, 3, 0, 3}, s)
	}
}

// A relaunch reopens without the in-memory structure, so its next prepend is not refused.
func TestReindexGenerationCrash_RangeableInMemory(t *testing.T) {
	o := genDefaultOpts()
	o.rangeableInMemory = true
	c := newGenCluster(t, o, 1)
	c.addTenants("t1")
	c.write("t1", 5)
	unit := MigrationUnitID("t1", "node1")
	var lost atomic.Bool
	c.nodes[0].lose = func(r *api.RecordDistributedTaskUnitCompletionRequest) bool {
		return r.UnitId == unit && lost.CompareAndSwap(false, true)
	}
	release := c.holdUnit(genCompleted, unit)
	id, err := c.submit(ReindexTypeEnableRangeable, "")
	require.NoError(t, err)
	c.awaitHeld(genCompleted, aboutUnit(unit), 1)
	staged := func(n *genNode) *stagedBuild {
		builds := n.shard("t1").loadView().staged
		require.Len(t, builds, 1)
		return builds[0]
	}
	require.True(t, staged(c.nodes[0]).bucket.RangeableServesFromMemory(), "no in-memory structure after the build")

	c.crash(0)
	c.restart(0, genRestart{loaded: func(n *genNode) {
		n.awaitStaged("t1")
		require.False(t, staged(n).bucket.RangeableServesFromMemory(), "a started build reopened with its structure")
	}})
	release()
	c.waitGone(id)
	c.waitServed("t1", genNum, 1, indexTypeRangeable)
	c.requireReads("t1", genWordReads, "after the relaunch")
	b := c.nodes[0].shard("t1").loadView().served[reindexBucketName(genNum, indexTypeRangeable, 0)]
	require.True(t, b.RangeableServesFromMemory())
}

// pressuredAllocChecker allows every allocation until armed, then parks the first check until release and refuses all.
type pressuredAllocChecker struct {
	memwatch.AllocChecker
	armed            *atomic.Bool
	entered, release chan struct{}
	once             *sync.Once
}

func (r pressuredAllocChecker) CheckAlloc(int64) error {
	if !r.armed.Load() {
		return nil
	}
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return errors.New("memory pressure")
}

func TestReindexGeneration_RangeableInMemoryRebuildFails(t *testing.T) {
	const logged = "rangeable in-memory rebuild failed, serving from disk"
	for _, tc := range []struct {
		name      string
		cancelled bool
	}{
		{name: "a refused rebuild serves from disk"},
		{name: "a cancelled rebuild fails the build", cancelled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checker := pressuredAllocChecker{
				AllocChecker: memwatch.NewDummyMonitor(), armed: &atomic.Bool{},
				entered: make(chan struct{}), release: make(chan struct{}), once: &sync.Once{},
			}
			o := genDefaultOpts()
			o.rangeableInMemory = true
			c := newGenCluster(t, o, 1)
			// Before any shard exists, so the background refresh cannot read it yet.
			c.nodes[0].db.GetIndex(schema.ClassName(c.class)).allocChecker = checker
			c.addTenants("t1")
			c.write("t1", 5)
			checker.armed.Store(true)
			id, err := c.submit(ReindexTypeEnableRangeable, "")
			require.NoError(t, err)
			select {
			case <-checker.entered:
			case <-time.After(time.Minute):
				t.Fatal("the build never rebuilt its in-memory structure")
			}
			n := c.nodes[0]
			if tc.cancelled {
				n.stop()
			}
			close(checker.release)

			if tc.cancelled {
				build := n.shard("t1").loadView().staged[0]
				require.Never(t, func() bool { return build.scanned.Load() || n.hasError(logged) },
					500*time.Millisecond, 10*time.Millisecond)
				return
			}
			c.waitGone(id)
			c.waitServed("t1", genNum, 1, indexTypeRangeable)
			c.requireReads("t1", genWordReads, "served from disk")
			require.False(t, n.shard("t1").loadView().served[reindexBucketName(genNum, indexTypeRangeable, 0)].RangeableServesFromMemory())
			require.True(t, n.hasError(logged))
		})
	}
}
