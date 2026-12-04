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
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
)

var (
	genWordReads  = genReads{filterHello: 5, filterValue: 5, bm25Hello: 5, numBelow3: 3}
	genFieldReads = genReads{filterHello: 0, filterValue: 5, bm25Hello: 0, numBelow3: 3}
)

func TestReindexGenerationRuns_EveryType(t *testing.T) {
	field := models.PropertyTokenizationField
	withOpts := func(edit func(*genClassOpts)) genClassOpts {
		o := genDefaultOpts()
		edit(&o)
		return o
	}
	for _, tc := range []struct {
		mt    ReindexMigrationType
		tok   string
		opts  genClassOpts
		want  genReads
		check func(t *testing.T, p *models.Property, c *models.Class)
	}{
		{
			mt: ReindexTypeChangeTokenization, tok: field, opts: genDefaultOpts(), want: genFieldReads,
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.Equal(t, field, p.Tokenization) },
		},
		{
			mt: ReindexTypeChangeTokenizationFilterable, tok: field, opts: genDefaultOpts(),
			want:  genReads{filterHello: 0, filterValue: 5, bm25Hello: 5, numBelow3: 3},
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.Equal(t, field, p.Tokenization) },
		},
		{
			mt: ReindexTypeChangeTokenizationSearchable, tok: field, want: genFieldReads,
			opts:  withOpts(func(o *genClassOpts) { o.filterable = false }),
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.Equal(t, field, p.Tokenization) },
		},
		{
			mt: ReindexTypeEnableFilterable, opts: withOpts(func(o *genClassOpts) { o.filterable = false }), want: genWordReads,
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.True(t, *p.IndexFilterable) },
		},
		{
			mt: ReindexTypeEnableSearchable, tok: models.PropertyTokenizationWord,
			opts: withOpts(func(o *genClassOpts) { o.searchable = false }), want: genWordReads,
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.True(t, *p.IndexSearchable) },
		},
		{
			mt: ReindexTypeEnableRangeable, opts: genDefaultOpts(), want: genWordReads,
			check: func(t *testing.T, p *models.Property, _ *models.Class) { require.True(t, *p.IndexRangeFilters) },
		},
		{mt: ReindexTypeRepairRangeable, opts: withOpts(func(o *genClassOpts) { o.rangeable = true }), want: genWordReads},
		{
			mt: ReindexTypeChangeAlgorithm, opts: withOpts(func(o *genClassOpts) { o.mapSearchable = true }), want: genWordReads,
			check: func(t *testing.T, p *models.Property, c *models.Class) {
				require.True(t, *p.SearchableBlockmax)
				require.True(t, c.InvertedIndexConfig.UsingBlockMaxWAND)
			},
		},
		{mt: ReindexTypeRebuildSearchable, opts: genDefaultOpts(), want: genWordReads},
		{mt: ReindexTypeRepairFilterable, opts: genDefaultOpts(), want: genWordReads},
	} {
		t.Run(string(tc.mt), func(t *testing.T) {
			c := newGenCluster(t, tc.opts, 3)
			c.addTenants("t1", "t2")
			c.write("t1", 5)
			c.write("t2", 5)
			id, err := c.submit(tc.mt, tc.tok)
			require.NoError(t, err)
			c.waitGone(id)

			prop := genPropFor(tc.mt)
			types, _ := ReindexIndexTypes(tc.mt)
			live := map[string]uint64{}
			for _, it := range types {
				live[it] = 1
			}
			require.Equal(t, map[string]map[string]uint64{prop: live}, c.nodes[0].sr.ClassLive(c.class))
			if tc.check != nil {
				tc.check(t, c.classProp(prop), c.nodes[0].sr.ReadOnlyClass(c.class))
			}
			for _, tenant := range []string{"t1", "t2"} {
				c.waitServed(tenant, prop, 1, types...)
				c.requireReads(tenant, tc.want, "after the switch")
				c.reloadAll(tenant)
				c.requireReads(tenant, tc.want, "after reload")
				for _, it := range types {
					gen1 := reindexBucketName(prop, it, 1)
					require.Equal(t, []string{gen1, gen1, gen1}, c.servedFolders(tenant, prop, it), "%s %s", tenant, it)
				}
			}
		})
	}
}

func hasUnitOn(task *distributedtask.Task, shard string) bool {
	for _, u := range task.Units {
		if u.Shard == shard {
			return true
		}
	}
	return false
}

func TestReindexGenerationRuns_PartialRun(t *testing.T) {
	field := models.PropertyTokenizationField
	word3, field3 := genReads{3, 3, 3, 3}, genReads{0, 3, 0, 3}
	cancel := func(c *genCluster, id string) error { return c.cancel(id) }
	for _, tc := range []struct {
		name string
		mt   ReindexMigrationType
		opts genClassOpts
		end  func(c *genCluster, id string) error
		then func(t *testing.T, c *genCluster, id string)
	}{
		{
			name: "cancelled, then resubmitted, takes over its generation", mt: ReindexTypeChangeTokenization,
			opts: genDefaultOpts(), end: cancel,
			then: func(t *testing.T, c *genCluster, id string) {
				gen := c.generation(id)
				next, err := c.submit(ReindexTypeChangeTokenization, field)
				require.NoError(t, err)
				require.Equal(t, gen, c.generation(next))
				require.Nil(t, c.task(id))
				for _, u := range c.task(next).Units {
					if u.Shard == "t1" {
						require.Equal(t, distributedtask.UnitStatusCompleted, u.Status, "t1 was switched before the takeover")
					}
				}
				require.True(t, hasUnitOn(c.task(next), "t1"))
				require.True(t, hasUnitOn(c.task(next), "t2"))
				c.waitGone(next)
				c.waitServed("t2", genProp, gen, indexTypeFilterable, indexTypeSearchable)
				c.requireReads("t1", field3, "t1 after the resubmit")
				c.requireReads("t2", field3, "t2 after the resubmit")
			},
		},
		{
			name: "cancelled, the building tenant serves generation 0 and drops its build", mt: ReindexTypeChangeTokenization,
			opts: genDefaultOpts(), end: cancel,
			then: func(t *testing.T, c *genCluster, id string) {
				c.write("t2", 2)
				for _, it := range []string{indexTypeFilterable, indexTypeSearchable} {
					gen1 := reindexBucketName(genProp, it, 1)
					c.waitFor("t2's build folder "+gen1+" to go", func() bool {
						return !c.folderExists(c.nodes[0], "t2", gen1) && !c.folderExists(c.nodes[1], "t2", gen1) &&
							!c.folderExists(c.nodes[2], "t2", gen1)
					})
				}
				c.requireReads("t2", genReads{5, 5, 5, 5}, "t2 after the cancel")
				c.requireReads("t1", field3, "t1 after the cancel")
			},
		},
		{
			name: "failed enable-filterable, a deleted tenant leaves the switched set", mt: ReindexTypeEnableFilterable,
			opts: genClassOpts{searchable: true, tokenization: models.PropertyTokenizationWord},
			end:  func(c *genCluster, id string) error { return c.failUnitOf(id, "t2") },
			then: func(t *testing.T, c *genCluster, id string) {
				c.waitStatus(id, distributedtask.TaskStatusFailed)
				require.NoError(t, c.deleteTenants("t1"))
				task := c.task(id)
				require.False(t, task != nil && task.GroupSwapDecided("t1"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, tc.opts, 3)
			c.addTenants("t1", "t2")
			c.write("t1", 3)
			c.write("t2", 3)
			release := c.holdUnitsOf("t2__")
			id, err := c.submit(tc.mt, field)
			require.NoError(t, err)
			c.waitSwitched(id, "t1")
			if tc.mt == ReindexTypeChangeTokenization {
				c.waitServed("t1", genProp, 1, indexTypeFilterable, indexTypeSearchable)
				c.requireReads("t1", field3, "t1 switched")
				c.requireReads("t2", word3, "t2 building")
			}
			require.NoError(t, tc.end(c, id))
			release()
			tc.then(t, c, id)
		})
	}
}

// A run scoped to t3 never rebuilds t2, so taking the failed run over would hide t2's failure.
func TestReindexGenerationRuns_ScopedResubmitOverPartialRun(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	c.addTenants("t1", "t2", "t3")
	for _, tn := range []string{"t1", "t2", "t3"} {
		c.write(tn, 3)
	}
	releaseT2, releaseT3 := c.holdUnitsOf("t2__"), c.holdUnitsOf("t3__")
	id, err := c.submit(ReindexTypeRebuildSearchable, "")
	require.NoError(t, err)
	c.waitSwitched(id, "t1")
	require.NoError(t, c.failUnitOf(id, "t2"))
	c.waitStatus(id, distributedtask.TaskStatusFailed)
	releaseT2()
	releaseT3()

	_, err = c.submit(ReindexTypeRebuildSearchable, "", "t3")
	require.ErrorIs(t, err, distributedtask.ErrTaskPartlyMigrated)
	require.NotNil(t, c.task(id))
	tasks, err := c.leader().dtm.ListDistributedTasks(c.ctx)
	require.NoError(t, err)
	require.NotNil(t, ReindexPartialRun(ReindexRuns(tasks[ReindexNamespace]), c.class, genProp, []string{indexTypeSearchable}))

	full, err := c.submit(ReindexTypeRebuildSearchable, "")
	require.NoError(t, err)
	require.Nil(t, c.task(id))
	require.Equal(t, c.generation(full), uint64(1))
	c.waitGone(full)
	for _, tn := range []string{"t1", "t2", "t3"} {
		c.waitServed(tn, genProp, 1, indexTypeSearchable)
	}
}

func TestReindexGenerationRuns_FlipWaitsForEveryView(t *testing.T) {
	c := newGenCluster(t, genClassOpts{searchable: true, tokenization: models.PropertyTokenizationWord}, 2)
	c.addTenants("t1")
	c.write("t1", 5)
	prepAck := api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_PREPARATION_COMPLETE_ACK
	anyAck := func([]byte) bool { return true }
	release := c.hold(prepAck, anyAck)
	id, err := c.submit(ReindexTypeEnableFilterable, "")
	require.NoError(t, err)
	c.awaitHeld(prepAck, anyAck, 2)

	// Holding the lock stalls node2's refresh, so its published view stays behind the swap.
	lagging := c.nodes[1].shard("t1")
	lagging.view.mu.Lock()
	var unlock sync.Once
	t.Cleanup(func() { unlock.Do(lagging.view.mu.Unlock) })
	release()
	c.waitStatus(id, distributedtask.TaskStatusSwapping)
	require.Never(t, func() bool {
		task := c.task(id)
		return *c.classProp(genProp).IndexFilterable || task == nil || task.Status != distributedtask.TaskStatusSwapping
	}, time.Second, 10*time.Millisecond, "the run flipped before node2 served it")
	unlock.Do(lagging.view.mu.Unlock)

	c.waitGone(id)
	c.requireReads("t1", genWordReads, "as the run finished")
}

func TestReindexGenerationRuns_IndexOff(t *testing.T) {
	c := newGenCluster(t, genClassOpts{searchable: true, tokenization: models.PropertyTokenizationWord}, 1)
	n := c.nodes[0]
	n.sm.SetMutationGuard(n.dtm)
	c.addTenants("t1", "t2")
	c.write("t1", 3)
	c.write("t2", 3)
	release := c.holdUnitsOf("t2__")
	id, err := c.submit(ReindexTypeEnableFilterable, "")
	require.NoError(t, err)
	c.waitSwitched(id, "t1")
	require.NoError(t, c.cancel(id))
	release()
	c.waitStatus(id, distributedtask.TaskStatusCancelled)
	gen1 := reindexBucketName(genProp, indexTypeFilterable, 1)
	require.True(t, c.folderExists(n, "t1", gen1))

	off := false
	require.NoError(t, c.apply(api.ApplyRequest_TYPE_UPDATE_PROPERTY, c.class, api.UpdatePropertyRequest{
		Property: &models.Property{Name: genProp, IndexFilterable: &off}, FieldsToUpdate: []string{api.PropertyFieldIndexFilterable},
	}))
	require.Equal(t, map[string]map[string]uint64{genProp: {indexTypeFilterable: 1}}, n.sr.ClassLive(c.class))
	require.Nil(t, c.task(id))
	c.waitFor("t1's generation-1 folder to go", func() bool { return !c.folderExists(n, "t1", gen1) })

	n.reload("t1")
	c.write("t1", 1)
	next, err := c.submit(ReindexTypeEnableFilterable, "")
	require.NoError(t, err)
	require.Equal(t, uint64(2), c.generation(next))
	c.waitGone(next)
	hello := n.filter(genProp, "hello", schema.DataTypeText, filters.OperatorEqual)
	require.Equal(t, 4, n.count("t1", hello))
	require.Equal(t, 3, n.count("t2", hello))
}

// A snapshot install changes cluster state without the applies that send notices.
func TestReindexGenerationRuns_ReloadAfterSnapshotInstall(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	n := c.nodes[0]
	c.addTenants("t1")
	plain, gen1 := reindexBucketName(genProp, indexTypeFilterable, 0), reindexBucketName(genProp, indexTypeFilterable, 1)
	serves := func(n *genNode) bool { return servedFolder(n.shard("t1").loadView(), plain) == gen1 }
	// Otherwise the loop could take t1's load notice after the flip and serve generation 1 without the reload.
	r := n.db.reindexRefresh
	r.shutdown()
	handleQueued := func() (classQueued bool) {
		for coll, shards := range r.takeWork(time.Now().Add(time.Hour)) {
			r.refreshCollection(c.ctx, coll, shards)
			classQueued = classQueued || coll == c.class
		}
		return classQueued
	}
	handleQueued()
	require.NoError(t, c.apply(api.ApplyRequest_TYPE_REINDEX_FLIP, c.class, api.ReindexFlipRequest{
		Prop: genProp, Gen: 1, IndexTypes: []string{indexTypeFilterable},
	}))
	require.False(t, handleQueued(), "a flip sends no notice")
	require.False(t, serves(n))

	n.sm.ReloadDBFromSchema()
	require.True(t, handleQueued(), "the reload sends a notice")
	require.True(t, serves(n))

	// A load opens only generation 1, so the next reload's property probe must ask the view.
	c.crash(0)
	n = c.restart(0, genRestart{edit: func(root string) {
		require.NoError(t, os.RemoveAll(filepath.Join(shardPathLSM(filepath.Join(root, indexID(schema.ClassName(c.class))), "t1"), plain)))
	}})
	require.True(t, serves(n))
	n.sm.ReloadDBFromSchema()
	require.False(t, c.folderExists(n, "t1", plain), "the reload added the property again")
}

// A taken-over switched tenant gets completed units, so the run still waits for its replicas to serve it.
func TestReindexGenerationRuns_TakeoverOfSwitchedTenants(t *testing.T) {
	field := models.PropertyTokenizationField
	singleTenant := genDefaultOpts()
	singleTenant.singleTenantShards = 1
	// Only node2's ack is held: a held entry blocks the proposing scheduler, and node1's must stay free to end the run.
	postAck := api.ApplyRequest_TYPE_DISTRIBUTED_TASK_RECORD_POST_COMPLETION_ACK
	fromNode2 := func(raw []byte) bool {
		var r api.RecordDistributedTaskPostCompletionAckRequest
		return json.Unmarshal(raw, &r) == nil && r.NodeId == "node2"
	}
	staysSwapping := func(t *testing.T, c *genCluster, next string) {
		require.Never(t, func() bool {
			task := c.task(next)
			return task == nil || task.Status != distributedtask.TaskStatusSwapping
		}, 500*time.Millisecond, 10*time.Millisecond, "the run ended before node2 acked")
		c.awaitHeld(postAck, fromNode2, 1)
	}
	for _, tc := range []struct {
		name            string
		opts            genClassOpts
		mt              ReindexMigrationType
		tok             string
		first, resubmit []string
		end             func(t *testing.T, c *genCluster, id string)
		want            distributedtask.TaskStatus
		then            func(t *testing.T, c *genCluster, next string, releaseAck func())
	}{
		{
			name: "full run failed before its flip, the takeover flips", opts: singleTenant,
			mt: ReindexTypeChangeTokenization, tok: field, want: distributedtask.TaskStatusSwapping,
			end: func(t *testing.T, c *genCluster, id string) {
				c.waitStatus(id, distributedtask.TaskStatusSwapping)
				require.NoError(t, c.fail(id))
				c.waitStatus(id, distributedtask.TaskStatusFailed)
			},
			then: func(t *testing.T, c *genCluster, next string, releaseAck func()) {
				staysSwapping(t, c, next)
				releaseAck()
				c.waitGone(next)
				require.Equal(t, map[string]map[string]uint64{genProp: {indexTypeFilterable: 1, indexTypeSearchable: 1}},
					c.nodes[0].sr.ClassLive(c.class))
				require.Equal(t, field, c.classProp(genProp).Tokenization)
			},
		},
		{
			name: "scoped run cancelled with a tenant switched, the takeover builds the rest", opts: genDefaultOpts(),
			mt: ReindexTypeRebuildSearchable, first: []string{"t1", "t2"}, resubmit: []string{"t1", "t2"},
			want: distributedtask.TaskStatusStarted,
			end: func(t *testing.T, c *genCluster, id string) {
				c.waitSwitched(id, "t1")
				require.NoError(t, c.cancel(id))
			},
			then: func(t *testing.T, c *genCluster, next string, releaseAck func()) {
				task := c.task(next)
				require.True(t, hasUnitOn(task, "t1"))
				require.True(t, hasUnitOn(task, "t2"))
				for _, u := range task.Units {
					if u.Shard == "t1" {
						require.Equal(t, distributedtask.UnitStatusCompleted, u.Status, "t1 was switched before the takeover")
					}
				}
				c.waitStatus(next, distributedtask.TaskStatusSwapping)
				staysSwapping(t, c, next)
				releaseAck()
				c.waitStatus(next, distributedtask.TaskStatusFinished)
				require.True(t, c.task(next).GroupSwapDecided("t1"))
				c.waitServed("t1", genProp, 1, indexTypeSearchable)
				c.waitServed("t2", genProp, 1, indexTypeSearchable)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, tc.opts, 2)
			shard := "t1"
			if len(c.shards) > 0 {
				shard = c.shards[0]
			} else {
				c.addTenants("t1", "t2")
				c.write("t2", 3)
			}
			c.write(shard, 3)
			holdFlip := c.hold(api.ApplyRequest_TYPE_REINDEX_FLIP, nil)
			holdT2 := c.holdUnitsOf("t2__")
			id, err := c.submit(tc.mt, tc.tok, tc.first...)
			require.NoError(t, err)
			tc.end(t, c, id)
			holdT2()
			releaseAck := c.hold(postAck, fromNode2)
			next, err := c.submit(tc.mt, tc.tok, tc.resubmit...)
			require.NoError(t, err)
			require.Equal(t, uint64(1), c.generation(next))
			require.Equal(t, tc.want, c.task(next).Status)
			holdFlip()
			tc.then(t, c, next, releaseAck)
		})
	}
}

func TestReindexGenerationRuns_NewTenant(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(c *genCluster, id string) error // nil lets the run finish
	}{
		{name: "created in the entry before the submit"},
		{name: "born mid-run, then cancelled", end: func(c *genCluster, id string) error { return c.cancel(id) }},
		{name: "born mid-run, then failed", end: func(c *genCluster, id string) error { return c.failUnitOf(id, "t1") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, genDefaultOpts(), 3)
			c.addTenants("t1")
			c.write("t1", 3)
			if tc.end == nil {
				c.addTenants("t3")
				c.write("t3", 2)
			}
			release := c.holdUnitsOf("")
			id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
			require.NoError(t, err)
			if tc.end == nil {
				require.True(t, hasUnitOn(c.task(id), "t3"))
				release()
				c.waitGone(id)
			} else {
				c.addTenants("t3")
				c.write("t3", 2)
				require.NoError(t, tc.end(c, id))
				release()
				c.waitFor("the run to end", func() bool { return c.task(id).Status.IsTerminal() })
				require.Equal(t, models.PropertyTokenizationWord, c.classProp(genProp).Tokenization)
			}
			c.reloadAll("t3")
			c.requireReads("t3", genReads{0, 2, 0, 2}, "t3")
		})
	}
}

func TestReindexGenerationRuns_ScopedRebuild(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 3)
	c.addTenants("t1", "t2")
	c.write("t1", 3)
	c.write("t2", 3)
	scoped, err := c.submit(ReindexTypeRebuildSearchable, "", "t1")
	require.NoError(t, err)
	c.waitStatus(scoped, distributedtask.TaskStatusFinished)
	kept := c.task(scoped)
	require.Nil(t, kept.Units)
	require.NotNil(t, kept.Summary)
	require.True(t, kept.GroupSwapDecided("t1"))
	require.Empty(t, c.nodes[0].sr.ClassLive(c.class))
	c.waitServed("t1", genProp, 1, indexTypeSearchable)
	plain := reindexBucketName(genProp, indexTypeSearchable, 0)
	require.Equal(t, []string{plain, plain, plain}, c.servedFolders("t2", genProp, indexTypeSearchable), "t2 keeps its plain folder")

	full, err := c.submit(ReindexTypeRebuildSearchable, "")
	require.NoError(t, err)
	require.Equal(t, uint64(2), c.generation(full))
	c.waitGone(full)
	require.Nil(t, c.task(scoped))
	for _, tenant := range []string{"t1", "t2"} {
		c.waitServed(tenant, genProp, 2, indexTypeSearchable)
		c.requireReads(tenant, genReads{3, 3, 3, 3}, tenant)
	}
}

type countingTaskStates struct {
	ReindexTaskStateSource
	mu    sync.Mutex
	reads map[string]int
}

func (c *countingTaskStates) ShardTaskStates(ns, coll, shard, node string) []distributedtask.ShardTaskState {
	c.mu.Lock()
	c.reads[shard]++
	c.mu.Unlock()
	return c.ReindexTaskStateSource.ShardTaskStates(ns, coll, shard, node)
}

func (c *countingTaskStates) readsOf(shard string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads[shard]
}

func TestReindexGenerationRuns_ScopedRunRefreshesOnlyItsTenants(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	n := c.nodes[0]
	src := &countingTaskStates{ReindexTaskStateSource: n.dtm, reads: map[string]int{}}
	n.db.SetReindexTaskStateSource(src)
	c.addTenants("t1", "t2")
	c.write("t1", 3)
	c.write("t2", 3)
	// A second refresh of a shard starts only after the loop finished the batch holding the first.
	settle := func(shard string) {
		for range 2 {
			before := src.readsOf(shard)
			n.db.reindexRefresher().notify(c.class, []string{shard})
			c.waitFor("a refresh of "+shard, func() bool { return src.readsOf(shard) > before })
		}
	}
	settle("t2")
	t2Reads := src.readsOf("t2")

	id, err := c.submit(ReindexTypeRebuildSearchable, "", "t1")
	require.NoError(t, err)
	c.waitStatus(id, distributedtask.TaskStatusFinished)
	c.waitServed("t1", genProp, 1, indexTypeSearchable)
	require.NoError(t, c.apply(api.ApplyRequest_TYPE_DISTRIBUTED_TASK_CLEAN_UP, "", &api.CleanUpDistributedTaskRequest{
		Namespace: ReindexNamespace, Id: id, Version: c.task(id).Version,
	}))
	settle("t1")

	require.Equal(t, t2Reads, src.readsOf("t2"), "the add, end and removal of a run on t1 never refresh t2")
}

func TestReindexGenerationRuns_UnchangedViewIsNotRepublished(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, c *genCluster)
	}{
		{name: "no run", setup: func(*testing.T, *genCluster) {}},
		{name: "a finished scoped rebuild serves generation 1", setup: func(t *testing.T, c *genCluster) {
			id, err := c.submit(ReindexTypeRebuildSearchable, "", "t1")
			require.NoError(t, err)
			c.waitStatus(id, distributedtask.TaskStatusFinished)
			c.waitServed("t1", genProp, 1, indexTypeSearchable)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, genDefaultOpts(), 1)
			c.addTenants("t1")
			c.write("t1", 3)
			tc.setup(t, c)
			sh := c.nodes[0].shard("t1")
			before := sh.view.current.Load()

			require.NoError(t, sh.refreshView(c.ctx))

			require.Same(t, before, sh.view.current.Load())
		})
	}
}

func TestReindexGenerationRuns_Build(t *testing.T) {
	ctx := context.Background()
	repair, retok, field := ReindexTypeRepairFilterable, ReindexTypeChangeTokenization, models.PropertyTokenizationField
	searchableOnly := genClassOpts{searchable: true, tokenization: models.PropertyTokenizationWord}
	for _, tc := range []struct {
		name     string
		mt       ReindexMigrationType
		tok      string
		opts     genClassOpts
		before   func(c *genCluster) []*storobj.Object
		during   func(t *testing.T, c *genCluster, id string, objs []*storobj.Object)
		holdView bool
		// writeAfterScan writes one object once the scan is done and before the switch.
		writeAfterScan bool
		want           map[string]int // filter Equal hits per value, before and after the flip
	}{
		{
			name: "a write after the scan reaches a both-index retokenize", mt: retok, tok: field, opts: genDefaultOpts(),
			before:         func(c *genCluster) []*storobj.Object { return c.write("t1", 3) },
			writeAfterScan: true,
			want:           map[string]int{genValue: 4, "hello": 0},
		},
		{
			name: "a write after the scan reaches a searchable-only retokenize", mt: ReindexTypeChangeTokenizationSearchable,
			tok: field, opts: searchableOnly,
			before:         func(c *genCluster) []*storobj.Object { return c.write("t1", 3) },
			writeAfterScan: true,
			want:           map[string]int{genValue: 4, "hello": 0},
		},
		{
			name: "deletes and updates during the build", mt: repair, opts: genDefaultOpts(),
			before: func(c *genCluster) []*storobj.Object { return c.write("t1", 2000) },
			during: func(t *testing.T, c *genCluster, _ string, objs []*storobj.Object) {
				s := c.nodes[0].shard("t1")
				for i, o := range objs[:1000] {
					if i%2 == 0 {
						require.NoError(t, s.DeleteObject(ctx, o.ID(), time.Now()))
						continue
					}
					upd := genObject(c.class, "t1", "other words", 0)
					upd.Object.ID = o.ID()
					require.NoError(t, s.PutObject(ctx, upd))
				}
			},
			want: map[string]int{"hello": 1000, "other": 500},
		},
		{
			name: "an object stamped ahead of this node's clock", mt: repair, opts: genDefaultOpts(),
			before: func(c *genCluster) []*storobj.Object {
				obj := genObject(c.class, "t1", genValue, 0)
				obj.Object.LastUpdateTimeUnix = time.Now().Add(time.Hour).UnixMilli()
				c.put("t1", obj)
				return c.write("t1", 2)
			},
			want: map[string]int{"hello": 3, "other": 0},
		},
		{
			name: "a write that loaded a view before staging holds off the scan", mt: repair, opts: genDefaultOpts(),
			before:   func(c *genCluster) []*storobj.Object { return c.write("t1", 2) },
			holdView: true,
			during: func(t *testing.T, c *genCluster, id string, _ []*storobj.Object) {
				c.waitFor("the unit to start", func() bool {
					u := c.task(id).Units[MigrationUnitID("t1", c.nodes[0].name)]
					return u.Status == distributedtask.UnitStatusInProgress
				})
				require.Never(t, func() bool { return c.task(id).Status != distributedtask.TaskStatusStarted },
					300*time.Millisecond, 10*time.Millisecond)
			},
			want: map[string]int{"hello": 2, "other": 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, tc.opts, 1)
			n := c.nodes[0]
			c.addTenants("t1")
			objs := tc.before(c)
			var held *shardView
			if tc.holdView {
				held = n.shard("t1").acquireView()
			}
			releaseUnit, releaseFlip := c.holdUnitsOf("t1__"), c.hold(api.ApplyRequest_TYPE_REINDEX_FLIP, nil)
			if !tc.writeAfterScan {
				releaseUnit()
			}
			id, err := c.submit(tc.mt, tc.tok)
			require.NoError(t, err)
			if tc.writeAfterScan {
				c.awaitHeld(genCompleted, anyEntry, 1)
				c.put("t1", genObject(c.class, "t1", genValue, 99))
				releaseUnit()
			}
			if tc.during != nil {
				tc.during(t, c, id, objs)
			}
			if held != nil {
				held.release()
			}
			types, _ := ReindexIndexTypes(tc.mt)
			c.waitSwitched(id, "t1")
			c.waitServed("t1", genProp, 1, types...)
			requireHits := func(when string) {
				for value, want := range tc.want {
					require.Equal(t, want, n.count("t1", n.filter(genProp, value, schema.DataTypeText, filters.OperatorEqual)),
						"filter Equal %q %s", value, when)
				}
			}
			requireHits("before the flip")
			releaseFlip()
			c.waitGone(id)
			requireHits("after the flip")
		})
	}
}

func TestReindexGenerationRuns_CancelDuringScan(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	c.addTenants("t1", "t2")
	c.write("t1", 3)
	c.write("t2", 5000)
	start := c.holdUnit(genProgress, MigrationUnitID("t2", "node1"))
	id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	c.waitSwitched(id, "t1")
	s := c.nodes[0].shard("t2")
	scratch := func() bool {
		for _, it := range []string{indexTypeFilterable, indexTypeSearchable} {
			name := reindexBucketName(genProp, it, 1) + reindexBuildSuffix
			if _, err := os.Stat(filepath.Join(s.pathLSM(), name)); s.store.Bucket(name) != nil || err == nil {
				return true
			}
		}
		return false
	}
	start()
	c.waitFor("the scan to start", scratch)
	require.NoError(t, c.cancel(id))
	c.waitFor("the scratch to go", func() bool { return !scratch() })

	next, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	require.Equal(t, uint64(1), c.generation(next))
	c.waitGone(next)
	c.waitServed("t2", genProp, 1, indexTypeFilterable, indexTypeSearchable)
	c.requireReads("t2", genReads{0, 5000, 0, 3}, "t2 after the resubmit")
}

func TestReindexGenerationRuns_DuplicateScanLayer(t *testing.T) {
	ctx := context.Background()
	rangeable, mapSearchable := genDefaultOpts(), genDefaultOpts()
	rangeable.rangeable, mapSearchable.mapSearchable = true, true
	word := genReads{filterHello: 80, filterValue: 80, bm25Hello: 80, numBelow3: 1}
	for _, tc := range []struct {
		name    string
		mt      ReindexMigrationType
		tok     string
		opts    genClassOpts
		want    genReads
		queries []string
	}{
		{name: "filterable", mt: ReindexTypeRepairFilterable, opts: genDefaultOpts(), want: word},
		{name: "rangeable", mt: ReindexTypeRepairRangeable, opts: rangeable, want: word},
		{
			name: "map searchable", mt: ReindexTypeChangeTokenization, tok: models.PropertyTokenizationField,
			opts: mapSearchable, want: genReads{filterValue: 20, numBelow3: 1},
			queries: []string{"hello world", "hello hello world", "other words"},
		},
		{
			name: "blockmax searchable", mt: ReindexTypeRebuildSearchable, opts: genDefaultOpts(), want: word,
			queries: []string{"hello", "world", "other"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newGenCluster(t, tc.opts, 1)
			n := c.nodes[0]
			c.addTenants("t1", "t2")
			objs := map[string][]*storobj.Object{}
			for _, tenant := range []string{"t1", "t2"} {
				for i := range 100 {
					obj := genObject(c.class, tenant, strings.Repeat("hello ", i%4+1)+"world", int64(i))
					c.put(tenant, obj)
					objs[tenant] = append(objs[tenant], obj)
				}
			}
			release := c.holdUnitsOf("")
			id, err := c.submit(tc.mt, tc.tok)
			require.NoError(t, err)
			c.awaitHeld(genCompleted, anyEntry, 2)
			for tenant, list := range objs {
				for i, obj := range list[:20] {
					if i%2 == 0 {
						require.NoError(t, n.shard(tenant).DeleteObject(ctx, obj.ID(), time.Now()))
						continue
					}
					upd := genObject(c.class, tenant, "other words", int64(i))
					upd.Object.ID = obj.ID()
					require.NoError(t, n.shard(tenant).PutObject(ctx, upd))
				}
			}
			s1 := n.shard("t1")
			for _, b := range s1.loadView().staged {
				require.NoError(t, s1.scanIntoBuild(ctx, b))
			}
			release()
			c.waitGone(id)
			types, _ := ReindexIndexTypes(tc.mt)
			for _, tenant := range []string{"t1", "t2"} {
				c.waitServed(tenant, genPropFor(tc.mt), 1, types...)
				require.Equal(t, tc.want, c.reads(tenant, "")[0], tenant)
			}
			for _, query := range tc.queries {
				dup, single := genScores(t, n, "t1", query), genScores(t, n, "t2", query)
				require.Len(t, dup, len(single), query)
				for num, score := range single {
					require.InEpsilon(t, score, dup[num], 0.01, "%q object %v", query, num)
				}
			}
		})
	}
}

// A takeover of the same generation reuses the cancelled scan's folder name.
func TestReindexGenerationRuns_ScanAfterCancelledScan(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	c.addTenants("t1")
	c.put("t1", genObject(c.class, "t1", "hello world", 1)) // one object: the scan checks ctx once
	release := c.holdUnitsOf("")
	id, err := c.submit(ReindexTypeRepairFilterable, "")
	require.NoError(t, err)
	c.awaitHeld(genCompleted, anyEntry, 1)
	s := c.nodes[0].shard("t1")
	for _, b := range s.loadView().staged {
		ctx := &cancelAfterCheck{Context: context.Background(), done: make(chan struct{}), armed: func() bool {
			return s.store.Bucket(b.name+reindexBuildSuffix) != nil
		}}
		require.ErrorIs(t, s.scanIntoBuild(ctx, b), context.Canceled)
		require.NoError(t, s.scanIntoBuild(context.Background(), b))
	}
	release()
	c.waitGone(id)
}

// cancelAfterCheck lands the cancel between the scan's last ctx check and the scratch close.
type cancelAfterCheck struct {
	context.Context
	done  chan struct{}
	once  sync.Once
	armed func() bool
}

func (c *cancelAfterCheck) Done() <-chan struct{} { return c.done }

func (c *cancelAfterCheck) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
	}
	if c.armed() {
		c.once.Do(func() { close(c.done) })
	}
	return nil
}

// genScores compares relative scores: stale entries weigh in until each tenant's own compaction.
func genScores(t *testing.T, n *genNode, tenant, query string) map[float64]float32 {
	objs, scores, err := n.shard(tenant).ObjectSearch(context.Background(), 1000, nil,
		&searchparams.KeywordRanking{Type: "bm25", Query: query, Properties: []string{genProp}}, nil, nil,
		additional.Properties{}, nil)
	require.NoError(t, err)
	require.NotEmpty(t, objs, query)
	out := map[float64]float32{}
	for i, o := range objs {
		out[o.Properties().(map[string]any)[genNum].(float64)] = scores[i] / scores[0]
	}
	return out
}

func TestReindexGenerationRuns_SingleTenantCollection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards int
		fail   bool
	}{
		{name: "decided, before the flip", shards: 1},
		{name: "failed after the decision, then reloaded", shards: 2, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := genDefaultOpts()
			o.singleTenantShards = tc.shards
			c := newGenCluster(t, o, 3)
			shards := c.shards
			for _, s := range shards {
				c.write(s, 3)
			}
			release := c.hold(api.ApplyRequest_TYPE_REINDEX_FLIP, nil)
			id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
			require.NoError(t, err)
			c.waitStatus(id, distributedtask.TaskStatusSwapping)
			if tc.fail {
				require.NoError(t, c.fail(id))
				c.waitStatus(id, distributedtask.TaskStatusFailed)
				for _, s := range shards {
					c.reloadAll(s)
				}
				require.Empty(t, c.nodes[0].sr.ClassLive(c.class))
			}
			for _, s := range shards {
				c.waitServed(s, genProp, 1, indexTypeFilterable)
				c.requireReads(s, genReads{0, 3, 0, 3}, s)
			}
			if !tc.fail {
				release()
				c.waitGone(id)
			}
		})
	}
}

func (r genReads) values() [4]int {
	return [4]int{r.filterHello, r.filterValue, r.bm25Hello, r.numBelow3}
}

// readContinuously queries every node until stopped. A query fails the check when it errors, gives
// neither the old nor the new answer, or gives the old answer after that node gave the new one.
func (c *genCluster) readContinuously(shards []string, old, new genReads) (stop func() (problems []string, rounds int)) {
	c.mu.Lock()
	nodes := slices.Clone(c.nodes)
	c.mu.Unlock()
	done, result := make(chan struct{}), make(chan []string, 1)
	var rounds int
	go func() {
		var problems []string
		report := func(format string, args ...any) {
			if len(problems) < 10 {
				problems = append(problems, fmt.Sprintf(format, args...))
			}
		}
		served := map[string]bool{}
		for ; ; rounds++ {
			select {
			case <-done:
				result <- problems
				return
			default:
			}
			for _, n := range nodes {
				for _, shard := range shards {
					s, err := unwrapShard(c.ctx, n.index().shards.Load(shard))
					if err != nil {
						report("%s %s: %v", n.name, shard, err)
						continue
					}
					got, err := n.tryReads(s)
					if err != nil {
						report("%s %s: %v", n.name, shard, err)
						continue
					}
					for i, v := range got.values() {
						key := fmt.Sprint(n.name, shard, i)
						switch o, w := old.values()[i], new.values()[i]; {
						case v == w:
							served[key] = true
						case v != o:
							report("%s %s query %d: %d, neither old %d nor new %d", n.name, shard, i, v, o, w)
						case served[key]:
							report("%s %s query %d: old answer %d after the new one", n.name, shard, i, v)
						}
					}
				}
			}
		}
	}()
	return func() ([]string, int) {
		close(done)
		return <-result, rounds
	}
}

func TestReindexGenerationRuns_QueriesThroughTokenizationChange(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 3)
	tenants := []string{"t1", "t2"}
	c.addTenants(tenants...)
	for _, tenant := range tenants {
		c.write(tenant, 5)
		c.requireReads(tenant, genWordReads, "before the run")
	}
	stop := c.readContinuously(tenants, genWordReads, genFieldReads)
	holdT2, holdFlip := c.holdUnitsOf("t2__"), c.hold(api.ApplyRequest_TYPE_REINDEX_FLIP, nil)
	id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	c.waitSwitched(id, "t1")
	c.waitServed("t1", genProp, 1, indexTypeFilterable, indexTypeSearchable)
	c.requireReads("t1", genFieldReads, "t1 switched")
	c.requireReads("t2", genWordReads, "t2 building")

	// node3's view of t2 misses the switch until the lock goes, which holds the flip.
	lagging := c.nodes[2].shard("t2")
	lagging.view.mu.Lock()
	unlock := sync.OnceFunc(lagging.view.mu.Unlock)
	t.Cleanup(unlock)
	holdT2()
	c.waitSwitched(id, tenants...)
	gen1 := reindexBucketName(genProp, indexTypeFilterable, 1)
	c.waitFor("t2 to serve generation 1 on node1 and node2", func() bool {
		return slices.Equal(c.servedFolders("t2", genProp, indexTypeFilterable)[:2], []string{gen1, gen1})
	})
	holdFlip()
	require.Never(t, func() bool {
		return slices.ContainsFunc(c.nodes, func(n *genNode) bool {
			return n.sr.ReadOnlyClass(c.class).Properties[0].Tokenization != models.PropertyTokenizationWord
		})
	}, time.Second, 10*time.Millisecond, "the run flipped before node3 served t2")
	for _, tenant := range tenants {
		want := []genReads{genFieldReads, genFieldReads, genFieldReads}
		if tenant == "t2" {
			want[2] = genWordReads
		}
		require.Equal(t, want, c.reads(tenant, "while node3 lags"), tenant)
	}

	unlock()
	c.waitGone(id)
	c.waitServed("t2", genProp, 1, indexTypeFilterable, indexTypeSearchable)
	for _, tenant := range tenants {
		c.requireReads(tenant, genFieldReads, "after the flip")
	}
	problems, rounds := stop()
	t.Logf("%d query rounds", rounds)
	require.Empty(t, problems)
	require.Positive(t, rounds)
	for _, tenant := range tenants {
		c.reloadAll(tenant)
		c.requireReads(tenant, genFieldReads, "after a reload")
	}
}
