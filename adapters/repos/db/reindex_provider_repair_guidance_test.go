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
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	entschema "github.com/weaviate/weaviate/entities/schema"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

// TestLogOperatorRepairGuidanceOnTornSemanticMigration_* pin the
// operator-actionable-error half of #221: when a semantic-migration
// task transitions to FAILED, OnTaskCompleted logs the exact REST
// command an operator should issue to repair the partial-completion
// bucket↔schema inversion.
//
// We assert on the log entry's structured fields (so the message text
// can drift without breaking the test) and on the embedded
// repair_command field (so the operator's copy-pasteable command stays
// stable).

func TestLogOperatorRepairGuidanceOnTornSemanticMigration_ChangeTokenizationBothIndexes(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	payload := &ReindexTaskPayload{
		Collection:         "Products",
		MigrationType:      ReindexTypeChangeTokenization,
		Properties:         []string{"name"},
		TargetTokenization: "field",
	}
	logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T1"), payload, distributedtask.TaskStatusFailed, nil)

	require.Len(t, hook.Entries, 1, "expected one error entry per property")
	entry := hook.Entries[0]
	require.Equal(t, logrus.ErrorLevel, entry.Level)
	require.Equal(t, "name", entry.Data["property"])
	require.Equal(t, ReindexTypeChangeTokenization, entry.Data["migration_type"])
	// change-tokenization can tear either inverted index; guidance must
	// instruct the operator to rebuild both via the GA rebuild route.
	require.Equal(t,
		`POST /v1/schema/Products/properties/name/index/filterable/rebuild && POST /v1/schema/Products/properties/name/index/searchable/rebuild`,
		entry.Data["repair_command"])
	require.Contains(t, entry.Message, "FAILED")
	require.Contains(t, entry.Message, "bucket")
	// The repair_command costs a cluster-wide rebuild. Where the tear sits on
	// a tenant nobody has read since, loading it is what clears it.
	require.Contains(t, entry.Message,
		"before the repair_command's cluster-wide rebuild")
}

func TestLogOperatorRepairGuidanceOnTornSemanticMigration_ChangeTokenizationFilterableOnly(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	payload := &ReindexTaskPayload{
		Collection:         "Products",
		MigrationType:      ReindexTypeChangeTokenizationFilterable,
		Properties:         []string{"category"},
		TargetTokenization: "field",
	}
	logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T2"), payload, distributedtask.TaskStatusFailed, nil)

	require.Len(t, hook.Entries, 1)
	entry := hook.Entries[0]
	// change-tokenization-filterable touches ONLY the filterable bucket;
	// guidance must scope to that.
	require.Equal(t,
		`POST /v1/schema/Products/properties/category/index/filterable/rebuild`,
		entry.Data["repair_command"])
}

func TestLogOperatorRepairGuidanceOnTornSemanticMigration_MultipleProperties(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	payload := &ReindexTaskPayload{
		Collection:    "Products",
		MigrationType: ReindexTypeEnableFilterable,
		Properties:    []string{"a", "b", "c"},
	}
	logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T3"), payload, distributedtask.TaskStatusFailed, nil)

	// One entry per property — easier for log scrapers to alert per-prop.
	require.Len(t, hook.Entries, 3)
	gotProps := make([]string, len(hook.Entries))
	for i, entry := range hook.Entries {
		gotProps[i] = entry.Data["property"].(string)
	}
	require.ElementsMatch(t, []string{"a", "b", "c"}, gotProps)
}

// Pins that a partly migrated property is finished by a resubmit, never a rebuild.
func TestLogOperatorRepairGuidanceOnPartialSwap_MigratedTenantsGetResubmit(t *testing.T) {
	payload := &ReindexTaskPayload{
		Collection: "Products", MigrationType: ReindexTypeChangeTokenization,
		Properties: []string{"name"}, TargetTokenization: "field",
	}
	for _, tc := range []struct {
		name        string
		decided     string
		units       map[string]*distributedtask.Unit
		wantCounts  bool
		wantMigrate int
		wantTotal   int
	}{
		{
			name: "tenants", decided: "a",
			units:      map[string]*distributedtask.Unit{"a": {ID: "a", GroupID: "a"}, "b": {ID: "b", GroupID: "b"}},
			wantCounts: true, wantMigrate: 1, wantTotal: 2,
		},
		{
			name: "without multi-tenancy", decided: "",
			units: map[string]*distributedtask.Unit{"u": {ID: "u"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &distributedtask.Task{
				TaskDescriptor: distributedtask.TaskDescriptor{ID: "T", Version: 1}, Status: distributedtask.TaskStatusCancelled,
				SwapDecidedGroups: map[string]time.Time{tc.decided: {}},
				Units:             tc.units,
			}
			task.IndexGroups()
			logger, hook := logrustest.NewNullLogger()
			logOperatorRepairGuidanceOnPartialSwap(logger, payload, distributedtask.TaskStatusCancelled,
				[]ReindexRun{{Task: task, Payload: *payload}})
			require.Len(t, hook.Entries, 1)
			entry := hook.Entries[0]
			require.Equal(t, logrus.WarnLevel, entry.Level)
			if tc.wantCounts {
				require.Equal(t, tc.wantMigrate, entry.Data["migrated_tenants"])
				require.Equal(t, tc.wantTotal, entry.Data["total_tenants"])
			} else {
				require.NotContains(t, entry.Data, "migrated_tenants")
				require.NotContains(t, entry.Data, "total_tenants")
			}
			require.Equal(t, `PUT /v1/schema/Products/properties/name/index/searchable -d '{"tokenization":"field"}'`, entry.Data["resubmit_command"])
		})
	}
}

// Tenant counts can run into the thousands.
func TestGroupHandlersLogUnitCountNotUnitIDs(t *testing.T) {
	unitIDs := make([]string, 1000)
	for i := range unitIDs {
		unitIDs[i] = uuid.NewString()
	}

	for _, tc := range []struct {
		name string
		call func(*ReindexProvider, *distributedtask.Task) error
	}{
		{name: "group completed", call: func(p *ReindexProvider, task *distributedtask.Task) error {
			return p.OnGroupCompleted(task, "g1", unitIDs)
		}},
		{name: "swap requested", call: func(p *ReindexProvider, task *distributedtask.Task) error {
			return p.OnSwapRequested(task, "g1", unitIDs)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := logrustest.NewNullLogger()
			logger.SetLevel(logrus.DebugLevel)
			p := &ReindexProvider{logger: logger, endedTasks: map[distributedtask.TaskDescriptor]struct{}{}}

			require.NoError(t, tc.call(p, &distributedtask.Task{
				TaskDescriptor: distributedtask.TaskDescriptor{ID: "T", Version: 1},
				Status:         distributedtask.TaskStatusFinished,
			}))

			require.Len(t, hook.Entries, 1)
			require.Equal(t, 1000, hook.Entries[0].Data["localGroupUnitCount"])
			require.NotContains(t, hook.Entries[0].Data, "localGroupUnitIDs")
		})
	}
}

// TestRepairCommandsForFailedMigration_EnableAndAlgorithmUsePut pins that
// enable-*/change-algorithm emit the re-run PUT (a /rebuild would 400: no
// index, or still WAND). Retokenize migrations keep /rebuild.
func TestRepairCommandsForFailedMigration_EnableAndAlgorithmUsePut(t *testing.T) {
	cases := []struct {
		name        string
		payload     *ReindexTaskPayload
		wantCommand string
	}{
		{
			name: "enable-searchable -> PUT re-enable with target tokenization",
			payload: &ReindexTaskPayload{
				Collection: "Products", MigrationType: ReindexTypeEnableSearchable,
				Properties: []string{"name"}, TargetTokenization: "word",
			},
			wantCommand: `PUT /v1/schema/Products/properties/name/index/searchable -d '{"tokenization":"word"}'`,
		},
		{
			name: "enable-filterable -> PUT re-enable with empty body",
			payload: &ReindexTaskPayload{
				Collection: "Products", MigrationType: ReindexTypeEnableFilterable,
				Properties: []string{"name"},
			},
			wantCommand: `PUT /v1/schema/Products/properties/name/index/filterable -d '{}'`,
		},
		{
			name: "enable-rangeable -> PUT re-enable with empty body",
			payload: &ReindexTaskPayload{
				Collection: "Products", MigrationType: ReindexTypeEnableRangeable,
				Properties: []string{"name"},
			},
			wantCommand: `PUT /v1/schema/Products/properties/name/index/rangeFilters -d '{}'`,
		},
		{
			name: "change-algorithm -> PUT re-run with algorithm body",
			payload: &ReindexTaskPayload{
				Collection: "Products", MigrationType: ReindexTypeChangeAlgorithm,
				Properties: []string{"name"},
			},
			wantCommand: `PUT /v1/schema/Products/properties/name/index/searchable -d '{"algorithm":"blockmax"}'`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := logrustest.NewNullLogger()
			logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T"), tc.payload, distributedtask.TaskStatusFailed, nil)
			require.Len(t, hook.Entries, 1)
			got := hook.Entries[0].Data["repair_command"].(string)
			require.Equal(t, tc.wantCommand, got)
			require.NotContains(t, got, "/rebuild",
				"enable-*/change-algorithm recovery must not use /rebuild (it 400s on the reverted flag)")
		})
	}
}

func TestLogOperatorRepairGuidanceOnTornSemanticMigration_FormatOnlyMigrationIsNoOp(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	// Format-only migrations must not emit operator guidance.
	for _, mt := range []ReindexMigrationType{
		ReindexTypeRepairFilterable,
		ReindexTypeRepairRangeable,
	} {
		t.Run(string(mt), func(t *testing.T) {
			hook.Reset()
			payload := &ReindexTaskPayload{
				Collection:    "Products",
				MigrationType: mt,
				Properties:    []string{"name"},
			}
			logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T"), payload, distributedtask.TaskStatusFailed, nil)
			require.Empty(t, hook.Entries,
				"format-only migration %s must not produce repair guidance", mt)
		})
	}
}

func TestLogOperatorRepairGuidanceOnTornSemanticMigration_EmptyPropertiesEmitsGenericGuidance(t *testing.T) {
	logger, hook := logrustest.NewNullLogger()

	payload := &ReindexTaskPayload{
		Collection:    "Products",
		MigrationType: ReindexTypeChangeTokenization,
		Properties:    nil, // reserved for future whole-collection rebuild
	}
	logOperatorRepairGuidanceOnPartialSwap(logger.WithField("taskID", "T4"), payload, distributedtask.TaskStatusFailed, nil)

	require.Len(t, hook.Entries, 1, "empty Properties → one generic guidance entry")
	require.Contains(t, hook.Entries[0].Message, "empty Properties")
}

// Pins: repair guidance on a CANCELLED task follows the evidence that a
// node got past its units — a swap ack, a PREP ack, or a decided group.
func TestOnTaskCompleted_CancelledLogsRepairGuidanceOnlyWhenASwapRan(t *testing.T) {
	payload, err := json.Marshal(ReindexTaskPayload{
		MigrationType: ReindexTypeChangeTokenization,
		Collection:    "C",
		Properties:    []string{"title"},
	})
	require.NoError(t, err)

	acked := map[string]distributedtask.PostCompletionAck{"n1": {Success: true}}

	for _, tc := range []struct {
		name         string
		postAcks     map[string]distributedtask.PostCompletionAck
		prepAcks     map[string]map[string]distributedtask.PostCompletionAck
		decided      map[string]time.Time
		wantGuidance bool
	}{
		{name: "no node acked anything", wantGuidance: false},
		{name: "one node acked a swap", postAcks: acked, wantGuidance: true},
		{name: "one node acked PREP only", prepAcks: map[string]map[string]distributedtask.PostCompletionAck{"": acked}, wantGuidance: true},
		{name: "a group was decided", decided: map[string]time.Time{"": {}}, wantGuidance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := logrustest.NewNullLogger()
			// Terminal-status cleanup needs a DB; an empty one is a no-op.
			p := NewReindexProvider(&DB{}, nil, nil, logger, "", nil, context.Background())

			require.NoError(t, p.OnTaskCompleted(loadTasks(t, ReindexNamespace, &distributedtask.Task{
				TaskDescriptor:     distributedtask.TaskDescriptor{ID: "T_cancel", Version: 1},
				Status:             distributedtask.TaskStatusCancelled,
				Payload:            payload,
				PostCompletionAcks: tc.postAcks,
				PreparedGroups:     tc.prepAcks,
				SwapDecidedGroups:  tc.decided,
			})[0]))

			var guided, resubmitSeen bool
			var guidance string
			for _, e := range hook.AllEntries() {
				_, repair := e.Data["repair_command"]
				_, resubmit := e.Data["resubmit_command"]
				resubmitSeen = resubmitSeen || (resubmit && !repair)
				if repair || resubmit {
					guided = true
					guidance = e.Message
				}
			}
			require.Equal(t, tc.wantGuidance, guided,
				"repair guidance on a CANCELLED task must follow the swap evidence")
			if tc.decided != nil {
				require.True(t, resubmitSeen, "a decided run is finished by resubmitting, never a rebuild")
			}
			if tc.wantGuidance {
				// The guidance is written so the operator can match it to
				// the task, which only works if it names the status the
				// task actually ended in.
				require.Contains(t, guidance, string(distributedtask.TaskStatusCancelled))
				require.NotContains(t, guidance, string(distributedtask.TaskStatusFailed))
			}
		})
	}
}

func mkMigrationRecordFor(t *testing.T, lsmPath string, code MigrationStrategyCode, taskID string, taskVersion uint64,
	unitID string, mt ReindexMigrationType, state MigrationState, props ...string,
) MigrationSubject {
	t.Helper()
	subject := MigrationSubject{
		Key: MigrationRecordKey{
			TaskVersion:  taskVersion,
			StrategyCode: code,
			UnitID:       unitID,
		},
		TaskID:        taskID,
		MigrationType: mt,
		Collection:    "Books",
		Props:         map[string]MigrationPropertyDirs{},
	}
	for _, prop := range props {
		staged := fmt.Sprintf("property_%s__%s_%d_ingest", prop, code, taskVersion)
		subject.Props[prop] = MigrationPropertyDirs{
			Staged:    staged,
			Canonical: "property_" + prop + "_searchable",
			Sidecar:   fixtureSidecarFor(staged),
		}
	}

	rec := newMigrationRecordAt(t, subject, state)
	logger, _ := logrustest.NewNullLogger()
	require.NoError(t, os.MkdirAll(lsmPath, 0o777))
	require.NoError(t, NewMigrationRecordStore(lsmPath, logger).Put(rec))
	return subject
}

func TestHasLocalPostMergeStateReadsEachShardsRecordsOnce(t *testing.T) {
	ctx := context.Background()
	shard, idx := testShard(t, ctx, "C")
	concrete, err := unwrapShard(ctx, shard)
	require.NoError(t, err)

	mkMigrationRecordFor(t, concrete.pathLSM(), StrategyCodeSearchableRetokenize,
		"T_cancel", 1, "u1__n1", ReindexTypeChangeTokenization, MigrationStateIterating, "title")

	logger, hook := logrustest.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	p := NewReindexProvider(
		&DB{indices: map[string]*Index{indexID(entschema.ClassName("C")): idx}},
		nil, nil, logger, "n1", nil, ctx)

	require.False(t, p.hasLocalPostMergeState(ctx, shardTask(shard.Name(), shard.Name()), &ReindexTaskPayload{
		MigrationType: ReindexTypeChangeTokenization,
		Collection:    "C",
		Properties:    []string{"title", "author", "isbn"},
	}))

	require.Equal(t, 1, recordSetReadsReported(hook),
		"one read for the one shard the units name, whatever the property count")
}

func shardTask(shards ...string) *distributedtask.Task {
	task := &distributedtask.Task{Units: map[string]*distributedtask.Unit{}}
	for i, shard := range shards {
		id := fmt.Sprintf("u%d", i+1)
		task.Units[id] = &distributedtask.Unit{ID: id, Shard: shard}
	}
	return task
}

// recordSetReadsReported totals the record_set_reads every walk reports. The
// read itself does not log, so this field is the whole account of disk cost.
func recordSetReadsReported(hook *logrustest.Hook) int {
	total := 0
	for _, entry := range hook.AllEntries() {
		reads, ok := entry.Data["record_set_reads"]
		if !ok {
			continue
		}
		if n, isInt := reads.(int); isInt {
			total += n
		}
	}
	return total
}

func postMergeEvidenceFixture(t *testing.T, ctx context.Context) (*ReindexProvider, *distributedtask.Task, *ReindexTaskPayload) {
	t.Helper()
	shard, idx := testShard(t, ctx, "C")
	concrete, err := unwrapShard(ctx, shard)
	require.NoError(t, err)

	mkMigrationRecordFor(t, concrete.pathLSM(), StrategyCodeSearchableRetokenize,
		"T_cancel", 1, "u1__n1", ReindexTypeChangeTokenization, MigrationStateMerged, "title")

	payload := &ReindexTaskPayload{
		MigrationType: ReindexTypeChangeTokenization,
		Collection:    "C",
		Properties:    []string{"title"},
	}
	p := NewReindexProvider(
		&DB{indices: map[string]*Index{indexID(entschema.ClassName("C")): idx}},
		nil, nil, logrus.New(), "n1", nil, ctx)
	return p, shardTask(shard.Name()), payload
}

// Pins that the evidence probe answers to a context. It reads a
// directory per shard the payload names, so on a multi-tenant collection
// an unbounded one is a per-cancel fan-out of disk walks that blocks the
// scheduler tick and outlives shutdown.
func TestHasLocalPostMergeState_GivesUpOnAFinishedContext(t *testing.T) {
	ctx := context.Background()
	p, task, payload := postMergeEvidenceFixture(t, ctx)

	require.True(t, p.hasLocalPostMergeState(ctx, task, payload),
		"the committed record is on disk, so a live context must find it")

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, p.hasLocalPostMergeState(cancelled, task, payload),
		"a shut-down node must not walk the task's shards")
}

// Pins the wiring the ack maps cannot cover: a cancel that lands while
// the task is still STARTED leaves both maps empty, so the only thing
// that can raise the alarm is this node's own disk.
func TestOnTaskCompleted_CancelledLogsRepairGuidanceFromDiskEvidence(t *testing.T) {
	ctx := context.Background()
	shard, idx := testShard(t, ctx, "C")
	concrete, err := unwrapShard(ctx, shard)
	require.NoError(t, err)
	// Through the shard's own store, so the cleanup discards it and only a
	// probe that runs first can still read it.
	subject := testMigrationSubject(1, StrategyCodeSearchableRetokenize, "title")
	subject.TaskID, subject.Key.UnitID = "T_cancel_disk", concrete.migrationUnit()
	require.NoError(t, concrete.migrationRecords.Put(NewMigrationRecordMerged(subject)))

	payload, err := json.Marshal(ReindexTaskPayload{
		MigrationType: ReindexTypeChangeTokenization,
		Collection:    "C",
		Properties:    []string{"title"},
	})
	require.NoError(t, err)

	logger, hook := logrustest.NewNullLogger()
	p := NewReindexProvider(
		&DB{indices: map[string]*Index{indexID(entschema.ClassName("C")): idx}},
		nil, nil, logger, "n1", nil, ctx)
	idx.db.SetReindexUnitSeal(p.ReindexUnitSealBuilder())

	task := shardTask(shard.Name())
	task.TaskDescriptor = distributedtask.TaskDescriptor{ID: "T_cancel_disk", Version: 1}
	task.Status, task.Payload = distributedtask.TaskStatusCancelled, payload
	require.NoError(t, p.OnTaskCompleted(loadTasks(t, ReindexNamespace, task)[0]))

	require.Empty(t, concrete.migrationRecords.Records(), "fixture: the cleanup has to remove the evidence")
	require.True(t, loggedRepairGuidance(hook),
		"a committed migration on this node is the only evidence of the tear; the "+
			"guidance has to fire off it")
}

// Pins where the post-merge probe sits relative to the drain: a drain that
// does not finish skips the cleanup, but the tear it leaves behind is still
// the operator's to repair, so the guidance has to fire anyway.
func TestOnTaskCompleted_CancelledLogsRepairGuidanceWhenTheDrainTimesOut(t *testing.T) {
	className := "DrainTimeout_" + uuid.NewString()[:8]
	shard, idx := testShard(t, testCtx(), className)
	concrete, err := unwrapShard(testCtx(), shard)
	require.NoError(t, err)
	mkMigrationRecordFor(t, concrete.pathLSM(), StrategyCodeSearchableRetokenize,
		"T_cancel_drain", 1, "u1__n1", ReindexTypeChangeTokenization, MigrationStateMerged, "title")

	payload, err := json.Marshal(ReindexTaskPayload{
		MigrationType: ReindexTypeChangeTokenization,
		Collection:    className,
		Properties:    []string{"title"},
	})
	require.NoError(t, err)

	// The server context expires shortly, so the drain's bounded child ends
	// on that deadline instead of reindexTerminalCleanupDrainTimeout — ahead
	// of, not behind, the probe (which runs first, off the same context), so
	// the probe still gets to read the disk before the drain times out.
	expired, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	logger, hook := logrustest.NewNullLogger()
	p := NewReindexProvider(
		&DB{indices: map[string]*Index{indexID(entschema.ClassName(className)): idx}},
		nil, nil, logger, "n1", nil, expired)

	desc := distributedtask.TaskDescriptor{ID: "T_cancel_drain", Version: 1}
	// A worker that never exits, so the deadline is what ends the drain
	// rather than the "nothing is running here" short-circuit.
	structuralInvariantInjectHandle(p, desc)

	task := shardTask(shard.Name())
	task.TaskDescriptor = desc
	task.Status, task.Payload = distributedtask.TaskStatusCancelled, payload
	require.NoError(t, p.OnTaskCompleted(loadTasks(t, ReindexNamespace, task)[0]))

	var drainTimedOut bool
	for _, e := range hook.AllEntries() {
		if strings.Contains(e.Message, "drain did not finish") {
			drainTimedOut = true
		}
	}
	require.True(t, drainTimedOut,
		"the fixture has to reach the drain-timeout arm for the rest to mean anything")
	require.True(t, loggedRepairGuidance(hook),
		"the cleanup is skipped on this arm, but the tear is still one only an operator can repair")
}

func TestHasLocalPostMergeStateLeavesUnloadedShardsAlone(t *testing.T) {
	const (
		prop   = "title"
		tenant = "cold-tenant"
	)

	for _, tc := range []struct {
		name          string
		migrationType ReindexMigrationType
		state         MigrationState
		recordType    ReindexMigrationType
		classLevel    bool
		// absentFromShardMap leaves the shard out of this node's map while
		// the payload still names it.
		absentFromShardMap bool
		want               bool
	}{
		{
			name:          "a cold tenant whose migration has committed its data",
			migrationType: ReindexTypeChangeTokenization,
			state:         MigrationStateMerged,
			want:          true,
		},
		{
			name:          "a cold tenant whose migration has flipped",
			migrationType: ReindexTypeChangeTokenization,
			state:         MigrationStateSwapped,
			want:          true,
		},
		{
			name:          "a cold tenant whose migration was still rebuilding",
			migrationType: ReindexTypeChangeTokenization,
			state:         MigrationStateIterating,
		},
		{
			name:          "a cold tenant carrying nothing",
			migrationType: ReindexTypeChangeTokenization,
		},
		{
			name:          "a cold tenant whose class-level migration has committed",
			migrationType: ReindexTypeChangeAlgorithm,
			state:         MigrationStateMerged,
			classLevel:    true,
			want:          true,
		},
		{
			name:          "a cold tenant whose class-level migration was still rebuilding",
			migrationType: ReindexTypeChangeAlgorithm,
			state:         MigrationStateIterating,
			classLevel:    true,
		},
		// A format-only migration reports nothing even with a committed
		// record on disk, because that record belongs to no tuple it owns.
		// The IsSemanticMigration early return is a short-circuit on top of
		// that, not what produces the answer.
		{
			name:          "a format-only migration",
			migrationType: ReindexTypeRebuildSearchable,
			state:         MigrationStateMerged,
		},
		{
			name:          "a committed record of another migration type",
			migrationType: ReindexTypeChangeTokenization,
			state:         MigrationStateMerged,
			recordType:    ReindexTypeEnableFilterable,
		},
		// This walk applies no node filter, so it reaches every shard the
		// payload names, including another node's. Membership in this node's
		// shard map is the only thing keeping it out of that node's path.
		{
			name:               "a shard the payload names that this node's map does not hold",
			migrationType:      ReindexTypeChangeTokenization,
			state:              MigrationStateMerged,
			absentFromShardMap: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx()
			className := "PostMergeProbe_" + uuid.NewString()[:8]
			class := newTestClassWithProps(className, []string{prop})
			hot, idx := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true},
				false, false, false)
			defer hot.Shutdown(context.Background())

			if tc.state != "" {
				recordType := tc.recordType
				if recordType == "" {
					recordType = tc.migrationType
				}
				code := StrategyCodeSearchableRetokenize
				if tc.classLevel {
					code = StrategyCodeSearchableMapToBlockmax
				}
				mkMigrationRecordFor(t, shardPathLSM(idx.path(), tenant), code,
					"T_probe", 1, "u1__n1", recordType, tc.state, prop)
			}
			cold := NewLazyLoadShard(ctx, nil, tenant, idx, class, idx.centralJobQueue,
				idx.indexCheckpoints, idx.allocChecker, idx.shardLoadLimiter, idx.shardReindexer,
				false, idx.bitmapBufPool)
			if !tc.absentFromShardMap {
				idx.shards.Store(tenant, cold)
			}
			defer func() {
				if cold.isLoaded() {
					require.NoError(t, cold.Shutdown(context.Background()))
				}
			}()

			logger, _ := logrustest.NewNullLogger()
			p := NewReindexProvider(
				&DB{indices: map[string]*Index{indexID(entschema.ClassName(className)): idx}},
				nil, nil, logger, "n1", nil, ctx)

			got := p.hasLocalPostMergeState(ctx, shardTask(tenant), &ReindexTaskPayload{
				Collection:    className,
				MigrationType: tc.migrationType,
				Properties:    []string{prop},
			})

			require.Equal(t, tc.want, got)
			require.False(t, cold.isLoaded(),
				"the record sits at a path this node can join; loading a tenant to "+
					"ask it for that path is what the terminal path cannot afford")
		})
	}
}

// loggedRepairGuidance reports whether any entry carries the operator's
// copy-pasteable repair command.
func loggedRepairGuidance(hook *logrustest.Hook) bool {
	for _, e := range hook.AllEntries() {
		if _, ok := e.Data["repair_command"]; ok {
			return true
		}
	}
	return false
}
