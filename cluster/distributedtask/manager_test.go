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

package distributedtask

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
)

type testHeader string

func (h testHeader) Collection() string                   { return string(h) }
func (h testHeader) VisiblePayload([]byte) map[string]any { return nil }

// decodeWith is a detector that only supplies headers, refusing nothing.
type decodeWith func([]byte) (string, bool)

func (d decodeWith) CheckConflict(TaskHeader, []byte, []*Task) error { return nil }

func (d decodeWith) DecodeHeader(payload []byte) (TaskHeader, error) {
	if collection, ok := d(payload); ok {
		return testHeader(collection), nil
	}
	return nil, errors.New("unreadable payload")
}

func (d decodeWith) DecodeCollection(payload []byte) (string, error) {
	header, err := d.DecodeHeader(payload)
	if err != nil {
		return "", err
	}
	return header.Collection(), nil
}

// fakeConflictDetector lets the manager-side conflict-hook test pin
// every branch of [Manager.AddTask]'s ConflictDetector invocation
// with a scripted verdict.
type fakeConflictDetector struct {
	called     int
	rejectWith error
}

func (f *fakeConflictDetector) CheckConflict(_ TaskHeader, _ []byte, _ []*Task) error {
	f.called++
	return f.rejectWith
}

func (f *fakeConflictDetector) DecodeHeader([]byte) (TaskHeader, error) { return testHeader(""), nil }

func (f *fakeConflictDetector) DecodeCollection([]byte) (string, error) { return "", nil }

// TestManager_AddTask_ConflictDetector pins the cluster-wide
// conflict-rejection hook integrated into [Manager.AddTask]. Closes
// the multi-node parallel-submit race the REST handler's per-node
// submit lock cannot cover (parallel-migration bug #54).
func TestManager_AddTask_ConflictDetector(t *testing.T) {
	t.Run("hook NOT called when no detector registered for the namespace", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeConflictDetector{rejectWith: fmt.Errorf("would reject")}
		// Register the detector under a DIFFERENT namespace.
		h.conflictDetectors = map[string]ConflictDetector{
			"other-namespace": detector,
		}
		h.init(t)

		c := toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             "test",
			Id:                    "1",
			SubmittedAtUnixMillis: time.Now().UnixMilli(),
			UnitIds:               []string{"su-1"},
		})

		require.NoError(t, h.manager.AddTask(c, 100))
		require.Zero(t, detector.called,
			"detector for a different namespace MUST NOT be consulted")
	})

	t.Run("hook called and accepts on no-conflict", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeConflictDetector{rejectWith: nil}
		h.conflictDetectors = map[string]ConflictDetector{
			"test": detector,
		}
		h.init(t)

		c := toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             "test",
			Id:                    "1",
			SubmittedAtUnixMillis: time.Now().UnixMilli(),
			UnitIds:               []string{"su-1"},
		})

		require.NoError(t, h.manager.AddTask(c, 100))
		require.Equal(t, 1, detector.called,
			"detector MUST be consulted exactly once per AddTask")
	})

	t.Run("hook rejects → AddTask returns error and task is NOT added", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeConflictDetector{
			rejectWith: fmt.Errorf("simulated conflict: parallel migration on same prop"),
		}
		h.conflictDetectors = map[string]ConflictDetector{
			"test": detector,
		}
		h.init(t)

		c := toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             "test",
			Id:                    "1",
			SubmittedAtUnixMillis: time.Now().UnixMilli(),
			UnitIds:               []string{"su-1"},
		})

		err := h.manager.AddTask(c, 100)
		require.Error(t, err)
		require.Contains(t, err.Error(), "simulated conflict")
		// The rejection must be classifiable as a conflict (→ REST 409) via
		// errors.Is on the sentinel + umbrella, end-to-end.
		require.ErrorIs(t, err, ErrTaskConflict,
			"a CheckConflict rejection must ride the ErrTaskConflict sentinel")
		require.ErrorIs(t, err, ErrPermanentRejection,
			"conflict rejections must classify as permanent (FailedPrecondition on the wire)")

		// Confirm the task was NOT registered.
		tasks, err2 := h.manager.ListDistributedTasks(context.Background())
		require.NoError(t, err2)
		require.Empty(t, tasks["test"],
			"rejected task MUST NOT appear in the FSM-stored task list")
	})
}

func TestManager_AddTask_Failures(t *testing.T) {
	t.Run("add duplicate task", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)
			c = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             "test",
				Id:                    "1",
				SubmittedAtUnixMillis: time.Now().UnixMilli(),
				UnitIds:               []string{"su-1"},
			})
			version uint64 = 100
		)

		err := h.manager.AddTask(c, version)
		require.NoError(t, err)

		err = h.manager.AddTask(c, version)
		require.ErrorContains(t, err, "already running")
	})

	t.Run("add task with the same version as already finished one", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)

			namespace  = "test"
			taskID     = "1"
			addTaskCmd = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitIds:               []string{"su-1"},
			})
			version uint64 = 100
		)

		err := h.manager.AddTask(addTaskCmd, version)
		require.NoError(t, err)

		completeUnit(t, h, namespace, taskID, version, "local-node", "su-1")

		err = h.manager.AddTask(addTaskCmd, version)
		require.ErrorContains(t, err, "already finished with version")
	})

	t.Run("add task with a lower version as already finished one", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)

			namespace  = "test"
			taskID     = "1"
			addTaskCmd = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitIds:               []string{"su-1"},
			})
			version uint64 = 100
		)

		err := h.manager.AddTask(addTaskCmd, version)
		require.NoError(t, err)

		completeUnit(t, h, namespace, taskID, version, "local-node", "su-1")

		err = h.manager.AddTask(addTaskCmd, version-10)
		require.ErrorContains(t, err, "already finished with version")
	})

	t.Run("add task without units", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		c := toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             "test",
			Id:                    "1",
			SubmittedAtUnixMillis: time.Now().UnixMilli(),
		})

		err := h.manager.AddTask(c, 100)
		require.ErrorContains(t, err, "must have at least one unit")
	})
}

func TestManager_CancelTask_Failures(t *testing.T) {
	t.Run("task does not exist", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)
			c = toCmd(t, &cmd.CancelDistributedTaskRequest{
				Namespace:             "test",
				Id:                    "1",
				Version:               1,
				CancelledAtUnixMillis: h.clock.Now().UnixMilli(),
			})
		)

		err := h.manager.CancelTask(c)
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("task with the given version does not exist", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)

			namespace        = "test"
			taskID           = "1"
			version   uint64 = 10

			addCmd = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitIds:               []string{"su-1"},
			})

			cancelCmd = toCmd(t, &cmd.CancelDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				Version:               version - 1,
				CancelledAtUnixMillis: h.clock.Now().UnixMilli(),
			})
		)

		err := h.manager.AddTask(addCmd, version)
		require.NoError(t, err)

		err = h.manager.CancelTask(cancelCmd)
		require.ErrorContains(t, err, "does not exist")
	})
}

// Pins that a cancel leaves decided groups decided and decides no further group.
func TestManager_CancelTask_KeepsDecidedGroups(t *testing.T) {
	h := newTestHarness(t).init(t)
	const ns, id, version = "ns", "task1", uint64(10)
	require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:               ns,
		Id:                      id,
		SubmittedAtUnixMillis:   h.clock.Now().UnixMilli(),
		UnitSpecs:               []*cmd.UnitSpec{{Id: "a", GroupId: "tenant-a"}, {Id: "b", GroupId: "tenant-b"}},
		NeedsPreparationBarrier: true,
	}), version))
	completeUnit(t, h, ns, id, version, "n1", "a")
	completeUnit(t, h, ns, id, version, "n1", "b")
	ack := func(group string) {
		require.NoError(t, h.manager.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
			Namespace: ns, Id: id, Version: version, GroupId: &group, NodeId: "n1", Success: true,
			AckedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	}
	ack("tenant-a")
	require.Equal(t, TaskStatusPreparing, h.manager.tasks[ns][id].Status)

	require.NoError(t, h.manager.CancelTask(toCmd(t, &cmd.CancelDistributedTaskRequest{
		Namespace: ns, Id: id, Version: version, CancelledAtUnixMillis: h.clock.Now().UnixMilli(),
	})))
	ack("tenant-b")

	task := h.manager.tasks[ns][id]
	require.Equal(t, TaskStatusCancelled, task.Status)
	require.True(t, task.GroupSwapDecided("tenant-a"), "a decided group survives the cancel")
	require.False(t, task.GroupSwapDecided("tenant-b"), "no group is decided after the cancel")
	require.True(t, task.StatusEntryFor("tenant-a").GroupDecided, "the status entry reports the decision")
}

func TestManager_CleanUpTask_Failures(t *testing.T) {
	t.Run("task does not exist", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)
			c = toCmd(t, &cmd.CleanUpDistributedTaskRequest{
				Namespace: "test",
				Id:        "1",
				Version:   1,
			})
		)

		err := h.manager.CleanUpTask(c)
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("task with the given version does not exist", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)

			namespace        = "test"
			taskID           = "1"
			version   uint64 = 10

			addCmd = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				SubmittedAtUnixMillis: h.clock.Now().Add(-3 * h.completedTaskTTL).UnixMilli(),
				UnitIds:               []string{"su-1"},
			})

			cleanUpCmd = toCmd(t, &cmd.CleanUpDistributedTaskRequest{
				Namespace: namespace,
				Id:        taskID,
				Version:   version - 1,
			})
		)

		err := h.manager.AddTask(addCmd, version)
		require.NoError(t, err)

		err = h.manager.CleanUpTask(cleanUpCmd)
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("task is still running", func(t *testing.T) {
		var (
			h = newTestHarness(t).init(t)

			namespace        = "test"
			taskID           = "1"
			version   uint64 = 10

			addCmd = toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             namespace,
				Id:                    taskID,
				SubmittedAtUnixMillis: h.clock.Now().Add(-3 * h.completedTaskTTL).UnixMilli(),
				UnitIds:               []string{"su-1"},
			})

			cleanUpCmd = toCmd(t, &cmd.CleanUpDistributedTaskRequest{
				Namespace: namespace,
				Id:        taskID,
				Version:   version,
			})
		)

		err := h.manager.AddTask(addCmd, version)
		require.NoError(t, err)

		err = h.manager.CleanUpTask(cleanUpCmd)
		require.ErrorContains(t, err, "still running")
	})
}

func TestManager_ListDistributedTasksPayload(t *testing.T) {
	var (
		h   = newTestHarness(t).init(t)
		now = h.clock.Now().Local().Truncate(time.Millisecond)
	)

	expectedTasks := ingestSampleTasks(t, h.manager, now)

	payload, err := h.manager.ListDistributedTasksPayload(context.Background())
	require.NoError(t, err)

	tasks, err := h.manager.DecodeTaskList(payload)
	require.NoError(t, err)

	assertTasks(t, expectedTasks, tasks)
}

// Readers filter received tasks by their header, so a received copy must carry one.
// A receiver holding the same task reuses its header; any other decodes it with the lock free.
func TestManager_DecodeTaskListDerivesTheHeader(t *testing.T) {
	add := toCmd(t, &cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "T", Payload: []byte("Foo"), UnitIds: []string{"u"}})
	type codec struct {
		encode func(*Manager) ([]byte, error)
		decode func(*Manager, []byte) (map[string][]*Task, error)
	}
	list := codec{
		encode: func(m *Manager) ([]byte, error) { return m.ListDistributedTasksPayload(context.Background()) },
		decode: (*Manager).DecodeTaskList,
	}
	headers := codec{encode: (*Manager).ListTaskHeadersPayload, decode: (*Manager).DecodeTaskHeaders}
	for _, tc := range []struct {
		name        string
		codec       codec
		holdsTask   bool
		wantDecodes int
	}{
		{name: "task list, receiver without the task decodes it", codec: list, wantDecodes: 1},
		{name: "task list, receiver holding the task reuses its header", codec: list, holdsTask: true},
		{name: "headers, receiver without the task decodes it", codec: headers, wantDecodes: 1},
		{name: "headers, receiver holding the task reuses its header", codec: headers, holdsTask: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var receiver *Manager
			decodes, lockedDecodes := 0, 0
			newManager := func() *Manager {
				return NewManager(ManagerParameters{ConflictDetectors: map[string]ConflictDetector{
					"ns": decodeWith(func(p []byte) (string, bool) {
						decodes++
						if receiver != nil && !receiver.mu.TryLock() {
							lockedDecodes++
						} else if receiver != nil {
							receiver.mu.Unlock()
						}
						return string(p), len(p) > 0
					}),
				}})
			}
			leader := newManager()
			require.NoError(t, leader.AddTask(add, 1))
			raw, err := tc.codec.encode(leader)
			require.NoError(t, err)
			receiver = newManager()
			if tc.holdsTask {
				require.NoError(t, receiver.AddTask(add, 1))
			}

			decodes, lockedDecodes = 0, 0
			received, err := tc.codec.decode(receiver, raw)
			require.NoError(t, err)
			require.Equal(t, TaskHeader(testHeader("Foo")), received["ns"][0].Header())
			require.Equal(t, tc.wantDecodes, decodes)
			require.Zero(t, lockedDecodes)
		})
	}
}

// The header query reports totals from the running counts, so they must match a walk of the leader's units.
func TestManager_TaskHeadersCarryUnitTotals(t *testing.T) {
	h := newTestHarness(t).init(t)
	addTaskWithUnits(t, h, "ns", "T", 1, []string{"su-1", "su-2", "su-3", "su-4", "su-5"})
	updateProgress(t, h, "ns", "T", 1, "n1", "su-1", 0.5)
	completeUnit(t, h, "ns", "T", 1, "n1", "su-2")
	failUnit(t, h, "ns", "T", 1, "n2", "su-3", "boom")

	want := UnitSummary{Groups: 1, Counts: map[UnitStatus]int{
		UnitStatusPending: 0, UnitStatusInProgress: 0, UnitStatusCompleted: 0, UnitStatusFailed: 0,
	}}
	for _, u := range h.manager.tasks["ns"]["T"].Units {
		want.Counts[u.Status]++
	}
	raw, err := h.manager.ListTaskHeadersPayload()
	require.NoError(t, err)
	headers, err := h.manager.DecodeTaskHeaders(raw)
	require.NoError(t, err)
	require.Equal(t, &want, headers["ns"][0].UnitSummary())
	require.Equal(t, 2, want.Counts[UnitStatusPending])
}

// A writer must not wait while a decoder counts a received copy's units: only the lookup of the held copy runs under the lock.
func TestManager_DecodeTaskListLetsWritersInDuringTheUnitWalk(t *testing.T) {
	const units = 100_000
	specs := make([]*cmd.UnitSpec, units)
	for i := range specs {
		specs[i] = &cmd.UnitSpec{Id: fmt.Sprintf("u%d", i), GroupId: fmt.Sprintf("g%d", i%1000), Node: "n1"}
	}
	add := toCmd(t, &cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "T", UnitSpecs: specs})
	receiver := NewManager(ManagerParameters{})
	require.NoError(t, receiver.AddTask(add, 1))
	raw, err := receiver.ListDistributedTasksPayload(context.Background())
	require.NoError(t, err)

	yardstick := receiver.tasks["ns"]["T"].Clone()
	start := time.Now()
	yardstick.countUnits()
	walk := time.Since(start)

	logger, _ := logrustest.NewNullLogger()
	longestWait := func() time.Duration {
		var longest time.Duration
		stop, done := make(chan struct{}), make(chan struct{})
		enterrors.GoWrapper(func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
				}
				began := time.Now()
				receiver.mu.Lock()
				longest = max(longest, time.Since(began))
				receiver.mu.Unlock()
			}
		}, logger)
		_, err := receiver.DecodeTaskList(raw)
		close(stop)
		<-done
		require.NoError(t, err)
		return longest
	}
	shortest := longestWait()
	for attempt := 1; attempt < 20 && shortest >= walk/4; attempt++ {
		shortest = min(shortest, longestWait())
	}
	require.Less(t, shortest, walk/4, "a writer waited %s; one unit walk takes %s", shortest, walk)
}

func TestManager_SnapshotRestore(t *testing.T) {
	var (
		h   = newTestHarness(t).init(t)
		now = h.clock.Now().Truncate(time.Millisecond)
	)

	expectedTasks := ingestSampleTasks(t, h.manager, now)

	snap, err := h.manager.Snapshot()
	require.NoError(t, err)

	h = newTestHarness(t).init(t)
	require.NoError(t, h.manager.Restore(snap))

	tasks, err := h.manager.ListDistributedTasks(context.Background())
	require.NoError(t, err)

	assertTasks(t, expectedTasks, tasks)
}

func ingestSampleTasks(t *testing.T, m *Manager, now time.Time) map[string][]*Task {
	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns1",
		Id:                    "task1",
		Payload:               []byte("test1"),
		SubmittedAtUnixMillis: now.UnixMilli(),
		UnitIds:               []string{"su-1"},
	}), 10))

	require.NoError(t, m.CancelTask(toCmd(t, &cmd.CancelDistributedTaskRequest{
		Namespace:             "ns1",
		Id:                    "task1",
		Version:               10,
		CancelledAtUnixMillis: now.Add(time.Minute).UnixMilli(),
	})))

	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns1",
		Id:                    "task2",
		Payload:               []byte("test2"),
		SubmittedAtUnixMillis: now.UnixMilli(),
		UnitIds:               []string{"su-1"},
	}), 13))

	require.NoError(t, m.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace:            "ns1",
		Id:                   "task2",
		Version:              13,
		NodeId:               "local-node",
		UnitId:               "su-1",
		FinishedAtUnixMillis: now.Add(time.Minute).UnixMilli(),
	})))

	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns2",
		Id:                    "task3",
		Payload:               []byte("test3"),
		SubmittedAtUnixMillis: now.UnixMilli(),
		UnitIds:               []string{"su-1"},
	}), 15))

	return map[string][]*Task{
		"ns1": {
			withUnits(&Task{
				Namespace: "ns1",
				TaskDescriptor: TaskDescriptor{
					ID:      "task1",
					Version: 10,
				},
				Payload:    []byte("test1"),
				Status:     TaskStatusCancelled,
				StartedAt:  now,
				FinishedAt: now.Add(time.Minute),
			}, map[string]*Unit{
				"su-1": {ID: "su-1", Status: UnitStatusPending},
			}),
			withUnits(&Task{
				Namespace: "ns1",
				TaskDescriptor: TaskDescriptor{
					ID:      "task2",
					Version: 13,
				},
				Payload: []byte("test2"),
				// RecordUnitCompletion alone lands a successful task in
				// SWAPPING, not FINISHED, so this fixture carries no FinishedAt.
				Status:    TaskStatusSwapping,
				StartedAt: now,
			}, map[string]*Unit{
				"su-1": {ID: "su-1", Status: UnitStatusCompleted, Progress: 1.0},
			}),
		},
		"ns2": {
			withUnits(&Task{
				Namespace: "ns2",
				TaskDescriptor: TaskDescriptor{
					ID:      "task3",
					Version: 15,
				},
				Payload:   []byte("test3"),
				Status:    TaskStatusStarted,
				StartedAt: now,
			}, map[string]*Unit{
				"su-1": {ID: "su-1", Status: UnitStatusPending},
			}),
		},
	}
}

func assertTasks(t *testing.T, expected, actual map[string][]*Task) {
	require.Equal(t, len(expected), len(actual))
	for namespace := range expected {
		expectedTasks, ok := expected[namespace]
		require.True(t, ok)

		actualTasks, ok := actual[namespace]
		require.True(t, ok)

		require.Equal(t, len(expectedTasks), len(actualTasks))
		sortTasks := func(tasks []*Task) {
			sort.Slice(tasks, func(i, j int) bool {
				return tasks[i].ID < tasks[j].ID
			})
		}
		sortTasks(expectedTasks)
		sortTasks(actualTasks)

		for i := range expectedTasks {
			assertTask(t, expectedTasks[i], actualTasks[i])
		}
	}
}

func assertTask(t *testing.T, expected, actual *Task) {
	assert.Equal(t, expected.Namespace, actual.Namespace)
	assert.Equal(t, expected.TaskDescriptor, actual.TaskDescriptor)
	assert.Equal(t, expected.Payload, actual.Payload)
	assert.Equal(t, expected.Status, actual.Status)
	assert.Equal(t, expected.StartedAt.UTC(), actual.StartedAt.UTC())
	assert.Equal(t, expected.FinishedAt.UTC(), actual.FinishedAt.UTC())
	assert.Equal(t, expected.Error, actual.Error)
	assert.Equal(t, len(expected.Units), len(actual.Units))
	for id, expectedSU := range expected.Units {
		actualSU, ok := actual.Units[id]
		assert.True(t, ok, "unit %s should exist", id)
		if ok {
			assert.Equal(t, expectedSU.Status, actualSU.Status)
			assert.Equal(t, expectedSU.Progress, actualSU.Progress)
			assert.Equal(t, expectedSU.Error, actualSU.Error)
		}
	}
}

// addWithoutHeader inserts a task whose payload has no header, which AddTask refuses and only a snapshot still holds.
func addWithoutHeader(t *testing.T, m *Manager, task *Task) {
	t.Helper()
	raw, err := m.Snapshot()
	require.NoError(t, err)
	s := snapshot{Tasks: map[string][]*Task{}}
	require.NoError(t, json.Unmarshal(raw, &s))
	s.Tasks[task.Namespace] = append(s.Tasks[task.Namespace], task)
	raw, err = json.Marshal(&s)
	require.NoError(t, err)
	require.NoError(t, m.Restore(raw))
}

// addTaskWithUnits is a test helper that creates a task with the given units.
func addTaskWithUnits(t *testing.T, h *testHarness, ns, id string, version uint64, units []string) {
	t.Helper()
	err := h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             ns,
		Id:                    id,
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitIds:               units,
	}), version)
	require.NoError(t, err)
}

// completeUnit records a successful unit completion.
func completeUnit(t *testing.T, h *testHarness, ns, id string, version uint64, node, unitID string) {
	t.Helper()
	err := h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace:            ns,
		Id:                   id,
		Version:              version,
		NodeId:               node,
		UnitId:               unitID,
		FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
	}))
	require.NoError(t, err)
}

// failUnit records a failed unit completion.
func failUnit(t *testing.T, h *testHarness, ns, id string, version uint64, node, unitID, errMsg string) {
	t.Helper()
	err := h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace:            ns,
		Id:                   id,
		Version:              version,
		NodeId:               node,
		UnitId:               unitID,
		Error:                errMsg,
		FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
	}))
	require.NoError(t, err)
}

// updateProgress updates a unit's progress value.
func updateProgress(t *testing.T, h *testHarness, ns, id string, version uint64, node, unitID string, progress float32) {
	t.Helper()
	err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
		Namespace:           ns,
		Id:                  id,
		Version:             version,
		NodeId:              node,
		UnitId:              unitID,
		Progress:            progress,
		UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
	}))
	require.NoError(t, err)
}

func TestManager_AddTask_WithUnits(t *testing.T) {
	h := newTestHarness(t).init(t)

	var version uint64 = 10
	err := h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns",
		Id:                    "task1",
		Payload:               []byte("test"),
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitIds:               []string{"su-1", "su-2", "su-3"},
	}), version)
	require.NoError(t, err)

	tasks, err := h.manager.ListDistributedTasks(context.Background())
	require.NoError(t, err)

	task := tasks["ns"][0]
	require.NotNil(t, task.Units)
	require.Len(t, task.Units, 3)
	for _, id := range []string{"su-1", "su-2", "su-3"} {
		u, ok := task.Units[id]
		require.True(t, ok, "unit %s should exist", id)
		assert.Equal(t, UnitStatusPending, u.Status)
		assert.Equal(t, id, u.ID)
	}
}

func TestManager_RecordUnitCompletion_Success(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})

	// Complete first unit
	completeUnit(t, h, "ns", "task1", version, "node-1", "su-1")

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	assert.Equal(t, TaskStatusStarted, task.Status)
	assert.Equal(t, UnitStatusCompleted, task.Units["su-1"].Status)
	assert.Equal(t, float32(1.0), task.Units["su-1"].Progress)
	assert.Equal(t, UnitStatusPending, task.Units["su-2"].Status)

	// Complete second unit → task should transition to FINALIZING.
	// FINISHED only after [Manager.MarkTaskFinalized], which the
	// scheduler issues post-OnTaskCompleted; this test exercises the
	// manager FSM in isolation so it stops at FINALIZING.
	completeUnit(t, h, "ns", "task1", version, "node-2", "su-2")

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	task = tasks["ns"][0]
	assert.Equal(t, TaskStatusSwapping, task.Status)
}

// TestManager_RecordUnitCompletion_SetsNodeIDOnEmpty: completing a
// unit that was never claimed (e.g. CLAIM dropped by throttler) must
// still populate NodeID so LocalGroupUnitIDs doesn't orphan it.
// weaviate/0-weaviate-issues#240 Symptom B.
func TestManager_RecordUnitCompletion_SetsNodeIDOnEmpty(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, "", tasks["ns"][0].Units["su-1"].NodeID,
		"precondition: unit is unclaimed")

	completeUnit(t, h, "ns", "task1", version, "node-1", "su-1")

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	assert.Equal(t, UnitStatusCompleted, task.Units["su-1"].Status)
	assert.Equal(t, "node-1", task.Units["su-1"].NodeID)
	assert.Contains(t, task.LocalGroupUnitIDs("", "node-1"), "su-1",
		"LocalGroupUnitIDs must include the just-completed unit for its recording node")
}

// TestManager_RecordUnitCompletion_RespectsExistingNodeID: the
// defense-in-depth above must not allow a wrong-node completion to
// overwrite an already-set NodeID; the wrong-node rejection in
// findStartedUnitWithLock still fires first.
func TestManager_RecordUnitCompletion_RespectsExistingNodeID(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

	err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
		Namespace: "ns", Id: "task1", Version: version,
		NodeId: "node-1", UnitId: "su-1", Progress: 0.0,
		UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
	}))
	require.NoError(t, err)

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, "node-1", tasks["ns"][0].Units["su-1"].NodeID)

	err = h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace: "ns", Id: "task1", Version: version,
		NodeId: "node-2", UnitId: "su-1",
		FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
	}))
	require.ErrorContains(t, err, "belongs to node node-1, not node-2")

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	assert.Equal(t, "node-1", tasks["ns"][0].Units["su-1"].NodeID)
	assert.Equal(t, UnitStatusInProgress, tasks["ns"][0].Units["su-1"].Status)
}

func TestManager_RecordUnitCompletion_WithError(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})

	// Fail first unit → task should immediately fail
	failUnit(t, h, "ns", "task1", version, "node-1", "su-1", "disk full")

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	assert.Equal(t, TaskStatusFailed, task.Status)
	assert.Contains(t, task.Error, "disk full")
	assert.Equal(t, UnitStatusFailed, task.Units["su-1"].Status)
}

func TestManager_RecordUnitCompletion_Failures(t *testing.T) {
	t.Run("task does not exist", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		err := h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "ns", Id: "nonexistent", Version: 1,
			NodeId: "node-1", UnitId: "su-1", FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("unit does not exist", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		err := h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "ns", Id: "task1", Version: version,
			NodeId: "node-1", UnitId: "su-nonexistent", FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("unit already terminal", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})
		completeUnit(t, h, "ns", "task1", version, "node-1", "su-1")

		err := h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "ns", Id: "task1", Version: version,
			NodeId: "node-1", UnitId: "su-1", FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.ErrorContains(t, err, "already terminal")
	})
}

func TestManager_UpdateUnitProgress(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

	// Update progress → should transition from PENDING to IN_PROGRESS
	updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.5)

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	u := tasks["ns"][0].Units["su-1"]
	assert.Equal(t, UnitStatusInProgress, u.Status)
	assert.Equal(t, float32(0.5), u.Progress)
	assert.Equal(t, "node-1", u.NodeID)
}

func TestManager_UpdateUnitProgress_Failures(t *testing.T) {
	t.Run("task does not exist", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
			Namespace: "ns", Id: "nonexistent", Version: 1,
			NodeId: "node-1", UnitId: "su-1", Progress: 0.5, UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.ErrorContains(t, err, "does not exist")
	})

	for _, tc := range []struct {
		name     string
		progress float32
		refused  bool
	}{
		{name: "terminal unit refuses a new claim", progress: 0, refused: true},
		{name: "terminal unit ignores later progress", progress: 0.5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t).init(t)
			var version uint64 = 10
			addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})
			completeUnit(t, h, "ns", "task1", version, "node-1", "su-1")

			err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
				Namespace: "ns", Id: "task1", Version: version,
				NodeId: "node-1", UnitId: "su-1", Progress: tc.progress, UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
			}))
			if !tc.refused {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrUnitAlreadyTerminal)
			require.ErrorIs(t, err, ErrPermanentRejection)
			tasks, _ := h.manager.ListDistributedTasks(context.Background())
			require.Equal(t, UnitStatusCompleted, tasks["ns"][0].Units["su-1"].Status)
		})
	}
}

func TestManager_UpdateUnitProgress_InvalidValues(t *testing.T) {
	tests := []struct {
		name     string
		progress float32
	}{
		{"negative", -0.1},
		{"greater than 1", 1.1},
		{"large negative", -100},
		{"large positive", 100},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t).init(t)
			var version uint64 = 10
			addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

			err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
				Namespace: "ns", Id: "task1", Version: version,
				NodeId: "node-1", UnitId: "su-1", Progress: tc.progress, UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
			}))
			require.ErrorContains(t, err, "between 0.0 and 1.0")
		})
	}

	t.Run("boundary values accepted", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		for _, progress := range []float32{0.0, 0.5, 1.0} {
			updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", progress)
		}
	})
}

// Pins receiver-side monotonic clamp on Unit.Progress with NodeID+UpdatedAt still
// flowing through on regressions. See weaviate/0-weaviate-issues#232.
func TestManager_UpdateUnitProgress_MonotonicityGuard(t *testing.T) {
	getUnit := func(t *testing.T, h *testHarness, ns, id, unitID string) *Unit {
		t.Helper()
		tasks, err := h.manager.ListDistributedTasks(context.Background())
		require.NoError(t, err)
		require.Contains(t, tasks, ns)
		require.NotEmpty(t, tasks[ns])
		task := tasks[ns][0]
		require.NotNil(t, task.Units)
		u, ok := task.Units[unitID]
		require.True(t, ok, "unit %s should exist", unitID)
		return u
	}

	t.Run("smaller progress is clamped but UpdatedAt still advances", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.51)
		first := getUnit(t, h, "ns", "task1", "su-1")
		require.Equal(t, float32(0.51), first.Progress)
		require.Equal(t, "node-1", first.NodeID)
		firstUpdatedAt := first.UpdatedAt

		h.clock.Advance(time.Second)

		err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
			Namespace:           "ns",
			Id:                  "task1",
			Version:             version,
			NodeId:              "node-1",
			UnitId:              "su-1",
			Progress:            0.48,
			UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.NoError(t, err)

		got := getUnit(t, h, "ns", "task1", "su-1")
		assert.Equal(t, float32(0.51), got.Progress, "progress must be clamped to monotonic floor")
		assert.Equal(t, "node-1", got.NodeID)
		assert.True(t, got.UpdatedAt.After(firstUpdatedAt), "UpdatedAt must still advance on regression")
	})

	t.Run("monotonic-up sequence accepted in order", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		for _, p := range []float32{0.0, 0.1, 0.25, 0.5, 0.9, 1.0} {
			updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", p)
			got := getUnit(t, h, "ns", "task1", "su-1")
			assert.Equal(t, p, got.Progress)
		}
	})

	t.Run("equal progress is a no-op for the Progress field", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.42)
		before := getUnit(t, h, "ns", "task1", "su-1")
		require.Equal(t, float32(0.42), before.Progress)
		beforeUpdatedAt := before.UpdatedAt

		h.clock.Advance(time.Second)

		err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
			Namespace:           "ns",
			Id:                  "task1",
			Version:             version,
			NodeId:              "node-1",
			UnitId:              "su-1",
			Progress:            0.42,
			UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.NoError(t, err)

		got := getUnit(t, h, "ns", "task1", "su-1")
		assert.Equal(t, float32(0.42), got.Progress)
		assert.True(t, got.UpdatedAt.After(beforeUpdatedAt))
	})

	t.Run("interleaved regression in long sequence preserves max", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		seq := []struct {
			send float32
			want float32
		}{
			{0.10, 0.10},
			{0.30, 0.30},
			{0.51, 0.51},
			{0.48, 0.51},
			{0.52, 0.52},
			{0.50, 0.52},
			{0.75, 0.75},
			{1.00, 1.00},
		}
		for _, step := range seq {
			updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", step.send)
			got := getUnit(t, h, "ns", "task1", "su-1")
			assert.Equal(t, step.want, got.Progress, "after send=%v", step.send)
		}
	})

	t.Run("regression to 0.0 from a positive floor is clamped", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.6)
		updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.0)

		got := getUnit(t, h, "ns", "task1", "su-1")
		assert.Equal(t, float32(0.6), got.Progress, "0.0 must be clamped against 0.6 floor")
	})

	t.Run("invalid range still rejected even when smaller than floor", func(t *testing.T) {
		// Range validation runs before the monotonicity clamp, so a bad input
		// surfaces as an error even when clamping would have silently swallowed it.
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1"})

		updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.7)

		err := h.manager.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
			Namespace:           "ns",
			Id:                  "task1",
			Version:             version,
			NodeId:              "node-1",
			UnitId:              "su-1",
			Progress:            -0.5,
			UpdatedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
		require.ErrorContains(t, err, "between 0.0 and 1.0")

		got := getUnit(t, h, "ns", "task1", "su-1")
		assert.Equal(t, float32(0.7), got.Progress)
	})
}

func TestManager_SnapshotRestore_WithUnits(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"su-1", "su-2"})
	updateProgress(t, h, "ns", "task1", version, "node-1", "su-1", 0.7)

	snap, err := h.manager.Snapshot()
	require.NoError(t, err)

	h2 := newTestHarness(t).init(t)
	require.NoError(t, h2.manager.Restore(snap))

	tasks, err := h2.manager.ListDistributedTasks(context.Background())
	require.NoError(t, err)

	task := tasks["ns"][0]
	require.NotNil(t, task.Units)
	require.Len(t, task.Units, 2)
	assert.Equal(t, UnitStatusInProgress, task.Units["su-1"].Status)
	assert.Equal(t, float32(0.7), task.Units["su-1"].Progress)
	assert.Equal(t, UnitStatusPending, task.Units["su-2"].Status)
}

func TestManager_AddTask_WithUnitSpecs(t *testing.T) {
	h := newTestHarness(t).init(t)

	var version uint64 = 10
	err := h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns",
		Id:                    "task1",
		Payload:               []byte("test"),
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitSpecs: []*cmd.UnitSpec{
			{Id: "su-1", GroupId: "groupA"},
			{Id: "su-2", GroupId: "groupA"},
			{Id: "su-3", GroupId: "groupB"},
		},
	}), version)
	require.NoError(t, err)

	tasks, err := h.manager.ListDistributedTasks(context.Background())
	require.NoError(t, err)

	task := tasks["ns"][0]
	require.NotNil(t, task.Units)
	require.Len(t, task.Units, 3)

	assert.Equal(t, "groupA", task.Units["su-1"].GroupID)
	assert.Equal(t, "groupA", task.Units["su-2"].GroupID)
	assert.Equal(t, "groupB", task.Units["su-3"].GroupID)

	// Test helper methods
	groups := task.Groups()
	assert.Len(t, groups, 2)
	assert.Contains(t, groups, "groupA")
	assert.Contains(t, groups, "groupB")

	assert.False(t, task.AllGroupUnitsTerminal("groupA"))
	assert.False(t, task.AllGroupUnitsTerminal("groupB"))
}

func TestManager_UnitSpecs_TakesPrecedenceOverUnitIds(t *testing.T) {
	h := newTestHarness(t).init(t)

	var version uint64 = 10
	// When both UnitSpecs and UnitIds are set, UnitSpecs wins
	err := h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns",
		Id:                    "task1",
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitIds:               []string{"old-1", "old-2"},
		UnitSpecs: []*cmd.UnitSpec{
			{Id: "new-1", GroupId: "g1"},
		},
	}), version)
	require.NoError(t, err)

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Len(t, task.Units, 1)
	assert.Contains(t, task.Units, "new-1")
	assert.Equal(t, "g1", task.Units["new-1"].GroupID)
}

func TestManager_SnapshotRestore_WithGroups(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10

	require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns",
		Id:                    "task1",
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitSpecs: []*cmd.UnitSpec{
			{Id: "su-1", GroupId: "g1", Shard: "shard-1", Node: "node-1"},
			{Id: "su-2", GroupId: "g2"},
		},
	}), version))

	snap, err := h.manager.Snapshot()
	require.NoError(t, err)

	h2 := newTestHarness(t).init(t)
	require.NoError(t, h2.manager.Restore(snap))

	for _, m := range []*Manager{h.manager, h2.manager} {
		task := m.LocalDistributedTasks()["ns"][0]
		assert.Equal(t, Unit{ID: "su-1", GroupID: "g1", Shard: "shard-1", NodeID: "node-1", Status: UnitStatusPending}, *task.Units["su-1"])
		assert.Equal(t, Unit{ID: "su-2", GroupID: "g2", Status: UnitStatusPending}, *task.Units["su-2"])
	}
}

// TestManager_RecordPostCompletionAck_Success pins the happy path of
// the per-node ack barrier introduced in https://github.com/weaviate/0-weaviate-issues/issues/214 Gap A:
// every node's success ack is recorded, the task stays FINALIZING (no
// status change from a success ack), and the AckedAt timestamp lands
// on the persisted record.
func TestManager_RecordPostCompletionAck_Success(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1", "u-node-2", "u-node-3"})

	// Claim units and complete every unit so the FSM transitions to
	// FINALIZING (the only state in which acks are meaningful).
	for _, n := range []string{"node-1", "node-2", "node-3"} {
		updateProgress(t, h, "ns", "task1", version, n, "u-"+n, 0.1)
	}
	for _, n := range []string{"node-1", "node-2", "node-3"} {
		require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace:            "ns",
			Id:                   "task1",
			Version:              version,
			NodeId:               n,
			UnitId:               "u-" + n,
			FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	}

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status)

	for _, n := range []string{"node-1", "node-2", "node-3"} {
		ackSwap(t, h, "ns", "task1", version, n, true)
	}

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Equal(t, TaskStatusSwapping, task.Status,
		"success acks must NOT transition status — the scheduler issues MarkTaskFinalized once acks are present")
	require.Len(t, task.PostCompletionAcks, 3)
	for _, n := range []string{"node-1", "node-2", "node-3"} {
		ack, ok := task.PostCompletionAcks[n]
		require.True(t, ok, "ack for %s must be recorded", n)
		require.True(t, ack.Success)
		require.Empty(t, ack.Error)
		require.False(t, ack.AckedAt.IsZero(), "AckedAt must be set on apply")
	}
	require.Empty(t, task.MissingPostCompletionAckNodes())
}

// TestManager_RecordPostCompletionAck_FailureTransitionsToFailed
// pins the failure-path of https://github.com/weaviate/0-weaviate-issues/issues/214 Gap A: when a node
// reports a failure ack, the FSM transitions the task to FAILED
// immediately AND records the error on Task.Error for forensics. The
// cluster-wide schema flip will see FAILED and skip the flip.
func TestManager_RecordPostCompletionAck_FailureTransitionsToFailed(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1", "u-node-2"})

	for _, n := range []string{"node-1", "node-2"} {
		updateProgress(t, h, "ns", "task1", version, n, "u-"+n, 0.1)
		require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace:            "ns",
			Id:                   "task1",
			Version:              version,
			NodeId:               n,
			UnitId:               "u-" + n,
			FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	}

	// node-1 acks success.
	ackSwap(t, h, "ns", "task1", version, "node-1", true)

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status)

	// node-2 acks failure — the apply path must immediately transition
	// the task to FAILED, with the error message captured on Task.Error.
	require.NoError(t, h.manager.RecordPostCompletionAck(toCmd(t, &cmd.RecordDistributedTaskPostCompletionAckRequest{
		Namespace:         "ns",
		Id:                "task1",
		Version:           version,
		NodeId:            "node-2",
		Success:           false,
		Error:             "synthetic swap failure",
		AckedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Equal(t, TaskStatusFailed, task.Status,
		"any failure ack must transition the task to FAILED")
	require.Contains(t, task.Error, "post-completion swap failed on node node-2")
	require.Contains(t, task.Error, "synthetic swap failure")
	require.False(t, task.PostCompletionAcks["node-2"].Success)
}

// TestManager_RecordPostCompletionAck_Idempotent pins the duplicate-ack
// behavior: the first ack per (task, node) wins. Subsequent acks for
// the same node are silently discarded — even when the duplicate would
// flip a recorded success to failure (or vice versa). Without this,
// retries on the scheduler's wake/tick loop would oscillate task
// status under apply-RPC flakes.
func TestManager_RecordPostCompletionAck_Idempotent(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"u"})
	updateProgress(t, h, "ns", "task1", version, "node-1", "u", 0.1)
	require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace:            "ns",
		Id:                   "task1",
		Version:              version,
		NodeId:               "node-1",
		UnitId:               "u",
		FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))

	// First ack: success.
	ackSwap(t, h, "ns", "task1", version, "node-1", true)
	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.True(t, tasks["ns"][0].PostCompletionAcks["node-1"].Success)
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status)

	// Duplicate ack from same node with FAILURE — must be ignored, the
	// status MUST stay FINALIZING (not flip to FAILED).
	ackSwap(t, h, "ns", "task1", version, "node-1", false)
	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	require.True(t, tasks["ns"][0].PostCompletionAcks["node-1"].Success,
		"first ack wins — duplicate must not flip success to failure")
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status,
		"duplicate failure ack on idempotent path must not transition to FAILED")
}

// TestManager_RecordPostCompletionAck_DropsAcksForTerminalStatus pins
// the late-ack drop behavior: an ack arriving for a FAILED / FINISHED /
// CANCELLED task is silently ignored. This is required because every
// node's scheduler may re-emit acks on retry; once the cluster has
// decided the task's outcome, late acks are noise.
func TestManager_RecordPostCompletionAck_DropsAcksForTerminalStatus(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"u"})
	updateProgress(t, h, "ns", "task1", version, "node-1", "u", 0.1)
	require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
		Namespace:            "ns",
		Id:                   "task1",
		Version:              version,
		NodeId:               "node-1",
		UnitId:               "u",
		FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))

	// Drive the task to FINISHED via MarkTaskFinalized.
	ackSwap(t, h, "ns", "task1", version, "node-1", true)
	require.NoError(t, h.manager.MarkTaskFinalized(toCmd(t, &cmd.MarkTaskFinalizedRequest{
		Namespace:             "ns",
		Id:                    "task1",
		Version:               version,
		FinalizedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusFinished, tasks["ns"][0].Status)
	preAckCount := len(tasks["ns"][0].PostCompletionAcks)

	// A stale retry from "node-2" arrives — there's no node-2 unit in
	// this task, but real cluster retries can hit FINISHED tasks. The
	// apply must silently no-op (no error returned, no map mutation).
	ackSwap(t, h, "ns", "task1", version, "node-2", false)

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusFinished, tasks["ns"][0].Status,
		"late ack must not perturb FINISHED status")
	require.Equal(t, preAckCount, len(tasks["ns"][0].PostCompletionAcks),
		"late ack must not be recorded on a terminal task")
}

// TestManager_MarkTaskFailed pins the SWAPPING → FAILED FSM path
// (weaviate/0-weaviate-issues#297): idempotent, refuses to overwrite FINISHED.
func TestManager_MarkTaskFailed(t *testing.T) {
	markFailed := func(t *testing.T, h *testHarness, ns, id string, version uint64, errMsg string) error {
		return h.manager.MarkTaskFailed(toCmd(t, &cmd.MarkTaskFailedRequest{
			Namespace:          ns,
			Id:                 id,
			Version:            version,
			Error:              errMsg,
			FailedAtUnixMillis: h.clock.Now().UnixMilli(),
		}))
	}

	t.Run("transitions SWAPPING to FAILED and records the error", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"u"})
		completeUnit(t, h, "ns", "task1", version, "node-1", "u")

		tasks, _ := h.manager.ListDistributedTasks(context.Background())
		require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status)

		h.clock.Advance(time.Minute)
		failedAt := h.clock.Now()
		require.NoError(t, markFailed(t, h, "ns", "task1", version, "schema flip failed at finalize"))

		tasks, _ = h.manager.ListDistributedTasks(context.Background())
		task := tasks["ns"][0]
		require.Equal(t, TaskStatusFailed, task.Status)
		require.Contains(t, task.Error, "schema flip failed at finalize")
		require.Equal(t, failedAt.UnixMilli(), task.FinishedAt.UnixMilli(),
			"FinishedAt must be the failure moment, not the earlier AllUnitsTerminal one")
	})

	t.Run("is idempotent: second call on FAILED is a no-op", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"u"})
		completeUnit(t, h, "ns", "task1", version, "node-1", "u")

		require.NoError(t, markFailed(t, h, "ns", "task1", version, "first failure"))
		require.NoError(t, markFailed(t, h, "ns", "task1", version, "second failure"))

		tasks, _ := h.manager.ListDistributedTasks(context.Background())
		require.Equal(t, TaskStatusFailed, tasks["ns"][0].Status)
		require.Contains(t, tasks["ns"][0].Error, "first failure")
		require.NotContains(t, tasks["ns"][0].Error, "second failure",
			"idempotent second call must not append another error")
	})

	t.Run("refuses to fail a task that already reached FINISHED", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		var version uint64 = 10
		addTaskWithUnits(t, h, "ns", "task1", version, []string{"u"})
		completeUnit(t, h, "ns", "task1", version, "node-1", "u")
		require.NoError(t, h.manager.MarkTaskFinalized(toCmd(t, &cmd.MarkTaskFinalizedRequest{
			Namespace:             "ns",
			Id:                    "task1",
			Version:               version,
			FinalizedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))

		err := markFailed(t, h, "ns", "task1", version, "too late")
		require.Error(t, err, "the first terminal transition must win")
		require.ErrorIs(t, err, ErrTaskNotInFinalizingState)

		tasks, _ := h.manager.ListDistributedTasks(context.Background())
		require.Equal(t, TaskStatusFinished, tasks["ns"][0].Status)
	})

	t.Run("finishes a run whose cutover landed", func(t *testing.T) {
		for _, tc := range []struct {
			landed bool
			want   TaskStatus
		}{{true, TaskStatusFinished}, {false, TaskStatusFailed}} {
			h := newTestHarness(t).init(t)
			h.manager.schemaMutationDetectors = map[string]SchemaMutationDetector{"ns": &landedDetector{landed: tc.landed}}
			addTaskWithUnits(t, h, "ns", "task1", 10, []string{"u"})
			completeUnit(t, h, "ns", "task1", 10, "node-1", "u")
			require.NoError(t, markFailed(t, h, "ns", "task1", 10, "no leader"))
			require.Equal(t, tc.want, h.manager.tasks["ns"]["task1"].Status, "landed=%v", tc.landed)
		}
	})
}

type landedDetector struct {
	fakeSchemaMutationDetector
	landed bool
}

func (d *landedDetector) CutoverLanded(*Task, func(string) *models.Class) bool     { return d.landed }
func (d *landedDetector) CheckMigrationPropertyUpdate(string, string, *Task) error { return nil }

// TestManager_SnapshotRestore_WithPostCompletionAcks pins the
// crash-safety property the https://github.com/weaviate/0-weaviate-issues/issues/214 Gap A fix relies on:
// the per-node acks survive RAFT snapshot/restore. Without this, a
// follower installing a snapshot mid-FINALIZING would lose the ack
// barrier state and the scheduler couldn't gate MarkTaskFinalized
// correctly post-restore.
func TestManager_SnapshotRestore_WithPostCompletionAcks(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1", "u-node-2"})
	for _, n := range []string{"node-1", "node-2"} {
		updateProgress(t, h, "ns", "task1", version, n, "u-"+n, 0.1)
		require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace:            "ns",
			Id:                   "task1",
			Version:              version,
			NodeId:               n,
			UnitId:               "u-" + n,
			FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	}
	ackSwap(t, h, "ns", "task1", version, "node-1", true)

	snap, err := h.manager.Snapshot()
	require.NoError(t, err)

	h2 := newTestHarness(t).init(t)
	require.NoError(t, h2.manager.Restore(snap))

	tasks, _ := h2.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Equal(t, TaskStatusSwapping, task.Status,
		"task status must survive snapshot/restore")
	require.Len(t, task.PostCompletionAcks, 1,
		"the partial ack set must survive snapshot/restore")
	require.True(t, task.PostCompletionAcks["node-1"].Success)
	require.ElementsMatch(t, []string{"node-2"}, task.MissingPostCompletionAckNodes(),
		"post-restore the missing-acks predicate must keep gating MarkTaskFinalized")
}

type fakeSchemaMutationDetector struct {
	called        int
	lastClassName string
	lastPropName  string
	lastTasks     []*Task
	rejectWith    error
}

func (f *fakeSchemaMutationDetector) CheckPropertyUpdate(className, propertyName string, existingTasks []*Task) error {
	f.called++
	f.lastClassName = className
	f.lastPropName = propertyName
	f.lastTasks = existingTasks
	return f.rejectWith
}

func (f *fakeSchemaMutationDetector) CheckClassMutation(className string, existingTasks []*Task) error {
	f.called++
	f.lastClassName = className
	f.lastTasks = existingTasks
	return f.rejectWith
}

func (f *fakeSchemaMutationDetector) CheckTenantMutation(className string, tenants []string, existingTasks []*Task) error {
	f.called++
	f.lastClassName = className
	f.lastTasks = existingTasks
	return f.rejectWith
}

// Motivating bug: https://github.com/weaviate/0-weaviate-issues/issues/218. Symmetric to the existing
// TestManager_AddTask_ConflictDetector pattern.
func TestManager_CheckPropertyUpdate_DispatchToDetectors(t *testing.T) {
	t.Run("no detectors registered → nil", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		require.NoError(t, h.manager.CheckPropertyUpdate("C", "name"))
	})

	t.Run("detector returns nil → CheckPropertyUpdate returns nil", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{rejectWith: nil}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)

		require.NoError(t, h.manager.CheckPropertyUpdate("C", "name"))
		require.Equal(t, 1, detector.called,
			"detector MUST be consulted exactly once per CheckPropertyUpdate")
		require.Equal(t, "C", detector.lastClassName)
		require.Equal(t, "name", detector.lastPropName)
	})

	t.Run("detector returns error → CheckPropertyUpdate propagates", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{
			rejectWith: fmt.Errorf("simulated conflict: reindex in flight on prop"),
		}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)

		err := h.manager.CheckPropertyUpdate("C", "name")
		require.Error(t, err)
		require.Contains(t, err.Error(), "simulated conflict")
	})

	t.Run("nil detector entry → skipped gracefully", func(t *testing.T) {
		h := newTestHarness(t)
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": nil,
		}
		h.init(t)
		require.NoError(t, h.manager.CheckPropertyUpdate("C", "name"))
	})
}

func TestManager_CheckClassMutation_DispatchToDetectors(t *testing.T) {
	t.Run("no detectors registered → nil", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		require.NoError(t, h.manager.CheckClassMutation("C"))
	})

	t.Run("detector returns nil → CheckClassMutation returns nil", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{rejectWith: nil}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)
		require.NoError(t, h.manager.CheckClassMutation("C"))
		require.Equal(t, 1, detector.called)
		require.Equal(t, "C", detector.lastClassName)
	})

	t.Run("detector returns error → CheckClassMutation propagates", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{
			rejectWith: fmt.Errorf("simulated: reindex in flight on class"),
		}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)
		err := h.manager.CheckClassMutation("C")
		require.Error(t, err)
		require.Contains(t, err.Error(), "simulated")
	})
}

func TestManager_SchemaMutationChecks_SkipOtherCollections(t *testing.T) {
	idOf := map[string]string{"Foo": "same", "Bar": "other", "": "unknown"}
	checks := map[string]func(m *Manager, d *fakeRemovalGate) error{
		"property": func(m *Manager, _ *fakeRemovalGate) error { return m.CheckPropertyUpdate("foo", "name") },
		"class":    func(m *Manager, _ *fakeRemovalGate) error { return m.CheckClassMutation("foo") },
		"tenant":   func(m *Manager, _ *fakeRemovalGate) error { return m.CheckTenantMutation("foo", []string{"t1"}) },
		"vector config removal": func(m *Manager, _ *fakeRemovalGate) error {
			return m.CheckVectorConfigRemoval("foo", []string{"v"}, nil)
		},
		"target vector purge": func(m *Manager, d *fakeRemovalGate) error {
			m.RegisterTargetVectorExtractor("reindex", func(p []byte) (string, []string, bool) {
				d.lastTasks = append(d.lastTasks, m.tasks["reindex"][idOf[string(p)]])
				return "", nil, false
			})
			_, err := m.PurgeTasksForCollectionTargetVectors("foo", []string{"v"})
			return err
		},
	}
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			h := newTestHarness(t)
			detector := &fakeRemovalGate{fakeSchemaMutationDetector: &fakeSchemaMutationDetector{}}
			h.schemaMutationDetectors = map[string]SchemaMutationDetector{"reindex": detector}
			h.conflictDetectors = map[string]ConflictDetector{"reindex": decodeWith(func(p []byte) (string, bool) { return string(p), len(p) > 0 })}
			h.init(t)
			for collection, id := range idOf {
				if collection == "" {
					addWithoutHeader(t, h.manager, &Task{
						Namespace: "reindex", TaskDescriptor: TaskDescriptor{ID: id, Version: 100}, Payload: []byte{},
						Status: TaskStatusStarted, Units: map[string]*Unit{"u": {ID: "u", Status: UnitStatusPending}},
					})
					continue
				}
				require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
					Namespace: "reindex", Id: id, Payload: []byte(collection), UnitIds: []string{"u"},
				}), 100))
			}

			require.NoError(t, check(h.manager, detector))
			var ids []string
			for _, task := range detector.lastTasks {
				ids = append(ids, task.ID)
			}
			require.ElementsMatch(t, []string{"same", "unknown"}, ids, "only the task on Foo and the one with no known collection")
		})
	}
}

// fakeRemovalGate is a SchemaMutationDetector that also implements
// VectorConfigRemovalGate, so CheckVectorConfigRemoval can type-assert it out of
// the shared detector registry.
type fakeRemovalGate struct {
	*fakeSchemaMutationDetector
	gateCalled    int
	lastRemoved   []string
	lastShards    []string
	gateReject    error
	proposeCalled int
	proposeReject error
}

func (f *fakeRemovalGate) CheckVectorConfigRemoval(className string, removed, shards []string, existing []*Task) error {
	f.gateCalled++
	f.lastClassName = className
	f.lastRemoved = removed
	f.lastShards = shards
	f.lastTasks = existing
	return f.gateReject
}

func (f *fakeRemovalGate) CheckVectorConfigRemovalAtPropose(className string, removed, shards []string, existing []*Task) error {
	f.proposeCalled++
	f.lastRemoved = removed
	f.lastShards = shards
	f.lastTasks = existing
	return f.proposeReject
}

// TestManager_CheckVectorConfigRemovalAtPropose_DispatchToGates pins that the
// propose-time check reaches only the propose gate, with the namespace's tasks.
func TestManager_CheckVectorConfigRemovalAtPropose_DispatchToGates(t *testing.T) {
	tests := []struct {
		name       string
		removed    []string
		reject     error
		wantCalled int
	}{
		{name: "gate allows", removed: []string{"v1"}, wantCalled: 1},
		{name: "gate refuses", removed: []string{"v1"}, reject: fmt.Errorf("not drained"), wantCalled: 1},
		{name: "empty removal list", reject: fmt.Errorf("should not be reached")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newTestHarness(t)
			gate := &fakeRemovalGate{
				fakeSchemaMutationDetector: &fakeSchemaMutationDetector{},
				gateReject:                 fmt.Errorf("the apply-time gate must not be asked"),
				proposeReject:              tt.reject,
			}
			h.schemaMutationDetectors = map[string]SchemaMutationDetector{
				"drop-vector-index": gate,
				// Does not implement the propose gate and must be skipped.
				"reindex": &fakeSchemaMutationDetector{rejectWith: fmt.Errorf("should not be reached")},
			}
			h.init(t)
			require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace: "drop-vector-index", Id: "T1",
				SubmittedAtUnixMillis: time.Now().UnixMilli(), UnitIds: []string{"su-1"},
			}), 100))

			err := h.manager.CheckVectorConfigRemovalAtPropose("C", tt.removed, []string{"s1"})
			if tt.reject != nil && tt.wantCalled > 0 {
				require.ErrorIs(t, err, tt.reject)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantCalled, gate.proposeCalled)
			require.Zero(t, gate.gateCalled)
			if tt.wantCalled > 0 {
				require.Equal(t, []string{"s1"}, gate.lastShards)
				require.Len(t, gate.lastTasks, 1)
			}
		})
	}
}

// TestManager_CheckVectorConfigRemoval_DispatchToGates pins the dispatch:
// CheckVectorConfigRemoval consults only detectors that also implement
// VectorConfigRemovalGate, passes the namespace-scoped task list, propagates the
// gate's rejection, and is a no-op for an empty removal list.
func TestManager_CheckVectorConfigRemoval_DispatchToGates(t *testing.T) {
	t.Run("no detectors registered → nil", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		require.NoError(t, h.manager.CheckVectorConfigRemoval("C", []string{"v1"}, []string{"s1"}))
	})

	t.Run("empty removal list → gate not consulted", func(t *testing.T) {
		h := newTestHarness(t)
		gate := &fakeRemovalGate{fakeSchemaMutationDetector: &fakeSchemaMutationDetector{}, gateReject: fmt.Errorf("should not be reached")}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{"drop-vector-index": gate}
		h.init(t)
		require.NoError(t, h.manager.CheckVectorConfigRemoval("C", nil, []string{"s1"}))
		require.Equal(t, 0, gate.gateCalled)
	})

	t.Run("gate returns nil → removal allowed, full task list passed", func(t *testing.T) {
		h := newTestHarness(t)
		gate := &fakeRemovalGate{fakeSchemaMutationDetector: &fakeSchemaMutationDetector{}}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{"drop-vector-index": gate}
		h.init(t)

		c := toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace: "drop-vector-index", Id: "T1",
			SubmittedAtUnixMillis: time.Now().UnixMilli(), UnitIds: []string{"su-1"},
		})
		require.NoError(t, h.manager.AddTask(c, 100))

		require.NoError(t, h.manager.CheckVectorConfigRemoval("C", []string{"v1"}, []string{"s1"}))
		require.Equal(t, 1, gate.gateCalled)
		require.Equal(t, []string{"v1"}, gate.lastRemoved)
		require.Equal(t, []string{"s1"}, gate.lastShards, "gate must receive the shard set")
		require.Len(t, gate.lastTasks, 1, "gate must receive the FSM-stored task list")
	})

	t.Run("gate returns error → CheckVectorConfigRemoval propagates", func(t *testing.T) {
		h := newTestHarness(t)
		gate := &fakeRemovalGate{fakeSchemaMutationDetector: &fakeSchemaMutationDetector{}, gateReject: fmt.Errorf("cleanup not FINISHED")}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{"drop-vector-index": gate}
		h.init(t)
		err := h.manager.CheckVectorConfigRemoval("C", []string{"v1"}, []string{"s1"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "cleanup not FINISHED")
	})

	t.Run("detector without the gate interface → skipped", func(t *testing.T) {
		h := newTestHarness(t)
		// fakeSchemaMutationDetector does NOT implement VectorConfigRemovalGate.
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": &fakeSchemaMutationDetector{rejectWith: fmt.Errorf("should not be reached")},
		}
		h.init(t)
		require.NoError(t, h.manager.CheckVectorConfigRemoval("C", []string{"v1"}, []string{"s1"}))
	})
}

// TestManager_CheckTenantMutation_DispatchToDetectors pins the dispatch
// for the tenant-level guard.
func TestManager_CheckTenantMutation_DispatchToDetectors(t *testing.T) {
	t.Run("no detectors registered → nil", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		require.NoError(t, h.manager.CheckTenantMutation("C", []string{"t1"}))
	})

	t.Run("detector returns nil → CheckTenantMutation returns nil", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{rejectWith: nil}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)
		require.NoError(t, h.manager.CheckTenantMutation("C", []string{"t1", "t2"}))
		require.Equal(t, 1, detector.called)
	})

	t.Run("detector returns error → CheckTenantMutation propagates", func(t *testing.T) {
		h := newTestHarness(t)
		detector := &fakeSchemaMutationDetector{
			rejectWith: fmt.Errorf("simulated: reindex in flight, tenants blocked"),
		}
		h.schemaMutationDetectors = map[string]SchemaMutationDetector{
			"reindex": detector,
		}
		h.init(t)
		err := h.manager.CheckTenantMutation("C", []string{"t1"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "simulated")
	})
}

func TestManager_PurgeTasksForCollectionTargets(t *testing.T) {
	targetExtractor := func(payload []byte) (string, []string, bool) {
		var p struct {
			Collection string   `json:"collection"`
			Targets    []string `json:"targets"`
		}
		if err := json.Unmarshal(payload, &p); err != nil || p.Collection == "" {
			return "", nil, false
		}
		return p.Collection, p.Targets, true
	}

	h := newTestHarness(t).init(t)
	h.manager.RegisterTargetVectorExtractor("drop", targetExtractor)
	// Both registrations are invalid and must be ignored, not panic or match.
	h.manager.RegisterTargetVectorExtractor("", targetExtractor)
	h.manager.RegisterTargetVectorExtractor("nil-extractor", nil)

	mkTask := func(namespace, id string, payload any, status TaskStatus) {
		t.Helper()
		bytes, err := json.Marshal(payload)
		require.NoError(t, err)
		require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             namespace,
			Id:                    id,
			Payload:               bytes,
			SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
			UnitIds:               []string{"u-" + id},
		}), 1))
		h.manager.tasks[namespace][id].Status = status
	}
	fooV1 := map[string]any{"collection": "Foo", "targets": []string{"v1"}}
	mkTask("drop", "match-1", fooV1, TaskStatusFinished)
	mkTask("drop", "match-2", map[string]any{"collection": "Foo", "targets": []string{"v1", "v2"}}, TaskStatusFailed)
	// Collection names are case-insensitive identifiers; a case-twin record
	// must be purged too — a byte-exact purge would be strictly weaker than
	// the EqualFold inheritance match that relies on it.
	mkTask("drop", "match-case", map[string]any{"collection": "fOO", "targets": []string{"v1"}}, TaskStatusFinished)
	mkTask("drop", "other-target", map[string]any{"collection": "Foo", "targets": []string{"v9"}}, TaskStatusFinished)
	mkTask("drop", "other-coll", map[string]any{"collection": "Bar", "targets": []string{"v1"}}, TaskStatusFinished)
	// ok=false payload: no collection field — the extractor must skip it.
	mkTask("drop", "corrupt", map[string]any{"targets": []string{"v1"}}, TaskStatusFinished)
	// Namespaces without a (valid) extractor never match, whatever the payload.
	mkTask("no-extractor", "foreign-ns", fooV1, TaskStatusFinished)
	mkTask("nil-extractor", "nil-ns", fooV1, TaskStatusFinished)

	removed, err := h.manager.PurgeTasksForCollectionTargetVectors("", []string{"v1"})
	require.NoError(t, err)
	require.Empty(t, removed, "empty collection is a no-op")
	removed, err = h.manager.PurgeTasksForCollectionTargetVectors("Foo", nil)
	require.NoError(t, err)
	require.Empty(t, removed, "nil targets is a no-op")

	// An ACTIVE match refuses the whole purge before any deletion.
	mkTask("drop", "still-active", fooV1, TaskStatusStarted)
	removed, err = h.manager.PurgeTasksForCollectionTargetVectors("Foo", []string{"v1"})
	require.ErrorIs(t, err, ErrTaskStillActiveForTargetVectors)
	require.Empty(t, removed)
	require.Contains(t, h.manager.tasks["drop"], "match-1",
		"an active match must abort the purge with nothing deleted")

	// Once the active task settles, the purge removes every non-active match.
	h.manager.tasks["drop"]["still-active"].Status = TaskStatusFinished
	removed, err = h.manager.PurgeTasksForCollectionTargetVectors("Foo", []string{"v1"})
	require.NoError(t, err)
	removedIDs := make([]string, 0, len(removed))
	for _, d := range removed {
		removedIDs = append(removedIDs, d.ID)
	}
	sort.Strings(removedIDs)
	require.Equal(t, []string{"match-1", "match-2", "match-case", "still-active"}, removedIDs,
		"non-active records overlapping the target are purged (incl. case twins); other targets and collections survive")
	require.Contains(t, h.manager.tasks["drop"], "other-target")
	require.Contains(t, h.manager.tasks["drop"], "other-coll")
	require.Contains(t, h.manager.tasks["drop"], "corrupt")
	require.Contains(t, h.manager.tasks["no-extractor"], "foreign-ns")
	require.Contains(t, h.manager.tasks["nil-extractor"], "nil-ns")
}

// TestManager_DeleteTasksForCollection_CaseInsensitive pins the cascade's
// matcher: collection names are case-insensitive identifiers everywhere else
// (purge, enqueuer, conflict guard) — a byte-exact cascade would leak a
// case-twin record past DELETE_CLASS.
func TestManager_DeleteTasksForCollection_CaseInsensitive(t *testing.T) {
	h := newTestHarness(t)
	h.conflictDetectors = map[string]ConflictDetector{"ns": decodeWith(func(payload []byte) (string, bool) {
		return string(payload), true
	})}
	h.init(t)
	require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:             "ns",
		Id:                    "twin",
		Payload:               []byte("fOO"),
		SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
		UnitIds:               []string{"u1"},
	}), 1))

	removed := h.manager.DeleteTasksForCollection("Foo")
	require.Len(t, removed, 1, "a case-twin record must be cascaded")
}

func TestManager_DeleteTasksForCollection(t *testing.T) {
	// Conservative: ("", false) on parse error keeps the cascade from
	// matching when the payload is not the expected shape.
	collectionExtractor := func(payload []byte) (string, bool) {
		var p struct {
			Collection string `json:"collection"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			return "", false
		}
		if p.Collection == "" {
			return "", false
		}
		return p.Collection, true
	}

	addRawTask := func(t *testing.T, h *testHarness, ns, id string, payload []byte, unitID string) {
		t.Helper()
		require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
			Namespace:             ns,
			Id:                    id,
			Payload:               payload,
			SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
			UnitIds:               []string{unitID},
		}), 1))
	}

	t.Run("removes only tasks whose payload matches the collection", func(t *testing.T) {
		h := newTestHarness(t)
		decodes := 0
		h.conflictDetectors = map[string]ConflictDetector{"scoped": decodeWith(func(payload []byte) (string, bool) {
			decodes++
			return collectionExtractor(payload)
		})}
		h.init(t)

		mkTask := func(id string, payload any) {
			t.Helper()
			bytes, err := json.Marshal(payload)
			require.NoError(t, err)
			require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace:             "scoped",
				Id:                    id,
				Payload:               bytes,
				SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitIds:               []string{"u-" + id},
			}), 1))
		}
		mkTask("foo-1", map[string]string{"collection": "Foo"})
		mkTask("foo-2", map[string]string{"collection": "Foo"})
		mkTask("bar-1", map[string]string{"collection": "Bar"})
		addWithoutHeader(t, h.manager, &Task{
			Namespace: "scoped", TaskDescriptor: TaskDescriptor{ID: "nope", Version: 1}, Payload: []byte(`"opaque-string"`),
			Status: TaskStatusStarted, Units: map[string]*Unit{"u-nope": {ID: "u-nope", Status: UnitStatusPending}},
		})

		decodes = 0
		removed := h.manager.DeleteTasksForCollection("Foo")
		require.Zero(t, decodes, "a class delete must not decode payloads")
		require.Len(t, removed, 2, "should remove both Foo tasks")

		removedIDs := []string{removed[0].ID, removed[1].ID}
		sort.Strings(removedIDs)
		assert.Equal(t, []string{"foo-1", "foo-2"}, removedIDs)

		all, err := h.manager.ListDistributedTasks(context.Background())
		require.NoError(t, err)
		surviving := []string{}
		for _, ts := range all["scoped"] {
			surviving = append(surviving, ts.ID)
		}
		sort.Strings(surviving)
		assert.Equal(t, []string{"bar-1", "nope"}, surviving)
	})

	t.Run("namespace without registered extractor is untouched", func(t *testing.T) {
		h := newTestHarness(t).init(t)
		// Payload incidentally contains the deleted-class name; tasks in
		// an unscoped namespace MUST survive regardless.
		bytes, err := json.Marshal(map[string]string{"collection": "Foo"})
		require.NoError(t, err)
		addRawTask(t, h, "unscoped", "u-1", bytes, "u-only")

		removed := h.manager.DeleteTasksForCollection("Foo")
		assert.Empty(t, removed, "tasks in namespaces without an extractor must not be removed")

		all, err := h.manager.ListDistributedTasks(context.Background())
		require.NoError(t, err)
		assert.Len(t, all["unscoped"], 1, "unscoped task must still be there")
	})

	t.Run("empty collection name is a no-op (refuses to nuke everything)", func(t *testing.T) {
		h := newTestHarness(t)
		// A decoder that reads "" must not make DeleteTasksForCollection("") match every task.
		h.conflictDetectors = map[string]ConflictDetector{"scoped": decodeWith(func([]byte) (string, bool) {
			return "", true
		})}
		h.init(t)

		addRawTask(t, h, "scoped", "still-here", []byte("anything"), "u-1")

		removed := h.manager.DeleteTasksForCollection("")
		assert.Empty(t, removed, "empty collection name must be refused")

		all, err := h.manager.ListDistributedTasks(context.Background())
		require.NoError(t, err)
		assert.Len(t, all["scoped"], 1, "task must still exist after empty-name query")
	})
}

func TestManager_HasActiveTaskForCollection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		extracted   string
		extractOK   bool
		status      TaskStatus
		runningInNS string
		active      bool
		restored    bool
	}{
		{"a running task", "Movies", true, TaskStatusStarted, "", true, false},
		{"a case twin of the collection name", "mOVIES", true, TaskStatusStarted, "", true, false},
		{"a finished task", "Movies", true, TaskStatusFinished, "", false, false},
		{"a finished task beside a running one", "Movies", true, TaskStatusFinished, "ns", true, false},
		{"a finished task beside one running in another namespace", "Movies", true, TaskStatusFinished, "ns2", true, false},
		{"a cancelled task", "Movies", true, TaskStatusCancelled, "", false, false},
		{"a preparing task", "Movies", true, TaskStatusPreparing, "", true, false},
		{"a swapping task", "Movies", true, TaskStatusSwapping, "", true, false},
		{"a failed task", "Movies", true, TaskStatusFailed, "", false, false},
		{"a task on another collection", "Books", true, TaskStatusStarted, "", false, false},
		{"a payload the extractor could not read", "Movies", false, TaskStatusStarted, "", false, false},
		{"a running task restored from a snapshot", "Movies", true, TaskStatusStarted, "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t)
			extracts := 0
			decode := decodeWith(func([]byte) (string, bool) { extracts++; return tc.extracted, tc.extractOK })
			h.conflictDetectors = map[string]ConflictDetector{"ns": decode, "ns2": decode}
			h.init(t)
			if tc.extractOK {
				fixtureInStatus(t, h, tc.status)
			} else {
				addWithoutHeader(t, h.manager, &Task{
					Namespace: "ns", TaskDescriptor: TaskDescriptor{ID: "task1", Version: 10}, Payload: []byte(`{}`),
					Status: tc.status, Units: map[string]*Unit{"u-n1": {ID: "u-n1", Status: UnitStatusPending}},
				})
			}
			tasks := 1
			if tc.runningInNS != "" {
				addTaskWithUnits(t, h, tc.runningInNS, "task2", 11, []string{"u-n2"})
				tasks++
			}
			wantExtracts := tasks
			if tc.restored {
				snap, err := h.manager.Snapshot()
				require.NoError(t, err)
				require.NoError(t, h.manager.Restore(snap))
				wantExtracts += tasks
			}

			// Go ranges a two-key map from its first-inserted key 7 times in 8, so 128 calls see both orders except about once in 26 million runs.
			for range 128 {
				require.Equal(t, tc.active, h.manager.HasActiveTaskForCollection("Movies"))
			}
			require.Equal(t, wantExtracts, extracts, "each payload is decoded once when stored, not on every check")
		})
	}
}

// addBarrierTaskWithUnits is the barrier-mode counterpart to
// addTaskWithUnits — same shape, but the task opts into the PrepComplete
// barrier so AllUnitsTerminal routes STARTED → PREPARING (instead of
// straight to SWAPPING) and the group's swap decision gates the
// PREPARING → SWAPPING transition.
func addBarrierTaskWithUnits(t *testing.T, h *testHarness, ns, id string, version uint64, units []string) {
	t.Helper()
	err := h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace:               ns,
		Id:                      id,
		SubmittedAtUnixMillis:   h.clock.Now().UnixMilli(),
		UnitIds:                 units,
		NeedsPreparationBarrier: true,
	}), version)
	require.NoError(t, err)
}

// drivePreparing transitions a barrier task to PREPARING by claiming
// every unit's progress and recording successful unit completion for
// every node. Mirrors the body of TestManager_RecordPostCompletionAck_*
// up to the FINALIZING transition, but here AllUnitsTerminal routes
// STARTED → PREPARING because NeedsPreparationBarrier=true.
func drivePreparing(t *testing.T, h *testHarness, ns, id string, version uint64, nodes []string) {
	t.Helper()
	for _, n := range nodes {
		updateProgress(t, h, ns, id, version, n, "u-"+n, 0.1)
	}
	for _, n := range nodes {
		require.NoError(t, h.manager.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace:            ns,
			Id:                   id,
			Version:              version,
			NodeId:               n,
			UnitId:               "u-" + n,
			FinishedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	}
	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusPreparing, tasks[ns][0].Status,
		"barrier task with all units terminal MUST land in PREPARING (not SWAPPING)")
}

// ackPrep records one node's PREP-phase ack through the FSM.
func ackPrep(t *testing.T, h *testHarness, ns, id string, version uint64, node string, success bool) {
	t.Helper()
	require.NoError(t, h.manager.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
		Namespace:         ns,
		Id:                id,
		Version:           version,
		GroupId:           new(""),
		NodeId:            node,
		Success:           success,
		Error:             errIfFailed(success),
		AckedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))
}

// ackSwap records one node's SWAP-phase ack through the FSM.
func ackSwap(t *testing.T, h *testHarness, ns, id string, version uint64, node string, success bool) {
	t.Helper()
	require.NoError(t, h.manager.RecordPostCompletionAck(toCmd(t, &cmd.RecordDistributedTaskPostCompletionAckRequest{
		Namespace:         ns,
		Id:                id,
		Version:           version,
		NodeId:            node,
		Success:           success,
		Error:             errIfFailed(success),
		AckedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))
}

// errIfFailed returns a fixed error string on failure, or empty on success.
func errIfFailed(success bool) string {
	if success {
		return ""
	}
	return "boom"
}

// TestManager_RecordPreparationCompleteAck_Success pins the core PREP barrier
// invariant: PREPARING → SWAPPING happens only after EVERY expected
// node ack lands with Success=true. Until the last ack arrives, the
// task stays PREPARING (no node fires its atomic swap).
func TestManager_RecordPreparationCompleteAck_Success(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	nodes := []string{"node-1", "node-2", "node-3"}
	addBarrierTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1", "u-node-2", "u-node-3"})
	drivePreparing(t, h, "ns", "task1", version, nodes)

	// First two acks: task must stay PREPARING — the barrier hasn't
	// lifted yet (load-bearing property; the third node must NOT see
	// SWAPPING and prematurely fire its OnSwapRequested).
	// Each listed copy is encoded, as the list query does, while later acks land.
	var listed []*Task
	stop := make(chan struct{})
	var encoders sync.WaitGroup
	for _, n := range nodes[:2] {
		ackPrep(t, h, "ns", "task1", version, n, true)
		tasks, _ := h.manager.ListDistributedTasks(context.Background())
		require.Equal(t, TaskStatusPreparing, tasks["ns"][0].Status,
			"PREPARING → SWAPPING must NOT fire until EVERY expected node has acked")
		listed = append(listed, tasks["ns"][0])
		encoding := make(chan struct{})
		encoders.Add(1)
		go func(task *Task) {
			defer encoders.Done()
			for first := true; ; first = false {
				_, err := json.Marshal(task)
				assert.NoError(t, err)
				if first {
					close(encoding)
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		}(tasks["ns"][0])
		<-encoding
	}

	// Third ack lifts the barrier.
	ackPrep(t, h, "ns", "task1", version, "node-3", true)
	close(stop)
	encoders.Wait()
	for i, task := range listed {
		require.Len(t, task.PreparedGroups[""], i+1, "a listed copy must not see later acks")
	}

	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Equal(t, TaskStatusSwapping, task.Status,
		"PREPARING → SWAPPING fires the moment the last expected ack lands")
	require.True(t, task.GroupSwapDecided(""), "the last ack decides the group's swap")
	require.Equal(t, h.clock.Now().UnixMilli(), task.SwapDecidedGroups[""].UnixMilli(),
		"the decision is stamped with the deciding ack's time")
	require.Empty(t, task.PreparedGroups, "a decided group's acks are dropped")
}

// TestManager_RecordPreparationCompleteAck_FailureTransitionsToFailed pins
// the primary safety property of the PREP barrier: a single Success=false
// ack immediately flips PREPARING → FAILED, so no node proceeds to
// the atomic swap. Without this the barrier degenerates to a no-op:
// one node's PREP failure would still let every other node swap.
func TestManager_RecordPreparationCompleteAck_FailureTransitionsToFailed(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	nodes := []string{"node-1", "node-2"}
	addBarrierTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1", "u-node-2"})
	drivePreparing(t, h, "ns", "task1", version, nodes)

	// node-1 acks success.
	ackPrep(t, h, "ns", "task1", version, "node-1", true)
	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.Equal(t, TaskStatusPreparing, tasks["ns"][0].Status,
		"one success ack does not lift the barrier — both nodes still owe an ack")

	// node-2 acks failure — apply must flip the task to FAILED
	// immediately, even though node-1 succeeded.
	require.NoError(t, h.manager.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
		Namespace:         "ns",
		Id:                "task1",
		Version:           version,
		NodeId:            "node-2",
		Success:           false,
		Error:             "synthetic prep failure",
		AckedAtUnixMillis: h.clock.Now().UnixMilli(),
	})))

	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	task := tasks["ns"][0]
	require.Equal(t, TaskStatusFailed, task.Status,
		"any Success=false PrepAck must flip PREPARING → FAILED — no node may swap")
	require.Contains(t, task.Error, "prep failed on node node-2")
	require.Contains(t, task.Error, "synthetic prep failure")
}

// TestManager_RecordPreparationCompleteAck_Idempotent pins the duplicate-ack
// contract: the first ack per (task, node) wins; subsequent acks for
// the same node are silently no-op'd. The scheduler's wake/tick retries
// must not be able to oscillate task status under apply-RPC flakes.
func TestManager_RecordPreparationCompleteAck_Idempotent(t *testing.T) {
	h := newTestHarness(t).init(t)
	var version uint64 = 10
	addBarrierTaskWithUnits(t, h, "ns", "task1", version, []string{"u-node-1"})
	drivePreparing(t, h, "ns", "task1", version, []string{"node-1"})

	// First ack: success → barrier lifts (single-node).
	ackPrep(t, h, "ns", "task1", version, "node-1", true)
	tasks, _ := h.manager.ListDistributedTasks(context.Background())
	require.True(t, tasks["ns"][0].GroupSwapDecided(""))
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status)

	// Duplicate ack with Success=false: must be silently dropped.
	// If the duplicate took effect it would flip Success→false in the
	// recorded ack AND flip SWAPPING → FAILED, both of which are wrong.
	ackPrep(t, h, "ns", "task1", version, "node-1", false)
	tasks, _ = h.manager.ListDistributedTasks(context.Background())
	require.True(t, tasks["ns"][0].GroupSwapDecided(""),
		"duplicate ack must not take back the decision")
	require.Equal(t, TaskStatusSwapping, tasks["ns"][0].Status,
		"duplicate ack must not flip SWAPPING → FAILED")
}

// TestManager_RecordPreparationCompleteAck_AckOrderCommutativity pins that
// ack-arrival-order is irrelevant: the same set of acks produces the
// same end state regardless of which node's apply lands first. The
// barrier-lift transition is a pure function of (Units, PrepAcks),
// not of the apply order.
func TestManager_RecordPreparationCompleteAck_AckOrderCommutativity(t *testing.T) {
	for _, perm := range [][]string{
		{"node-1", "node-2", "node-3"},
		{"node-3", "node-1", "node-2"},
		{"node-2", "node-3", "node-1"},
	} {
		t.Run(strings.Join(perm, ","), func(t *testing.T) {
			h := newTestHarness(t).init(t)
			var version uint64 = 10
			nodes := []string{"node-1", "node-2", "node-3"}
			addBarrierTaskWithUnits(t, h, "ns", "task1", version,
				[]string{"u-node-1", "u-node-2", "u-node-3"})
			drivePreparing(t, h, "ns", "task1", version, nodes)

			for _, n := range perm {
				ackPrep(t, h, "ns", "task1", version, n, true)
			}

			tasks, _ := h.manager.ListDistributedTasks(context.Background())
			task := tasks["ns"][0]
			require.Equal(t, TaskStatusSwapping, task.Status,
				"end state must be SWAPPING regardless of ack-arrival order")
			require.True(t, task.GroupSwapDecided(""))
		})
	}
}

// Pins that a group is decided once every node owning one of its units acked success.
func TestManager_RecordPreparationCompleteAck_PerGroup(t *testing.T) {
	const ns, id, version = "ns", "task1", uint64(10)
	type step func(t *testing.T, h *testHarness)
	complete := func(node, unit string) step {
		return func(t *testing.T, h *testHarness) { completeUnit(t, h, ns, id, version, node, unit) }
	}
	ack := func(group, node string, success bool) step {
		return func(t *testing.T, h *testHarness) {
			require.NoError(t, h.manager.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
				Namespace: ns, Id: id, Version: version, GroupId: &group, NodeId: node,
				Success: success, Error: errIfFailed(success), AckedAtUnixMillis: h.clock.Now().UnixMilli(),
			})))
		}
	}
	for _, tc := range []struct {
		name        string
		steps       []step
		wantStatus  TaskStatus
		wantDecided []string
	}{
		{
			name:       "an ack from a node outside the group is dropped",
			steps:      []step{complete("n1", "u1"), complete("n2", "u2"), complete("n1", "u3"), ack("g2", "n2", true)},
			wantStatus: TaskStatusPreparing,
		},
		{
			name:       "an ack before the group's units are done is dropped",
			steps:      []step{complete("n1", "u1"), ack("g1", "n1", true)},
			wantStatus: TaskStatusStarted,
		},
		{
			name:       "a failed ack fails a task that is still STARTED",
			steps:      []step{complete("n1", "u1"), complete("n2", "u2"), ack("g1", "n1", false)},
			wantStatus: TaskStatusFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t).init(t)
			require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace: ns, Id: id, SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitSpecs: []*cmd.UnitSpec{
					{Id: "u1", GroupId: "g1"}, {Id: "u2", GroupId: "g1"}, {Id: "u3", GroupId: "g2"},
				},
				NeedsPreparationBarrier: true,
			}), version))
			updateProgress(t, h, ns, id, version, "n2", "u2", 0.1)
			for _, step := range tc.steps {
				step(t, h)
			}

			task := h.manager.tasks[ns][id]
			require.Equal(t, tc.wantStatus, task.Status)
			require.ElementsMatch(t, tc.wantDecided, slices.Collect(maps.Keys(task.SwapDecidedGroups)))
			require.Empty(t, task.PreparedGroups)
		})
	}
}

// fixtureInStatus drives a task into the given status through the
// production transitions, so the fixture cannot assert a state the FSM
// never produces. An unrecognized status has no production path, so it is
// assigned directly.
func fixtureInStatus(t *testing.T, h *testHarness, status TaskStatus) (string, string, uint64) {
	t.Helper()

	const (
		ns      = "ns"
		id      = "task1"
		version = uint64(10)
	)

	switch status {
	case TaskStatusStarted:
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
	case TaskStatusPreparing:
		addBarrierTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		drivePreparing(t, h, ns, id, version, []string{"n1"})
	case TaskStatusSwapping:
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		completeUnit(t, h, ns, id, version, "n1", "u-n1")
	case TaskStatusFailed:
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		failUnit(t, h, ns, id, version, "n1", "u-n1", "boom")
	case TaskStatusCancelled:
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		require.NoError(t, h.manager.CancelTask(toCmd(t, &cmd.CancelDistributedTaskRequest{
			Namespace:             ns,
			Id:                    id,
			Version:               version,
			CancelledAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	case TaskStatusFinished:
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		completeUnit(t, h, ns, id, version, "n1", "u-n1")
		ackSwap(t, h, ns, id, version, "n1", true)
		require.NoError(t, h.manager.MarkTaskFinalized(toCmd(t, &cmd.MarkTaskFinalizedRequest{
			Namespace:             ns,
			Id:                    id,
			Version:               version,
			FinalizedAtUnixMillis: h.clock.Now().UnixMilli(),
		})))
	default:
		// No production transition writes a status this build cannot
		// name — only Manager.Restore can put one here — so this arm
		// assigns it. The assert below is load-bearing for the five
		// production-driven arms and self-confirming for this one.
		addTaskWithUnits(t, h, ns, id, version, []string{"u-n1"})
		h.manager.tasks[ns][id].Status = status
	}

	require.Equal(t, status, h.manager.tasks[ns][id].Status,
		"fixture did not reach %q", status)
	return ns, id, version
}

// Pins: CleanUpTask refuses the coordination phases, past the TTL, when
// only the liveness check still stands between the task and deletion —
// and deletes a task in a status this build cannot name, which is the
// only exit such a task has. STARTED is pinned by
// TestManager_CleanUpTask_Failures.
func TestManager_CleanUpTask_RefusesOnlyStatusesThisBuildCallsLive(t *testing.T) {
	for _, tc := range []struct {
		status  TaskStatus
		refused bool
	}{
		{TaskStatusPreparing, true},
		{TaskStatusSwapping, true},
		{unknownFutureStatus, false},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			h := newTestHarness(t).init(t)
			ns, id, version := fixtureInStatus(t, h, tc.status)

			// Past the TTL: the age check no longer protects the task.
			h.clock.Advance(2 * h.completedTaskTTL)

			err := h.manager.CleanUpTask(toCmd(t, &cmd.CleanUpDistributedTaskRequest{
				Namespace: ns,
				Id:        id,
				Version:   version,
			}))
			if tc.refused {
				require.ErrorContains(t, err, "still running")
				require.Contains(t, h.manager.tasks[ns], id,
					"a task in %q must survive cleanup", tc.status)
				return
			}
			require.NoError(t, err)
			require.NotContains(t, h.manager.tasks[ns], id,
				"once a clean-up is proposed for %q, this is the task's only way "+
					"out of the local FSM", tc.status)
		})
	}
}

// Pins cancel eligibility: only STARTED and PREPARING; an unrecognized status is closed so every binary agrees.
func TestManager_CancelTask_AcceptsOnlyTheCancellableStatuses(t *testing.T) {
	for _, tc := range []struct {
		status   TaskStatus
		accepted bool
		wantErr  string // when refused
	}{
		{TaskStatusStarted, true, ""},
		{unknownFutureStatus, false, "no longer running"},
		{TaskStatusPreparing, true, ""},
		{TaskStatusSwapping, false, "ends once every replica that owes a swap has swapped"},
		{TaskStatusFinished, false, "no longer running"},
		{TaskStatusFailed, false, "no longer running"},
		{TaskStatusCancelled, false, "no longer running"},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			h := newTestHarness(t).init(t)
			ns, id, version := fixtureInStatus(t, h, tc.status)
			finishedAtBefore := h.manager.tasks[ns][id].FinishedAt

			cancelledAt := h.clock.Now().Add(time.Minute)
			err := h.manager.CancelTask(toCmd(t, &cmd.CancelDistributedTaskRequest{
				Namespace:             ns,
				Id:                    id,
				Version:               version,
				CancelledAtUnixMillis: cancelledAt.UnixMilli(),
			}))

			task := h.manager.tasks[ns][id]
			if !tc.accepted {
				require.ErrorContains(t, err, tc.wantErr)
				require.Equal(t, tc.status, task.Status,
					"a task in %q must survive the cancel attempt", tc.status)
				require.Equal(t, finishedAtBefore, task.FinishedAt,
					"a refused cancel must not restamp FinishedAt")
				return
			}
			require.NoError(t, err)
			require.Equal(t, TaskStatusCancelled, task.Status,
				"a task in %q must actually cancel", tc.status)
			require.Equal(t, cancelledAt.UnixMilli(), task.FinishedAt.UnixMilli())
		})
	}
}

// Pins the journey that makes the CleanUpTask exit load-bearing: a task
// in a status this build cannot name arrives by snapshot (a leader
// running a newer release), survives the restart that replays it, and is
// then still removable. Nothing else can remove it — every status
// transition refuses a status it cannot name, and this node's sweep reads it as active and proposes no cleanup for it.
func TestManager_UnrecognizedStatusSurvivesRestartAndStaysCleanable(t *testing.T) {
	h := newTestHarness(t).init(t)
	ns, id, version := fixtureInStatus(t, h, unknownFutureStatus)

	snap, err := h.manager.Snapshot()
	require.NoError(t, err)

	restarted := NewManager(ManagerParameters{
		Logger: h.logger,
	})
	require.NoError(t, restarted.Restore(snap))
	require.Equal(t, unknownFutureStatus, restarted.tasks[ns][id].Status,
		"the status has to survive the round trip, or this journey proves nothing")

	h.clock.Advance(2 * h.completedTaskTTL)
	require.NoError(t, restarted.CleanUpTask(toCmd(t, &cmd.CleanUpDistributedTaskRequest{
		Namespace: ns,
		Id:        id,
		Version:   version,
	})))
	require.NotContains(t, restarted.tasks[ns], id)
}

func TestLocalTaskStatusesCopiesNoUnits(t *testing.T) {
	m := NewManager(ManagerParameters{})
	units := make(map[string]*Unit, 10_000)
	for i := range 10_000 {
		id := fmt.Sprintf("u-%d", i)
		units[id] = &Unit{ID: id}
	}
	desc := TaskDescriptor{ID: "t", Version: 7}
	m.tasks["reindex"] = map[string]*Task{"t": withUnits(&Task{
		Namespace: "reindex", TaskDescriptor: desc, Status: TaskStatusCancelled,
	}, units)}

	require.Equal(t, []TaskStatusEntry{{TaskDescriptor: desc, Status: TaskStatusCancelled}},
		m.LocalTaskStatuses("reindex", "g"))
	require.Empty(t, m.LocalTaskStatuses("other", "g"))
	require.LessOrEqual(t, testing.AllocsPerRun(100, func() { m.LocalTaskStatuses("reindex", "g") }), 1.0)
}

// Pins that deleting a tenant removes it from every finished run, so a recreated tenant inherits no decision.
func TestManager_ForgetGroupsForCollection(t *testing.T) {
	for _, tc := range []struct {
		name       string
		collection string
		status     TaskStatus
		barrier    bool
		wantForget bool
	}{
		{name: "a cancelled per-tenant run forgets the tenant", collection: "Foo", status: TaskStatusCancelled, barrier: true, wantForget: true},
		{name: "a finished per-tenant run forgets it too", collection: "fOO", status: TaskStatusFinished, barrier: true, wantForget: true},
		{name: "an active run is left alone", collection: "Foo", status: TaskStatusPreparing, barrier: true},
		{name: "a run of another collection is left alone", collection: "Bar", status: TaskStatusCancelled, barrier: true},
		{name: "a run without per-tenant decisions is left alone", collection: "Foo", status: TaskStatusCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t)
			h.conflictDetectors = map[string]ConflictDetector{"ns": decodeWith(func(payload []byte) (string, bool) { return string(payload), true })}
			h.init(t)
			require.NoError(t, h.manager.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace: "ns", Id: "T", Payload: []byte(tc.collection), SubmittedAtUnixMillis: h.clock.Now().UnixMilli(),
				UnitSpecs:               []*cmd.UnitSpec{{Id: "a-1", GroupId: "a"}, {Id: "b-1", GroupId: "b"}},
				NeedsPreparationBarrier: tc.barrier,
			}), 1))
			task := h.manager.tasks["ns"]["T"]
			task.Status = tc.status
			task.SwapDecidedGroups = map[string]time.Time{"a": {}, "b": {}}
			task.SwapsOwed = map[string][]string{"a": {"n1"}, "b": {"n1"}}

			h.manager.ForgetGroupsForCollection("Foo", []string{"a"})

			require.Equal(t, !tc.wantForget, task.GroupSwapDecided("a"))
			if tc.wantForget {
				require.Equal(t, map[string][]string{"b": {"n1"}}, task.SwapsOwed, "a forgotten tenant owes no swap")
			}
		})
	}
}

// Pins that a log a released binary (v1.38.x, v1.39.0-14) wrote replays to that binary's verdict.
func TestReplayOfReleasedBinaryLogs(t *testing.T) {
	const ns, id = "ns", "T"
	type step func(t *testing.T, m *Manager)
	at := time.UnixMilli(1_700_000_000_000)
	prep := func(node string, ok bool) step {
		return func(t *testing.T, m *Manager) {
			require.NoError(t, m.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
				Namespace: ns, Id: id, Version: 1, NodeId: node, Success: ok, Error: errIfFailed(ok), AckedAtUnixMillis: at.UnixMilli(),
			})))
		}
	}
	swapAck := func(node string, ok bool) step {
		return func(t *testing.T, m *Manager) {
			require.NoError(t, m.RecordPostCompletionAck(toCmd(t, &cmd.RecordDistributedTaskPostCompletionAckRequest{
				Namespace: ns, Id: id, Version: 1, NodeId: node, Success: ok, Error: errIfFailed(ok), AckedAtUnixMillis: at.UnixMilli(),
			})))
		}
	}
	finalize := func(t *testing.T, m *Manager) {
		require.NoError(t, m.MarkTaskFinalized(toCmd(t, &cmd.MarkTaskFinalizedRequest{
			Namespace: ns, Id: id, Version: 1, FinalizedAtUnixMillis: at.UnixMilli(),
		})))
	}
	groups := map[string]string{"u1": "t1", "u2": "t1", "u3": "t2", "u4": "t2"}
	node := map[string]string{"u1": "n1", "u2": "n2", "u3": "n1", "u4": "n2"}

	for _, tc := range []struct {
		name string
		// prepInStarted lands n1's PREP ack before the units finish, as v1.39 allowed.
		prepInStarted bool
		steps         []step
		want          TaskStatus
	}{
		{
			name: "a PREP ack applied in STARTED counts once the run prepares", prepInStarted: true,
			steps: []step{prep("n2", true), swapAck("n1", true), swapAck("n2", true), finalize},
			want:  TaskStatusFinished,
		},
		{
			name:  "failed in PREP decides nothing",
			steps: []step{prep("n1", true), prep("n2", false)},
			want:  TaskStatusFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := logrustest.NewNullLogger()
			m := NewManager(ManagerParameters{Logger: logger})
			var specs []*cmd.UnitSpec
			for u, g := range groups {
				specs = append(specs, &cmd.UnitSpec{Id: u, GroupId: g})
			}
			require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
				Namespace: ns, Id: id, UnitSpecs: specs, NeedsPreparationBarrier: true, SubmittedAtUnixMillis: at.UnixMilli(),
			}), 1))
			if tc.prepInStarted {
				prep("n1", true)(t, m)
			}
			for u, n := range node {
				require.NoError(t, m.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
					Namespace: ns, Id: id, Version: 1, NodeId: n, UnitId: u, FinishedAtUnixMillis: at.UnixMilli(),
				})))
			}
			for _, s := range tc.steps {
				s(t, m)
			}

			task := m.tasks[ns][id]
			require.Equal(t, tc.want, task.Status)
			require.Empty(t, task.SwapsOwed)
		})
	}
}

// Snapshot written by v1.39.14's Manager.Snapshot: a failed-mid-swap run.
var releasedSnapshot = []byte(`{"tasks":{"reindex":[{"ID":"failed-mid-swap","error":"post-completion swap failed on node n2: ",
"finishedAt":"2023-11-14T23:13:20+01:00","namespace":"reindex","needsPreparationBarrier":true,"payload":"e30=",
"postCompletionAcks":{"n2":{"ackedAt":"2023-11-14T23:13:20+01:00","success":false}},
"preparationCompletionAcks":{"n1":{"ackedAt":"2023-11-14T23:13:20+01:00","success":true},"n2":{"ackedAt":"2023-11-14T23:13:20+01:00","success":true}},
"startedAt":"2023-11-14T23:13:20+01:00","status":"FAILED","version":2,"units":{
"u1":{"finishedAt":"2023-11-14T23:13:20+01:00","groupId":"t1","id":"u1","nodeId":"n1","progress":1,"status":"COMPLETED","updatedAt":"2023-11-14T23:13:20+01:00"},
"u2":{"finishedAt":"2023-11-14T23:13:20+01:00","groupId":"t1","id":"u2","nodeId":"n2","progress":1,"status":"COMPLETED","updatedAt":"2023-11-14T23:13:20+01:00"}}}]}}`)

// Pins that a snapshot an earlier release wrote restores cleanly and owes nothing.
func TestRestoreOfAReleasedBinarysSnapshot(t *testing.T) {
	logger, _ := logrustest.NewNullLogger()
	m := NewManager(ManagerParameters{Logger: logger})
	require.NoError(t, m.Restore(releasedSnapshot))

	statuses := map[string]TaskStatus{}
	for _, task := range m.tasks["reindex"] {
		statuses[task.ID] = task.Status
		require.Empty(t, task.SwapsOwed, task.ID)
		require.NotEmpty(t, task.NodePreparationAcks, "%s: the old per-node PREP acks decode into their old name", task.ID)
		require.Len(t, task.Units, 2, task.ID)
	}
	require.Equal(t, map[string]TaskStatus{"failed-mid-swap": TaskStatusFailed}, statuses)
}

// Pins that the swap debt round-trips a snapshot.
func TestSwapDebtSurvivesSnapshot(t *testing.T) {
	const ns, id = "ns", "T"
	logger, _ := logrustest.NewNullLogger()
	at := time.UnixMilli(1_700_000_000_000)
	m := NewManager(ManagerParameters{Logger: logger})
	specs := []*cmd.UnitSpec{{Id: "u1", GroupId: "t1"}, {Id: "u2", GroupId: "t1"}}
	node := map[string]string{"u1": "n1", "u2": "n2"}
	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{
		Namespace: ns, Id: id, UnitSpecs: specs, NeedsPreparationBarrier: true, SubmittedAtUnixMillis: at.UnixMilli(),
	}), 1))
	for u, n := range node {
		require.NoError(t, m.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: ns, Id: id, Version: 1, NodeId: n, UnitId: u, FinishedAtUnixMillis: at.UnixMilli(),
		})))
	}
	for _, n := range []string{"n1", "n2"} {
		require.NoError(t, m.RecordPreparationCompleteAck(toCmd(t, &cmd.RecordDistributedTaskPreparationCompleteAckRequest{
			Namespace: ns, Id: id, Version: 1, GroupId: new("t1"), NodeId: n, Success: true, AckedAtUnixMillis: at.UnixMilli(),
		})))
	}
	require.NoError(t, m.RecordPostCompletionAck(toCmd(t, &cmd.RecordDistributedTaskPostCompletionAckRequest{
		Namespace: ns, Id: id, Version: 1, GroupId: "t1", NodeId: "n1", Success: true, AckedAtUnixMillis: at.UnixMilli(),
	})))
	before := m.tasks[ns][id]
	require.Equal(t, map[string][]string{"t1": {"n2"}}, before.SwapsOwed)

	snap, err := m.Snapshot()
	require.NoError(t, err)
	restored := NewManager(ManagerParameters{Logger: logger})
	require.NoError(t, restored.Restore(snap))
	after := restored.tasks[ns][id]
	require.Equal(t, before.SwapsOwed, after.SwapsOwed)
	// Compared with Equal: the JSON round trip changes each time's Location.
	require.Len(t, after.SwapDecidedGroups, len(before.SwapDecidedGroups))
	for g, decidedAt := range before.SwapDecidedGroups {
		require.True(t, decidedAt.Equal(after.SwapDecidedGroups[g]), "group %q", g)
	}

	require.NoError(t, restored.RecordPostCompletionAck(toCmd(t, &cmd.RecordDistributedTaskPostCompletionAckRequest{
		Namespace: ns, Id: id, Version: 1, GroupId: "t1", NodeId: "n2", Success: true, AckedAtUnixMillis: at.UnixMilli(),
	})))
	require.Empty(t, restored.tasks[ns][id].SwapsOwed)
}

// Units added without a node are bound by their first progress report; their completions must then end the task.
func TestManager_ProgressBindsAnUnassignedUnitsCount(t *testing.T) {
	m := NewManager(ManagerParameters{})
	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "T", UnitIds: []string{"u1", "u2"}}), 1))
	for _, unit := range []string{"u1", "u2"} {
		require.NoError(t, m.UpdateUnitProgress(toCmd(t, &cmd.UpdateDistributedTaskUnitProgressRequest{
			Namespace: "ns", Id: "T", Version: 1, UnitId: unit, NodeId: "A", Progress: 0.5,
		})))
	}
	for _, unit := range []string{"u1", "u2"} {
		require.NoError(t, m.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "ns", Id: "T", Version: 1, UnitId: unit, NodeId: "A",
		})))
	}
	task := m.tasks["ns"]["T"]
	require.Equal(t, TaskStatusSwapping, task.Status)
	require.False(t, task.NodeHasNonTerminalUnits("A"))
}

// A received task counts its own units, not those of the older copy the receiver holds.
func TestManager_DecodeTaskListCountsTheReceivedUnits(t *testing.T) {
	add := toCmd(t, &cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "T", UnitSpecs: []*cmd.UnitSpec{
		{Id: "u1", Node: "n1"}, {Id: "u2", Node: "n2"},
	}})
	leader, receiver := NewManager(ManagerParameters{}), NewManager(ManagerParameters{})
	require.NoError(t, leader.AddTask(add, 1))
	require.NoError(t, receiver.AddTask(add, 1))
	for _, u := range []struct{ id, node string }{{"u1", "n1"}, {"u2", "n2"}} {
		require.NoError(t, leader.RecordUnitCompletion(toCmd(t, &cmd.RecordDistributedTaskUnitCompletionRequest{
			Namespace: "ns", Id: "T", Version: 1, UnitId: u.id, NodeId: u.node,
		})))
	}
	raw, err := leader.ListDistributedTasksPayload(context.Background())
	require.NoError(t, err)

	received, err := receiver.DecodeTaskList(raw)
	require.NoError(t, err)
	got, want := received["ns"][0], leader.tasks["ns"]["T"]
	require.Equal(t, want.AllUnitsTerminal(), got.AllUnitsTerminal())
	require.ElementsMatch(t, want.NodesWithLocalUnits(), got.NodesWithLocalUnits())
}

func TestManager_TaskHasUnit(t *testing.T) {
	m := NewManager(ManagerParameters{})
	specs := make([]*cmd.UnitSpec, 0, 3)
	for _, node := range []string{"n1", "n2", "n3"} {
		specs = append(specs, &cmd.UnitSpec{Id: "s-" + node + "__" + node, Node: node})
	}
	require.NoError(t, m.AddTask(toCmd(t, &cmd.AddDistributedTaskRequest{Namespace: "ns", Id: "T", UnitSpecs: specs}), 1))
	unitOn := func(shard string) func(string) string { return func(node string) string { return shard + "__" + node } }
	for _, tc := range []struct {
		name            string
		desc            TaskDescriptor
		shard           string
		wantHas, wantOK bool
	}{
		{name: "unit on n1", desc: TaskDescriptor{ID: "T", Version: 1}, shard: "s-n1", wantHas: true, wantOK: true},
		{name: "unit on n2", desc: TaskDescriptor{ID: "T", Version: 1}, shard: "s-n2", wantHas: true, wantOK: true},
		{name: "unit on n3", desc: TaskDescriptor{ID: "T", Version: 1}, shard: "s-n3", wantHas: true, wantOK: true},
		{name: "shard with no unit", desc: TaskDescriptor{ID: "T", Version: 1}, shard: "other", wantOK: true},
		{name: "absent task", desc: TaskDescriptor{ID: "X", Version: 1}, shard: "s-n1"},
		{name: "other version", desc: TaskDescriptor{ID: "T", Version: 2}, shard: "s-n1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			has, known := m.TaskHasUnit("ns", tc.desc, unitOn(tc.shard))
			require.Equal(t, tc.wantHas, has)
			require.Equal(t, tc.wantOK, known)
		})
	}
}
