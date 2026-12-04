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
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// TaskRules methods must depend only on their arguments, so every replica reaches the same result. Admit may stamp the task's payload and switched groups.
type TaskRules interface {
	Admit(task *Task, existing []*Task, live map[string]map[string]uint64, class *models.Class) (takesOver *Task, err error)
	Ended(task *Task, existing []*Task) EndRuling
	IndexOff(collection, property, indexType string, existing []*Task, classLive map[string]map[string]uint64,
	) (live uint64, covered EndRuling)
	BornSwitched(task *Task) bool
	// Units must never follow map order, so every replica stores the same task.
	Units(header TaskHeader, state *sharding.State, switched map[string]time.Time) ([]UnitSpec, error)
}

// SwitchedByView decisions are served from each replica's own view, so a decision owes no swap.
type SwitchedByView interface {
	SwitchedByView() bool
}

func switchedByView(h TaskHeader) bool {
	v, ok := h.(SwitchedByView)
	return ok && v.SwitchedByView()
}

type EndRuling struct {
	Compact bool
	Forget  map[*Task][]string
	Remove  []*Task
}

func (t *Task) TakeOver(kept *Task) {
	if len(kept.SwapDecidedGroups) == 0 {
		return
	}
	if t.SwapDecidedGroups == nil {
		t.SwapDecidedGroups = make(map[string]time.Time, len(kept.SwapDecidedGroups))
	}
	maps.Copy(t.SwapDecidedGroups, kept.SwapDecidedGroups)
}

func (t *Task) SetHeader(payload []byte, header TaskHeader) {
	t.Payload = payload
	t.header = header
}

func byVersion(a, b *Task) int { return cmp.Compare(a.Version, b.Version) }

func (m *Manager) applyEndRulesWithLock() {
	for namespace := range m.taskRules {
		var ended []*Task
		for _, t := range m.tasks[namespace] {
			if t.Status.IsTerminal() && !t.ended {
				ended = append(ended, t)
			}
		}
		slices.SortFunc(ended, byVersion)
		for _, t := range ended {
			t.ended = true
			if m.tasks[namespace][t.ID] == t {
				m.endTaskWithLock(t)
			}
		}
	}
}

func (m *Manager) endTaskWithLock(task *Task) {
	ruling := m.taskRules[task.Namespace].Ended(task, m.namespaceTasksWithLock(task.Namespace))
	if m.applyRulingWithLock(ruling, task) {
		return
	}
	reached := m.reachedGroupsWithLock(task) // compaction drops the groups that only held units
	if ruling.Compact {
		task.compactInPlace()
		m.markWithLock(task.Namespace, task.ID).addedOrRemoved = true
	}
	m.notifyStateWithLock(task, reached)
}

func (m *Manager) applyRulingWithLock(ruling EndRuling, task *Task) bool {
	for other, groups := range ruling.Forget {
		change := m.markWithLock(other.Namespace, other.ID)
		for _, g := range groups {
			delete(other.SwapDecidedGroups, g)
			change.group(g)
		}
		m.notifyStateWithLock(other, groups)
	}
	removed := false
	for _, t := range ruling.Remove {
		delete(m.tasks[t.Namespace], t.ID)
		m.markWithLock(t.Namespace, t.ID).addedOrRemoved = true
		m.notifyStateWithLock(t, m.reachedGroupsWithLock(t))
		removed = removed || t == task
	}
	return removed
}

func (m *Manager) TurnIndexOff(collection, property, indexType string) uint64 {
	defer m.fireStates()
	m.mu.Lock()
	defer m.mu.Unlock()
	var live uint64
	classLive := m.classLive(collection)
	for namespace, rules := range m.taskRules {
		gen, covered := rules.IndexOff(collection, property, indexType, m.namespaceTasksWithLock(namespace), classLive)
		m.applyRulingWithLock(covered, nil)
		live = max(live, gen)
	}
	return live
}

func (m *Manager) MarkTenantsBornSwitched(collection string, tenants []string) {
	defer m.fireStates()
	m.mu.Lock()
	defer m.mu.Unlock()
	for namespace, rules := range m.taskRules {
		for _, task := range m.tasks[namespace] {
			if task.Status.IsTerminal() || !strings.EqualFold(task.collection(), collection) || !rules.BornSwitched(task) {
				continue
			}
			if task.SwapDecidedGroups == nil {
				task.SwapDecidedGroups = make(map[string]time.Time, len(tenants))
			}
			change := m.markWithLock(namespace, task.ID)
			for _, tenant := range tenants {
				task.SwapDecidedGroups[tenant] = task.StartedAt
				change.group(tenant)
			}
			m.notifyStateWithLock(task, tenants)
		}
	}
}

// StateListener runs after the apply released the Manager's lock.
type StateListener func(namespace string, header TaskHeader, groups []string)

func (m *Manager) SetStateListener(l StateListener) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateListener = l
}

type stateNote struct {
	namespace string
	header    TaskHeader
	groups    []string
}

// nil means every shard: a full run's flip moves them all, and a collection without tenants has one group.
func (m *Manager) reachedGroupsWithLock(task *Task) []string {
	rules := m.taskRules[task.Namespace]
	_, untenanted := task.groups[""]
	if rules == nil || untenanted || task.GroupSwapDecided("") || rules.BornSwitched(task) {
		return nil
	}
	groups := slices.Collect(maps.Keys(task.groups))
	for g := range task.SwapDecidedGroups {
		if _, ok := task.groups[g]; !ok {
			groups = append(groups, g)
		}
	}
	return groups
}

func (m *Manager) notifyStateWithLock(task *Task, groups []string) {
	if m.stateListener != nil && task.header != nil {
		m.pendingStates = append(m.pendingStates, stateNote{task.Namespace, task.header, groups})
	}
}

func (m *Manager) fireStates() {
	m.mu.Lock()
	notes, listener := m.pendingStates, m.stateListener
	m.pendingStates = nil
	m.mu.Unlock()
	for _, n := range notes {
		listener(n.namespace, n.header, n.groups)
	}
}

type ShardTaskState struct {
	TaskDescriptor
	Status                              TaskStatus
	Header                              TaskHeader
	Switched, HasUnit, LocalUnitStarted bool
}

func (m *Manager) ShardTaskStates(namespace, collection, shard, node string) []ShardTaskState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var tasks []*Task
	for _, task := range m.tasks[namespace] {
		if strings.EqualFold(task.collection(), collection) {
			tasks = append(tasks, task)
		}
	}
	slices.SortFunc(tasks, byVersion)
	out := make([]ShardTaskState, 0, len(tasks))
	for _, task := range tasks {
		group := shard
		if task.hasGroup("") || task.GroupSwapDecided("") {
			group = ""
		}
		st := ShardTaskState{
			TaskDescriptor: task.TaskDescriptor, Status: task.Status, Header: task.header,
			Switched: task.GroupSwapDecided(group),
		}
		for _, id := range task.groups[group] {
			u := task.Units[id]
			if u == nil || u.Shard != shard {
				continue
			}
			st.HasUnit = true
			st.LocalUnitStarted = st.LocalUnitStarted || (u.NodeID == node && u.Status != UnitStatusPending)
		}
		out = append(out, st)
	}
	return out
}
