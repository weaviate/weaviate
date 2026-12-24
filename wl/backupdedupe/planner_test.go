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

package backupdedupe

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/backup"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

func dedupeFallbackCount(reason string) float64 {
	return testutil.ToFloat64(monitoring.GetMetrics().BackupDedupeFallbacks.WithLabelValues(reason))
}

func dedupeShardOutcomeCount(outcome string) float64 {
	return testutil.ToFloat64(monitoring.GetMetrics().BackupDedupeShards.WithLabelValues(outcome))
}

type fakeCheckpointer struct {
	mu            sync.Mutex
	asyncDisabled map[string]bool
	shardReplicas map[string]map[string][]string
	replicasErr   map[string]error
	replicasCalls int
	replicasHang  map[string]bool
	asyncHang     map[string]bool
	asyncChecks   int
	createErr     map[string]error
	createPanic   map[string]bool
	statusPanic   map[string]bool
	deletePanic   map[string]bool
	statusErr     map[string]error
	statusHang    bool
	converge      map[string]bool
	convergeAfter map[string]int
	diverge       map[string]bool
	partial       map[string]bool
	cutoffByClass map[string]int64
	createCalls   []string
	deleteCalls   []string
	statusCalls   map[string]int
	createdAt     time.Time
	root          hashtree.Digest
	callDelay     time.Duration
	deleteHang    bool
	deleteDelay   time.Duration
	createHang    bool
	inFlight      int
	maxInFlight   int
}

func newFakeCheckpointer() *fakeCheckpointer {
	return &fakeCheckpointer{
		asyncDisabled: map[string]bool{},
		shardReplicas: map[string]map[string][]string{},
		replicasErr:   map[string]error{},
		replicasHang:  map[string]bool{},
		asyncHang:     map[string]bool{},
		createErr:     map[string]error{},
		createPanic:   map[string]bool{},
		statusPanic:   map[string]bool{},
		deletePanic:   map[string]bool{},
		statusErr:     map[string]error{},
		converge:      map[string]bool{},
		convergeAfter: map[string]int{},
		diverge:       map[string]bool{},
		partial:       map[string]bool{},
		cutoffByClass: map[string]int64{},
		statusCalls:   map[string]int{},
		createdAt:     time.Now().UTC(),
		root:          hashtree.Digest{7, 9},
	}
}

func (f *fakeCheckpointer) ShardReplicas(ctx context.Context, class string) (map[string][]string, error) {
	f.mu.Lock()
	f.replicasCalls++
	hang := f.replicasHang[class]
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return nil, fmt.Errorf("read sharding state: %w", ctx.Err())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.replicasErr[class]; err != nil {
		return nil, err
	}
	return f.shardReplicas[class], nil
}

func (f *fakeCheckpointer) IsAsyncReplicationEnabled(ctx context.Context, class string) bool {
	f.mu.Lock()
	f.asyncChecks++
	hang := f.asyncHang[class]
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.asyncDisabled[class]
}

func (f *fakeCheckpointer) enter() {
	f.mu.Lock()
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	delay := f.callDelay
	f.mu.Unlock()
	time.Sleep(delay)
}

func (f *fakeCheckpointer) exit() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inFlight--
}

func (f *fakeCheckpointer) CreateAsyncCheckpoints(ctx context.Context, class string, cutoffMs int64, _ []string) error {
	f.enter()
	defer f.exit()
	if f.createHang {
		<-ctx.Done()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createPanic[class] {
		panic("create blew up")
	}
	f.createCalls = append(f.createCalls, class)
	if err := f.createErr[class]; err != nil {
		return err
	}
	f.cutoffByClass[class] = cutoffMs
	return nil
}

func (f *fakeCheckpointer) DeleteAsyncCheckpoints(ctx context.Context, class string, _ []string) error {
	f.enter()
	defer f.exit()
	f.mu.Lock()
	f.deleteCalls = append(f.deleteCalls, class)
	hang, blowUp, delay := f.deleteHang, f.deletePanic[class], f.deleteDelay
	f.mu.Unlock()
	time.Sleep(delay)
	if blowUp {
		panic("delete blew up")
	}
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (f *fakeCheckpointer) GetAsyncCheckpointNodeStatuses(ctx context.Context, class string, shards []string,
) (map[string][]replica.AsyncCheckpointNodeStatus, error) {
	f.enter()
	defer f.exit()
	f.mu.Lock()
	f.statusCalls[class]++
	if f.statusHang {
		f.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	defer f.mu.Unlock()
	if f.statusPanic[class] {
		panic("status blew up")
	}
	if err := f.statusErr[class]; err != nil {
		return nil, err
	}
	out := make(map[string][]replica.AsyncCheckpointNodeStatus, len(shards))
	cutoff, created := f.cutoffByClass[class], f.cutoffByClass[class] != 0
	if !created {
		return out, nil
	}
	for _, shard := range shards {
		key := class + "/" + shard
		switch {
		case f.converge[key] && f.statusCalls[class] <= f.convergeAfter[key]:
			for i, node := range f.shardReplicas[class][shard] {
				out[shard] = append(out[shard], replica.AsyncCheckpointNodeStatus{
					Node: node, CutoffMs: cutoff, CreatedAt: f.createdAt, Root: hashtree.Digest{uint64(i + 1), 0},
				})
			}
		case f.converge[key]:
			for _, node := range f.shardReplicas[class][shard] {
				out[shard] = append(out[shard], replica.AsyncCheckpointNodeStatus{
					Node: node, CutoffMs: cutoff, CreatedAt: f.createdAt, Root: f.root,
				})
			}
		case f.diverge[key]:
			for i, node := range f.shardReplicas[class][shard] {
				out[shard] = append(out[shard], replica.AsyncCheckpointNodeStatus{
					Node: node, CutoffMs: cutoff, CreatedAt: f.createdAt, Root: hashtree.Digest{uint64(i + 1), 0},
				})
			}
		case f.partial[key]:
			nodes := f.shardReplicas[class][shard]
			for _, node := range nodes[:len(nodes)-1] {
				out[shard] = append(out[shard], replica.AsyncCheckpointNodeStatus{
					Node: node, CutoffMs: cutoff, CreatedAt: f.createdAt, Root: f.root,
				})
			}
		}
	}
	return out, nil
}

func newRandomTiePlanner(f *fakeCheckpointer) *Planner {
	logger, _ := test.NewNullLogger()
	p, err := New(Config{
		Checkpointer:      f,
		Logger:            logger,
		CutoffLead:        10 * time.Millisecond,
		PollInterval:      5 * time.Millisecond,
		ConvergenceBudget: 500 * time.Millisecond,
		PlanningSlack:     200 * time.Millisecond,
		CleanupTimeout:    time.Second,
	})
	if err != nil {
		panic(err)
	}
	return p
}

func newTestPlanner(f *fakeCheckpointer) *Planner {
	p := newRandomTiePlanner(f)
	p.pickTie = firstTie
	return p
}

func firstTie(int) int { return 0 }

func lastTie(n int) int { return n - 1 }

func newWideFakeCheckpointer(n int, delay time.Duration) (*fakeCheckpointer, []string) {
	f := newFakeCheckpointer()
	f.callDelay = delay
	classes := make([]string, n)
	for i := range classes {
		classes[i] = fmt.Sprintf("C%05d", i)
		f.shardReplicas[classes[i]] = map[string][]string{"s1": {"n1", "n2"}}
		f.converge[classes[i]+"/s1"] = true
	}
	return f, classes
}

func TestConvergedReplicaSet(t *testing.T) {
	createdAt := time.Now().UTC()
	root := hashtree.Digest{1, 2}
	entry := func(node string, cutoff int64, at time.Time, r hashtree.Digest) replica.AsyncCheckpointNodeStatus {
		return replica.AsyncCheckpointNodeStatus{Node: node, CutoffMs: cutoff, CreatedAt: at, Root: r}
	}
	replicas := []string{"n1", "n2", "n3"}
	full := []replica.AsyncCheckpointNodeStatus{
		entry("n1", 100, createdAt, root), entry("n2", 100, createdAt, root), entry("n3", 100, createdAt, root),
	}

	tests := []struct {
		name     string
		entries  []replica.AsyncCheckpointNodeStatus
		replicas []string
		cutoff   int64
		want     bool
	}{
		{name: "all replicas agree", entries: full, replicas: replicas, cutoff: 100, want: true},
		{name: "missing replica entry", entries: full[:2], replicas: replicas, cutoff: 100, want: false},
		{name: "unknown node entry", entries: append(append([]replica.AsyncCheckpointNodeStatus{}, full...), entry("n9", 100, createdAt, root)), replicas: replicas, cutoff: 100, want: false},
		{name: "zero root", entries: []replica.AsyncCheckpointNodeStatus{entry("n1", 100, createdAt, hashtree.Digest{}), entry("n2", 100, createdAt, hashtree.Digest{}), entry("n3", 100, createdAt, hashtree.Digest{})}, replicas: replicas, cutoff: 100, want: false},
		{name: "cutoff mismatch", entries: []replica.AsyncCheckpointNodeStatus{full[0], full[1], entry("n3", 99, createdAt, root)}, replicas: replicas, cutoff: 100, want: false},
		{name: "inactive entry", entries: []replica.AsyncCheckpointNodeStatus{full[0], full[1], entry("n3", 0, time.Time{}, hashtree.Digest{})}, replicas: replicas, cutoff: 100, want: false},
		{name: "createdAt mismatch", entries: []replica.AsyncCheckpointNodeStatus{full[0], full[1], entry("n3", 100, createdAt.Add(time.Millisecond), root)}, replicas: replicas, cutoff: 100, want: false},
		{name: "local nanosecond vs remote millisecond createdAt", entries: []replica.AsyncCheckpointNodeStatus{entry("n1", 100, createdAt.Truncate(time.Millisecond).Add(431*time.Microsecond), root), entry("n2", 100, createdAt.Truncate(time.Millisecond), root), entry("n3", 100, createdAt.Truncate(time.Millisecond), root)}, replicas: replicas, cutoff: 100, want: true},
		{name: "root mismatch", entries: []replica.AsyncCheckpointNodeStatus{full[0], full[1], entry("n3", 100, createdAt, hashtree.Digest{9, 9})}, replicas: replicas, cutoff: 100, want: false},
		{name: "consistent duplicate entries", entries: append(append([]replica.AsyncCheckpointNodeStatus{}, full...), full[0]), replicas: replicas, cutoff: 100, want: true},
		{name: "conflicting duplicate entries", entries: append(append([]replica.AsyncCheckpointNodeStatus{}, full...), entry("n1", 100, createdAt, hashtree.Digest{9, 9})), replicas: replicas, cutoff: 100, want: false},
		{name: "single replica", entries: full[:1], replicas: []string{"n1"}, cutoff: 100, want: false},
		{name: "no entries", entries: nil, replicas: replicas, cutoff: 100, want: false},
		{name: "empty replica names ignored", entries: full[:2], replicas: []string{"n1", "n2", ""}, cutoff: 100, want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, convergedReplicaSet(tc.entries, tc.replicas, tc.cutoff))
		})
	}
}

func TestReplicaSetCompleteAtCutoff(t *testing.T) {
	entry := func(node string, cutoff int64) replica.AsyncCheckpointNodeStatus {
		return replica.AsyncCheckpointNodeStatus{Node: node, CutoffMs: cutoff}
	}
	replicas := []string{"n1", "n2", "n3"}
	full := []replica.AsyncCheckpointNodeStatus{entry("n1", 100), entry("n2", 100), entry("n3", 100)}

	tests := []struct {
		name     string
		entries  []replica.AsyncCheckpointNodeStatus
		replicas []string
		cutoff   int64
		want     bool
	}{
		{name: "all replicas at cutoff", entries: full, replicas: replicas, cutoff: 100, want: true},
		{name: "replica only at stale cutoff", entries: []replica.AsyncCheckpointNodeStatus{full[0], full[1], entry("n3", 99)}, replicas: replicas, cutoff: 100, want: false},
		{name: "missing replica entry", entries: full[:2], replicas: replicas, cutoff: 100, want: false},
		{name: "extra unknown node still complete", entries: append(append([]replica.AsyncCheckpointNodeStatus{}, full...), entry("n9", 100)), replicas: replicas, cutoff: 100, want: true},
		{name: "empty replica names ignored", entries: full[:2], replicas: []string{"n1", "n2", ""}, cutoff: 100, want: true},
		{name: "no replicas vacuously complete", entries: nil, replicas: nil, cutoff: 100, want: true},
		{name: "no entries incomplete", entries: nil, replicas: replicas, cutoff: 100, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, replicaSetCompleteAtCutoff(tc.entries, tc.replicas, tc.cutoff))
		})
	}
}

func TestAssignDesignations(t *testing.T) {
	shardReplicas := map[string][]string{
		"s1": {"n2", "n1"},
		"s2": {"n1", "n2"},
		"s3": {"n1", "n2"},
		"s4": {"n3", "n2"},
	}

	all := parts("n1", "n2", "n3", "n9")
	loads := map[string]int{}
	got, sticky := assignDesignations(shardReplicas, loads, all, nil, firstTie)
	assert.Zero(t, sticky)
	assert.Equal(t, map[string]string{"s1": "n1", "s2": "n2", "s3": "n1", "s4": "n3"}, got)
	assert.Equal(t, map[string]int{"n1": 2, "n2": 1, "n3": 1}, loads)

	again, _ := assignDesignations(shardReplicas, map[string]int{}, all, nil, firstTie)
	assert.Equal(t, got, again)

	crossClass, _ := assignDesignations(map[string][]string{"t1": {"n1", "n9"}}, loads, all, nil, firstTie)
	assert.Equal(t, map[string]string{"t1": "n9"}, crossClass)

	onlyParticipants, _ := assignDesignations(map[string][]string{"u1": {"n1", "n2", "x"}, "u2": {"n1", "x"}}, map[string]int{"n1": 9}, parts("n1", "n2"), nil, firstTie)
	assert.Equal(t, map[string]string{"u1": "n2"}, onlyParticipants)

	t.Run("preferred designee outranks load and seeds it", func(t *testing.T) {
		loads := map[string]int{"n1": 9}
		got, sticky := assignDesignations(shardReplicas, loads, all, map[string]string{"s1": "n1", "s2": "n1"}, firstTie)
		assert.Equal(t, 2, sticky)
		assert.Equal(t, map[string]string{"s1": "n1", "s2": "n1", "s3": "n2", "s4": "n3"}, got)
		assert.Equal(t, map[string]int{"n1": 11, "n2": 1, "n3": 1}, loads)
	})

	t.Run("ineligible preferences fall back", func(t *testing.T) {
		got, sticky := assignDesignations(
			map[string][]string{"s1": {"n1", "n2", "n3"}, "s2": {"n1", "n2"}, "lone": {"n1", "x"}},
			map[string]int{}, parts("n1", "n2"),
			map[string]string{"s1": "n3", "s2": "ghost", "lone": "n1"}, firstTie)
		assert.Zero(t, sticky)
		assert.Equal(t, map[string]string{"s1": "n1", "s2": "n2"}, got)
	})

	t.Run("tenant-named shards stick", func(t *testing.T) {
		reps := map[string][]string{"tenant-a": {"n1", "n2"}, "tenant-b": {"n1", "n2"}}
		got, sticky := assignDesignations(reps, map[string]int{}, parts("n1", "n2"), map[string]string{"tenant-b": "n2"}, firstTie)
		assert.Equal(t, 1, sticky)
		assert.Equal(t, map[string]string{"tenant-a": "n1", "tenant-b": "n2"}, got)
	})
}

func TestAssignDesignationsTieBreak(t *testing.T) {
	rf3 := []string{"n3", "n1", "n2"}
	fourShards := map[string][]string{"s1": rf3, "s2": rf3, "s3": rf3, "s4": rf3}

	tests := []struct {
		name          string
		shardReplicas map[string][]string
		loads         map[string]int
		participants  map[string]struct{}
		preferred     map[string]string
		pick          func(int) int
		want          map[string]string
		wantSticky    int
		wantPicks     []int
		wantLoads     map[string]int
	}{
		{
			name:          "first tie follows name order and skips the forced shard",
			shardReplicas: fourShards,
			loads:         map[string]int{},
			participants:  parts("n1", "n2", "n3"),
			pick:          firstTie,
			want:          map[string]string{"s1": "n1", "s2": "n2", "s3": "n3", "s4": "n1"},
			wantPicks:     []int{3, 2, 3},
			wantLoads:     map[string]int{"n1": 2, "n2": 1, "n3": 1},
		},
		{
			name:          "last tie follows pick rather than name order",
			shardReplicas: fourShards,
			loads:         map[string]int{},
			participants:  parts("n1", "n2", "n3"),
			pick:          lastTie,
			want:          map[string]string{"s1": "n3", "s2": "n2", "s3": "n1", "s4": "n3"},
			wantPicks:     []int{3, 2, 3},
			wantLoads:     map[string]int{"n1": 1, "n2": 1, "n3": 2},
		},
		{
			name:          "middle tie indexes the tied nodes only",
			shardReplicas: map[string][]string{"s1": rf3, "s2": {"n1", "n2", "n3", "n4"}},
			loads:         map[string]int{"n2": 1, "n4": 1},
			participants:  parts("n1", "n2", "n3", "n4"),
			pick:          func(int) int { return 1 },
			want:          map[string]string{"s1": "n3", "s2": "n1"},
			wantPicks:     []int{2},
			wantLoads:     map[string]int{"n1": 1, "n2": 1, "n3": 1, "n4": 1},
		},
		{
			name:          "unique minimum never consults pick",
			shardReplicas: map[string][]string{"s1": rf3},
			loads:         map[string]int{"n1": 2, "n2": 2, "n3": 1},
			participants:  parts("n1", "n2", "n3"),
			pick:          firstTie,
			want:          map[string]string{"s1": "n3"},
			wantLoads:     map[string]int{"n1": 2, "n2": 2, "n3": 2},
		},
		{
			name:          "preferred shards never consult pick",
			shardReplicas: map[string][]string{"s1": rf3, "s2": rf3},
			loads:         map[string]int{},
			participants:  parts("n1", "n2", "n3"),
			preferred:     map[string]string{"s1": "n3", "s2": "n3"},
			pick:          firstTie,
			want:          map[string]string{"s1": "n3", "s2": "n3"},
			wantSticky:    2,
			wantLoads:     map[string]int{"n3": 2},
		},
		{
			name:          "preferred load is counted before earlier shards pick",
			shardReplicas: map[string][]string{"s1": rf3, "s2": rf3, "s3": rf3},
			loads:         map[string]int{},
			participants:  parts("n1", "n2", "n3"),
			preferred:     map[string]string{"s3": "n1"},
			pick:          firstTie,
			want:          map[string]string{"s1": "n2", "s2": "n3", "s3": "n1"},
			wantSticky:    1,
			wantPicks:     []int{2},
			wantLoads:     map[string]int{"n1": 1, "n2": 1, "n3": 1},
		},
		{
			name:          "ineligible preference falls back to pick",
			shardReplicas: map[string][]string{"s1": rf3},
			loads:         map[string]int{},
			participants:  parts("n1", "n2", "n3"),
			preferred:     map[string]string{"s1": "ghost"},
			pick:          lastTie,
			want:          map[string]string{"s1": "n3"},
			wantPicks:     []int{3},
			wantLoads:     map[string]int{"n3": 1},
		},
		{
			name:          "non-participants are not counted as tied",
			shardReplicas: map[string][]string{"s1": {"n1", "n2", "x"}, "lone": {"n1", "x"}},
			loads:         map[string]int{},
			participants:  parts("n1", "n2"),
			pick:          lastTie,
			want:          map[string]string{"s1": "n2"},
			wantPicks:     []int{2},
			wantLoads:     map[string]int{"n2": 1},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var picks []int
			got, sticky := assignDesignations(tc.shardReplicas, tc.loads, tc.participants, tc.preferred, func(n int) int {
				picks = append(picks, n)
				return tc.pick(n)
			})
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantSticky, sticky)
			assert.Equal(t, tc.wantPicks, picks)
			assert.Equal(t, tc.wantLoads, tc.loads)
		})
	}
}

func TestAssignDesignationsRandomTies(t *testing.T) {
	const runs = 500
	nodes := []string{"n1", "n2", "n3"}

	t.Run("balance stays within one", func(t *testing.T) {
		for shardCount := 1; shardCount <= 10; shardCount++ {
			reps := make(map[string][]string, shardCount)
			for i := range shardCount {
				reps[fmt.Sprintf("s%d", i)] = nodes
			}
			for range runs {
				loads := map[string]int{}
				got, _ := assignDesignations(reps, loads, parts(nodes...), nil, rand.IntN)
				require.Len(t, got, shardCount)
				lowest, highest := loads["n1"], loads["n1"]
				for _, node := range nodes[1:] {
					lowest, highest = min(lowest, loads[node]), max(highest, loads[node])
				}
				require.LessOrEqual(t, highest-lowest, 1, "shards=%d loads=%v", shardCount, loads)
			}
		}
	})

	t.Run("non-participants are never chosen", func(t *testing.T) {
		reps := map[string][]string{"s1": {"n1", "n2", "x"}, "s2": {"x", "n2", "n1"}, "s3": {"y", "n1", "n2", "x"}, "lone": {"n1", "x"}}
		for range runs {
			got, _ := assignDesignations(reps, map[string]int{}, parts("n1", "n2"), nil, rand.IntN)
			require.Len(t, got, 3)
			require.NotContains(t, got, "lone")
			for _, node := range got {
				require.Contains(t, []string{"n1", "n2"}, node)
			}
		}
	})

	t.Run("preferred designee never rotates", func(t *testing.T) {
		reps := map[string][]string{"s1": nodes, "s2": nodes, "s3": nodes}
		for range runs {
			loads := map[string]int{}
			got, sticky := assignDesignations(reps, loads, parts(nodes...), map[string]string{"s2": "n3"}, rand.IntN)
			require.Equal(t, 1, sticky)
			require.Equal(t, "n3", got["s2"])
			require.Equal(t, map[string]int{"n1": 1, "n2": 1, "n3": 1}, loads)
		}
	})

	t.Run("all tied nodes are reachable", func(t *testing.T) {
		seen := map[string]struct{}{}
		for range runs {
			got, _ := assignDesignations(map[string][]string{"s1": nodes}, map[string]int{}, parts(nodes...), nil, rand.IntN)
			seen[got["s1"]] = struct{}{}
		}
		assert.Equal(t, parts(nodes...), seen)
	})
}

func TestAssignDesignationsSharedLoads(t *testing.T) {
	nodes := []string{"n1", "n2", "n3"}
	reps := map[string][]string{"s1": nodes}
	loads := map[string]int{}

	var picks []int
	pick := func(n int) int {
		picks = append(picks, n)
		return 0
	}

	first, _ := assignDesignations(reps, loads, parts(nodes...), nil, pick)
	second, _ := assignDesignations(reps, loads, parts(nodes...), nil, pick)
	third, _ := assignDesignations(reps, loads, parts(nodes...), nil, pick)

	assert.Equal(t, "n1", first["s1"])
	assert.Equal(t, "n2", second["s1"])
	assert.Equal(t, "n3", third["s1"])
	assert.Equal(t, []int{3, 2}, picks)
	assert.Equal(t, map[string]int{"n1": 1, "n2": 1, "n3": 1}, loads)
}

func parts(nodes ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		out[n] = struct{}{}
	}
	return out
}

func TestPlanDesignatedShardsRotatesTies(t *testing.T) {
	f := newFakeCheckpointer()
	f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2", "n3"}}
	f.converge["C1/s1"] = true
	c := newRandomTiePlanner(f)

	seen := map[string]struct{}{}
	for i := 0; i < 200 && len(seen) < 3; i++ {
		plan := c.PlanDesignatedShards(context.Background(), []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		seen[plan.Designations["C1"]["s1"]] = struct{}{}
	}
	assert.Equal(t, parts("n1", "n2", "n3"), seen)
}

func TestPlanDesignatedShardsRandomTiesKeepPlannerInvariants(t *testing.T) {
	const runs = 20
	nodes := parts("n1", "n2", "n3")
	rf3 := []string{"n1", "n2", "n3"}

	t.Run("base designee sticks", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": rf3}
		f.converge["C1/s1"] = true
		c := newRandomTiePlanner(f)

		for range runs {
			plan := c.PlanDesignatedShards(context.Background(), []string{"C1"}, 0, nodes,
				map[string]map[string]string{"C1": {"s1": "n3"}}, nil)
			require.Equal(t, map[string]map[string]string{"C1": {"s1": "n3"}}, plan.Designations)
		}
	})

	t.Run("classes share loads", func(t *testing.T) {
		f := newFakeCheckpointer()
		classes := []string{"C1", "C2", "C3"}
		for _, class := range classes {
			f.shardReplicas[class] = map[string][]string{"s1": rf3}
			f.converge[class+"/s1"] = true
		}
		c := newRandomTiePlanner(f)

		for range runs {
			plan := c.PlanDesignatedShards(context.Background(), classes, 0, nodes, nil, nil)
			chosen := map[string]struct{}{}
			for _, class := range classes {
				chosen[plan.Designations[class]["s1"]] = struct{}{}
			}
			require.Equal(t, nodes, chosen)
		}
	})
}

func TestPlanDesignatedShards(t *testing.T) {
	ctx := context.Background()

	t.Run("happy path designates and deletes checkpoints", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{
			"s1":   {"n1", "n2", "n3"},
			"s2":   {"n1", "n2", "n3"},
			"solo": {"n1"},
		}
		f.converge["C1/s1"] = true
		f.converge["C1/s2"] = true
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		require.NotNil(t, plan)
		assert.Equal(t, 2, plan.Designated())
		assert.Len(t, plan.Designations["C1"], 2)
		assert.NotContains(t, plan.Designations["C1"], "solo")
		assert.Equal(t, []string{"C1"}, f.createCalls)
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("base designations stick per class", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{
			"s1": {"n1", "n2", "n3"},
			"s2": {"n1", "n2", "n3"},
		}
		f.converge["C1/s1"] = true
		f.converge["C1/s2"] = true
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"),
			map[string]map[string]string{"C1": {"s2": "n3"}, "C9": {"x": "n1"}}, nil)
		require.NotNil(t, plan)
		assert.Equal(t, map[string]map[string]string{"C1": {"s1": "n1", "s2": "n3"}}, plan.Designations)
	})

	t.Run("partial convergence", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{
			"s1": {"n1", "n2"},
			"s2": {"n1", "n2"},
		}
		f.converge["C1/s1"] = true
		f.diverge["C1/s2"] = true
		c := newTestPlanner(f)
		c.convergenceBudget = 40 * time.Millisecond

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, map[string]map[string]string{"C1": {"s1": plan.Designations["C1"]["s1"]}}, plan.Designations)
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("async replication disabled means zero checkpoint calls", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.asyncDisabled["C1"] = true
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Empty(t, f.createCalls)
		assert.Empty(t, f.deleteCalls)
		assert.Empty(t, f.statusCalls)
	})

	t.Run("rf1 only class is a no-op", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1"}, "s2": {"n2"}}
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Empty(t, f.createCalls)
	})

	t.Run("create failure drops class to fallback", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.shardReplicas["C2"] = map[string][]string{"t1": {"n1", "n2"}}
		f.createErr["C1"] = assert.AnError
		f.converge["C2/t1"] = true
		c := newTestPlanner(f)

		reasonBefore := dedupeFallbackCount("create_rpc_failed")
		designatedBefore, fallbackBefore := dedupeShardOutcomeCount("designated"), dedupeShardOutcomeCount("fallback")
		plan := c.PlanDesignatedShards(ctx, []string{"C1", "C2"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.NotContains(t, plan.Designations, "C1")
		assert.Len(t, plan.Designations["C2"], 1)
		assert.Equal(t, []string{"C2"}, f.deleteCalls)
		assert.Equal(t, 2, plan.CandidateShards)
		assert.Equal(t, 1, plan.Fallback(), "create-failed shard must count as fallback like the descriptor reports it")
		assert.Equal(t, 1.0, dedupeFallbackCount("create_rpc_failed")-reasonBefore)
		assert.Equal(t, 1.0, dedupeShardOutcomeCount("designated")-designatedBefore)
		assert.Equal(t, 1.0, dedupeShardOutcomeCount("fallback")-fallbackBefore, "outcome metric must match plan.Fallback()")
	})

	t.Run("every create failing still reports the fallback outcome", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}, "s2": {"n1", "n2"}}
		f.createErr["C1"] = assert.AnError
		c := newTestPlanner(f)

		fallbackBefore := dedupeShardOutcomeCount("fallback")
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2"), nil, nil)
		assert.Equal(t, 2, plan.Fallback())
		assert.Equal(t, 2.0, dedupeShardOutcomeCount("fallback")-fallbackBefore, "outcome metric must match plan.Fallback()")
	})

	t.Run("silent create failure early-drops without burning budget", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		c := newTestPlanner(f)
		c.convergenceBudget = 5 * time.Second

		start := time.Now()
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.Equal(t, 1, f.statusCalls["C1"])
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("checkpoint missing on one replica early-drops without burning budget", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2", "n3"}}
		f.partial["C1/s1"] = true
		c := newTestPlanner(f)
		c.convergenceBudget = 5 * time.Second

		start := time.Now()
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.Equal(t, 1, f.statusCalls["C1"])
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("status error drops class and still deletes", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}, "s2": {"n1", "n2"}}
		f.statusErr["C1"] = assert.AnError
		c := newTestPlanner(f)

		reasonBefore := dedupeFallbackCount("status_failed")
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
		assert.Equal(t, 2.0, dedupeFallbackCount("status_failed")-reasonBefore, "status_failed counts shards, not classes")
	})

	t.Run("planning deadline expiry falls back loudly", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}, "s2": {"n1", "n2"}}
		c := newTestPlanner(f)
		c.cutoffLead = 5 * time.Second

		reasonBefore := dedupeFallbackCount("planning_deadline")
		fallbackBefore := dedupeShardOutcomeCount("fallback")
		deadlineCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		plan := c.PlanDesignatedShards(deadlineCtx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Equal(t, 2, plan.Fallback())
		assert.Equal(t, []string{"C1"}, f.deleteCalls, "checkpoints must be deleted even on deadline expiry")
		assert.Equal(t, 2.0, dedupeFallbackCount("planning_deadline")-reasonBefore)
		assert.Equal(t, 2.0, dedupeShardOutcomeCount("fallback")-fallbackBefore)
	})

	t.Run("context cancellation mid-poll still deletes", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.diverge["C1/s1"] = true
		c := newTestPlanner(f)
		c.convergenceBudget = 5 * time.Second
		cancelCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		plan := c.PlanDesignatedShards(cancelCtx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("custom budget bounds the poll loop", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.diverge["C1/s1"] = true
		c := newTestPlanner(f)
		c.convergenceBudget = 5 * time.Second

		start := time.Now()
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 40*time.Millisecond, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Less(t, time.Since(start), 2*time.Second)
		assert.GreaterOrEqual(t, f.statusCalls["C1"], 2)
	})

	t.Run("shard replicas error drops class", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.replicasErr["C1"] = assert.AnError
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2", "n3"), nil, nil)
		assert.Equal(t, 0, plan.Designated())
		assert.Empty(t, f.createCalls)
	})

	t.Run("late convergence designates after repolls", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.converge["C1/s1"] = true
		f.convergeAfter["C1/s1"] = 2
		c := newTestPlanner(f)

		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2"), nil, nil)
		assert.Equal(t, 1, plan.Designated())
		assert.GreaterOrEqual(t, f.statusCalls["C1"], 3)
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("wedged status RPC is bounded by the planning deadline", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.statusHang = true
		c := newTestPlanner(f)
		c.convergenceBudget = 50 * time.Millisecond
		c.planningSlack = 50 * time.Millisecond

		begin := time.Now()
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2"), nil, nil)
		assert.Less(t, time.Since(begin), 5*time.Second)
		assert.Equal(t, 0, plan.Designated())
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("panic during create falls back and still deletes every class", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["A1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.shardReplicas["B1"] = map[string][]string{"t1": {"n1", "n2"}}
		f.converge["A1/s1"] = true
		f.createPanic["B1"] = true
		c := newTestPlanner(f)

		reasonBefore := dedupeFallbackCount("create_rpc_failed")
		var plan *backup.DedupePlan
		require.NotPanics(t, func() { plan = c.PlanDesignatedShards(ctx, []string{"A1", "B1"}, 0, parts("n1", "n2"), nil, nil) })
		assert.Equal(t, map[string]map[string]string{"A1": {"s1": "n1"}}, plan.Designations)
		assert.Equal(t, 1, plan.Fallback())
		assert.Equal(t, 1.0, dedupeFallbackCount("create_rpc_failed")-reasonBefore)
		assert.ElementsMatch(t, []string{"A1", "B1"}, f.deleteCalls)
	})

	t.Run("panic during status falls back and still deletes every class", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["A1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.shardReplicas["B1"] = map[string][]string{"t1": {"n1", "n2"}}
		f.converge["A1/s1"] = true
		f.statusPanic["B1"] = true
		c := newTestPlanner(f)

		reasonBefore := dedupeFallbackCount("status_failed")
		var plan *backup.DedupePlan
		require.NotPanics(t, func() { plan = c.PlanDesignatedShards(ctx, []string{"A1", "B1"}, 0, parts("n1", "n2"), nil, nil) })
		assert.Equal(t, map[string]map[string]string{"A1": {"s1": "n1"}}, plan.Designations)
		assert.Equal(t, 1.0, dedupeFallbackCount("status_failed")-reasonBefore)
		assert.ElementsMatch(t, []string{"A1", "B1"}, f.deleteCalls)
	})

	t.Run("panic during one delete still deletes every other class", func(t *testing.T) {
		f, classes := newWideFakeCheckpointer(40, 0)
		f.deletePanic[classes[0]] = true
		c := newTestPlanner(f)

		var plan *backup.DedupePlan
		require.NotPanics(t, func() { plan = c.PlanDesignatedShards(ctx, classes, 0, parts("n1", "n2"), nil, nil) })
		assert.Equal(t, len(classes), plan.Designated())
		assert.ElementsMatch(t, classes, f.deleteCalls)
	})

	t.Run("external cancel stops planning early", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.diverge["C1/s1"] = true
		c := newTestPlanner(f)
		c.convergenceBudget = 10 * time.Second

		deadlineBefore := dedupeFallbackCount("planning_deadline")
		begin := time.Now()
		cancelled := func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.createCalls) > 0
		}
		plan := c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2"), nil, cancelled)
		assert.Less(t, time.Since(begin), 5*time.Second)
		assert.Equal(t, 0, plan.Designated())
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
		assert.Equal(t, deadlineBefore, dedupeFallbackCount("planning_deadline"), "a user cancel is not a planning deadline")
	})

	t.Run("caller context cancelled mid-planning returns promptly and deletes checkpoints", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.statusHang = true
		c := newTestPlanner(f)
		c.convergenceBudget = time.Minute
		c.planningSlack = time.Minute
		callerCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		done := make(chan *backup.DedupePlan, 1)
		enterrors.GoWrapper(func() {
			done <- c.PlanDesignatedShards(callerCtx, []string{"C1"}, 0, parts("n1", "n2"), nil, nil)
		}, c.log)
		require.Eventually(t, func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.statusCalls["C1"] > 0
		}, 5*time.Second, 10*time.Millisecond)
		cancel()

		select {
		case plan := <-done:
			assert.Equal(t, 0, plan.Designated())
		case <-time.After(5 * time.Second):
			t.Fatal("planning stayed blocked after the caller context was cancelled")
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		assert.Equal(t, []string{"C1"}, f.deleteCalls)
	})

	t.Run("cancel during a wedged status RPC unblocks planning", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		f.statusHang = true
		c := newTestPlanner(f)
		c.convergenceBudget = time.Minute
		c.planningSlack = time.Minute

		var cancelled atomic.Bool
		done := make(chan *backup.DedupePlan, 1)
		enterrors.GoWrapper(func() {
			done <- c.PlanDesignatedShards(ctx, []string{"C1"}, 0, parts("n1", "n2"), nil, cancelled.Load)
		}, c.log)
		require.Eventually(t, func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.statusCalls["C1"] > 0
		}, 5*time.Second, 10*time.Millisecond)
		cancelled.Store(true)

		select {
		case plan := <-done:
			assert.Equal(t, 0, plan.Designated())
		case <-time.After(10 * time.Second):
			t.Fatal("planning stayed blocked on the wedged RPC after cancel")
		}
	})

	t.Run("a cancel during planning records no fallback", func(t *testing.T) {
		withReplicas := func(classes ...string) func(*fakeCheckpointer, *Planner) {
			return func(f *fakeCheckpointer, _ *Planner) {
				for _, class := range classes {
					f.shardReplicas[class] = map[string][]string{"s1": {"n1", "n2"}}
				}
			}
		}
		tests := []struct {
			name    string
			classes []string
			setup   func(*fakeCheckpointer, *Planner)
			// reached is called with f.mu held. It reports whether planning has reached the site under test.
			reached     func(*fakeCheckpointer) bool
			wantDeleted []string
		}{
			{
				name:    "cancel during a hung create RPC",
				classes: []string{"C1"},
				setup: func(f *fakeCheckpointer, p *Planner) {
					withReplicas("C1")(f, p)
					f.createHang = true
				},
				reached:     func(f *fakeCheckpointer) bool { return f.inFlight == 1 },
				wantDeleted: []string{"C1"},
			},
			{
				name:    "cancel during the cutoff wait",
				classes: []string{"C1"},
				setup: func(f *fakeCheckpointer, p *Planner) {
					withReplicas("C1")(f, p)
					p.cutoffLead = time.Minute
				},
				reached:     func(f *fakeCheckpointer) bool { return len(f.createCalls) == 1 },
				wantDeleted: []string{"C1"},
			},
			{
				name:    "cancel during a hung status RPC",
				classes: []string{"C1"},
				setup: func(f *fakeCheckpointer, p *Planner) {
					withReplicas("C1")(f, p)
					f.statusHang = true
				},
				reached:     func(f *fakeCheckpointer) bool { return f.statusCalls["C1"] > 0 },
				wantDeleted: []string{"C1"},
			},
			{
				name:    "cancel during the poll sleep",
				classes: []string{"C1"},
				setup: func(f *fakeCheckpointer, p *Planner) {
					withReplicas("C1")(f, p)
					f.diverge["C1/s1"] = true
				},
				reached:     func(f *fakeCheckpointer) bool { return f.statusCalls["C1"] > 0 },
				wantDeleted: []string{"C1"},
			},
		}
		reasons := []string{"class_ineligible", "create_rpc_failed", "planning_deadline", "status_failed", "checkpoint_missing", "not_converged"}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				f := newFakeCheckpointer()
				logger, hook := test.NewNullLogger()
				p, err := New(Config{
					Checkpointer:      f,
					Logger:            logger,
					CutoffLead:        10 * time.Millisecond,
					PollInterval:      time.Minute,
					ConvergenceBudget: time.Minute,
					PlanningSlack:     time.Minute,
				})
				require.NoError(t, err)
				tc.setup(f, p)

				reasonsBefore := make(map[string]float64, len(reasons))
				for _, reason := range reasons {
					reasonsBefore[reason] = dedupeFallbackCount(reason)
				}
				fallbackBefore := dedupeShardOutcomeCount("fallback")

				flowCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				done := make(chan *backup.DedupePlan, 1)
				enterrors.GoWrapper(func() {
					done <- p.PlanDesignatedShards(flowCtx, tc.classes, 0, parts("n1", "n2"), nil,
						func() bool { return flowCtx.Err() != nil })
				}, p.log)
				require.Eventually(t, func() bool {
					f.mu.Lock()
					defer f.mu.Unlock()
					return tc.reached(f)
				}, 5*time.Second, time.Millisecond)
				cancel()

				select {
				case plan := <-done:
					assert.Equal(t, 0, plan.Designated())
				case <-time.After(10 * time.Second):
					t.Fatal("planning stayed blocked after the cancel")
				}
				for _, reason := range reasons {
					assert.Zero(t, dedupeFallbackCount(reason)-reasonsBefore[reason], reason)
				}
				assert.Zero(t, dedupeShardOutcomeCount("fallback")-fallbackBefore)
				for _, entry := range hook.AllEntries() {
					assert.NotContains(t, entry.Message, "all-replica backup")
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				assert.Equal(t, tc.wantDeleted, f.deleteCalls, "created checkpoints must still be deleted")
			})
		}
	})
}

func TestPlanDesignatedShardsFanout(t *testing.T) {
	ctx := context.Background()

	wide := []struct {
		name          string
		convergeAfter int
		budget        time.Duration
	}{
		{name: "wide backup plans concurrently"},
		{name: "poll pass fits the budget", convergeAfter: 1, budget: time.Second},
	}
	for _, tc := range wide {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(200, 20*time.Millisecond)
			for _, class := range classes {
				f.convergeAfter[class+"/s1"] = tc.convergeAfter
			}
			c := newTestPlanner(f)

			begin := time.Now()
			plan := c.PlanDesignatedShards(ctx, classes, tc.budget, parts("n1", "n2"), nil, nil)
			elapsed := time.Since(begin)
			t.Logf("planned %d classes in %s", len(classes), elapsed)
			assert.Less(t, elapsed, 3*time.Second)
			assert.Equal(t, len(classes), plan.Designated())
			assert.ElementsMatch(t, classes, f.deleteCalls)
			assert.Greater(t, f.maxInFlight, 1)
			assert.LessOrEqual(t, f.maxInFlight, _DedupeClassConcurrency)
		})
	}

	hung := []struct {
		name           string
		cancelled      bool
		wantDesignated int
	}{
		{name: "hung delete is bounded overall", wantDesignated: 100},
		{name: "hung delete is bounded overall after cancel", cancelled: true},
	}
	for _, tc := range hung {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(100, 0)
			f.deleteHang = true
			c := newTestPlanner(f)
			c.cleanupTimeout = 50 * time.Millisecond

			begin := time.Now()
			cancelled := func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return tc.cancelled && len(f.createCalls) > 0
			}
			plan := c.PlanDesignatedShards(ctx, classes, 0, parts("n1", "n2"), nil, cancelled)
			elapsed := time.Since(begin)
			t.Logf("planned and cleaned %d classes in %s", len(classes), elapsed)
			assert.Less(t, elapsed, time.Second)
			assert.Equal(t, tc.wantDesignated, plan.Designated())
			assert.ElementsMatch(t, classes, f.deleteCalls)
		})
	}
	stopped := []struct {
		name         string
		userCancel   bool
		wantDeadline float64
	}{
		{name: "planning deadline during create fan-out", wantDeadline: 40},
		{name: "user cancel during create fan-out", userCancel: true},
	}
	for _, tc := range stopped {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(40, 0)
			f.createHang = true
			c := newTestPlanner(f)
			planCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			if tc.userCancel {
				planCtx = ctx
			}
			cancelled := func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return tc.userCancel && f.maxInFlight == _DedupeClassConcurrency
			}
			deadlineBefore, rpcBefore := dedupeFallbackCount("planning_deadline"), dedupeFallbackCount("create_rpc_failed")
			fallbackBefore := dedupeShardOutcomeCount("fallback")

			plan := c.PlanDesignatedShards(planCtx, classes, 0, parts("n1", "n2"), nil, cancelled)

			assert.Equal(t, 0, plan.Designated())
			assert.Len(t, f.createCalls, _DedupeClassConcurrency)
			assert.ElementsMatch(t, f.createCalls, f.deleteCalls)
			assert.Equal(t, tc.wantDeadline, dedupeFallbackCount("planning_deadline")-deadlineBefore)
			assert.Equal(t, tc.wantDeadline, dedupeShardOutcomeCount("fallback")-fallbackBefore)
			assert.Zero(t, dedupeFallbackCount("create_rpc_failed")-rpcBefore)
		})
	}
}

func TestPlanDesignatedShardsLogVolume(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name        string
		setup       func(f *fakeCheckpointer, c *Planner, class string)
		planTimeout time.Duration
		cancelOnUse bool
		budget      time.Duration
		wantWarn    string
		wantReason  string
		notReason   string
	}{
		{name: "healthy"},
		{name: "async replication off", setup: func(f *fakeCheckpointer, _ *Planner, class string) { f.asyncDisabled[class] = true }},
		{
			name:     "replica lookup fails",
			setup:    func(f *fakeCheckpointer, _ *Planner, class string) { f.replicasErr[class] = assert.AnError },
			wantWarn: "replica lookup failed",
		},
		{
			name:       "every create fails",
			setup:      func(f *fakeCheckpointer, _ *Planner, class string) { f.createErr[class] = assert.AnError },
			wantWarn:   "checkpoint create failed",
			wantReason: "create_rpc_failed",
		},
		{
			name:       "every status fails",
			setup:      func(f *fakeCheckpointer, _ *Planner, class string) { f.statusErr[class] = assert.AnError },
			wantWarn:   "checkpoint status failed",
			wantReason: "status_failed",
		},
		{
			name: "one replica node lacks every checkpoint",
			setup: func(f *fakeCheckpointer, _ *Planner, class string) {
				f.converge[class+"/s1"] = false
				f.partial[class+"/s1"] = true
			},
			wantWarn:   "on n2 (",
			wantReason: "checkpoint_missing",
		},
		{
			name: "nothing converges",
			setup: func(f *fakeCheckpointer, _ *Planner, class string) {
				f.converge[class+"/s1"] = false
				f.diverge[class+"/s1"] = true
			},
			budget:     50 * time.Millisecond,
			wantWarn:   "did not converge",
			wantReason: "not_converged",
		},
		{
			name:        "deadline during create",
			setup:       func(f *fakeCheckpointer, _ *Planner, _ string) { f.createHang = true },
			planTimeout: 300 * time.Millisecond,
			wantWarn:    "planning deadline hit",
			wantReason:  "planning_deadline",
		},
		{
			name:        "deadline during status",
			setup:       func(f *fakeCheckpointer, _ *Planner, _ string) { f.statusHang = true },
			planTimeout: 300 * time.Millisecond,
			wantWarn:    "planning deadline hit",
			wantReason:  "planning_deadline",
		},
		{
			name:        "user cancel during status",
			setup:       func(f *fakeCheckpointer, _ *Planner, _ string) { f.statusHang = true },
			cancelOnUse: true,
		},
		{
			name: "deadline during poll sleep",
			setup: func(f *fakeCheckpointer, _ *Planner, class string) {
				f.converge[class+"/s1"] = false
				f.diverge[class+"/s1"] = true
			},
			budget:      time.Minute,
			planTimeout: 300 * time.Millisecond,
			wantWarn:    "planning deadline hit",
			wantReason:  "planning_deadline",
			notReason:   "not_converged",
		},
		{
			name: "user cancel during poll sleep",
			setup: func(f *fakeCheckpointer, _ *Planner, class string) {
				f.converge[class+"/s1"] = false
				f.diverge[class+"/s1"] = true
			},
			budget:      time.Minute,
			cancelOnUse: true,
			notReason:   "not_converged",
		},
		{
			name: "hung cleanup",
			setup: func(f *fakeCheckpointer, c *Planner, _ string) {
				f.deleteHang = true
				c.cleanupTimeout = 20 * time.Millisecond
			},
			wantWarn: "delete checkpoints failed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var volumes []int
			for _, n := range []int{20, 2000} {
				f, classes := newWideFakeCheckpointer(n, 0)
				c := newTestPlanner(f)
				logger, hook := test.NewNullLogger()
				c.log = logger
				for _, class := range classes {
					if tc.setup != nil {
						tc.setup(f, c, class)
					}
				}
				planCtx := ctx
				if tc.planTimeout > 0 {
					var cancel context.CancelFunc
					planCtx, cancel = context.WithTimeout(ctx, tc.planTimeout)
					t.Cleanup(cancel)
				}
				cancelled := func() bool {
					f.mu.Lock()
					defer f.mu.Unlock()
					return tc.cancelOnUse && len(f.statusCalls) > 0
				}
				reasonBefore, statusFailedBefore := 0.0, dedupeFallbackCount("status_failed")
				notReasonBefore := 0.0
				if tc.notReason != "" {
					notReasonBefore = dedupeFallbackCount(tc.notReason)
				}
				outcomeBefore := dedupeShardOutcomeCount("designated") + dedupeShardOutcomeCount("fallback")
				if tc.wantReason != "" {
					reasonBefore = dedupeFallbackCount(tc.wantReason)
				}

				plan := c.PlanDesignatedShards(planCtx, classes, tc.budget, parts("n1", "n2"), nil, cancelled)

				var loud []*logrus.Entry
				for _, e := range hook.AllEntries() {
					if e.Level <= logrus.InfoLevel {
						loud = append(loud, e)
					}
				}
				volumes = append(volumes, len(loud))
				assert.LessOrEqual(t, len(loud), 2, "classes=%d: %v", n, loud)
				if tc.wantWarn != "" {
					assert.True(t, slices.ContainsFunc(loud, func(e *logrus.Entry) bool {
						return e.Level == logrus.WarnLevel && strings.Contains(e.Message, tc.wantWarn)
					}), "classes=%d: no warn containing %q in %v", n, tc.wantWarn, loud)
				}
				if tc.wantReason != "" {
					assert.Equal(t, float64(plan.Fallback()), dedupeFallbackCount(tc.wantReason)-reasonBefore, "classes=%d", n)
				}
				if tc.notReason != "" {
					assert.Equal(t, notReasonBefore, dedupeFallbackCount(tc.notReason), "classes=%d", n)
				}
				if tc.cancelOnUse {
					assert.False(t, slices.ContainsFunc(loud, func(e *logrus.Entry) bool { return e.Level <= logrus.WarnLevel }),
						"a user cancel is not a degradation: %v", loud)
					assert.Equal(t, outcomeBefore, dedupeShardOutcomeCount("designated")+dedupeShardOutcomeCount("fallback"),
						"a user cancel records no outcome")
				}
				if tc.wantReason == "planning_deadline" {
					assert.Equal(t, statusFailedBefore, dedupeFallbackCount("status_failed"), "a dead ctx is not a status failure")
				}
			}
			assert.Equal(t, volumes[0], volumes[1], "log volume must not grow with the class count")
		})
	}
}

func TestPlanDesignatedShardsUserCancelRecordsNoOutcome(t *testing.T) {
	statusSeen := func(f *fakeCheckpointer) bool { return len(f.statusCalls) > 0 }
	createSeen := func(f *fakeCheckpointer) bool { return len(f.createCalls) > 0 }
	tests := []struct {
		name     string
		setup    func(f *fakeCheckpointer, class string)
		cancelIf func(f *fakeCheckpointer) bool
	}{
		{name: "cancel during a status pass that converges every shard", cancelIf: statusSeen},
		{
			name:     "cancel during creates that all fail",
			setup:    func(f *fakeCheckpointer, class string) { f.createErr[class] = assert.AnError },
			cancelIf: createSeen,
		},
		{name: "cancel during creates that all succeed", cancelIf: createSeen},
		{
			name:     "cancel during a status pass that fails",
			setup:    func(f *fakeCheckpointer, class string) { f.statusErr[class] = assert.AnError },
			cancelIf: statusSeen,
		},
		{
			name: "cancel during a status pass with missing checkpoints",
			setup: func(f *fakeCheckpointer, class string) {
				f.converge[class+"/s1"] = false
				f.partial[class+"/s1"] = true
			},
			cancelIf: statusSeen,
		},
		{
			name:     "cancel during replica lookups that fail",
			setup:    func(f *fakeCheckpointer, class string) { f.replicasErr[class] = assert.AnError },
			cancelIf: func(f *fakeCheckpointer) bool { return f.replicasCalls > 0 },
		},
		{
			name:     "cancel during async checks of disabled classes",
			setup:    func(f *fakeCheckpointer, class string) { f.asyncDisabled[class] = true },
			cancelIf: func(f *fakeCheckpointer) bool { return f.asyncChecks > 0 },
		},
	}
	reasons := []string{"class_ineligible", "create_rpc_failed", "status_failed", "checkpoint_missing", "not_converged", "planning_deadline"}
	counts := func() []float64 {
		out := []float64{dedupeShardOutcomeCount("designated"), dedupeShardOutcomeCount("fallback")}
		for _, r := range reasons {
			out = append(out, dedupeFallbackCount(r))
		}
		return out
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(4, 0)
			for _, class := range classes {
				if tc.setup != nil {
					tc.setup(f, class)
				}
			}
			c := newTestPlanner(f)
			logger, hook := test.NewNullLogger()
			c.log = logger
			cancelled := func() bool {
				f.mu.Lock()
				defer f.mu.Unlock()
				return tc.cancelIf(f)
			}
			before := counts()

			plan := c.PlanDesignatedShards(context.Background(), classes, 0, parts("n1", "n2"), nil, cancelled)

			assert.Empty(t, plan.Designations)
			assert.Equal(t, before, counts())
			assert.False(t, slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool { return e.Level <= logrus.WarnLevel }),
				"%v", hook.AllEntries())
			assert.True(t, slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool {
				return e.Level == logrus.InfoLevel && e.Message == "replica dedupe: planning cancelled"
			}), "%v", hook.AllEntries())
		})
	}
}

func TestPlanDesignatedShardsDeadlineDuringEligibility(t *testing.T) {
	tests := []struct {
		name         string
		setup        func(f *fakeCheckpointer, classes []string)
		timeout      time.Duration
		wantShards   int
		wantWarn     string
		wantReplicas int
	}{
		{
			name:         "replica lookup killed by the deadline",
			setup:        func(f *fakeCheckpointer, classes []string) { f.replicasHang[classes[2]] = true },
			timeout:      100 * time.Millisecond,
			wantShards:   2,
			wantWarn:     "planning deadline hit, 2 shards fall back, 2 classes unresolved",
			wantReplicas: 3,
		},
		{
			name:         "async check answered by a dead ctx",
			setup:        func(f *fakeCheckpointer, classes []string) { f.asyncHang[classes[2]] = true },
			timeout:      100 * time.Millisecond,
			wantShards:   2,
			wantWarn:     "planning deadline hit, 2 shards fall back, 2 classes unresolved",
			wantReplicas: 2,
		},
		{
			name:     "deadline passed before planning",
			timeout:  -time.Second,
			wantWarn: "planning deadline hit, 0 shards fall back, 4 classes unresolved",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(4, 0)
			if tc.setup != nil {
				tc.setup(f, classes)
			}
			c := newTestPlanner(f)
			logger, hook := test.NewNullLogger()
			c.log = logger
			planCtx, cancel := context.WithTimeout(context.Background(), tc.timeout)
			defer cancel()
			deadlineBefore, ineligibleBefore := dedupeFallbackCount("planning_deadline"), dedupeFallbackCount("class_ineligible")
			fallbackBefore := dedupeShardOutcomeCount("fallback")

			plan := c.PlanDesignatedShards(planCtx, classes, 0, parts("n1", "n2"), nil, nil)

			assert.Empty(t, plan.Designations)
			assert.Equal(t, tc.wantShards, plan.CandidateShards)
			assert.Equal(t, float64(tc.wantShards), dedupeFallbackCount("planning_deadline")-deadlineBefore)
			assert.Equal(t, float64(tc.wantShards), dedupeShardOutcomeCount("fallback")-fallbackBefore)
			assert.Zero(t, dedupeFallbackCount("class_ineligible")-ineligibleBefore)
			assert.Empty(t, f.createCalls)
			assert.Equal(t, tc.wantReplicas, f.replicasCalls)
			assert.True(t, slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool {
				return e.Level == logrus.WarnLevel && strings.Contains(e.Message, tc.wantWarn)
			}), "%v", hook.AllEntries())
			assert.False(t, slices.ContainsFunc(hook.AllEntries(), func(e *logrus.Entry) bool {
				return strings.Contains(e.Message, "replica lookup failed")
			}), "%v", hook.AllEntries())
		})
	}
}

func TestDeleteCheckpointsCleanupBudget(t *testing.T) {
	classCount := _DedupeClassConcurrency + 4
	tests := []struct {
		name      string
		hang      bool
		delay     time.Duration
		wantCalls int
		wantWarn  string
	}{
		{
			name:      "queued classes skip the delete once the budget is spent",
			hang:      true,
			delay:     100 * time.Millisecond,
			wantCalls: _DedupeClassConcurrency,
			wantWarn:  fmt.Sprintf("delete checkpoints failed for %d of %d classes", classCount, classCount),
		},
		{name: "budget not hit deletes every class", wantCalls: classCount},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, classes := newWideFakeCheckpointer(classCount, 0)
			f.deleteHang, f.deleteDelay = tc.hang, tc.delay
			c := newTestPlanner(f)
			c.cleanupTimeout = 20 * time.Millisecond
			logger, hook := test.NewNullLogger()
			c.log = logger
			created := make(map[string][]string, len(classes))
			for _, class := range classes {
				created[class] = []string{"s1"}
			}

			c.deleteCheckpoints(context.Background(), created)

			assert.Len(t, f.deleteCalls, tc.wantCalls)
			warns := slices.DeleteFunc(hook.AllEntries(), func(e *logrus.Entry) bool { return e.Level != logrus.WarnLevel })
			if tc.wantWarn == "" {
				assert.Empty(t, warns)
				return
			}
			require.Len(t, warns, 1)
			assert.Contains(t, warns[0].Message, tc.wantWarn)
			assert.Contains(t, warns[0].Message, context.DeadlineExceeded.Error())
		})
	}
}

func TestDedupeFanoutBudgets(t *testing.T) {
	tests := []struct {
		classes       int
		wantAllowance time.Duration
		wantCleanup   time.Duration
	}{
		{classes: 0, wantAllowance: 0, wantCleanup: 0},
		{classes: 1, wantAllowance: time.Second, wantCleanup: 10 * time.Second},
		{classes: 16, wantAllowance: time.Second, wantCleanup: 10 * time.Second},
		{classes: 17, wantAllowance: 2 * time.Second, wantCleanup: 20 * time.Second},
		{classes: 30_000, wantAllowance: 5 * time.Minute, wantCleanup: 2 * time.Minute},
		{classes: 1_000_000, wantAllowance: 5 * time.Minute, wantCleanup: 2 * time.Minute},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprint(tc.classes), func(t *testing.T) {
			assert.Equal(t, tc.wantAllowance, dedupeFanoutAllowance(tc.classes))
			assert.Equal(t, tc.wantCleanup, dedupeCleanupBudget(tc.classes, _DedupeCleanupTimeout))
		})
	}
}

func TestPlanningWindowFitsCheckpointLifetime(t *testing.T) {
	worst := _DedupeCutoffLead + _MaxDedupeConvergenceBudget + _DedupePlanningSlack + _DedupeMaxFanoutAllowance + _DedupeMaxCleanupBudget
	assert.Less(t, worst, replica.AsyncCheckpointMaxLifetime)
}

func TestNew(t *testing.T) {
	logger, _ := test.NewNullLogger()
	var typedNil *fakeCheckpointer
	cases := []struct {
		name    string
		cfg     Config
		wantErr error
	}{
		{name: "nil checkpointer", cfg: Config{Logger: logger}, wantErr: ErrNilCheckpointer},
		{name: "typed nil checkpointer", cfg: Config{Checkpointer: typedNil, Logger: logger}, wantErr: ErrNilCheckpointer},
		{name: "nil logger", cfg: Config{Checkpointer: newFakeCheckpointer()}, wantErr: ErrNilLogger},
		{name: "defaults", cfg: Config{Checkpointer: newFakeCheckpointer(), Logger: logger}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(tc.cfg)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, p)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, _DedupeCutoffLead, p.cutoffLead)
			assert.Equal(t, _DedupePollInterval, p.pollInterval)
			assert.Equal(t, _DefaultDedupeConvergenceBudget, p.convergenceBudget)
			assert.Equal(t, _DedupePlanningSlack, p.planningSlack)
			assert.Equal(t, _DedupeCleanupTimeout, p.cleanupTimeout)
		})
	}
}

var _ backup.DedupePlanner = (*Planner)(nil)

func TestPlanDefaultBudget(t *testing.T) {
	const fast, slow = 40 * time.Millisecond, 5 * time.Second
	cases := []struct {
		name          string
		requestBudget time.Duration
		configured    time.Duration
		fallback      time.Duration
		wantReads     int
	}{
		{name: "omitted request budget takes the configured default", configured: fast, fallback: slow, wantReads: 1},
		{name: "request budget beats the configured default", requestBudget: fast, configured: slow, fallback: slow},
		{name: "non-positive configured default falls back", configured: 0, fallback: fast, wantReads: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeCheckpointer()
			f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
			f.diverge["C1/s1"] = true
			c := newTestPlanner(f)
			c.convergenceBudget = tc.fallback
			reads := 0
			c.defaultBudget = func() time.Duration {
				reads++
				return tc.configured
			}

			start := time.Now()
			plan := c.PlanDesignatedShards(context.Background(), []string{"C1"}, tc.requestBudget, parts("n1", "n2"), nil, nil)
			assert.Equal(t, 0, plan.Designated())
			assert.Less(t, time.Since(start), 2*time.Second)
			assert.Equal(t, tc.wantReads, reads)
		})
	}

	t.Run("configured default is re-read on every run", func(t *testing.T) {
		f := newFakeCheckpointer()
		f.shardReplicas["C1"] = map[string][]string{"s1": {"n1", "n2"}}
		c := newTestPlanner(f)
		reads := 0
		c.defaultBudget = func() time.Duration {
			reads++
			return fast
		}
		for range 2 {
			c.PlanDesignatedShards(context.Background(), []string{"C1"}, 0, parts("n1", "n2"), nil, nil)
		}
		assert.Equal(t, 2, reads)
	})
}

func TestPlanLogsResolvedBudget(t *testing.T) {
	logger, hook := test.NewNullLogger()
	f := newFakeCheckpointer()
	c := newTestPlanner(f)
	c.log = logger
	c.defaultBudget = func() time.Duration { return 7 * time.Second }

	c.PlanDesignatedShards(context.Background(), []string{"C1"}, 0, parts("n1"), nil, nil)

	entry := hook.LastEntry()
	require.NotNil(t, entry)
	assert.Equal(t, "7s", entry.Data["budget"])
}

func TestDefaultBudgetFitsServerWriteTimeout(t *testing.T) {
	const serverDefaultWriteTimeout = 60 * time.Second
	assert.Equal(t, config.DefaultBackupDedupeConvergenceTimeout, _DefaultDedupeConvergenceBudget)
	assert.Equal(t, config.MaxBackupDedupeConvergenceTimeout, _MaxDedupeConvergenceBudget)
	hardStop := _DedupeCutoffLead + _DefaultDedupeConvergenceBudget + _DedupePlanningSlack + dedupeFanoutAllowance(1)
	assert.Less(t, hardStop, serverDefaultWriteTimeout)
}
