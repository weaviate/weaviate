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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

const ShardNoopProviderNamespace = "shard-noop"

// maxListAttempts bounds the OpenLocalShardNames retry. Its nine waits ramp by
// (attempt+1) * retryBase, and each attempt also waits out DB.GetIndex's own
// backoff, so the default covers about 24 s of a node registering its shards.
const maxListAttempts = 10

// ShardLister provides local shard names for a collection, allowing the
// [ShardNoopProvider] to determine unit ownership based on real shard
// topology without importing the db package. It returns ([]string{}, nil) for a
// collection this node holds no shard of open, such as one whose tenants are all
// COLD, and an error only when it cannot tell.
type ShardLister interface {
	OpenLocalShardNames(collection string) ([]string, error)
}

// ShardNoopProviderPayload is the JSON payload for tasks created with the
// [ShardNoopProvider]. When Collection is set and a [ShardLister] is available,
// the provider uses real shard placement for unit ownership instead of the
// synthetic NodeID-based assignment.
//
// UnitToShard maps unit IDs to shard names, allowing multiple units
// per shard (one per replica). UnitToNode maps unit IDs to the node that
// should process them, providing deterministic ownership when RF > 1 (where
// multiple nodes have the same shard locally). Both maps are required when
// Collection is set.
//
// MaxConcurrency controls how many units are processed in parallel on each
// node. When > 1, processUnits fans out with a [ConcurrencyLimiter] instead
// of sequential iteration. Default 0 = sequential.
type ShardNoopProviderPayload struct {
	FailUnitID        string            `json:"failUnitId,omitempty"`
	Collection        string            `json:"collection,omitempty"`
	UnitToShard       map[string]string `json:"unitToShard,omitempty"`
	UnitToNode        map[string]string `json:"unitToNode,omitempty"`
	SlowUnitID        string            `json:"slowUnitId,omitempty"`
	SlowUnitDelayMs   int               `json:"slowUnitDelayMs,omitempty"`
	ProcessingDelayMs int               `json:"processingDelayMs,omitempty"`
	MaxConcurrency    int               `json:"maxConcurrency,omitempty"`
}

// ShardNoopProvider is a test-only [UnitAwareProvider] used by acceptance tests to exercise
// the unit lifecycle end-to-end. It is registered in configure_api.go behind the
// SHARD_NOOP_PROVIDER_ENABLED env var and exposed via a debug HTTP endpoint
// on port 6060.
//
// On StartTask, it spawns a goroutine that iterates units sequentially, reports 50%
// progress, then completes each one. Set FailUnitID in the payload to make one unit
// fail instead, which triggers the task-level fail-fast behavior.
//
// When a Collection is specified in the payload and a [ShardLister] is provided, the provider
// only claims units whose IDs match local shard names. This validates that unit
// ownership aligns with actual shard placement.
//
// Marker files are written as hidden dot-files inside shard directories (when a collection is
// specified) or under {dataRoot}/.dtm/ (for synthetic units). This avoids writing to /tmp
// and keeps side effects scoped to the Weaviate data directory.
type ShardNoopProvider struct {
	mu       sync.Mutex
	recorder TaskCompletionRecorder
	tasks    []TaskDescriptor
	nodeID   string
	logger   logrus.FieldLogger
	root     *os.Root

	shardLister ShardLister

	// retryBase scales the backoff between OpenLocalShardNames attempts.
	retryBase time.Duration

	completedTasks   map[TaskDescriptor]bool
	completedTasksMu sync.Mutex

	finalizedGroups   map[TaskDescriptor]map[string][]string
	finalizedGroupsMu sync.Mutex
}

// NewShardNoopProvider creates a new [ShardNoopProvider]. Pass nil for shardLister
// when real shard topology is not needed (e.g. unit tests with synthetic unit IDs).
// dataRoot is the Weaviate persistence data path; marker files are written as hidden
// dot-files inside shard directories (collection-aware mode) or under {dataRoot}/.dtm/
// (synthetic mode).
func NewShardNoopProvider(nodeID string, logger logrus.FieldLogger, shardLister ShardLister, dataRoot string) (*ShardNoopProvider, error) {
	root, err := os.OpenRoot(dataRoot)
	if err != nil {
		return nil, fmt.Errorf("open data root: %w", err)
	}
	return &ShardNoopProvider{
		nodeID:          nodeID,
		logger:          logger,
		shardLister:     shardLister,
		retryBase:       500 * time.Millisecond,
		root:            root,
		completedTasks:  make(map[TaskDescriptor]bool),
		finalizedGroups: make(map[TaskDescriptor]map[string][]string),
	}, nil
}

func (p *ShardNoopProvider) SetCompletionRecorder(recorder TaskCompletionRecorder) {
	p.recorder = recorder
}

func (p *ShardNoopProvider) GetLocalTasks() []TaskDescriptor {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]TaskDescriptor{}, p.tasks...)
}

func (p *ShardNoopProvider) CleanupTask(desc TaskDescriptor) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	filtered := p.tasks[:0]
	for _, d := range p.tasks {
		if d != desc {
			filtered = append(filtered, d)
		}
	}
	p.tasks = filtered
	return nil
}

func (p *ShardNoopProvider) addTask(desc TaskDescriptor) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tasks = append(p.tasks, desc)
}

func (p *ShardNoopProvider) StartTask(task *Task) (TaskHandle, error) {
	p.addTask(task.TaskDescriptor)

	handle := &shardNoopTaskHandle{stopCh: make(chan struct{}), doneCh: make(chan struct{})}

	enterrors.GoWrapper(func() {
		defer close(handle.doneCh)
		p.processUnits(task, handle)
	}, p.logger)

	return handle, nil
}

func (p *ShardNoopProvider) recordFinalizedGroup(desc TaskDescriptor, groupID string, localGroupUnitIDs []string) {
	p.finalizedGroupsMu.Lock()
	defer p.finalizedGroupsMu.Unlock()

	if p.finalizedGroups[desc] == nil {
		p.finalizedGroups[desc] = make(map[string][]string)
	}
	p.finalizedGroups[desc][groupID] = append(
		p.finalizedGroups[desc][groupID], localGroupUnitIDs...,
	)
}

func (p *ShardNoopProvider) OnGroupCompleted(task *Task, groupID string, localGroupUnitIDs []string) error {
	p.recordFinalizedGroup(task.TaskDescriptor, groupID, localGroupUnitIDs)

	// Write marker files for each finalized unit.
	var payload ShardNoopProviderPayload
	if len(task.Payload) > 0 {
		_ = json.Unmarshal(task.Payload, &payload)
	}
	for _, uID := range localGroupUnitIDs {
		var dir string
		if payload.Collection != "" {
			shardName := uID
			if payload.UnitToShard != nil {
				if sn, ok := payload.UnitToShard[uID]; ok {
					shardName = sn
				}
			}
			dir = p.shardDir(payload.Collection, shardName)
		} else {
			dir = filepath.Join(p.syntheticMarkerDir(), "dtm-finalize", task.ID)
			if groupID != "" {
				dir = filepath.Join(dir, groupID)
			}
		}
		if err := p.root.MkdirAll(dir, 0o755); err != nil {
			p.logger.WithError(err).Error("shard-noop provider: failed to create marker dir")
			continue
		}
		var markerName string
		if payload.Collection != "" {
			if groupID != "" {
				markerName = fmt.Sprintf(".dtm-finalize--%s--%s--%s", task.ID, groupID, uID)
			} else {
				markerName = fmt.Sprintf(".dtm-finalize--%s--%s", task.ID, uID)
			}
		} else {
			// Synthetic mode: use unit ID as the file name (old layout under dataRoot/.dtm/).
			markerName = uID
		}
		path := filepath.Join(dir, markerName)
		if err := p.root.WriteFile(path, []byte(fmt.Sprintf("finalized by %s", p.nodeID)), 0o644); err != nil {
			p.logger.WithError(err).Error("shard-noop provider: failed to write marker file")
		}
	}

	p.logger.WithField("taskID", task.ID).WithField("groupID", groupID).
		WithField("localGroupUnitIDs", localGroupUnitIDs).
		Info("shard-noop provider: group-completion fired")
	return nil
}

// GetFinalizedUnits returns all finalized unit IDs across all groups for a task.
func (p *ShardNoopProvider) GetFinalizedUnits(desc TaskDescriptor) []string {
	p.finalizedGroupsMu.Lock()
	defer p.finalizedGroupsMu.Unlock()

	var all []string
	for _, groupSUs := range p.finalizedGroups[desc] {
		all = append(all, groupSUs...)
	}
	return all
}

// GetFinalizedGroups returns the per-group finalized unit IDs for a task.
func (p *ShardNoopProvider) GetFinalizedGroups(desc TaskDescriptor) map[string][]string {
	p.finalizedGroupsMu.Lock()
	defer p.finalizedGroupsMu.Unlock()

	result := make(map[string][]string, len(p.finalizedGroups[desc]))
	for g, ids := range p.finalizedGroups[desc] {
		result[g] = append([]string{}, ids...)
	}
	return result
}

// OnSwapRequested is a no-op for ShardNoopProvider — this test
// provider is the canonical NeedsPreparationBarrier=false path (format-only
// shape), so the scheduler never fires this for ShardNoopProvider
// tasks. Implements the interface contract for build cleanliness.
func (p *ShardNoopProvider) OnSwapRequested(_ *Task, _ string, _ []string) error {
	return nil
}

func (p *ShardNoopProvider) OnTaskCompleted(task *Task) error {
	p.completedTasksMu.Lock()
	defer p.completedTasksMu.Unlock()
	p.completedTasks[task.TaskDescriptor] = true

	// Write completion marker file into the collection's index directory (collection-aware)
	// or into {dataRoot}/.dtm/dtm-complete/{taskID}/ (synthetic).
	var payload ShardNoopProviderPayload
	if len(task.Payload) > 0 {
		_ = json.Unmarshal(task.Payload, &payload)
	}
	var dir string
	if payload.Collection != "" {
		dir = p.indexDir(payload.Collection)
	} else {
		dir = filepath.Join(p.syntheticMarkerDir(), "dtm-complete", task.ID)
	}
	if err := p.root.MkdirAll(dir, 0o755); err != nil {
		p.logger.WithError(err).Error("shard-noop provider: failed to create completion marker dir")
	} else {
		var markerName string
		if payload.Collection != "" {
			markerName = fmt.Sprintf(".dtm-complete--%s--%s", task.ID, p.nodeID)
		} else {
			markerName = fmt.Sprintf("done-%s", p.nodeID)
		}
		path := filepath.Join(dir, markerName)
		if err := p.root.WriteFile(path, []byte(fmt.Sprintf("completed by %s, status=%s", p.nodeID, task.Status)), 0o644); err != nil {
			p.logger.WithError(err).Error("shard-noop provider: failed to write completion marker")
		}
	}

	p.logger.WithField("taskID", task.ID).WithField("status", task.Status).
		Info("shard-noop provider: task-completion fired")
	return nil
}

func (p *ShardNoopProvider) IsTaskCompleted(desc TaskDescriptor) bool {
	p.completedTasksMu.Lock()
	defer p.completedTasksMu.Unlock()
	return p.completedTasks[desc]
}

// shardDir returns the path of a shard relative to the data root.
// Follows the Weaviate convention: {lowercase(collection)}/{shardName}.
func (p *ShardNoopProvider) shardDir(collection, shardName string) string {
	return filepath.Join(strings.ToLower(collection), shardName)
}

// indexDir returns the path of a collection's index directory relative to the data root.
func (p *ShardNoopProvider) indexDir(collection string) string {
	return strings.ToLower(collection)
}

// syntheticMarkerDir returns the base directory, relative to the data root,
// for marker files when no collection is specified (synthetic units).
func (p *ShardNoopProvider) syntheticMarkerDir() string {
	return ".dtm"
}

func (p *ShardNoopProvider) processUnits(task *Task, handle *shardNoopTaskHandle) {
	var payload ShardNoopProviderPayload
	if len(task.Payload) > 0 {
		_ = json.Unmarshal(task.Payload, &payload)
	}

	// Build a local shard set when a collection is specified and a ShardLister is available.
	var localShardSet map[string]bool
	if payload.Collection != "" && p.shardLister != nil {
		shardNames, proceed := p.listLocalShards(task.ID, handle, payload.Collection)
		if !proceed {
			return
		}
		localShardSet = make(map[string]bool, len(shardNames))
		for _, name := range shardNames {
			localShardSet[name] = true
		}
	}

	// Determine processing delay (default 100ms).
	processingDelay := time.Duration(payload.ProcessingDelayMs) * time.Millisecond
	if processingDelay == 0 {
		processingDelay = 100 * time.Millisecond
	}

	p.logger.WithField("nodeID", p.nodeID).WithField("taskID", task.ID).
		WithField("unitCount", len(task.Units)).WithField("localShardSet", localShardSet).
		WithField("maxConcurrency", payload.MaxConcurrency).
		Info("shard-noop provider: starting unit processing")

	if payload.MaxConcurrency > 1 {
		p.processUnitsConcurrent(task, handle, payload, localShardSet, processingDelay)
		return
	}

	ctx := context.Background()
	for uID, u := range task.Units {
		select {
		case <-handle.stopCh:
			return
		default:
		}

		if u.Status == UnitStatusCompleted || u.Status == UnitStatusFailed {
			continue
		}

		if !p.shouldProcessUnit(uID, u, payload, localShardSet) {
			continue
		}

		p.processOneUnit(ctx, task, handle, uID, payload, processingDelay)
	}
}

// listLocalShards returns this node's shards of the collection, retrying on an error
// or an empty answer. An error covers the time before this node applies the class
// create. An empty answer covers shards added after the index, such as a new replica,
// a resumed namespace or an activated tenant. After the last attempt an empty answer
// is returned and an error gives up. proceed is false on a give-up or a terminated task.
func (p *ShardNoopProvider) listLocalShards(taskID string, handle *shardNoopTaskHandle,
	collection string,
) (names []string, proceed bool) {
	logger := p.logger.WithField("collection", collection).WithField("taskID", taskID)

	var (
		shardNames []string
		err        error
	)
	for attempt := 0; attempt < maxListAttempts; attempt++ {
		shardNames, err = p.shardLister.OpenLocalShardNames(collection)
		if err == nil && len(shardNames) > 0 {
			return shardNames, true
		}
		if err != nil {
			logger.Warnf("shard-noop provider: waiting for local shards: %v", err)
		} else {
			logger.Warn("shard-noop provider: waiting for local shards: none listed yet")
		}
		// Skipping the wait after the last attempt keeps a stop from discarding its answer.
		if attempt < maxListAttempts-1 && handle.waitOrStop(time.Duration(attempt+1)*p.retryBase) {
			return nil, false
		}
	}
	if err != nil {
		// Nothing here marks a unit terminal.
		logger.Errorf("shard-noop provider: failed to list local shards after retries: %v. This node claims no unit, and the scheduler restarts the task on each poll until the lister answers", err)
		return nil, false
	}
	return shardNames, true
}

func (p *ShardNoopProvider) processUnitsConcurrent(task *Task, handle *shardNoopTaskHandle, payload ShardNoopProviderPayload, localShardSet map[string]bool, processingDelay time.Duration) {
	limiter := NewConcurrencyLimiter(payload.MaxConcurrency)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Cancel context when handle is terminated
	enterrors.GoWrapper(func() {
		select {
		case <-handle.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}, p.logger)

	var wg sync.WaitGroup
	for uID, u := range task.Units {
		if u.Status == UnitStatusCompleted || u.Status == UnitStatusFailed {
			continue
		}

		if !p.shouldProcessUnit(uID, u, payload, localShardSet) {
			continue
		}

		if err := limiter.Acquire(ctx); err != nil {
			return
		}

		wg.Add(1)
		uID := uID // capture loop variable
		enterrors.GoWrapper(func() {
			defer wg.Done()
			defer limiter.Release()

			p.processOneUnit(ctx, task, handle, uID, payload, processingDelay)
		}, p.logger)
	}

	wg.Wait()
}

// shouldProcessUnit checks whether this node should process the given unit.
func (p *ShardNoopProvider) shouldProcessUnit(uID string, u *Unit, payload ShardNoopProviderPayload, localShardSet map[string]bool) bool {
	if localShardSet != nil && payload.UnitToShard != nil {
		shardName, ok := payload.UnitToShard[uID]
		if !ok || !localShardSet[shardName] {
			return false
		}
		if ownerNode, ok := payload.UnitToNode[uID]; ok && ownerNode != p.nodeID {
			return false
		}
		return true
	} else if localShardSet != nil {
		return localShardSet[uID]
	}
	nodeID := u.NodeID
	if nodeID == "" {
		nodeID = p.nodeID
	}
	return nodeID == p.nodeID
}

// processOneUnit handles a single unit's lifecycle (progress, delay, complete/fail).
func (p *ShardNoopProvider) processOneUnit(ctx context.Context, task *Task, handle *shardNoopTaskHandle, uID string, payload ShardNoopProviderPayload, processingDelay time.Duration) {
	p.logger.WithField("uID", uID).WithField("nodeID", p.nodeID).
		Info("shard-noop provider: processing unit")

	p.retryRecorderCall(handle, func() error {
		return p.recorder.UpdateDistributedTaskUnitProgress(
			ctx, task.Namespace, task.ID, task.Version, p.nodeID, uID, 0.5,
		)
	})

	if payload.SlowUnitID == uID && payload.SlowUnitDelayMs > 0 {
		select {
		case <-handle.stopCh:
			return
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(payload.SlowUnitDelayMs) * time.Millisecond):
		}
	}

	select {
	case <-handle.stopCh:
		return
	case <-ctx.Done():
		return
	case <-time.After(processingDelay):
	}

	if payload.FailUnitID == uID {
		p.retryRecorderCall(handle, func() error {
			return p.recorder.RecordDistributedTaskUnitFailure(
				ctx, task.Namespace, task.ID, task.Version, p.nodeID, uID, "dummy failure",
			)
		})
		return
	}

	p.retryRecorderCall(handle, func() error {
		return p.recorder.RecordDistributedTaskUnitCompletion(
			ctx, task.Namespace, task.ID, task.Version, p.nodeID, uID,
		)
	})

	// Write processing marker into the shard directory (collection-aware) or
	// {dataRoot}/.dtm/dtm-process/{taskID}/ (synthetic).
	var dir string
	if payload.Collection != "" {
		shardName := uID
		if payload.UnitToShard != nil {
			if sn, ok := payload.UnitToShard[uID]; ok {
				shardName = sn
			}
		}
		dir = p.shardDir(payload.Collection, shardName)
	} else {
		dir = filepath.Join(p.syntheticMarkerDir(), "dtm-process", task.ID)
	}
	if err := p.root.MkdirAll(dir, 0o755); err != nil {
		p.logger.WithError(err).Error("shard-noop provider: failed to create processing marker dir")
	} else {
		var markerName string
		if payload.Collection != "" {
			markerName = fmt.Sprintf(".dtm-process--%s--%s", task.ID, uID)
		} else {
			markerName = uID
		}
		path := filepath.Join(dir, markerName)
		if err := p.root.WriteFile(path, []byte(fmt.Sprintf("processed by %s", p.nodeID)), 0o644); err != nil {
			p.logger.WithError(err).Error("shard-noop provider: failed to write processing marker")
		}
	}
}

type shardNoopTaskHandle struct {
	once   sync.Once
	stopCh chan struct{}
	doneCh chan struct{}
}

func (h *shardNoopTaskHandle) Terminate() {
	h.once.Do(func() { close(h.stopCh) })
}

// waitOrStop waits d and reports whether the task was terminated first.
func (h *shardNoopTaskHandle) waitOrStop(d time.Duration) (stopped bool) {
	select {
	case <-h.stopCh:
		return true
	case <-time.After(d):
		return false
	}
}

func (h *shardNoopTaskHandle) Done() <-chan struct{} { return h.doneCh }

// retryRecorderCall retries a recorder operation up to 3 times with a 500ms delay between attempts.
// It respects the stop channel and returns early if termination is requested.
func (p *ShardNoopProvider) retryRecorderCall(handle *shardNoopTaskHandle, fn func() error) {
	for attempt := 0; attempt < 3; attempt++ {
		err := fn()
		if err == nil {
			return
		}
		p.logger.WithError(err).WithField("attempt", attempt+1).
			Warn("shard-noop provider: recorder call failed, retrying")
		select {
		case <-handle.stopCh:
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
	p.logger.Error("shard-noop provider: recorder call failed after all retries")
}
