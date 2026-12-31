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

package export

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/export"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/filter"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config"
)

const exportIDMaxLength = 128

var (
	regExpID = regexp.MustCompile(`^[a-z0-9_-]+$`)

	// ErrExportNotFound is returned when no export with the given ID exists.
	ErrExportNotFound = errors.New("export not found")

	// ErrExportAlreadyFinished is returned when trying to cancel an export
	// that has already completed (SUCCESS, FAILED, or CANCELED).
	ErrExportAlreadyFinished = errors.New("export has already finished")

	// ErrExportValidation is returned when the export request fails input
	// validation (invalid ID, unknown backend, non-existent class, etc.).
	ErrExportValidation = errors.New("export validation error")

	// ErrExportAlreadyExists is returned when attempting to create an export
	// with an ID that already has artifacts on the storage backend.
	ErrExportAlreadyExists = errors.New("export already exists")

	// ErrExportAlreadyActive is returned when attempting to start an export
	// while another export is already in progress on a participant node.
	ErrExportAlreadyActive = errors.New("export already active")

	// ErrExportShuttingDown is returned when a new export is rejected because
	// the node is shutting down.
	ErrExportShuttingDown = errors.New("server is shutting down")

	// ErrExportDisabled is returned when the export feature is not enabled.
	ErrExportDisabled = errors.New("export API is disabled; enable it via EXPORT_ENABLED=true or the runtime config")
)

const exportMetadataFile = "export_metadata.json"

// Scheduler manages export operations.
// The node that receives the request acts as coordinator and uses a two-phase
// commit protocol (prepare/commit/abort) across all participant nodes.
type Scheduler struct {
	logger       logrus.FieldLogger
	authorizer   authorization.Authorizer
	rbacConfig   rbacconf.Config
	exportConfig config.Export
	selector     Selector
	backends     BackendProvider
	client       ExportClient
	nodeResolver NodeResolver
	localNode    string
	participant  *Participant
	metrics      *ExportMetrics
	shuttingDown atomic.Bool
}

// NewScheduler creates a new export scheduler.
func NewScheduler(
	authorizer authorization.Authorizer,
	rbacConfig rbacconf.Config,
	exportConfig config.Export,
	selector Selector,
	backends BackendProvider,
	logger logrus.FieldLogger,
	client ExportClient,
	nodeResolver NodeResolver,
	localNode string,
	participant *Participant,
	metrics *ExportMetrics,
) *Scheduler {
	if participant == nil {
		panic("export: scheduler requires a non-nil participant")
	}
	if client == nil {
		panic("export: scheduler requires a non-nil client")
	}
	if nodeResolver == nil {
		panic("export: scheduler requires a non-nil nodeResolver")
	}
	return &Scheduler{
		logger:       logger,
		authorizer:   authorizer,
		rbacConfig:   rbacConfig,
		exportConfig: exportConfig,
		selector:     selector,
		backends:     backends,
		client:       client,
		nodeResolver: nodeResolver,
		localNode:    localNode,
		participant:  participant,
		metrics:      metrics,
	}
}

// StartShutdown marks the scheduler as shutting down so new export requests
// are rejected. Already-running exports are not affected.
func (s *Scheduler) StartShutdown() {
	s.shuttingDown.Store(true)
}

// Export starts a new export operation.
func (s *Scheduler) Export(ctx context.Context, principal *models.Principal, id, backend string, include, exclude []string) (*models.ExportCreateResponse, error) {
	if !s.exportConfig.Enabled.Get() {
		return nil, ErrExportDisabled
	}
	if s.shuttingDown.Load() {
		return nil, ErrExportShuttingDown
	}
	if err := validateExportID(id); err != nil {
		return nil, err
	}
	if backend == "" {
		return nil, fmt.Errorf("%w: backend is required", ErrExportValidation)
	}

	bucket, path, err := validateStorageConfig(s.exportConfig, backend)
	if err != nil {
		return nil, err
	}

	classes, err := s.resolveClasses(ctx, include, exclude)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve classes: %w", ErrExportValidation, err)
	}

	classes = filter.New[string](s.authorizer, s.rbacConfig).Filter(
		ctx,
		principal,
		classes,
		authorization.CREATE,
		func(class string) string {
			return authorization.Backups(class)[0]
		},
	)

	if len(classes) == 0 {
		return nil, fmt.Errorf("%w: no exportable classes", ErrExportValidation)
	}

	// Require async replication for every exported class with RF > 1. The
	// selector also returns false when the class has no local index, so the
	// error below keeps both causes in view.
	var noAsync []string
	for _, class := range classes {
		if !s.selector.IsAsyncReplicationEnabled(ctx, class) {
			noAsync = append(noAsync, class)
		}
	}
	if len(noAsync) > 0 {
		return nil, fmt.Errorf("%w: collections %v are not exportable: export "+
			"requires async replication for every collection with replication "+
			"factor > 1. This usually means async replication is disabled "+
			"cluster-wide — unset ASYNC_REPLICATION_DISABLED (or the equivalent "+
			"runtime override) to re-enable it — but it can also mean the "+
			"collection is not yet known to this node", ErrExportValidation, noAsync)
	}

	backendStore, err := s.backends.BackupBackend(backend, modulecapabilities.BackendUseCaseExport)
	if err != nil {
		return nil, fmt.Errorf("%w: backend %s not available: %w", ErrExportValidation, backend, err)
	}

	if err := backendStore.Initialize(ctx, id, bucket, path); err != nil {
		return nil, fmt.Errorf("%w: initialize backend: %w", ErrExportValidation, err)
	}

	if err := checkIfExportExists(ctx, backendStore, id, bucket, path, s.localNode); err != nil {
		return nil, err
	}

	now := strfmt.DateTime(time.Now().UTC())
	homePath := backendStore.HomeDir(id, bucket, path)

	s.logger.WithField("action", "export").
		WithField("export_id", id).
		WithField("classes", classes).
		WithField("class_count", len(classes)).
		Info("starting export")

	status := &models.ExportStatusResponse{
		ID:        id,
		Backend:   backend,
		Status:    string(export.Transferring),
		StartedAt: now,
		Classes:   classes,
	}

	if err := s.startExport(ctx, backendStore, id, status, classes, bucket, path); err != nil {
		return nil, err
	}

	return &models.ExportCreateResponse{
		ID:        id,
		Backend:   backend,
		Path:      homePath,
		Status:    string(export.Started),
		StartedAt: now,
		Classes:   classes,
	}, nil
}

// Status retrieves the status of an export.
// Assembles status from metadata's NodeAssignments + per-node status files.
func (s *Scheduler) Status(ctx context.Context, principal *models.Principal, backend, id string) (*models.ExportStatusResponse, error) {
	if !s.exportConfig.Enabled.Get() {
		return nil, ErrExportDisabled
	}
	if err := validateExportID(id); err != nil {
		return nil, err
	}
	bucket, path, err := validateStorageConfig(s.exportConfig, backend)
	if err != nil {
		return nil, err
	}
	backendStore, err := s.backends.BackupBackend(backend, modulecapabilities.BackendUseCaseExport)
	if err != nil {
		return nil, fmt.Errorf("%w: backend %s not available: %w", ErrExportValidation, backend, err)
	}

	if err := backendStore.Initialize(ctx, id, bucket, path); err != nil {
		return nil, fmt.Errorf("%w: initialize backend: %w", ErrExportValidation, err)
	}

	// Metadata is always written before the export starts.
	meta, err := getExportMetadata(ctx, backendStore, id, bucket, path)
	if err != nil {
		if errors.As(err, &backup.ErrNotFound{}) {
			return nil, ErrExportNotFound
		}
		return nil, fmt.Errorf("get export metadata: %w", err)
	}

	// Authorize using metadata classes.
	if err := s.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Backups(meta.Classes...)...); err != nil {
		return nil, fmt.Errorf("authorization failed: %w", err)
	}

	// Terminal metadata — return directly.
	switch meta.Status {
	case export.Success, export.Failed, export.Canceled:
		return s.statusFromMetadata(backendStore, id, bucket, path, meta)
	default:
	}

	assembled, _, err := s.assembleStatusFromMetadata(ctx, backendStore, id, bucket, path, meta)
	if err != nil {
		return nil, err
	}
	// Promote: if all nodes reached a terminal state, persist the final
	// metadata so future Status() calls (and Cancel()) see it directly
	// without re-assembling from per-node files.
	// NOTE: this may race with Participant.tryPromoteMetadata, which also stores the
	// outcome. Status can take a node for dead that then succeeds, and the later
	// write wins, unless a cancel was stored first.
	switch export.Status(assembled.Status) {
	case export.Success, export.Failed:
		promotedMeta := &ExportMetadata{
			ID:              meta.ID,
			Backend:         meta.Backend,
			StartedAt:       meta.StartedAt,
			CompletedAt:     time.Time(assembled.CompletedAt),
			Status:          export.Status(assembled.Status),
			Classes:         meta.Classes,
			NodeAssignments: meta.NodeAssignments,
			Error:           assembled.Error,
			ShardStatus:     assembled.ShardStatus,
		}
		stored, writeErr := writeExportOutcome(backendStore, id, bucket, path, promotedMeta, s.logger)
		if writeErr != nil {
			s.logger.WithField("action", "export_status").
				WithField("export_id", id).
				Warnf("failed to promote assembled status to metadata: %v", writeErr)
		} else if stored.Status == export.Canceled {
			// Another create with this ID can have replaced the metadata authorized above.
			if err := s.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Backups(stored.Classes...)...); err != nil {
				return nil, fmt.Errorf("authorization failed: %w", err)
			}
			return s.statusFromMetadata(backendStore, id, bucket, path, stored)
		}
	default:
	}
	return assembled, nil
}

// Cancel cancels a running export.
// Returns ErrExportNotFound if the export does not exist,
// or ErrExportAlreadyFinished if it has already completed.
//
// Note: Cancel does not remove artifacts (Parquet files, status files,
// metadata) already written to the backend. This is intentional — partial data
// is kept so operators can inspect what was exported before the cancellation
// and to avoid the complexity of distributed garbage collection across
// storage backends. The same applies to failed exports.
func (s *Scheduler) Cancel(ctx context.Context, principal *models.Principal, backend, id string) error {
	if !s.exportConfig.Enabled.Get() {
		return ErrExportDisabled
	}
	if err := validateExportID(id); err != nil {
		return err
	}
	bucket, path, err := validateStorageConfig(s.exportConfig, backend)
	if err != nil {
		return err
	}
	backendStore, err := s.backends.BackupBackend(backend, modulecapabilities.BackendUseCaseExport)
	if err != nil {
		return fmt.Errorf("%w: backend %s not available: %w", ErrExportValidation, backend, err)
	}

	if err := backendStore.Initialize(ctx, id, bucket, path); err != nil {
		return fmt.Errorf("%w: initialize backend: %w", ErrExportValidation, err)
	}

	// Metadata is always written before the export starts.
	meta, err := getExportMetadata(ctx, backendStore, id, bucket, path)
	if err != nil {
		if errors.As(err, &backup.ErrNotFound{}) {
			return ErrExportNotFound
		}
		return fmt.Errorf("get export metadata: %w", err)
	}

	if err := s.authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.Backups(meta.Classes...)...); err != nil {
		return fmt.Errorf("authorization failed: %w", err)
	}

	// Build node info from metadata for abort. Metadata of an older release has no
	// AttemptID, so the abort then stops whichever attempt runs the export.
	nodes := make([]exportNodeInfo, 0, len(meta.NodeAssignments))
	for nodeName := range meta.NodeAssignments {
		ni := exportNodeInfo{
			req: &ExportRequest{ID: id, NodeName: nodeName, AttemptID: meta.AttemptID},
		}
		if nodeName != s.localNode {
			host, ok := s.nodeResolver.NodeHostname(nodeName)
			if ok {
				ni.host = host
			}
		}
		nodes = append(nodes, ni)
	}
	// If terminal metadata already exists, the export is done.
	switch meta.Status {
	case export.Canceled:
		// The cancel that stored this may not have reached every node. Without an
		// AttemptID, the abort could stop another export with this ID.
		if meta.AttemptID != "" {
			if err := s.abortAll(id, nodes); err != nil {
				s.logger.WithField("action", "export_cancel").
					WithField("export_id", id).
					Errorf("best-effort abort encountered errors: %v", err)
			}
		}
		return ErrExportAlreadyFinished
	case export.Success, export.Failed:
		return ErrExportAlreadyFinished
	default:
	}

	assembled, allTerminal, assembleErr := s.assembleStatusFromMetadata(ctx, backendStore, id, bucket, path, meta)
	if assembleErr == nil {
		switch export.Status(assembled.Status) {
		case export.Success:
			return ErrExportAlreadyFinished
		case export.Failed:
			// The assembled FAILED status may come from liveness checks
			// (node unreachable / not running) rather than actual completion.
			// If all nodes genuinely reported a terminal status, the export
			// is already done — do not overwrite FAILED with CANCELED.
			if allTerminal {
				return ErrExportAlreadyFinished
			}
			// Some nodes may still be running — proceed with best-effort
			// aborts so they get a cancellation signal.
		case export.Started, export.Transferring, export.Canceled:
		}
	}

	cancelMeta := &ExportMetadata{
		ID:              id,
		Backend:         backend,
		Status:          export.Canceled,
		Error:           "export was canceled",
		Classes:         meta.Classes,
		NodeAssignments: meta.NodeAssignments,
		StartedAt:       meta.StartedAt,
		CompletedAt:     time.Now().UTC(),
		AttemptID:       meta.AttemptID,
	}
	// writeExportOutcome relies on CANCELED being stored before any node stops. If
	// this write fails, the nodes are stopped all the same.
	writeErr := writeExportMetadata(backendStore, id, bucket, path, cancelMeta, s.logger)

	if abortErr := s.abortAll(id, nodes); abortErr != nil {
		s.logger.WithField("action", "export_cancel").
			WithField("export_id", id).
			Errorf("best-effort abort encountered errors: %v", abortErr)
		cancelMeta.Error = fmt.Sprintf("export was canceled but some nodes could not be reached: %v", abortErr)
	}
	// An outcome that was checked before the first write can have replaced CANCELED.
	if err := writeExportMetadata(backendStore, id, bucket, path, cancelMeta, s.logger); err != nil {
		s.logger.WithField("action", "export_cancel").
			WithField("export_id", id).
			Warnf("failed to store canceled metadata after stopping the nodes: %v", err)
	} else {
		writeErr = nil
	}
	if writeErr != nil {
		s.logger.WithField("action", "export_cancel").
			WithField("export_id", id).
			Errorf("failed to persist canceled metadata: %v", writeErr)
		return fmt.Errorf("export canceled but failed to persist status: %w", writeErr)
	}
	return nil
}

// statusFromMetadata builds an ExportStatusResponse from an ExportMetadata record.
// Used for terminal states (promoted metadata).
func (s *Scheduler) statusFromMetadata(backend modulecapabilities.BackupBackend, id, bucket, path string, meta *ExportMetadata) (*models.ExportStatusResponse, error) {
	es := &models.ExportStatusResponse{
		ID:          meta.ID,
		Backend:     meta.Backend,
		Path:        backend.HomeDir(id, bucket, path),
		Status:      string(meta.Status),
		StartedAt:   strfmt.DateTime(meta.StartedAt),
		Classes:     meta.Classes,
		Error:       meta.Error,
		ShardStatus: meta.ShardStatus,
	}

	if !meta.CompletedAt.IsZero() {
		es.CompletedAt = strfmt.DateTime(meta.CompletedAt)
		es.TookInMs = meta.CompletedAt.Sub(meta.StartedAt).Milliseconds()
	}

	return es, nil
}

// assembleNodeStatuses computes the overall export status from already-resolved
// per-node statuses. It does NOT perform liveness checks — the caller is
// responsible for enriching nodeStatuses beforehand (e.g. overriding
// non-terminal nodes to Failed when unreachable).
func assembleNodeStatuses(
	meta *ExportMetadata,
	homePath string,
	nodeStatuses map[string]*NodeStatus,
) (*models.ExportStatusResponse, bool) {
	status := &models.ExportStatusResponse{
		ID:          meta.ID,
		Backend:     meta.Backend,
		Path:        homePath,
		Status:      string(export.Transferring),
		StartedAt:   strfmt.DateTime(meta.StartedAt),
		Classes:     meta.Classes,
		ShardStatus: make(map[string]map[string]models.ShardProgress),
	}

	allSuccess := true
	anyFailed := false
	allTerminal := true
	var lastCompleted time.Time

	for nodeName, nodeStatus := range nodeStatuses {
		if nodeStatus.CompletedAt.After(lastCompleted) {
			lastCompleted = nodeStatus.CompletedAt
		}

		effectiveShardStatus := export.ShardTransferring
		switch nodeStatus.Status {
		case export.Success:
			effectiveShardStatus = export.ShardSuccess
		case export.Failed:
			effectiveShardStatus = export.ShardFailed
			anyFailed = true
			allSuccess = false
			if status.Error == "" {
				status.Error = fmt.Sprintf("node %s failed: %s", nodeName, nodeStatus.Error)
			}
		default:
			allTerminal = false
			allSuccess = false
		}

		for className, shards := range meta.NodeAssignments[nodeName] {
			if status.ShardStatus[className] == nil {
				status.ShardStatus[className] = make(map[string]models.ShardProgress)
			}
			for _, shardName := range shards {
				sp := nodeStatus.ShardProgress[className][shardName]
				if sp == nil {
					sp = &ShardProgress{Status: effectiveShardStatus}
				} else if sp.Status != export.ShardSuccess && sp.Status != export.ShardFailed && sp.Status != export.ShardSkipped {
					sp.Status = effectiveShardStatus
				}
				status.ShardStatus[className][shardName] = models.ShardProgress{
					Status:          string(sp.Status),
					ObjectsExported: sp.ObjectsExported,
					Error:           sp.Error,
					SkipReason:      sp.SkipReason,
				}
			}
		}
	}

	if anyFailed {
		status.Status = string(export.Failed)
	} else if allSuccess {
		status.Status = string(export.Success)
	}

	if !lastCompleted.IsZero() && (allSuccess || anyFailed) {
		status.CompletedAt = strfmt.DateTime(lastCompleted)
		status.TookInMs = lastCompleted.Sub(meta.StartedAt).Milliseconds()
	}

	return status, allTerminal
}

// assembleStatusFromMetadata reads per-node status files from the configured
// backup backend and assembles overall status using the metadata's
// NodeAssignments. The returned allTerminal flag is true when every node has
// written a status file with a terminal status (Success or Failed),
// distinguishing genuine completions from liveness-inferred failures.
func (s *Scheduler) assembleStatusFromMetadata(
	ctx context.Context,
	backend modulecapabilities.BackupBackend,
	id, bucket, path string,
	meta *ExportMetadata,
) (_ *models.ExportStatusResponse, allTerminal bool, _ error) {
	homePath := backend.HomeDir(id, bucket, path)

	// Read per-node statuses and apply liveness overrides for non-terminal nodes.
	// The status file is read up to twice per node. The export goroutine writes
	// the terminal status and then clears its activeExport flag. An IsRunning
	// check that lands between those two events sees "not running" while the
	// status file still shows Transferring/Started. A single re-read is
	// sufficient because stopWriter blocks until the write completes before
	// clearAndRelease clears activeExport, so the file is guaranteed to be on
	// disk when IsRunning returns false.
	const maxStatusReads = 2
	nodeStatuses := make(map[string]*NodeStatus, len(meta.NodeAssignments))
	for nodeName := range meta.NodeAssignments {
		var nodeStatus *NodeStatus
		for attempt := range maxStatusReads {
			ns, err := readNodeStatus(ctx, backend, id, bucket, path, nodeName)
			if err != nil {
				if !errors.As(err, &backup.ErrNotFound{}) {
					return nil, false, fmt.Errorf("get status for node %s: %w", nodeName, err)
				}
				ns = &NodeStatus{
					NodeName:      nodeName,
					Status:        export.Transferring,
					ShardProgress: make(map[string]map[string]*ShardProgress),
				}
			}

			// For non-terminal nodes, verify liveness and override to Failed if unreachable.
			switch ns.Status {
			case export.Success, export.Failed:
				// Terminal — no liveness check needed.
				nodeStatus = ns
			default:
				host, alive := s.nodeResolver.NodeHostname(nodeName)
				if !alive {
					ns.Status = export.Failed
					if ns.Error == "" {
						ns.Error = fmt.Sprintf("node %s is no longer part of the cluster", nodeName)
					}
					nodeStatus = ns
				} else {
					running, runErr := s.client.IsRunning(ctx, host, id)
					if runErr != nil || !running {
						if attempt < maxStatusReads-1 {
							// Re-read the status file — the goroutine may
							// have written the terminal status by now.
							continue
						}
						ns.Status = export.Failed
						if ns.Error == "" {
							ns.Error = fmt.Sprintf("node %s is no longer running export %s", nodeName, id)
						}
					}
					nodeStatus = ns
				}
			}
			break
		}

		nodeStatuses[nodeName] = nodeStatus
	}

	status, allTerminal := assembleNodeStatuses(meta, homePath, nodeStatuses)
	return status, allTerminal, nil
}

// startExport orchestrates export across multiple nodes using a two-phase commit protocol:
//  1. Prepare all nodes (reserve the export slot).
//  2. If all prepared successfully, commit all (start the export).
//  3. If any prepare fails, abort all previously prepared nodes.
func (s *Scheduler) startExport(ctx context.Context, backend modulecapabilities.BackupBackend, exportID string, status *models.ExportStatusResponse, classes []string, bucket, path string) error {
	coordinationStart := time.Now()
	defer func() {
		s.metrics.CoordinationDuration.Observe(time.Since(coordinationStart).Seconds())
	}()

	// Bound the entire 2PC-like flow (Prepare all + metadata write + Commit all) so the
	// coordinator doesn't hang indefinitely if a participant is unreachable.
	// The budget is 2× the participant reservation timeout: one window for
	// Prepare (which now includes snapshotting) and one for Commit. Each
	// participant still has its own abort timer, so this is a belt-and-
	// suspenders safeguard for the HTTP request path.
	ctx, cancel := context.WithTimeout(ctx, 2*reservationTimeout)
	defer cancel()

	// Build node assignments: node → className → []shardName
	nodeAssignments := make(map[string]map[string][]string)

	for _, className := range classes {
		ownership, err := s.selector.ShardOwnership(ctx, className)
		if err != nil {
			return fmt.Errorf("failed to get shard ownership for class %s: %w", className, err)
		}

		for node, shards := range ownership {
			if nodeAssignments[node] == nil {
				nodeAssignments[node] = make(map[string][]string)
			}
			nodeAssignments[node][className] = shards
		}
	}

	// Build per-node requests and resolve hostnames.
	allNodeNames := make([]string, 0, len(nodeAssignments))
	for node := range nodeAssignments {
		allNodeNames = append(allNodeNames, node)
	}

	attemptID := uuid.NewString()
	nodes := make([]exportNodeInfo, 0, len(nodeAssignments))
	for node, classShards := range nodeAssignments {
		var siblings []string
		for _, n := range allNodeNames {
			if n != node {
				siblings = append(siblings, n)
			}
		}
		ni := exportNodeInfo{
			req: &ExportRequest{
				ID:              exportID,
				Backend:         status.Backend,
				Classes:         classes,
				Shards:          classShards,
				Bucket:          bucket,
				Path:            path,
				NodeName:        node,
				SiblingNodes:    siblings,
				AttemptID:       attemptID,
				StartedAt:       time.Time(status.StartedAt),
				NodeAssignments: nodeAssignments,
			},
		}
		if node != s.localNode {
			host, ok := s.nodeResolver.NodeHostname(node)
			if !ok {
				return fmt.Errorf("failed to resolve hostname for node %s", node)
			}
			ni.host = host
		}
		nodes = append(nodes, ni)
	}

	// Phase 1: Prepare all nodes concurrently.
	prepareStart := time.Now()
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(s.logger, ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0) * 2)
	for _, ni := range nodes {
		eg.Go(func() error {
			if err := s.prepareNode(egCtx, ni); err != nil {
				return fmt.Errorf("prepare node %s: %w", ni.req.NodeName, err)
			}
			return nil
		}, ni.req.NodeName)
	}
	if err := eg.Wait(); err != nil {
		// nothing has been written to backend yet
		s.abortAll(exportID, nodes)
		return err
	}
	s.logger.WithField("action", "export").
		WithField("export_id", exportID).
		WithField("duration_ms", time.Since(prepareStart).Milliseconds()).
		WithField("nodes", len(nodes)).
		Info("prepare phase completed")

	// Write initial metadata to the backend after all nodes are prepared.
	initialMeta := &ExportMetadata{
		ID:              exportID,
		Backend:         status.Backend,
		StartedAt:       time.Time(status.StartedAt),
		Status:          export.Started,
		Classes:         classes,
		NodeAssignments: nodeAssignments,
		AttemptID:       attemptID,
	}
	if err := writeExportMetadata(backend, exportID, bucket, path, initialMeta, s.logger); err != nil {
		s.abortAll(exportID, nodes)
		return fmt.Errorf("failed to write export metadata: %w", err)
	}

	// Phase 2: Commit all nodes concurrently.
	commitStart := time.Now()
	eg, egCtx = enterrors.NewErrorGroupWithContextWrapper(s.logger, ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0) * 2)
	for _, ni := range nodes {
		eg.Go(func() error {
			if err := s.commitNode(egCtx, ni, exportID); err != nil {
				return fmt.Errorf("commit node %s: %w", ni.req.NodeName, err)
			}
			return nil
		}, ni.req.NodeName)
	}
	if err := eg.Wait(); err != nil {
		s.abortAll(exportID, nodes)
		initialMeta.Status = export.Failed
		initialMeta.Error = err.Error()
		initialMeta.CompletedAt = time.Now().UTC()
		if _, writeErr := writeExportOutcome(backend, exportID, bucket, path, initialMeta, s.logger); writeErr != nil {
			s.logger.WithField("action", "export_commit").
				WithField("export_id", exportID).
				Errorf("failed to persist failure metadata: %v", writeErr)
			return fmt.Errorf("%w (follow-up: failed to persist failure metadata: %w)", err, writeErr)
		}
		return err
	}

	s.logger.WithField("action", "export").
		WithField("export_id", exportID).
		WithField("nodes", len(nodes)).
		WithField("prepare_ms", time.Since(prepareStart).Milliseconds()).
		WithField("commit_ms", time.Since(commitStart).Milliseconds()).
		Info("multi-node export committed on all nodes")

	return nil
}

func (s *Scheduler) prepareNode(ctx context.Context, ni exportNodeInfo) error {
	if ni.host == "" {
		return s.participant.Prepare(ctx, ni.req)
	}
	return s.client.Prepare(ctx, ni.host, ni.req)
}

func (s *Scheduler) commitNode(ctx context.Context, ni exportNodeInfo, exportID string) error {
	if ni.host == "" {
		return s.participant.Commit(ctx, exportID, ni.req.AttemptID)
	}
	return s.client.Commit(ctx, ni.host, exportID, ni.req.AttemptID)
}

// abortAll sends best-effort abort requests to every node in the list.
// It uses a fresh context so abort requests reach participants even when the
// original request context has been canceled (e.g. client disconnect).
// Remote aborts are retried up to 3 times on error.
func (s *Scheduler) abortAll(exportID string, nodes []exportNodeInfo) error {
	var remoteNodes []exportNodeInfo
	for _, ni := range nodes {
		if ni.req.NodeName == s.localNode {
			s.participant.Abort(exportID, ni.req.AttemptID)
			continue
		}
		remoteNodes = append(remoteNodes, ni)
	}
	return abortRemoteNodes(s.client, s.logger, exportID, remoteNodes)
}

// abortRemoteNodes sends best-effort abort requests to remote nodes with
// retries. It uses a fresh context so requests succeed even when the original
// context has been canceled.
func abortRemoteNodes(client ExportClient, logger logrus.FieldLogger, exportID string, nodes []exportNodeInfo) error {
	const maxRetries = 3
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var returnErr error
	for _, ni := range nodes {
		if ni.host == "" {
			logger.WithField("action", "export_abort").
				WithField("export_id", exportID).
				WithField("node", ni.req.NodeName).
				Warn("skipping abort: cannot resolve host for remote node")
			continue
		}
		var nodeErr error
		for attempt := range maxRetries {
			attemptErr := client.Abort(ctx, ni.host, exportID, ni.req.AttemptID)
			if attemptErr == nil {
				nodeErr = nil
				break
			}
			logger.WithField("action", "export_abort").
				WithField("export_id", exportID).
				WithField("node", ni.req.NodeName).
				WithField("attempt", attempt+1).
				Errorf("abort failed: %v", attemptErr)
			nodeErr = fmt.Errorf("attempt %d: %w: %w", attempt+1, attemptErr, nodeErr)
			if attempt < maxRetries-1 {
				time.Sleep(500 * time.Millisecond)
			}
		}
		if nodeErr != nil {
			returnErr = fmt.Errorf("node %s: %w: %w", ni.req.NodeName, nodeErr, returnErr)
		}
	}
	return returnErr
}

// writeExportOutcome stores how an export ended, unless a cancel was stored first,
// and returns the metadata that is then stored. Cancel stores CANCELED before it
// stops any node, so the FAILED status of a node it stopped cannot replace it.
// An outcome checked just before the cancel can still replace it, where its write
// lands after Cancel's second one.
func writeExportOutcome(
	backend modulecapabilities.BackupBackend,
	exportID, bucket, path string,
	outcome *ExportMetadata,
	logger logrus.FieldLogger,
) (*ExportMetadata, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stored, err := getExportMetadata(ctx, backend, exportID, bucket, path)
	if err != nil {
		return nil, fmt.Errorf("check whether the export was canceled: %w", err)
	}
	if stored.Status == export.Canceled {
		return stored, nil
	}
	stored = outcome
	err = retryMetadataWrite(exportID, logger, func(ctx context.Context, attempt int) error {
		if attempt > 0 {
			// A cancel can be stored between two attempts. A file that two colliding
			// writes left unreadable is replaced.
			current, err := getExportMetadata(ctx, backend, exportID, bucket, path)
			if err == nil && current.Status == export.Canceled {
				stored = current
				return nil
			}
		}
		return writeExportMetadataOnce(ctx, backend, exportID, bucket, path, outcome)
	})
	if err != nil {
		return nil, err
	}
	return stored, nil
}

// writeExportMetadata writes the given ExportMetadata to the storage backend
// with retries. It uses a fresh context with a timeout so the write succeeds
// even if the original context was canceled.
func writeExportMetadata(
	backend modulecapabilities.BackupBackend,
	exportID, bucket, path string,
	metadata *ExportMetadata,
	logger logrus.FieldLogger,
) error {
	return retryMetadataWrite(exportID, logger, func(ctx context.Context, _ int) error {
		return writeExportMetadataOnce(ctx, backend, exportID, bucket, path, metadata)
	})
}

func writeExportMetadataOnce(
	ctx context.Context,
	backend modulecapabilities.BackupBackend,
	exportID, bucket, path string,
	metadata *ExportMetadata,
) error {
	// Ensure CompletedAt is always set for terminal metadata so the file
	// has a meaningful timestamp even when no node reported a completion
	// time (e.g. all nodes crashed or the export was canceled/shut down).
	if metadata.CompletedAt.IsZero() {
		switch metadata.Status {
		case export.Success, export.Failed, export.Canceled:
			metadata.CompletedAt = time.Now().UTC()
		case export.Started, export.Transferring:
			// Non-terminal — no CompletedAt needed.
		}
	}

	data, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal metadata: %w", err)
	}
	_, err = backend.Write(ctx, exportID, exportMetadataFile, bucket, path, newBytesReadCloser(data))
	return err
}

// retryMetadataWrite runs write until it succeeds, up to three times.
func retryMetadataWrite(exportID string, logger logrus.FieldLogger, write func(ctx context.Context, attempt int) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const maxRetries = 3
	var err error
	for attempt := range maxRetries {
		if err = write(ctx, attempt); err == nil {
			return nil
		}
		if attempt < maxRetries-1 {
			logger.WithField("action", "export_write_metadata").
				WithField("export_id", exportID).
				Warnf("metadata write attempt %d failed, retrying: %v", attempt+1, err)
			select {
			case <-ctx.Done():
				return fmt.Errorf("write metadata aborted after %d attempts: %w", attempt+1, ctx.Err())
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
	return fmt.Errorf("write metadata after %d attempts: %w", maxRetries, err)
}

// nodeStatusKey names a node's status file within the export's folder.
func nodeStatusKey(nodeName string) string {
	return fmt.Sprintf("node_%s_status.json", nodeName)
}

// readNodeStatus reads and unmarshals a node's status file from the storage backend.
func readNodeStatus(ctx context.Context, backend modulecapabilities.BackupBackend, exportID, bucket, path, nodeName string) (*NodeStatus, error) {
	data, err := backend.GetObject(ctx, exportID, nodeStatusKey(nodeName), bucket, path)
	if err != nil {
		return nil, fmt.Errorf("get node status: %w", err)
	}

	var status NodeStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return nil, fmt.Errorf("unmarshal node status: %w", err)
	}

	return &status, nil
}

// checkIfExportExists refuses an export ID whose folder in the backend already
// holds the metadata file or nodeName's status file, whatever their content. On a
// filesystem that the nodes do not share, only the export's coordinator has the
// metadata file. An ID stays used after a cancellation or a failure too, since a
// second run would mix its files with those of the first.
func checkIfExportExists(ctx context.Context, backend modulecapabilities.BackupBackend, exportID, bucket, path, nodeName string) error {
	home := backend.HomeDir(exportID, bucket, path)

	for _, key := range []string{exportMetadataFile, nodeStatusKey(nodeName)} {
		_, err := backend.GetObject(ctx, exportID, key, bucket, path)
		if err == nil {
			return fmt.Errorf("%w: export %q already exists at %q", ErrExportAlreadyExists, exportID, home)
		}
		if !errors.As(err, &backup.ErrNotFound{}) {
			return fmt.Errorf("check existing export: read %s: %w", key, err)
		}
	}

	return nil
}

// getExportMetadata retrieves export metadata from the backend
func getExportMetadata(ctx context.Context, backend modulecapabilities.BackupBackend, exportID, bucket, path string) (*ExportMetadata, error) {
	data, err := backend.GetObject(ctx, exportID, exportMetadataFile, bucket, path)
	if err != nil {
		return nil, fmt.Errorf("get metadata: %w", err)
	}

	var meta ExportMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, fmt.Errorf("unmarshal metadata: %w", err)
	}

	return &meta, nil
}

func validateExportID(id string) error {
	if len(id) > exportIDMaxLength {
		return fmt.Errorf("%w: export id too long: %d characters, max %d", ErrExportValidation, len(id), exportIDMaxLength)
	}
	if !regExpID.MatchString(id) {
		return fmt.Errorf("%w: invalid export id: '%v' allowed characters are lowercase, 0-9, _, -", ErrExportValidation, id)
	}
	return nil
}

// requiresBucket returns true for backends that need an explicit bucket
// to avoid silently falling back to the backup module's default bucket.
func requiresBucket(backend string) bool {
	switch backend {
	case "s3", "gcs", "azure":
		return true
	default:
		return false
	}
}

// validateStorageConfig returns the configured bucket and path, and refuses a
// bucket-backed backend without a configured bucket. The path may be empty,
// because the export clients do not fall back to the backup path.
func validateStorageConfig(cfg config.Export, backend string) (bucket, path string, err error) {
	bucket = cfg.DefaultBucket.Get()
	path = cfg.DefaultPath.Get()
	if bucket == "" && requiresBucket(backend) {
		return "", "", fmt.Errorf("%w: EXPORT_DEFAULT_BUCKET is required for backend %q", ErrExportValidation, backend)
	}
	return bucket, path, nil
}

// resolveClasses determines which classes to export.
// It silently ignores non-existent classes in include/exclude lists to avoid
// leaking class existence information before authorization.
func (s *Scheduler) resolveClasses(ctx context.Context, include, exclude []string) ([]string, error) {
	allClasses := s.selector.ListClasses(ctx)

	if len(include) > 0 && len(exclude) > 0 {
		return nil, fmt.Errorf("cannot specify both 'include' and 'exclude'")
	}

	classMap := make(map[string]bool, len(allClasses))
	for _, class := range allClasses {
		classMap[class] = true
	}

	if len(include) > 0 {
		result := make([]string, 0, len(include))
		for _, class := range include {
			if classMap[class] {
				result = append(result, class)
			}
		}
		return result, nil
	}

	if len(exclude) > 0 {
		excludeMap := make(map[string]bool, len(exclude))
		for _, class := range exclude {
			excludeMap[class] = true
		}

		result := make([]string, 0, len(allClasses))
		for _, class := range allClasses {
			if !excludeMap[class] {
				result = append(result, class)
			}
		}
		return result, nil
	}

	return allClasses, nil
}
