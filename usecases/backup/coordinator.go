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

package backup

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// Op is the kind of a backup operation
type Op string

const (
	OpCreate  Op = "create"
	OpRestore Op = "restore"
	// OpReleaseStaging asks participants to drop released restore staging; it never reaches an attempt's abort channel.
	OpReleaseStaging Op = "release-staging"
)

var (
	errCannotCommit = errors.New("cannot commit")
	errMetaNotFound = errors.New("metadata not found")
	errUnknownOp    = errors.New("unknown backup operation")
	errCancelled    = errors.New("operation cancelled by user")
	// An early acker's advertised booking (20s cap on older nodes) would lapse before Commit dispatch.
	errBookingCapExceeded = errors.New("participant booking would expire before commit could be dispatched (mixed-version cluster: older nodes cap the booking window)")
)

const (
	_BookingPeriod      = time.Second * 20
	_TimeoutNodeDown    = 7 * time.Minute
	_TimeoutQueryStatus = 5 * time.Second
	// Sizes the advertised booking; the transport does not enforce it as an RPC deadline, so participant backend Initialize calls that are slow on remote object stores never fail on time alone.
	_TimeoutCanCommit = 30 * time.Second
	// Fan-out restore participants read every source's descriptor inside canCommit; N reads of large descriptors need more than the create budget.
	_TimeoutDedupeRestoreCanCommit = 120 * time.Second
	// Headroom a booking must retain after the last ack (descriptor PUT + Commit RPC + ack skew).
	_CommitDispatchMargin = 5 * time.Second
	_NextRoundPeriod      = 10 * time.Second
	_FirstRoundPeriod     = 100 * time.Millisecond
	_MaxNumberConns       = 16

	_TimeoutRelease = 10 * time.Second
)

type nodeMap map[string]*backup.NodeDescriptor

// participantStatus tracks status of a participant in a DBRO
type participantStatus struct {
	Status   backup.Status
	LastTime time.Time
	Reason   string
}

// Selector is used to select participant nodes
type Selector interface {
	// Shards gets all nodes on which this class is sharded
	Shards(ctx context.Context, class string) ([]string, error)
	// ListClasses returns a list of all existing classes
	// This will be needed if user doesn't include any classes
	ListClasses(ctx context.Context) []string

	// Backupable returns whether all given class can be backed up.
	Backupable(_ context.Context, classes []string) error
}

// UserLister resolves includeUsers selectors. ListAllUsers returns qualified
// "namespace:userId" ids (apikey.MakeUserKey) — the form selectors match
// against. Nil when dynamic DB users are disabled.
type UserLister interface {
	ListAllUsers() []string
}

// RoleLister resolves includeRoles selectors, and is nil when RBAC is disabled.
//
// ListAllRoles returns every role name, custom and built-in, which selectors match against.
//
// BuiltInAssignments returns an RBAC snapshot of the admin and viewer assignments the given db user ids hold, or nil when they hold none.
//
// OIDCBuiltInAssignments returns an RBAC snapshot of the oidc-specific admin and viewer assignments for the given namespaces, or nil when there are none.
//
// Snapshot returns an RBAC snapshot of this node's store; with no roles it covers the whole store.
type RoleLister interface {
	ListAllRoles() ([]string, error)
	BuiltInAssignments(userIDs ...string) ([]byte, error)
	OIDCBuiltInAssignments(namespaces ...string) ([]byte, error)
	Snapshot(roles ...string) ([]byte, error)
}

// coordinator coordinates a distributed backup and restore operation (DBRO):
//
// - It determines what request to send to which shard.
//
// - I will return an error, If any shards refuses to participate in DBRO.
//
// - It keeps all metadata needed to resume a DBRO in an external storage (e.g. s3).
//
// - When it starts it will check for any broken DBROs using its metadata.
//
// - It can resume a broken a DBRO
//
// - It marks the whole DBRO as failed if any shard fails to do its BRO.
//
// - The coordinator will try to repair previous DBROs whenever it is possible
type coordinator struct {
	// dependencies
	selector     Selector
	client       client
	schema       schemaManger
	log          logrus.FieldLogger
	nodeResolver NodeResolver
	backends     BackupBackendProvider
	// nil on the backupper, which never restores roles or users.
	rolesAndUsers rolesAndUsersRestorer
	// nil on the restorer, which never plans replica dedupe.
	dedupePlanner DedupePlanner

	// state
	Participants map[string]participantStatus
	descriptor   *backup.DistributedBackupDescriptor
	shardSyncChan

	// timeouts
	timeoutNodeDown               time.Duration
	timeoutQueryStatus            time.Duration
	timeoutCanCommit              time.Duration
	timeoutDedupeRestoreCanCommit time.Duration
	timeoutNextRound              time.Duration
	timeoutRelease                time.Duration // bounds each abort and staging release request
	commitDispatchMargin          time.Duration

	// readNodeMeta retry cadence
	dedupePollInterval time.Duration
}

// newcoordinator creates an instance which coordinates distributed BRO operations among many shards.
func newCoordinator(
	selector Selector,
	client client,
	schema schemaManger,
	log logrus.FieldLogger,
	nodeResolver NodeResolver,
	backends BackupBackendProvider,
	rolesAndUsers rolesAndUsersRestorer,
	dedupePlanner DedupePlanner,
) *coordinator {
	return &coordinator{
		selector:                      selector,
		client:                        client,
		schema:                        schema,
		log:                           log,
		nodeResolver:                  nodeResolver,
		backends:                      backends,
		rolesAndUsers:                 rolesAndUsers,
		dedupePlanner:                 dedupePlanner,
		Participants:                  make(map[string]participantStatus, 16),
		timeoutNodeDown:               _TimeoutNodeDown,
		timeoutQueryStatus:            _TimeoutQueryStatus,
		timeoutCanCommit:              _TimeoutCanCommit,
		timeoutDedupeRestoreCanCommit: _TimeoutDedupeRestoreCanCommit,
		timeoutNextRound:              _NextRoundPeriod,
		timeoutRelease:                _TimeoutRelease,
		commitDispatchMargin:          _CommitDispatchMargin,
		dedupePollInterval:            _DedupePollInterval,
	}
}

func (c *coordinator) Nodes(ctx context.Context, req *Request) (map[string]string, error) {
	leader := c.nodeResolver.LeaderID()
	if leader == "" {
		return nil, fmt.Errorf("backup Op %s: %w, try again later", req.Method, types.ErrLeaderNotFound)
	}
	groups, err := c.groupByShard(ctx, req.Classes, leader)
	if err != nil {
		return nil, err
	}

	res := map[string]string{}

	for k := range groups {
		host, found := c.nodeResolver.NodeHostname(k)
		if !found {
			return nil, fmt.Errorf("cannot resolve hostname for %q", k)
		}
		res[k] = host
	}

	return res, nil
}

// Backup coordinates a distributed backup among participants
func (c *coordinator) Backup(ctx context.Context, cstore coordStore, req *Request) (err error) {
	req.Method = OpCreate
	if req.AttemptID == "" {
		req.AttemptID = uuid.NewString()
	}
	leader := c.nodeResolver.LeaderID()
	if leader == "" {
		return fmt.Errorf("backup Op %s: %w, try again later", req.Method, types.ErrLeaderNotFound)
	}
	groups, err := c.groupByShard(ctx, req.Classes, leader)
	if err != nil {
		return err
	}
	// make sure there is no active backup
	if prevID := c.lastOp.renew(req.ID, req.AttemptID, cstore.HomeDir(req.Bucket, req.Path), req.Bucket, req.Path); prevID != "" {
		return backup.NewErrUnprocessable(fmt.Errorf("backup %s already in progress", prevID))
	}
	handedOff := false
	defer c.releaseSlotOnPanic(OpCreate, req.ID, &handedOff, &err)
	compressionType, err := CompressionTypeFromLevel(req.Level)
	if err != nil {
		c.lastOp.reset()
		return backup.NewErrUnprocessable(err)
	}

	// Planning sits after the lastOp gate and before canCommit so the wait stays outside its timeout.
	var plan *DedupePlan
	if req.DedupeReplicas && c.dedupePlanner != nil {
		budget := time.Duration(req.DedupeConvergenceTimeoutSeconds) * time.Second
		participants := make(map[string]struct{}, len(groups))
		for node := range groups {
			participants[node] = struct{}{}
		}
		plan = c.dedupePlanner.PlanDesignatedShards(ctx, req.Classes, budget, participants, req.BaseDedupeDesignations,
			func() bool { return c.lastOp.get().cancelSignalled() })
	}
	// Stamp from the planning outcome: a zero-dedupe artifact is physically legacy and stays restorable on pre-3.0 releases, unless its base chain traverses a deduped artifact.
	dedupeEffective := plan != nil && plan.Designated() > 0
	version := Version
	if dedupeEffective || req.BaseChainDeduped {
		version = VersionDedupeReplicas
	}
	req.DedupeEffective = dedupeEffective

	c.descriptor = &backup.DistributedBackupDescriptor{
		StartedAt:       time.Now().UTC(),
		Status:          backup.Started,
		ID:              req.ID,
		Nodes:           groups,
		Version:         version,
		ServerVersion:   config.ServerVersion,
		Leader:          leader,
		CompressionType: compressionType,
		BaseBackupID:    req.BaseBackupID,
		Users:           req.Users,
		Roles:           req.Roles,
		SkipUsers:       req.SkipUsers,
		SkipRoles:       req.SkipRoles,
		DedupeReplicas:  dedupeEffective,

		BuiltInRoleAssignments: req.BuiltInRoleAssignments,
	}
	if plan != nil {
		c.descriptor.DedupeDesignatedShards = plan.Designated()
		c.descriptor.DedupeFallbackShards = plan.Fallback()
		// copied, not aliased; non-Success artifacts carry the map harmlessly (chain validation refuses them)
		for class, shards := range plan.Designations {
			if len(shards) == 0 {
				continue
			}
			if c.descriptor.DedupeCutoffsMs == nil {
				c.descriptor.DedupeCutoffsMs = make(map[string]int64, len(plan.Designations))
			}
			c.descriptor.DedupeCutoffsMs[class] = plan.Cutoffs[class]
			if c.descriptor.DedupeDesignations == nil {
				c.descriptor.DedupeDesignations = make(map[string]map[string]string, len(plan.Designations))
			}
			c.descriptor.DedupeDesignations[class] = maps.Clone(shards)
		}
	}

	for key := range c.Participants {
		delete(c.Participants, key)
	}

	// A Cancel that lands during planning only marks the slot; honor it here so
	// no participant is ever contacted for a cancelled backup.
	if c.lastOp.get().cancelSignalled() {
		c.descriptor.Status = backup.Cancelled
		c.descriptor.Error = errCancelled.Error()
		c.descriptor.CompletedAt = time.Now().UTC()
		if err := cstore.PutMeta(ctx, GlobalBackupFile, c.descriptor, req.Bucket, req.Path); err != nil {
			c.log.WithField("backup_id", req.ID).Errorf("coordinator: put cancelled meta: %v", err)
		}
		c.lastOp.reset()
		return backup.NewErrUnprocessable(fmt.Errorf("backup %s: %w", req.ID, errCancelled))
	}

	nodes, err := c.canCommit(ctx, req, plan)
	if err != nil {
		c.lastOp.reset()
		return withReindexRefusalHint(err)
	}

	overrideBucket := req.Bucket
	overridePath := req.Path
	if err := cstore.PutMeta(ctx, GlobalBackupFile, c.descriptor, overrideBucket, overridePath); err != nil {
		c.lastOp.reset()
		return fmt.Errorf("coordinator: cannot init meta file: %w", err)
	}

	statusReq := StatusRequest{
		Method:       OpCreate,
		ID:           req.ID,
		Backend:      req.Backend,
		Bucket:       req.Bucket,
		Path:         req.Path,
		BaseBackupID: req.BaseBackupID,
		AttemptID:    req.AttemptID,
	}

	f := func() {
		defer c.lastOp.reset()
		ctx := context.Background()
		// The terminal status is published only after the descriptor carrying it is durable, so polls never get ahead of the backend.
		nodeMetas := c.commit(ctx, &statusReq, nodes, false, true)
		logFields := logrus.Fields{"action": OpCreate, "backup_id": req.ID}
		if dedupeEffective && c.descriptor.Status == backup.Success {
			if err := c.verifyDesignatedCoverage(ctx, &statusReq, plan, nodeMetas); err != nil {
				c.descriptor.Status = backup.Failed
				c.descriptor.Error = err.Error()
				c.log.WithFields(logFields).Errorf("coordinator: designated-shard coverage check failed: %v", err)
			} else if attributed := attributeDedupedShardSizes(c.log, c.descriptor, nodeMetas); attributed > 0 {
				c.log.WithFields(logFields).Debugf("coordinator: %d bytes attributed to skipping replicas for logical backup size", attributed)
			}
		}
		err := cstore.PutMeta(ctx, GlobalBackupFile, c.descriptor, overrideBucket, overridePath)
		if err != nil {
			c.log.WithFields(logFields).Errorf("coordinator: put_meta: %v", err)
		}
		// A poll must never read SUCCESS or CANCELED while the backend contradicts it; a failure always publishes so its reason survives the slot.
		if err == nil || c.descriptor.Status == backup.Failed {
			c.publishStatus()
		}
		if c.descriptor.Status == backup.Success {
			c.log.WithFields(logFields).Info("coordinator: backup completed successfully")
		} else {
			c.log.WithFields(logFields).Errorf("coordinator: %s", c.descriptor.Error)
		}
	}
	handedOff = true
	enterrors.GoWrapper(f, c.log)

	return nil
}

// releaseSlotOnPanic turns a panic in the synchronous section of an operation that holds the slot into an error and frees the slot, unless the async goroutine owns it already.
func (c *coordinator) releaseSlotOnPanic(op Op, id string, handedOff *bool, err *error) {
	r := recover()
	if r == nil {
		return
	}
	if *handedOff {
		panic(r)
	}
	*err = fmt.Errorf("%s %s: coordinator panicked: %v", op, id, r)
	c.log.WithField("action", op).WithField("backup_id", id).
		Errorf("coordinator: recovered panic, releasing the operation slot: %v\n%s", r, debug.Stack())
	c.lastOp.setFailed((*err).Error())
	c.lastOp.reset()
}

// rolesAndUsersBlobs are the snapshots applied cluster-wide. A field is empty
// when the backup lacks that snapshot, the subsystem is off, or the request
// opted out.
type rolesAndUsersBlobs struct {
	roles, users []byte
	// refreshRoles, when set, takes roles and returns the rows to dispatch in
	// its place. The result is a subset of the input.
	refreshRoles func(roles []byte) ([]byte, error)
}

// Restore coordinates a distributed restoration among participants
func (c *coordinator) Restore(
	ctx context.Context,
	store coordStore,
	req *Request,
	desc *backup.DistributedBackupDescriptor,
	schema []backup.ClassDescriptor,
	blobs rolesAndUsersBlobs,
) (err error) {
	req.Method = OpRestore
	if req.AttemptID == "" {
		req.AttemptID = uuid.NewString()
	}

	// Check if a cancellation is already in progress before asking nodes to commit.
	if existingMeta, err := store.Meta(ctx, GlobalRestoreFile, req.Bucket, req.Path); err == nil {
		if existingMeta.Status == backup.Cancelling {
			// The slot is not ours yet: resetting it would free another in-flight operation's.
			c.log.WithField("backup_id", desc.ID).Info("restore cancellation already in progress")
			return nil
		}
	}

	// make sure there is no active backup
	if prevID := c.lastOp.renew(desc.ID, req.AttemptID, store.HomeDir(req.Bucket, req.Path), req.Bucket, req.Path); prevID != "" {
		return backup.NewErrUnprocessable(fmt.Errorf("restoration %s already in progress", prevID))
	}
	handedOff := false
	defer c.releaseSlotOnPanic(OpRestore, desc.ID, &handedOff, &err)

	for key := range c.Participants {
		delete(c.Participants, key)
	}
	c.descriptor = desc.ResetStatus()
	c.descriptor.AttemptID = req.AttemptID // the attempt that participants stamp into their staging markers

	if c.descriptor.DedupeReplicas {
		// User-input problems (bad node_mapping, unresolvable replicas) -> 422 with the message.
		if err := c.expandParticipantsForDedupe(req, schema); err != nil {
			c.lastOp.reset()
			return backup.NewErrUnprocessable(err)
		}
	}

	// Time canCommit phase (initiates file staging on all nodes)
	canCommitStart := time.Now()
	nodes, err := c.canCommit(ctx, req, nil)
	c.observeRestorePhase("prepare", time.Since(canCommitStart))
	if err != nil {
		c.lastOp.reset()
		return err
	}

	// Set status to Transferring now that staging has begun
	c.descriptor.Status = backup.Transferring
	c.lastOp.set(backup.Transferring)

	overrideBucket := req.Bucket
	overridePath := req.Path

	// Before any staging can be committed: after a crash the janitor finishes the attempt from this record.
	coordTempDir := ""
	if dataPath := store.SourceDataPath(); dataPath != "" {
		coordTempDir = filepath.Join(dataPath, TempDirectory)
		if err := writeCoordinatingRecord(coordTempDir, req.AttemptID, coordinatingRecord{
			BackupID: desc.ID, Backend: req.Backend, Bucket: overrideBucket, Path: overridePath,
			StartedAt: time.Now().UTC(), Process: processIncarnation,
		}); err != nil {
			c.lastOp.reset()
			c.abortAll(ctx, &AbortRequest{Method: OpRestore, ID: desc.ID, Backend: req.Backend, AttemptID: req.AttemptID}, nodes)
			return fmt.Errorf("record coordinated restore attempt: %w", err)
		}
	}
	finish := func(status backup.Status) { c.finishAttempt(ctx, store, coordTempDir, req, status) }

	// initial put so restore status is immediately available
	if err := store.PutMeta(ctx, GlobalRestoreFile, c.descriptor, overrideBucket, overridePath); err != nil {
		finish(backup.Failed)
		c.lastOp.reset()
		abortReq := &AbortRequest{Method: OpRestore, ID: desc.ID, Backend: req.Backend, AttemptID: req.AttemptID}
		c.abortAll(ctx, abortReq, nodes)
		return fmt.Errorf("put initial metadata: %w", err)
	}

	statusReq := StatusRequest{Method: OpRestore, ID: desc.ID, Backend: req.Backend, Bucket: overrideBucket, Path: overridePath, AttemptID: req.AttemptID}
	g := func() {
		defer c.lastOp.reset()
		ctx := context.Background()
		release := func(classes []string) {
			c.releaseStaging(newReleaseRequest(desc.ID, req.Backend, overrideBucket, overridePath, req.AttemptID, classes), nodes)
		}

		// checkStorageCancelled reads from storage to check if restore was cancelled.
		// Storage is the authoritative source since it works across all nodes in the cluster.
		// Returns true if the restore should stop due to cancellation.
		// Treats both CANCELLING and CANCELLED as cancellation signals - CANCELLING means
		// another coordinator has claimed and is processing the cancellation.
		checkStorageCancelled := func() bool {
			storedMeta, err := store.Meta(ctx, GlobalRestoreFile, overrideBucket, overridePath)
			if err != nil {
				return false // Can't read storage, continue with operation
			}
			if storedMeta.Status == backup.Cancelled || storedMeta.Status == backup.Cancelling {
				c.descriptor.Status = backup.Cancelled
				c.descriptor.Error = storedMeta.Error
				if c.descriptor.Error == "" {
					c.descriptor.Error = errCancelled.Error()
				}
				return true
			}
			return false
		}

		// Time commit polling phase (waits for all nodes to finish staging)
		commitStart := time.Now()
		// The staging outcome is published once the attempt is recorded finished.
		c.commit(ctx, &statusReq, nodes, true, true)
		c.observeRestorePhase("object_storage_download", time.Since(commitStart))

		// Check storage for cancellation before transitioning to Finalizing.
		// This handles the case where CancelRestore was called (possibly on a different node)
		// and wrote CANCELLED status to storage while we were in commit phase.
		if checkStorageCancelled() {
			c.log.WithField("backup_id", desc.ID).Info("restore cancelled (detected from storage after commit)")
			// Don't write to storage - CancelRestore already wrote the CANCELLED status
			finish(backup.Cancelled)
			c.lastOp.set(backup.Cancelled)
			release(c.attemptClasses(schema, req))
			return
		}

		// Block cancellation by setting status to Finalizing before schema apply
		// Only proceed if staging was successful (Transferred = staging complete)
		if c.descriptor.Status == backup.Transferred {
			// Check for external cancellation via lastOp (same-node cancellation)
			if c.lastOp.get().cancelSignalled() {
				c.descriptor.Status = backup.Cancelled
				c.descriptor.Error = errCancelled.Error()
			} else {
				c.descriptor.Status = backup.Finalizing
				c.lastOp.set(backup.Finalizing)
				if err := store.PutMeta(ctx, GlobalRestoreFile, c.descriptor, overrideBucket, overridePath); err != nil {
					c.log.WithField("backup_id", desc.ID).Errorf("failed to persist finalizing status: %v", err)
				}
			}
		}

		// Before Finalizing nothing was submitted, so every staged class is released.
		unsubmitted := c.attemptClasses(schema, req)
		finalizing := c.descriptor.Status == backup.Finalizing
		if !finalizing {
			finish(c.descriptor.Status)
			c.publishStatus()
		}
		// Roles and users are applied once staging has committed, even when a
		// class restore failed: a class that already exists is a class failure,
		// not a roles-and-users one.
		if finalizing {
			// Time schema apply phase (Raft commits for each class)
			schemaApplyStart := time.Now()
			unsubmitted = c.restoreClasses(ctx, schema, req)
			c.observeRestorePhase("schema_apply", time.Since(schemaApplyStart))

			c.restoreRolesAndUsers(ctx, blobs)

			// Both restore steps only ever set Failed, so a status still in
			// Finalizing means both succeeded.
			if c.descriptor.Status == backup.Finalizing {
				c.descriptor.Status = backup.Success
			}
		}
		release(unsubmitted)
		if finalizing {
			// restoreClasses has returned, so this attempt submits nothing more; a retry that sees the outcome finds it finished.
			finish(c.descriptor.Status)
		}
		c.publishStatus()

		// Note: No need to check for cancellation after schema apply.
		// CancelRestore rejects requests when status is Finalizing (see scheduler.go),
		// so CANCELLED cannot be written to storage during schema apply.

		logFields := logrus.Fields{"action": OpRestore, "backup_id": desc.ID}
		if err := store.PutMeta(ctx, GlobalRestoreFile, c.descriptor, overrideBucket, overridePath); err != nil {
			c.log.WithFields(logFields).Errorf("coordinator: put_meta: %v", err)
		}
		if c.descriptor.Status == backup.Success {
			c.log.WithFields(logFields).Info("coordinator: backup restored successfully")
		} else {
			c.log.WithFields(logFields).Errorf("coordinator: %v", c.descriptor.Error)
		}
	}
	handedOff = true
	enterrors.GoWrapper(g, c.log)

	return nil
}

// observeRestorePhase records the duration of a restore phase to Prometheus
func (c *coordinator) observeRestorePhase(phase string, duration time.Duration) {
	metric, err := monitoring.GetMetrics().RestorePhaseDurations.GetMetricWithLabelValues(phase)
	if err == nil {
		metric.Observe(duration.Seconds())
	}
}

// restoreClasses attempts to restore all classes.
// It continues attempting to restore other classes even if some restoration attempts fail.
// The failure of one class restoration does not necessarily indicate failure for all classes;
// other classes might be successfully restored.
// It returns the staged class names provably never submitted to RAFT.
func (c *coordinator) restoreClasses(
	ctx context.Context,
	schema []backup.ClassDescriptor,
	req *Request,
) (unsubmitted []string) {
	// Only proceed if status is Finalizing (set by caller before schema apply)
	if c.descriptor.Status != backup.Finalizing {
		c.log.WithFields(logrus.Fields{
			"action":          "restore_classes",
			"backup_id":       c.descriptor.ID,
			"expected_status": backup.Finalizing,
			"actual_status":   c.descriptor.Status,
		}).Error("unexpected status before schema apply")
		c.descriptor.Error = fmt.Sprintf("unexpected status %q before schema apply, expected %q", c.descriptor.Status, backup.Finalizing)
		c.descriptor.Status = backup.Failed
		return c.attemptClasses(schema, req)
	}
	restoreErrors := make([]string, 0, 5)
	hasReqClasses := len(req.Classes) > 0
	strip := !c.schema.NamespacesEnabled()
	for i, cls := range schema {
		// Check for context cancellation between class restores
		// Note: Once in Finalizing state, external cancellation via CancelRestore() is blocked,
		// but we still respect context cancellation for internal consistency
		if err := ctx.Err(); err != nil {
			c.log.WithFields(logrus.Fields{
				"action":    "restore_classes",
				"backup_id": c.descriptor.ID,
				"class":     cls.Name,
			}).Warn("schema apply interrupted by context cancellation")
			c.descriptor.Error = fmt.Sprintf("schema apply interrupted: %v", err)
			c.descriptor.Status = backup.Failed
			for _, rest := range schema[i:] {
				if !hasReqClasses || slices.Contains(req.Classes, rest.Name) {
					unsubmitted = append(unsubmitted, materializedClassName(rest.Name, strip))
				}
			}
			return unsubmitted
		}

		if hasReqClasses && !slices.Contains(req.Classes, cls.Name) {
			continue
		}
		if err := c.schema.RestoreClass(ctx, &cls, req.NodeMapping, req.RestoreOverwriteAlias, strip); err != nil {
			c.descriptor.Error = fmt.Sprintf("restore class %q: %v", cls.Name, err)
			restoreErrors = append(restoreErrors, fmt.Sprintf("%q: %v", cls.Name, err))
			// Any other error is ambiguous: the entry may be in the log and need its staging.
			if errors.Is(err, backup.ErrRestoreClassNotSubmitted) {
				unsubmitted = append(unsubmitted, materializedClassName(cls.Name, strip))
			}
		}
	}
	if len(restoreErrors) > 0 {
		c.descriptor.Status = backup.Failed
		c.descriptor.Error = fmt.Sprintf("could not restore classes: %v", restoreErrors)
	}
	return unsubmitted
}

// materializedClassName is the participant's staging dir name for a backed-up class.
func materializedClassName(name string, strip bool) string {
	if strip {
		return namespacing.StripQualification(name)
	}
	return name
}

// attemptClasses lists the staging dir names this restore attempt may have created, from the given schema and every participant's classes.
func (c *coordinator) attemptClasses(schema []backup.ClassDescriptor, req *Request) []string {
	strip := !c.schema.NamespacesEnabled()
	seen := map[string]struct{}{}
	add := func(name string) {
		if len(req.Classes) > 0 && !slices.Contains(req.Classes, name) {
			return
		}
		seen[materializedClassName(name, strip)] = struct{}{}
	}
	for _, cls := range schema {
		add(cls.Name)
	}
	for _, nd := range c.descriptor.Nodes {
		for _, cls := range nd.Classes {
			add(cls)
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// finishAttempt writes the attempt's finished object, then drops this node's coordinating record; a failed write keeps the record for the janitor.
func (c *coordinator) finishAttempt(ctx context.Context, store coordStore, coordTempDir string, req *Request, status backup.Status) {
	logger := c.log.WithFields(logrus.Fields{"action": OpRestore, "backup_id": store.backupId, "attempt_id": req.AttemptID})
	// The record must outlive a caller that already went away, as on a failed initial descriptor write.
	if err := store.putAttemptFinished(context.WithoutCancel(ctx), attemptFinishedRecord{
		AttemptID: req.AttemptID, Status: status, FinishedAt: time.Now().UTC(),
	}, req.Bucket, req.Path); err != nil {
		logger.Errorf("coordinator: record restore attempt finished, the staging janitor retries: %v", err)
		return
	}
	if coordTempDir == "" {
		return
	}
	if err := os.Remove(coordinatingPath(coordTempDir, req.AttemptID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Warnf("coordinator: remove coordinating record: %v", err)
	}
}

// isUnknownOpErr reports an older participant refusing the operation; over HTTP only the message survives.
func isUnknownOpErr(err error) bool {
	return errors.Is(err, errUnknownOp) || strings.Contains(err.Error(), errUnknownOp.Error())
}

// newReleaseRequest names an attempt's staged classes the coordinator never submitted.
func newReleaseRequest(id, backend, bucket, path, attemptID string, classes []string) *AbortRequest {
	return &AbortRequest{
		Method: OpReleaseStaging, ID: id, Backend: backend, Bucket: bucket, Path: path,
		AttemptID: attemptID, ReleaseClasses: classes,
	}
}

// releaseStaging tells participants which staged classes were never submitted, so they can remove them; nodes that do not answer keep that staging.
func (c *coordinator) releaseStaging(req *AbortRequest, nodes map[string]string) {
	if len(req.ReleaseClasses) == 0 || len(nodes) == 0 {
		return
	}
	if failed := c.sendRelease(req, nodes); len(failed) > 0 {
		c.log.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": req.ID, "attempt_id": req.AttemptID}).
			Warnf("restore staging %v stays on nodes %v: release not acknowledged", req.ReleaseClasses, slices.Sorted(maps.Keys(failed)))
	}
}

func (c *coordinator) sendRelease(req *AbortRequest, nodes map[string]string) map[string]string {
	var mu sync.Mutex
	failed := map[string]string{}
	eg := enterrors.NewErrorGroupWrapper(c.log)
	eg.SetLimit(_MaxNumberConns)
	for name, host := range nodes {
		eg.Go(func() error {
			ctx, cancel := context.WithTimeout(context.Background(), c.timeoutRelease)
			defer cancel()
			if err := c.client.Abort(ctx, host, req); err != nil {
				if isUnknownOpErr(err) {
					c.log.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": req.ID, "node": name}).
						Infof("participant predates staging release, nothing to release: %v", err)
					return nil
				}
				c.log.WithFields(logrus.Fields{"action": "release_restore_staging", "backup_id": req.ID, "node": name}).
					Warnf("release restore staging %v: %v", req.ReleaseClasses, err)
				mu.Lock()
				failed[name] = host
				mu.Unlock()
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		c.log.WithField("backup_id", req.ID).Errorf("release restore staging: %v", err)
	}
	return failed
}

// restoreRolesAndUsers applies both snapshots in a single RAFT entry. The strip
// flag matches the one the class restore uses. When refreshRoles is set and the
// roles blob is non-empty, refreshRoles runs just before dispatch. A refreshRoles
// error skips the RAFT entry, so neither snapshot is applied. Errors append to the descriptor error so a class failure and a
// roles-and-users failure both reach the operator.
func (c *coordinator) restoreRolesAndUsers(ctx context.Context, blobs rolesAndUsersBlobs) {
	if c.rolesAndUsers == nil || (len(blobs.roles) == 0 && len(blobs.users) == 0) {
		return
	}
	strip := !c.schema.NamespacesEnabled()
	var err error
	if blobs.refreshRoles != nil && len(blobs.roles) > 0 {
		if blobs.roles, err = blobs.refreshRoles(blobs.roles); err != nil {
			err = fmt.Errorf("refresh roles: %w", err)
		}
	}
	if err == nil {
		err = c.rolesAndUsers.RestoreRolesAndUsers(ctx, blobs.roles, blobs.users, strip)
	}
	if err != nil {
		msg := fmt.Sprintf("restore roles and users: %v", err)
		if c.descriptor.Error != "" {
			msg = c.descriptor.Error + "; " + msg
		}
		c.descriptor.Error = msg
		c.descriptor.Status = backup.Failed
	}
}

func (c *coordinator) OnStatus(ctx context.Context, store coordStore, req *StatusRequest) (*Status, error) {
	// OnStatus serves the live slot only for the backend, bucket and path it runs under,
	// since the same id can exist under another. HomeDir tells backends apart, and
	// the raw pair tells apart GCS locations that share a HomeDir.
	st := c.lastOp.get()
	if st.ID == req.ID && st.Path == store.HomeDir(store.bucket, store.path) &&
		st.OverrideBucket == store.bucket && st.OverridePath == store.path {
		return &Status{Path: st.Path, StartedAt: st.Starttime, Status: st.Status, Err: st.Err}, nil
	}
	filename := GlobalBackupFile
	if req.Method == OpRestore {
		filename = GlobalRestoreFile
	}

	// The backup might have been already created.
	meta, err := store.Meta(ctx, filename, store.bucket, store.path)
	if err != nil {
		if errors.As(err, &backup.ErrNotFound{}) {
			return nil, fmt.Errorf("coordinator cannot get status: %w: %w", errMetaNotFound, err)
		}
		return nil, fmt.Errorf("coordinator cannot get status: %w", err)
	}

	status := &Status{
		Path:         store.HomeDir(store.bucket, store.path),
		StartedAt:    meta.StartedAt,
		CompletedAt:  meta.CompletedAt,
		Status:       meta.Status,
		Err:          meta.Error,
		Size:         float64(meta.PreCompressionSizeBytes) / (1024 * 1024 * 1024), // Convert bytes to GiB,
		BaseBackupID: meta.BaseBackupID,
	}
	if reason, ok := c.lastOp.rememberedFailure(req.ID); ok && !isFinalStatus(meta.Status) {
		// The operation ended failed and writing that outcome to the backend
		// is what failed, so the descriptor still reads as in progress. Serving
		// it would report a failed backup as running for as long as this node
		// is up.
		status.Status = backup.Failed
		status.Err = reason
	}
	return status, nil
}

// isFinalStatus reports whether a stored descriptor status is the operation's
// last word, and so must not be second-guessed from memory.
func isFinalStatus(st backup.Status) bool {
	return st == backup.Success || st == backup.Failed || st == backup.Cancelled
}

// canCommitErrFromResponse promotes a refused [CanCommitResponse] into a
// typed error. When the response has [CanCommitErrInFlightReindex] kind, we
// wrap the shared [backup.ErrBackupBlockedByInFlightReindex] sentinel so
// upstream `errors.Is` checks succeed across the RPC boundary. Empty or
// [CanCommitErrCannotCommit] kinds (including responses from older nodes
// that don't set the field) keep the legacy [errCannotCommit] wrapping so
// existing callers and tests continue to match.
func canCommitErrFromResponse(resp *CanCommitResponse) error {
	if resp == nil {
		return errCannotCommit
	}
	switch resp.ErrKind {
	case CanCommitErrInFlightReindex:
		return fmt.Errorf("%w: %s", backup.ErrBackupBlockedByInFlightReindex, resp.Err)
	default:
		return fmt.Errorf("%w : %v", errCannotCommit, resp.Err)
	}
}

// canCommit asks candidates if they agree to participate in DBRO
// It returns and error if any candidates refuses to participate
func (c *coordinator) canCommit(ctx context.Context, req *Request, plan *DedupePlan) (map[string]string, error) {
	timeout, maxTimeout := c.timeoutCanCommit, _TimeoutCanCommit
	if req.Method == OpRestore && req.DedupeReplicas {
		timeout, maxTimeout = c.timeoutDedupeRestoreCanCommit, _TimeoutDedupeRestoreCanCommit
	}
	// Participants clamp bookings at maxBooking(); a longer canCommit would let early ackers expire before Commit.
	timeout = min(timeout, maxTimeout)
	// Early ackers must outwait the slowest sibling's canCommit: Commit is only dispatched after every node acks.
	booking := timeout + _BookingPeriod
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	reqChan := make(chan *Request)
	g, ctx := enterrors.NewErrorGroupWithContextWrapper(c.log, ctx)
	g.SetLimit(_MaxNumberConns)
	g.Go(func() error {
		defer close(reqChan)
		for originalName, gr := range c.descriptor.Nodes {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			// If we have a nodeMapping with the node name from the backup, replace the node with the new one
			nodeName := c.descriptor.ToMappedNodeName(originalName)

			host, found := c.nodeResolver.NodeHostname(nodeName)
			if !found {
				return fmt.Errorf("cannot resolve hostname for %q, nodes=%v, nodeMapping=%v", nodeName, c.descriptor.Nodes, c.descriptor.NodeMapping)
			}

			reqChan <- &Request{
				NodeName:          nodeName,
				NodeHost:          host,
				Method:            req.Method,
				ID:                c.descriptor.ID,
				Backend:           req.Backend,
				Classes:           gr.Classes,
				Users:             req.Users,
				Roles:             req.Roles,
				SkipUsers:         req.SkipUsers,
				SkipRoles:         req.SkipRoles,
				Duration:          booking,
				AttemptID:         req.AttemptID,
				NodeMapping:       c.descriptor.NodeMapping,
				Compression:       req.Compression,
				Bucket:            req.Bucket,
				Path:              req.Path,
				UserRestoreOption: req.UserRestoreOption,
				RbacRestoreOption: req.RbacRestoreOption,
				BaseBackupID:      c.descriptor.BaseBackupID,
				DedupeReplicas:    req.DedupeReplicas,
				DedupeEffective:   req.DedupeEffective,
				ShardDesignations: projectDesignations(plan, originalName),
				SourceNodes:       req.SourceNodes,
				SchemaSourceNode:  req.SchemaSourceNode,
			}
		}
		return nil
	})

	mutex := sync.RWMutex{}
	nodes := make(map[string]string, len(c.descriptor.Nodes))
	// Earliest instant any acker's advertised booking lapses; older nodes cap it below the requested duration.
	var commitBy time.Time
	var commitByNode string
	var commitByAdvertised time.Duration
	for req := range reqChan {
		g.Go(func() error {
			resp, err := c.client.CanCommit(ctx, req.NodeHost, req)
			if err == nil && resp.Timeout == 0 {
				err = canCommitErrFromResponse(resp)
			}
			// A missing ack means an old node that would archive all replicas unstamped; abort rather than silently degrade.
			if err == nil && req.DedupeReplicas && !resp.DedupeHonored {
				err = backup.NewErrUnprocessable(fmt.Errorf("does not support dedupeReplicas (mixed-version cluster); retry without the flag or after upgrading"))
			}
			if err != nil {
				return fmt.Errorf("node %q: %w", req.NodeName, err)
			}
			mutex.Lock()
			nodes[req.NodeName] = req.NodeHost
			if d := time.Now().Add(resp.Timeout); commitBy.IsZero() || d.Before(commitBy) {
				commitBy, commitByNode, commitByAdvertised = d, req.NodeName, resp.Timeout
			}
			mutex.Unlock()
			return nil
		})
	}
	abortReq := &AbortRequest{Method: req.Method, ID: c.descriptor.ID, Backend: req.Backend, AttemptID: req.AttemptID}
	if err := g.Wait(); err != nil {
		// The group's ctx is already cancelled here.
		c.abortAll(context.WithoutCancel(ctx), abortReq, nodes)
		return nil, err
	}
	if !commitBy.IsZero() && !time.Now().Add(c.commitDispatchMargin).Before(commitBy) {
		c.abortAll(context.WithoutCancel(ctx), abortReq, nodes)
		return nil, fmt.Errorf("%w: node %q booked only %s and the last acknowledgement left under %s of it; upgrade all nodes or retry",
			errBookingCapExceeded, commitByNode, commitByAdvertised, c.commitDispatchMargin)
	}
	return nodes, nil
}

// commit tells each participant to commit its backup operation
// It stores the final result in the provided backend
// It returns the per-node descriptors read while aggregating sizes (creates only), so callers can reuse them instead of re-reading.
// deferFinalPublish skips the terminal slot publish so the caller can write the descriptor first; restores keep the inline publish.
func (c *coordinator) commit(ctx context.Context,
	req *StatusRequest,
	node2Addr map[string]string,
	toleratePartialFailure bool,
	deferFinalPublish bool,
) map[string]*backup.BackupDescriptor {
	// create a new copy for commitAll and queryAll to mutate
	node2Host := make(map[string]string, len(node2Addr))
	for k, v := range node2Addr {
		node2Host[k] = v
	}

	// Check for external cancellation before starting
	if c.lastOp.get().cancelSignalled() {
		c.log.WithField("backup_id", req.ID).Info("commit aborted: operation was cancelled externally")
		c.descriptor.Status = backup.Cancelled
		c.descriptor.Error = errCancelled.Error()
		c.descriptor.CompletedAt = time.Now().UTC()
		return nil
	}

	nFailures := c.commitAll(ctx, req, node2Host)
	// Poll quickly at first so small operations finish fast, then back off
	// to timeoutNextRound.
	retryAfter := min(_FirstRoundPeriod, c.timeoutNextRound)
	canContinue := len(node2Host) > 0 && (toleratePartialFailure || nFailures == 0)
	for canContinue {
		// Check for external cancellation in polling loop
		if c.lastOp.get().cancelSignalled() {
			c.log.WithField("backup_id", req.ID).Info("commit polling aborted: operation was cancelled externally")
			// Mark remaining nodes as cancelled
			for node := range node2Host {
				st := c.Participants[node]
				st.Status = backup.Cancelled
				st.Reason = errCancelled.Error()
				c.Participants[node] = st
			}
			c.descriptor.Status = backup.Cancelled
			c.descriptor.Error = errCancelled.Error()
			c.descriptor.CompletedAt = time.Now().UTC()
			return nil
		}

		select {
		case <-time.After(retryAfter):
			// continue with polling
		case <-ctx.Done():
			c.log.WithField("backup_id", req.ID).Info("commit polling aborted: context cancelled")
			c.descriptor.Status = backup.Cancelled
			c.descriptor.Error = "restore cancelled: context cancelled"
			c.descriptor.CompletedAt = time.Now().UTC()
			return nil
		}
		retryAfter = min(2*retryAfter, c.timeoutNextRound)
		nFailures += c.queryAll(ctx, req, node2Host)
		canContinue = len(node2Host) > 0 && (toleratePartialFailure || nFailures == 0)
	}
	if !toleratePartialFailure && nFailures > 0 {
		abortReq := &AbortRequest{Method: req.Method, ID: req.ID, Backend: req.Backend, AttemptID: req.AttemptID}
		c.abortAll(context.Background(), abortReq, node2Addr)
	}
	c.descriptor.CompletedAt = time.Now().UTC()
	// For restore operations, successful staging means "Transferred" (ready for schema apply)
	// For backup operations, successful staging means "Success" (operation complete)
	status := backup.Success
	if req.Method == OpRestore {
		status = backup.Transferred
	}
	reason := ""
	groups := c.descriptor.Nodes
	var totalPreCompressionSize int64
	nodeMetas := make(map[string]*backup.BackupDescriptor, len(c.Participants))

	// Read backup descriptors from each node to aggregate pre-compression sizes
	for node, p := range c.Participants {
		st := groups[c.descriptor.ToOriginalNodeName(node)]
		st.Status, st.Error = p.Status, p.Reason
		if p.Status != backup.Success {
			if p.Status == backup.Cancelled {
				status = backup.Cancelled
				st.Status = backup.Cancelled
				if reason == "" {
					reason = p.Reason
				}
			} else {
				status = backup.Failed
				reason = p.Reason

				if p.Reason == errCancelled.Error() || strings.Contains(p.Reason, context.Canceled.Error()) {
					status = backup.Cancelled
					st.Status = backup.Cancelled
				}
			}
		} else {
			// Try to read the node's backup descriptor to get pre-compression size
			// for the whole cluster (not just the node)
			// Skip this for restore operations
			if req.Method != OpRestore {
				if backend, err := c.backends.BackupBackend(req.Backend, modulecapabilities.BackendUseCaseBackup); err == nil {
					// Create a nodeStore for this specific node
					nodeBackupID := fmt.Sprintf("%s/%s", req.ID, node)
					nodeStore := nodeStore{
						objectStore: objectStore{
							backend:  backend,
							backupId: nodeBackupID,
							bucket:   req.Bucket,
							path:     req.Path,
							node:     node,
						},
					}

					if meta, err := nodeStore.Meta(ctx, req.ID, req.Bucket, req.Path); err == nil {
						nodeMetas[node] = meta
						// A node predating Request.SkipUsers/SkipRoles ignores the flag
						// and uploads a whole-cluster snapshot. Fail rather than leave a
						// backup that older restore code would apply in full.
						if (c.descriptor.SkipUsers && len(meta.UserBackups) > 0) ||
							(c.descriptor.SkipRoles && len(meta.RbacBackups) > 0) {
							status = backup.Failed
							st.Status = backup.Failed
							reason = fmt.Sprintf("node %q uploaded a user or RBAC snapshot the request excluded; it predates the includeUsers/includeRoles skip, retry after the upgrade", node)
						}
						st.PreCompressionSizeBytes = meta.PreCompressionSizeBytes
						totalPreCompressionSize += meta.PreCompressionSizeBytes
						c.log.WithFields(logrus.Fields{
							"node":                    node,
							"preCompressionSizeBytes": meta.PreCompressionSizeBytes,
							"totalPreCompressionSize": totalPreCompressionSize,
						}).Debug("read node backup descriptor pre-compression size")
					} else {
						c.log.WithFields(logrus.Fields{
							"node":  node,
							"error": err,
						}).Warn("could not read node backup descriptor for pre-compression size")
					}
				}
			}
		}
		groups[node] = st
	}
	c.descriptor.Status = status
	// A cancel that arrived after the last poll still wins, so the stored descriptor never contradicts it.
	if c.lastOp.get().cancelSignalled() {
		c.descriptor.Status = backup.Cancelled
		if reason == "" {
			reason = errCancelled.Error()
		}
	}
	c.descriptor.Error = reason
	if !deferFinalPublish {
		c.publishStatus()
	}
	c.descriptor.PreCompressionSizeBytes = totalPreCompressionSize
	return nodeMetas
}

// publishStatus mirrors the descriptor's outcome on the slot, which is what a
// poll reads until the descriptor is written to object storage. A failure goes
// through setFailed so it is never published without the reason next to it.
func (c *coordinator) publishStatus() {
	if c.descriptor.Status == backup.Failed {
		c.lastOp.setFailed(c.descriptor.Error)
		return
	}
	c.lastOp.set(c.descriptor.Status)
}

// queryAll queries all participant and store their statuses internally
//
// It returns the number of failed node backups
func (c *coordinator) queryAll(ctx context.Context, req *StatusRequest, nodes map[string]string) int {
	ctx, cancel := context.WithTimeout(ctx, c.timeoutQueryStatus)
	defer cancel()

	c.log.WithFields(logrus.Fields{
		"action":   "coordinator_query_all",
		"duration": c.timeoutQueryStatus,
		"nodes":    nodes,
		"method":   req.Method,
		"backend":  req.Backend,
	}).Debug("context.WithTimeout")

	rs := make([]partialStatus, len(nodes))
	g, ctx := enterrors.NewErrorGroupWithContextWrapper(c.log, ctx)
	g.SetLimit(_MaxNumberConns)
	i := 0
	for node, hostname := range nodes {
		j := i
		hostname := hostname
		rs[j].node = node
		g.Go(func() error {
			rs[j].StatusResponse, rs[j].err = c.client.Status(ctx, hostname, req)
			return nil
		})
		i++
	}
	g.Wait()
	n, now := 0, time.Now()
	for _, r := range rs {
		st := c.Participants[r.node]
		if r.err == nil {
			st.LastTime, st.Status, st.Reason = now, r.Status, r.Err
			if r.Status == backup.Success {
				delete(nodes, r.node)
			}
			if r.Status == backup.Failed || r.Status == backup.Cancelled {
				delete(nodes, r.node)
				n++
			}
		} else if now.Sub(st.LastTime) > c.timeoutNodeDown {
			n++
			st.Status = backup.Failed
			st.Reason = fmt.Sprintf("node %q might be down: %v", r.node, r.err.Error())
			if strings.Contains(st.Reason, context.Canceled.Error()) {
				st.Status = backup.Cancelled
			}
			delete(nodes, r.node)
		}
		c.Participants[r.node] = st
	}
	return n
}

// commitAll tells each participant to proceed and returns the failure count.
func (c *coordinator) commitAll(ctx context.Context, req *StatusRequest, nodes map[string]string) int {
	if len(nodes) == 0 {
		return 0
	}

	type pair struct {
		node string
		err  error
	}
	// Each worker can report one failure. Buffering all reports prevents workers
	// from filling the concurrency limit while the caller is still submitting work.
	errChan := make(chan pair, len(nodes))
	aCounter := int64(len(nodes))
	g, ctx := enterrors.NewErrorGroupWithContextWrapper(c.log, ctx)
	g.SetLimit(_MaxNumberConns)
	for node, hostname := range nodes {
		node, hostname := node, hostname
		g.Go(func() error {
			defer func() {
				if atomic.AddInt64(&aCounter, -1) == 0 {
					close(errChan)
				}
			}()
			err := c.client.Commit(ctx, hostname, req)
			if err != nil {
				errChan <- pair{node, err}
			}
			return nil
		})
	}
	nFailures := 0
	for x := range errChan {
		st := c.Participants[x.node]
		st.Reason = "might be down:" + x.err.Error()
		if strings.Contains(x.err.Error(), context.Canceled.Error()) {
			st.Status = backup.Cancelled
		} else {
			st.Status = backup.Failed
		}
		c.Participants[x.node] = st
		c.log.WithField("action", req.Method).
			WithField("backup_id", req.ID).
			WithField("node", x.node).Error(x.err)
		delete(nodes, x.node)
		nFailures++
		continue
	}
	return nFailures
}

// abortAll aborts the nodes in parallel, each bounded by timeoutRelease and outliving a cancelled caller, so an unresponsive node never stalls the others and booked participants are freed.
func (c *coordinator) abortAll(ctx context.Context, req *AbortRequest, nodes map[string]string) {
	ctx = context.WithoutCancel(ctx)
	eg := enterrors.NewErrorGroupWrapper(c.log)
	eg.SetLimit(_MaxNumberConns)
	for name, hostname := range nodes {
		eg.Go(func() error {
			nodeCtx, cancel := context.WithTimeout(ctx, c.timeoutRelease)
			defer cancel()
			if err := c.client.Abort(nodeCtx, hostname, req); err != nil {
				c.log.WithField("action", req.Method).
					WithField("backup_id", req.ID).
					WithField("node", name).Errorf("abort %v", err)
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		c.log.WithField("action", req.Method).WithField("backup_id", req.ID).Errorf("abort: %v", err)
	}
}

// groupByShard returns classes group by nodes
func (c *coordinator) groupByShard(ctx context.Context, classes []string, leader string) (nodeMap, error) {
	nodes := c.nodeResolver.AllNames()
	m := make(nodeMap, len(nodes))

	// start by collecting nodes which have content
	for _, cls := range classes {
		nodes, err := c.selector.Shards(ctx, cls)
		if err != nil {
			continue
		}
		for _, node := range nodes {
			if node == leader {
				continue
			}
			nd, ok := m[node]
			if !ok {
				nd = &backup.NodeDescriptor{Classes: make([]string, 0, 5)}
			}
			nd.Classes = append(nd.Classes, cls)
			m[node] = nd
		}
	}

	// leader ensure all backup all classes regardless if they have content or not
	m[leader] = &backup.NodeDescriptor{Classes: slices.Clone(classes)}
	return m, nil
}

// partialStatus tracks status of a single backup operation
type partialStatus struct {
	node string
	*StatusResponse
	err error
}

func CompressionTypeFromLevel(c CompressionLevel) (backup.CompressionType, error) {
	switch c {
	case GzipBestCompression, GzipBestSpeed, GzipDefaultCompression:
		return backup.CompressionGZIP, nil
	case ZstdBestCompression, ZstdBestSpeed, ZstdDefaultCompression:
		return backup.CompressionZSTD, nil
	case NoCompression:
		return backup.CompressionNone, nil
	default:
		return "", fmt.Errorf("invalid compression level: %v", c)
	}
}
