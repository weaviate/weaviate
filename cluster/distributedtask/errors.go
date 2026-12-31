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
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Sentinel errors describing stable, non-retryable FSM rejections from
// [Manager.RecordUnitCompletion], [Manager.UpdateUnitProgress] and similar
// apply paths, and from Store.admitTaskOrMovement before a task is appended.
//
// Classifiers (e.g. reindex_provider.isPermanentRecorderRejection) should
// use errors.Is against ErrPermanentRejection to decide whether to retry.
// The specific sentinels (ErrTaskNotRunning, ErrTaskDoesNotExist, ...) are
// kept so callers that want to log a precise reason can still test for
// them individually.
//
// ## Wire-format / mixed-version note
//
// In a cluster, the FSM error originates on the leader and reaches the
// caller via gRPC (cluster/rpc). gRPC transport collapses Go errors into
// (status.Code, message string) — wrapping with %w on the receiving side
// would lose the sentinel chain.
//
// To survive the round-trip we encode the sentinel identity into the gRPC
// error in two ways (both additive — no proto change required):
//
//  1. A stable [PermanentRejectionRPCCode] = codes.FailedPrecondition on
//     the [google.golang.org/grpc/status.Status]. This is the primary
//     discriminator.
//  2. A stable, machine-readable prefix marker on the error message, e.g.
//     "[dtm-perm/task-not-running] ...". The marker is the per-sentinel
//     fidelity carrier and survives any later %w wrapping because it lives
//     in the string. The marker is NOT user-facing; the human portion of
//     the message follows after the closing bracket.
//
// On the receiving side, [RehydratePermanentRejection] inspects an error
// from a gRPC apply call and re-attaches the appropriate sentinel via
// errors.Join so errors.Is keeps working end-to-end.
//
// Cross-version compatibility:
//   - Old leader → new follower: the leader returns the legacy
//     fmt.Errorf-formatted message without the marker and without
//     codes.FailedPrecondition. The follower's classifier falls back to
//     substring matching of the legacy phrases (with a Warn log so we
//     notice when the fallback fires in prod).
//   - New leader → old follower: the old follower still substring-matches
//     the legacy phrases, which we keep intact inside the new prefixed
//     messages. Both new and old phrasings coexist in the same string.
var (
	// ErrPermanentRejection is the umbrella sentinel matched by every
	// permanent FSM rejection. Classifiers should errors.Is against this.
	ErrPermanentRejection = errors.New("permanent FSM rejection")

	// ErrTaskNotRunning matches "task ... is no longer running".
	ErrTaskNotRunning = errors.New("task is no longer running")

	// ErrTaskDoesNotExist matches "task ... does not exist".
	ErrTaskDoesNotExist = errors.New("task does not exist")

	// ErrUnitAlreadyTerminal matches "unit ... is already terminal".
	ErrUnitAlreadyTerminal = errors.New("unit is already terminal")

	// ErrUnitWrongNode matches "unit ... belongs to node X, not Y".
	ErrUnitWrongNode = errors.New("unit belongs to a different node")

	// ErrTaskNotInFinalizingState matches "task ... cannot be finalized
	// from status ...". Returned by [Manager.MarkTaskFinalized] when a
	// stale RAFT command for a task that has already been cancelled or
	// failed arrives — refusing here avoids overwriting a terminal
	// status the operator (or fail-fast path) committed in the meantime.
	ErrTaskNotInFinalizingState = errors.New("task is not in finalizing state")

	// ErrTaskConflict matches a [ConflictDetector.CheckConflict] rejection: the
	// new task overlaps an in-flight task on shared on-disk state. Deterministic
	// and not retryable until the in-flight task terminates, so it wraps
	// [ErrPermanentRejection] to let the REST submit path map it to 409, not 500.
	ErrTaskConflict = errors.New("task conflicts with an in-flight task")

	// ErrTaskAlreadyRunning is returned by [Manager.AddTask] when a task with the
	// same namespace/ID is already STARTED. The message text "is already running"
	// is a compatibility contract: older peers match on that substring.
	ErrTaskAlreadyRunning = errors.New("task is already running")

	// ErrForceTerminateRefused is a typed rejection from [Manager.ForceTerminateTask].
	ErrForceTerminateRefused = errors.New("force-terminate refused")

	ErrTaskBlockedByReplicaMovement = errors.New("task blocked by an in-flight replica movement")

	ErrTaskReplicasChanged = errors.New("task built against replicas that have since changed")

	ErrTaskTenantsNotHot = errors.New("task names tenants that are not HOT")

	ErrNothingLeftToCancel = errors.New("nothing left to cancel")
)

func NewBlockedByReplicaMovementError(collection string) error {
	return wrapPermanent(ErrTaskBlockedByReplicaMovement,
		fmt.Sprintf("collection %q has a replica movement in flight", collection))
}

func NewReplicasChangedError(collection string) error {
	return wrapPermanent(ErrTaskReplicasChanged,
		fmt.Sprintf("the shards or replicas of collection %q changed while the task was submitted; resubmit it against the current state", collection))
}

func NewTenantsNotHotError(collection string) error {
	return wrapPermanent(ErrTaskTenantsNotHot,
		fmt.Sprintf("some target tenants of collection %q are not HOT; activate them and resubmit", collection))
}

// ErrTaskCompletionPermanent marks an [UnitAwareProvider.OnTaskCompleted]
// failure as deterministically unrecoverable (e.g. target property deleted
// mid-flight, payload unparsable): the [Scheduler] fails the task
// immediately instead of retrying. A plain error is transient and retried
// up to the per-task bound. Distinct from [ErrPermanentRejection] (FSM
// rejections crossing the RAFT/gRPC boundary).
var ErrTaskCompletionPermanent = errors.New("permanent task-completion failure")

// ErrTaskCompletionAwaiting marks an [UnitAwareProvider.OnTaskCompleted]
// error as "another node owns the completion work". On any status the
// [Scheduler] retries next tick, never counts the error against
// maxCompletedCallbackAttempts, and never fails the task for it. It is an
// in-process value; nothing serializes it across RPC.
var ErrTaskCompletionAwaiting = errors.New("task completion awaiting another node")

// PermanentRejectionRPCCode is the gRPC status code used to discriminate
// permanent FSM rejections from generic Internal errors on the wire. It
// is intentionally codes.FailedPrecondition: the FSM is internally
// consistent but the current request cannot be satisfied.
const PermanentRejectionRPCCode = codes.FailedPrecondition

// permanentMarker is the machine-readable prefix tag added to error
// messages so the receiving side can re-hydrate the specific sentinel
// even when the (status.Code, message) gRPC transport has erased the
// underlying error type.
//
// The format is "[dtm-perm/<id>] <human-readable message>".
type permanentMarker struct {
	sentinel error
	id       string
}

var permanentMarkers = []permanentMarker{
	{ErrTaskNotRunning, "task-not-running"},
	{ErrTaskDoesNotExist, "task-not-exist"},
	{ErrUnitAlreadyTerminal, "unit-terminal"},
	{ErrUnitWrongNode, "unit-wrong-node"},
	{ErrTaskNotInFinalizingState, "task-not-finalizing"},
	{ErrTaskConflict, "task-conflict"},
	{ErrTaskAlreadyRunning, "task-already-running"},
	{ErrForceTerminateRefused, "force-terminate-refused"},
	{ErrTaskBlockedByReplicaMovement, "task-blocked-by-movement"},
	{ErrTaskReplicasChanged, "task-replicas-changed"},
	{ErrTaskTenantsNotHot, "task-tenants-not-hot"},
	{ErrNothingLeftToCancel, "nothing-left-to-cancel"},
}

// markerByID looks up a sentinel by its on-wire id.
func markerByID(id string) error {
	for _, m := range permanentMarkers {
		if m.id == id {
			return m.sentinel
		}
	}
	return nil
}

// idForSentinel returns the on-wire id for a sentinel, or "" if none.
func idForSentinel(sentinel error) string {
	for _, m := range permanentMarkers {
		if errors.Is(sentinel, m.sentinel) {
			return m.id
		}
	}
	return ""
}

// wrapPermanent produces an error that:
//   - matches errors.Is(_, sentinel) and errors.Is(_, ErrPermanentRejection)
//   - carries the on-wire marker prefix so the sentinel survives gRPC
//
// The human-readable msg is preserved after the marker so legacy
// substring matching against the old phrasing keeps working for old
// receivers (mixed-version cluster compat).
func wrapPermanent(sentinel error, msg string) error {
	id := idForSentinel(sentinel)
	prefixed := msg
	if id != "" {
		prefixed = fmt.Sprintf("[dtm-perm/%s] %s", id, msg)
	}
	// Chain so errors.Is hits both the specific sentinel and the umbrella.
	return fmt.Errorf("%s: %w", prefixed, errors.Join(sentinel, ErrPermanentRejection))
}

// ToRPCError converts an FSM error into a gRPC error that preserves the
// permanent-rejection classification across the wire. Generic (non-
// permanent) errors are returned as codes.Internal, matching the prior
// behavior in cluster/rpc.
//
// Callers in cluster/rpc/server.go should prefer this helper for any FSM
// path that may return permanent sentinels.
func ToRPCError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrPermanentRejection) {
		return status.Error(PermanentRejectionRPCCode, err.Error())
	}
	return nil // signal to caller "not a DTM permanent rejection; handle normally"
}

// RehydratePermanentRejection inspects an error from a gRPC apply call
// and, if it carries the permanent-rejection signal, returns a new error
// that satisfies errors.Is for the appropriate sentinel(s).
//
// Detection order:
//  1. gRPC status code == PermanentRejectionRPCCode and the message
//     contains "[dtm-perm/<id>]" → re-attach the specific sentinel via
//     errors.Join.
//  2. gRPC status code == PermanentRejectionRPCCode but the marker is
//     missing or unknown → re-attach only the umbrella sentinel
//     (forward-compat: a future sentinel id we don't recognise should
//     still be classified as permanent).
//
// If the error is not a recognised permanent-rejection signal, the
// input is returned unchanged.
func RehydratePermanentRejection(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if st.Code() != PermanentRejectionRPCCode {
		return err
	}
	msg := st.Message()
	id := extractMarkerID(msg)
	if specific := markerByID(id); specific != nil {
		return errors.Join(err, specific, ErrPermanentRejection)
	}
	return errors.Join(err, ErrPermanentRejection)
}

// extractMarkerID returns the sentinel id of the first "[dtm-perm/<id>]"
// marker in msg, or "" if there is none. The marker can sit anywhere in msg
// because the leader may wrap the FSM error before it crosses the wire.
func extractMarkerID(msg string) string {
	_, rest, found := strings.Cut(msg, "[dtm-perm/")
	if !found {
		return ""
	}
	end := strings.Index(rest, "]")
	if end <= 0 {
		return ""
	}
	return rest[:end]
}
