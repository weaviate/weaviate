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

// Package namespaces owns the namespace control-plane state and exposes a
// typed domain API for callers that need direct existence checks. Lookups
// return the RAFT subcommand namespace type.
package namespaces

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/sirupsen/logrus"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	entschema "github.com/weaviate/weaviate/entities/schema"
)

var (
	// ErrBadRequest signals a malformed RAFT command payload or an invalid
	// argument so the apply path can classify it distinctly from
	// legitimate-but-rejected operations.
	ErrBadRequest = errors.New("bad request")

	// ErrAlreadyExists is returned by Create when a namespace with the given
	// name is already present. Callers that need a distinct status for
	// duplicates (e.g. an HTTP handler mapping to 409) should check with
	// errors.Is rather than string-matching the error message.
	ErrAlreadyExists = errors.New("namespace already exists")

	// ErrNotFound is returned by ChangeState and RemoveEntity when the
	// target namespace does not exist. Callers that need a distinct status
	// for missing entries (e.g. an HTTP handler mapping to 404) should
	// check with errors.Is.
	ErrNotFound = errors.New("namespace not found")

	// ErrNamespaceDeleting is returned when a create-like operation, or a
	// shard decision, targets a namespace that exists but is currently being
	// torn down. Distinct from ErrAlreadyExists so REST can render a
	// different conflict message.
	ErrNamespaceDeleting = errors.New("namespace is being deleted")

	// ErrNamespaceGone is returned by apply-time checks when a namespace
	// the caller validated earlier no longer exists.
	ErrNamespaceGone = errors.New("namespace no longer exists")

	// ErrNamespaceNotEmpty is returned by RemoveEntity at the apply layer
	// when the namespace still owns classes, aliases, or DB users.
	ErrNamespaceNotEmpty = errors.New("namespace still has owned resources")

	// ErrInvalidState is a defense-in-depth sentinel for operations called
	// on a namespace whose current state forbids them (e.g. RemoveEntity on
	// an active namespace).
	ErrInvalidState = errors.New("namespace is in an invalid state for this operation")

	// ErrInvalidStateTransition is returned by ChangeState when the target
	// state is unreachable from the namespace's current state.
	ErrInvalidStateTransition = errors.New("invalid namespace state transition")

	// ErrNamespaceSuspended is returned when an operation targets a suspended
	// namespace.
	ErrNamespaceSuspended = errors.New("namespace is suspended")

	// ErrCollectionSuspended is returned when an operation targets a suspended
	// collection.
	ErrCollectionSuspended = errors.New("collection is suspended")

	// ErrNamespaceResuming is returned when an operation targets a namespace
	// that is resuming.
	ErrNamespaceResuming = errors.New("namespace is resuming")

	// ErrStateChangedConcurrently is returned by ChangeState when the stored
	// StateChangeIndex no longer matches the one the caller read before
	// proposing, meaning another state change applied in between. Callers
	// re-read and decide again rather than retrying blindly.
	ErrStateChangedConcurrently = errors.New("namespace state changed concurrently")
)

// reservedNames are refused at Create time. Kept as a package variable (not a
// const) so tests can inspect it; not mutated at runtime. The lowercase/length
// regex lives in entities/schema.ValidateNamespaceNameSyntax so the
// name-resolver can reuse it without forming an import cycle.
var reservedNames = map[string]struct{}{
	"admin":    {},
	"system":   {},
	"default":  {},
	"internal": {},
	"weaviate": {},
	"global":   {},
	"public":   {},
}

// stateTransitions maps a namespace's current state to the states it may flip
// to. A pair absent from the table is refused with [ErrInvalidStateTransition].
// deleting is terminal: re-entry only via RemoveEntity + fresh Create. Every
// other state may reach deleting, so a namespace whose home node died mid-flip
// can still be deleted.
//
//exhaustive:enforce
var stateTransitions = map[cmd.NamespaceState]map[cmd.NamespaceState]struct{}{
	cmd.NamespaceStateActive: {
		cmd.NamespaceStateSuspended: {},
		cmd.NamespaceStateDeleting:  {},
	},
	cmd.NamespaceStateSuspended: {
		cmd.NamespaceStateResuming: {},
		cmd.NamespaceStateActive:   {},
		cmd.NamespaceStateDeleting: {},
	},
	cmd.NamespaceStateResuming: {
		cmd.NamespaceStateActive:    {},
		cmd.NamespaceStateSuspended: {},
		cmd.NamespaceStateDeleting:  {},
	},
	cmd.NamespaceStateDeleting: {},
}

// IsKnownState reports whether s is a namespace state this binary has a case
// for. False means a newer binary wrote s, so refuse rather than read it as
// active. A known state can still keep shards closed, as suspended does.
func IsKnownState(s cmd.NamespaceState) bool {
	// stateTransitions is the only list of states, and exhaustive:enforce fails
	// a state it lacks.
	_, known := stateTransitions[s]
	return known
}

// SchemaNamespaceLister returns the classes and aliases that belong to a
// namespace. The namespace-prefix filtering lives in the adapter, not in the
// schema reader it is built from.
type SchemaNamespaceLister interface {
	ClassesInNamespace(namespace string) ([]string, error)
	AliasesInNamespace(namespace string) []string
}

// Exister exposes read-only access to namespace state. Rather than comparing
// State themselves, callers go through [RequireActive], [AdmitDestructiveApply]
// or [AdmitNamespaceUpdate], or through [ShardsShouldBeOpen] /
// [RequireShardLoadable] to decide about a shard.
type Exister interface {
	GetNamespace(name string) (cmd.Namespace, bool)
}

// Controller owns the namespace control-plane state.
//
// Concurrency contract: hashicorp RAFT invokes Snapshot from a goroutine
// that may run concurrently with Apply, so the RLock inside Snapshot is
// load-bearing, not cosmetic. Applies are serialized by RAFT (write-lock
// semantics); queries take the read-lock. Do not remove the Snapshot
// RLock in a future refactor.
type Controller struct {
	mu         sync.RWMutex
	namespaces map[string]*cmd.Namespace
	logger     logrus.FieldLogger
}

// NewController returns an empty, ready-to-use controller.
func NewController(logger logrus.FieldLogger) *Controller {
	return &Controller{
		namespaces: make(map[string]*cmd.Namespace),
		logger:     logger,
	}
}

// Create inserts a namespace in the [cmd.NamespaceStateActive] state,
// recording index — the RAFT log index of the create command — as its
// StateChangeIndex. The input's State and StateChangeIndex are ignored, so a
// caller cannot choose either. HomeNodes must pass [ValidateHomeNodes].
// Returns [ErrBadRequest] for invalid names, HomeNodes, or a zero index,
// [ErrAlreadyExists] when the name maps to an active namespace, and
// [ErrNamespaceDeleting] when the name is currently being torn down.
func (c *Controller) Create(ns cmd.Namespace, index uint64) error {
	// Storing 0 would make StateChangeIndex indistinguishable from unknown.
	if index == 0 {
		return fmt.Errorf("%w: create index must not be 0", ErrBadRequest)
	}
	if err := ValidateName(ns.Name); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if err := ValidateHomeNodes(ns.HomeNodes); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, ok := c.namespaces[ns.Name]; ok {
		if existing.State == cmd.NamespaceStateDeleting {
			return fmt.Errorf("%w: %q", ErrNamespaceDeleting, ns.Name)
		}
		return fmt.Errorf("%w: %q", ErrAlreadyExists, ns.Name)
	}

	ns.State = cmd.NamespaceStateActive
	ns.StateChangeIndex = index
	c.namespaces[ns.Name] = &ns
	return nil
}

// Update overwrites the stored HomeNodes for an existing namespace.
// HomeNodes must pass [ValidateHomeNodes]. Name, State and StateChangeIndex
// are immutable here. Returns [ErrBadRequest] for an invalid HomeNodes,
// [ErrNotFound] when the namespace does not exist, and
// [ErrNamespaceDeleting] when the namespace is being torn down.
func (c *Controller) Update(ns cmd.Namespace) error {
	if err := ValidateHomeNodes(ns.HomeNodes); err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	existing, ok := c.namespaces[ns.Name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrNotFound, ns.Name)
	}
	if existing.State == cmd.NamespaceStateDeleting {
		return fmt.Errorf("%w: %q", ErrNamespaceDeleting, ns.Name)
	}
	existing.HomeNodes = ns.HomeNodes
	return nil
}

// StateChange carries the two RAFT indexes a state flip needs: one is
// written, the other is compared. Named fields rather than two uint64
// parameters, which a caller could swap without the compiler noticing.
type StateChange struct {
	// AppliedIndex is this apply's RAFT log index. A successful flip stores
	// it as the namespace's new StateChangeIndex.
	AppliedIndex uint64
	// ExpectedIndex is the StateChangeIndex the flip requires the namespace
	// to still be at. 0 skips the check.
	ExpectedIndex uint64
}

// ChangeState transitions a namespace into target and records sc.AppliedIndex
// as the index of that flip. Same-state transitions are idempotent and leave
// the recorded index alone.
//
// A nonzero sc.ExpectedIndex makes the flip conditional: refused with
// [ErrStateChangedConcurrently] unless the stored StateChangeIndex still
// matches, which stops a re-proposed command from undoing a later flip. It is
// checked after the same-state short-circuit, so re-applying a committed
// command still returns nil.
//
// Returns [ErrBadRequest] when target is unknown or sc.AppliedIndex is 0,
// [ErrNotFound] for a missing namespace, and [ErrInvalidStateTransition] for a
// forbidden transition.
func (c *Controller) ChangeState(name string, target cmd.NamespaceState, sc StateChange) error {
	// A stored 0 reads back as "unknown", so the next conditional flip would
	// propose with no precondition at all.
	if sc.AppliedIndex == 0 {
		return fmt.Errorf("%w: applied index must not be 0", ErrBadRequest)
	}
	if !IsKnownState(target) {
		return fmt.Errorf("%w: unknown namespace state %q", ErrBadRequest, target)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	ns, ok := c.namespaces[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	if ns.State == target {
		return nil
	}
	if sc.ExpectedIndex != 0 && ns.StateChangeIndex != sc.ExpectedIndex {
		return fmt.Errorf("%w: %q moved to index %d, expected %d",
			ErrStateChangedConcurrently, name, ns.StateChangeIndex, sc.ExpectedIndex)
	}
	if _, legal := stateTransitions[ns.State][target]; !legal {
		return fmt.Errorf("%w: %q is %s, cannot transition to %s",
			ErrInvalidStateTransition, name, ns.State, target)
	}
	ns.State = target
	ns.StateChangeIndex = sc.AppliedIndex
	return nil
}

// RemoveEntity removes the namespace map entry. Callable only on a
// namespace already marked for deletion; an active namespace returns
// [ErrInvalidState]. Returns [ErrNotFound] when the namespace does not exist.
func (c *Controller) RemoveEntity(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	ns, ok := c.namespaces[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	if ns.State != cmd.NamespaceStateDeleting {
		return fmt.Errorf("%w: %q is not in deleting state", ErrInvalidState, name)
	}
	delete(c.namespaces, name)
	return nil
}

// Get returns the named namespaces. An empty Names slice returns all known
// namespaces; otherwise only the named ones that exist are returned (missing
// names are silently omitted).
func (c *Controller) Get(names ...string) []cmd.Namespace {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if len(names) == 0 {
		out := make([]cmd.Namespace, 0, len(c.namespaces))
		for _, ns := range c.namespaces {
			out = append(out, *ns)
		}
		return out
	}

	out := make([]cmd.Namespace, 0, len(names))
	for _, name := range names {
		if ns, ok := c.namespaces[name]; ok {
			out = append(out, *ns)
		}
	}
	return out
}

// List returns a snapshot copy of all namespaces. Intended for callers that
// need to iterate without holding the lock.
func (c *Controller) List() []cmd.Namespace {
	return c.Get()
}

// Count returns the number of known namespaces. Used by the startup
// invariant check.
func (c *Controller) Count() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.namespaces)
}

// GetNamespace returns a snapshot copy of the namespace by name. ok is
// false when the namespace does not exist.
func (c *Controller) GetNamespace(name string) (ns cmd.Namespace, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	got, ok := c.namespaces[name]
	if !ok {
		return cmd.Namespace{}, false
	}
	return *got, true
}

// ListDeleting returns the names of namespaces currently in the deleting
// state, sorted lexicographically.
func (c *Controller) ListDeleting() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0)
	for name, ns := range c.namespaces {
		if ns.State == cmd.NamespaceStateDeleting {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// Snapshot serializes the entire namespace map. See the Controller godoc for
// why the read lock is required even though Apply is single-threaded.
func (c *Controller) Snapshot() ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return json.Marshal(c.namespaces)
}

// Restore replaces the current state with the snapshot contents. A nil,
// empty or "null" snapshot leaves state empty (fresh bootstrap). Unknown JSON fields
// are tolerated. Entries with empty State are normalized to
// [cmd.NamespaceStateActive]; entries with an unknown State return an
// error so a future binary's snapshot is not silently mis-classified.
// Entries whose HomeNodes fail [ValidateHomeNodes] are also rejected.
func (c *Controller) Restore(snapshot []byte) error {
	if len(snapshot) == 0 {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.namespaces = make(map[string]*cmd.Namespace)
		return nil
	}

	// Decoding and validating scale with the snapshot size and touch only the
	// local map, so they run off-lock: holding the write lock across them
	// blocks every reader for the whole install.
	restored := make(map[string]*cmd.Namespace)
	if err := json.Unmarshal(snapshot, &restored); err != nil {
		c.logger.Errorf("restoring namespaces from snapshot failed with: %v", err)
		return err
	}
	// A "null" snapshot decodes to a nil map; writing into it would panic.
	if restored == nil {
		restored = make(map[string]*cmd.Namespace)
	}
	for name, ns := range restored {
		if ns == nil {
			return fmt.Errorf("namespace %q in snapshot is null", name)
		}
		if err := ValidateHomeNodes(ns.HomeNodes); err != nil {
			return fmt.Errorf("namespace %q in snapshot has invalid home_nodes: %w", name, err)
		}
		if ns.State == "" {
			ns.State = cmd.NamespaceStateActive
			continue
		}
		if !IsKnownState(ns.State) {
			return fmt.Errorf("namespace %q has unknown state %q in snapshot", name, ns.State)
		}
	}

	c.mu.Lock()
	c.namespaces = restored
	c.mu.Unlock()

	c.logger.Info("successfully restored namespaces from snapshot")
	return nil
}

// ValidateName enforces the package's naming contract. It is the single
// source of truth for namespace name validation and is called both from the
// REST handler (for fast 422 rejection without a RAFT round-trip) and from
// the apply path (as a defense-in-depth check).
func ValidateName(name string) error {
	if err := entschema.ValidateNamespaceNameSyntax(name); err != nil {
		return err
	}
	if _, reserved := reservedNames[name]; reserved {
		return fmt.Errorf("namespace name %q is reserved", name)
	}
	return nil
}

// ValidateHomeNodes returns an error unless homeNodes holds at least one entry
// and no empty or repeated one.
func ValidateHomeNodes(homeNodes []string) error {
	if len(homeNodes) == 0 {
		return errors.New("home_nodes must contain at least one entry")
	}
	seen := make(map[string]struct{}, len(homeNodes))
	for _, node := range homeNodes {
		if node == "" {
			return errors.New("home_nodes must not contain an empty entry")
		}
		if _, dup := seen[node]; dup {
			return fmt.Errorf("home_nodes contains %q more than once", node)
		}
		seen[node] = struct{}{}
	}
	return nil
}
