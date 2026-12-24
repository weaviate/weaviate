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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/license"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

var (
	errLocalBackendDBRO = errors.New("local filesystem backend is not viable for backing up a node cluster, try s3 or gcs")
	errIncludeExclude   = errors.New("malformed request: 'include' and 'exclude' cannot both contain values")
	errNothingToRestore = errors.New("nothing to restore: backup has no collections and this restore applies no users or roles")
	// errDedupePlannerMissing refuses dedupeReplicas on a licensed node whose planner was not wired.
	errDedupePlannerMissing = errors.New("dedupeReplicas cannot run because this node has no dedupe planner")
)

// DedupeFeature names deduplicated backups in the license refusal and the startup warning.
const DedupeFeature = "deduplicated backups"

// DedupeModeFunc reports the current dedupe license.Mode; called once per dedupeReplicas create request.
type DedupeModeFunc func() license.Mode

func dedupeOff() license.Mode { return license.FeatureOff }

const (
	errMsgHigherVersion = "unable to restore backup as it was produced by a higher version"
)

type AllBackupsOrder string

const (
	AllBackupsOrderAsc  AllBackupsOrder = "asc"
	AllBackupsOrderDesc AllBackupsOrder = "desc"
)

// Scheduler assigns backup operations to coordinators.
type Scheduler struct {
	// deps
	logger     logrus.FieldLogger
	authorizer authorization.Authorizer
	backupper  *coordinator
	restorer   *coordinator
	backends   BackupBackendProvider
	// dedupeMode gates dedupeReplicas create requests; backupper.dedupePlanner is set only on licensed nodes.
	dedupeMode DedupeModeFunc
	// nil when dynamic DB users are not enabled.
	userLister UserLister
	// nil when RBAC is not enabled.
	roleLister RoleLister
	schema     schemaManger
	// The cluster's configured static API key users, empty when API keys are off.
	// The namespace-strip dry run needs them to tell a global static user from a
	// namespaced dynamic one. Build it with rbac.StaticAPIKeyUsers, so this list
	// is the same one the nodes strip with.
	staticAPIKeyUsers []string
	// The state-machine validators run the same check at apply time.
	namespaces usecasesNamespaces.Exister
}

// NewScheduler creates a new scheduler with two coordinators
func NewScheduler(
	authorizer authorization.Authorizer,
	client client,
	sourcer Selector,
	dedupeMode DedupeModeFunc,
	dedupePlanner DedupePlanner,
	userLister UserLister,
	roleLister RoleLister,
	backends BackupBackendProvider,
	nodeResolver NodeResolver,
	schema schemaManger,
	staticAPIKeyUsers []string,
	rolesAndUsers rolesAndUsersRestorer,
	namespaces usecasesNamespaces.Exister,
	logger logrus.FieldLogger,
) *Scheduler {
	if dedupeMode == nil {
		dedupeMode = dedupeOff
	}
	m := &Scheduler{
		logger:            logger,
		authorizer:        authorizer,
		backends:          backends,
		dedupeMode:        dedupeMode,
		userLister:        userLister,
		roleLister:        roleLister,
		schema:            schema,
		staticAPIKeyUsers: staticAPIKeyUsers,
		namespaces:        namespaces,
		backupper: newCoordinator(
			sourcer,
			client,
			schema,
			logger, nodeResolver, backends, nil, dedupePlanner,
		),
		restorer: newCoordinator(
			sourcer,
			client,
			schema,
			logger, nodeResolver, backends, rolesAndUsers, nil,
		),
	}
	return m
}

func (s *Scheduler) CleanupUnfinishedBackups(ctx context.Context) {
	for _, backend := range s.backends.EnabledBackupBackends() {
		backups, err := backend.AllBackups(ctx)
		if err != nil {
			s.logger.
				WithField("action", "cleanup_unfinished_backups").
				Error(fmt.Errorf("get all backups: %w", err))
			continue
		}
		for _, bak := range backups {
			if backupNotCompleted(bak.Status, bak.Error) {
				bak.Status = backup.Cancelled
				bak.Error = "backup canceled due to node restart"
				// TODO: make compatible with override bucket/path?
				store, err := coordBackend(s.backends, backend.Name(), bak.ID, "", "")
				if err != nil {
					s.logger.WithField("action", "cleanup_unfinished_backups").
						Error(fmt.Errorf("init coordinator store: %w", err))
					continue
				}
				// TODO: make compatible with override bucket/path?
				if err := store.PutMeta(ctx, GlobalBackupFile, bak, "", ""); err != nil {
					s.logger.WithField("action", "cleanup_unfinished_backups").
						Error(fmt.Errorf("update meta file: %w", err))
					continue
				}
			}
		}
	}
}

func backupNotCompleted(status backup.Status, errorStr string) bool {
	return status == backup.Started ||
		status == backup.Transferred ||
		status == backup.Transferring ||
		strings.Contains(errorStr, "might be down")
}

func (s *Scheduler) Backup(ctx context.Context, pr *models.Principal, req *BackupRequest,
) (_ *models.BackupCreateResponse, err error) {
	defer func(begin time.Time) {
		logOperation(s.logger, "try_backup", req.ID, req.Backend, begin, err)
	}(time.Now())

	explicitInclude := len(req.Include) > 0

	var explicit []string
	if explicitInclude {
		// Copy Include because authorization.Backups uppercases its input in place.
		includeCopy := append([]string(nil), req.Include...)
		explicit = append(explicit, authorization.Backups(includeCopy...)...)
	}
	// Pattern entries are checked in resolveUsers and resolveRoles.
	if ids := literalIDs(req.IncludeUsers); len(ids) > 0 {
		explicit = append(explicit, authorization.BackupUsers(ids...)...)
	}
	if ids := literalIDs(req.IncludeRoles); len(ids) > 0 {
		explicit = append(explicit, authorization.BackupRoles(ids...)...)
	}
	if err := authorizeBackupResources(ctx, s.authorizer.Authorize, pr, authorization.CREATE, explicit); err != nil {
		return nil, err
	}

	store, err := coordBackend(s.backends, req.Backend, req.ID, req.Bucket, req.Path)
	if err != nil {
		err = fmt.Errorf("no backup backend %q: %w, did you enable the right module?", req.Backend, err)
		return nil, backup.NewErrUnprocessable(err)
	}

	selection, err := s.validateBackupRequest(ctx, store, pr, req)
	if err != nil {
		if errors.As(err, &authzerrors.Forbidden{}) {
			return nil, err
		}
		return nil, backup.NewErrUnprocessable(withReindexRefusalHint(err))
	}

	// After validation so an unauthorized caller never learns the flag or license state; restores are never gated.
	if req.DedupeReplicas {
		if err := s.dedupeGate(); err != nil {
			return nil, err
		}
	}

	carriedAssignments, err := rbac.MergeSnapshots(selection.userBuiltInAssignments, selection.oidcBuiltInAssignments)
	if err != nil {
		return nil, backup.NewErrUnprocessable(fmt.Errorf("merge built-in role assignments: %w", err))
	}

	if err := store.Initialize(ctx, req.Bucket, req.Path); err != nil {
		return nil, fmt.Errorf("init uploader: %w", err)
	}
	breq := Request{
		Method:                          OpCreate,
		ID:                              req.ID,
		Backend:                         req.Backend,
		Classes:                         selection.classes,
		Users:                           selection.users,
		Roles:                           selection.roles,
		SkipUsers:                       selection.skipUsers,
		SkipRoles:                       selection.skipRoles,
		Compression:                     req.Compression,
		Bucket:                          req.Bucket,
		Path:                            req.Path,
		BaseBackupID:                    req.BaseBackupID,
		DedupeReplicas:                  req.DedupeReplicas,
		DedupeConvergenceTimeoutSeconds: req.DedupeConvergenceTimeoutSeconds,
		BaseChainDeduped:                selection.baseChainDeduped,
		BaseDedupeDesignations:          selection.baseDesignations,

		BuiltInRoleAssignments: carriedAssignments,
	}
	if err := s.backupper.Backup(ctx, store, &breq); err != nil {
		return nil, err
	} else {
		st := s.backupper.lastOp.get()
		status := string(st.Status)
		return &models.BackupCreateResponse{
			Classes: selection.classes,
			ID:      req.ID,
			Backend: req.Backend,
			Status:  &status,
			Path:    st.Path, // The HomeDir, not the override path
			Bucket:  st.OverrideBucket,
		}, nil
	}
}

// dedupeGate refuses a dedupeReplicas create request unless this node runs the feature licensed and wired.
func (s *Scheduler) dedupeGate() error {
	switch s.dedupeMode() {
	case license.FeatureOff:
		return backup.NewErrUnprocessable(fmt.Errorf("dedupeReplicas is not enabled on this cluster; set BACKUP_DEDUPE_ENABLED=true (runtime config: backup_dedupe_enabled) or retry without the option"))
	case license.FeatureLicensed:
		if s.backupper.dedupePlanner == nil {
			return errDedupePlannerMissing
		}
		return nil
	case license.FeatureUnlicensed:
	}
	return license.Required(DedupeFeature)
}

// Restore loads the backup and restores classes in temporary directories on the filesystem.
// The final backup restoration is orchestrated by the raft store.
func (s *Scheduler) Restore(ctx context.Context, pr *models.Principal,
	req *BackupRequest, overwriteAlais bool,
) (_ *models.BackupRestoreResponse, err error) {
	defer func(begin time.Time) {
		logOperation(s.logger, "try_restore", req.ID, req.Backend, begin, err)
	}(time.Now())

	explicitInclude := len(req.Include) > 0

	if explicitInclude {
		// Copy Include because authorization.Backups uppercases its input in place.
		includeCopy := append([]string(nil), req.Include...)
		if err := authorizeBackupResources(ctx, s.authorizer.Authorize, pr, authorization.CREATE, authorization.Backups(includeCopy...)); err != nil {
			return nil, err
		}
	}

	store, err := coordBackend(s.backends, req.Backend, req.ID, req.Bucket, req.Path)
	if err != nil {
		err = fmt.Errorf("no backup backend %q: %w, did you enable the right module?", req.Backend, err)
		return nil, backup.NewErrUnprocessable(err)
	}
	meta, err := s.validateRestoreRequest(ctx, store, pr, req)
	if err != nil {
		if errors.Is(err, errMetaNotFound) {
			return nil, backup.NewErrNotFound(err)
		}
		if errors.As(err, &authzerrors.Forbidden{}) {
			return nil, err
		}
		return nil, backup.NewErrUnprocessable(err)
	}

	schema, userBlob, rbacBlob, err := s.fetchSchema(ctx, req.Backend, req.Bucket, req.Path, meta)
	if err != nil {
		return nil, err
	}
	// A node ignoring a skip flag can upload an excluded snapshot.
	// Applying that snapshot would replace this cluster's users or roles.
	if meta.SkipUsers && len(userBlob) > 0 {
		s.logger.WithField("action", "try_restore").WithField("backup_id", req.ID).
			Warn("discarding the user snapshot: 'includeUsers' matched no user at backup time, a participant uploaded one anyway")
	}
	if meta.SkipRoles && len(rbacBlob) > 0 {
		s.logger.WithField("action", "try_restore").WithField("backup_id", req.ID).
			Warn("discarding the RBAC snapshot: 'includeRoles' matched no role at backup time, a participant uploaded one anyway")
	}
	if meta.SkipUsers {
		userBlob = nil
	}
	if meta.SkipRoles {
		rbacBlob = nil
	}
	// Build the role blob to apply before the strip and reference checks below,
	// so those checks see the rows that will be applied. rolesOptions=noRestore
	// applies no role blob, so it skips this block and its decode errors.
	//
	// The backup's dynamic-user role assignments apply only with the backup's
	// users. No backup users apply when usersOptions=noRestore, when dynamic users
	// are disabled on this node, or when the backup has no user snapshot. Then
	// the backup's dynamic-user rows are replaced with this node's current ones.
	// Just before dispatch, the coordinator drops any of those rows that this
	// node no longer holds.
	blobs := rolesAndUsersBlobs{}
	if req.RbacRestoreOption != models.RestoreConfigRolesOptionsNoRestore && s.roleLister != nil {
		// The merge and the replacement below run before authorization and wrap
		// the raw decode error of an undecodable backup blob.
		if _, err := rbac.SnapshotRoleNames(rbacBlob); err != nil {
			return nil, s.unreadableSnapshot(meta.ID, authorization.BackupPrincipalRoles, err)
		}
		if rbacBlob, err = rbac.MergeSnapshots(rbacBlob, meta.BuiltInRoleAssignments); err != nil {
			return nil, backup.NewErrUnprocessable(fmt.Errorf("merge built-in role assignments: %w", err))
		}
		if req.UserRestoreOption == models.RestoreConfigUsersOptionsNoRestore || s.userLister == nil || len(userBlob) == 0 {
			current, err := s.roleLister.Snapshot()
			if err != nil {
				return nil, err
			}
			if rbacBlob, err = rbac.ReplaceDynamicUserAssignments(rbacBlob, current, s.staticAPIKeyUsers); err != nil {
				return nil, backup.NewErrUnprocessable(fmt.Errorf("replace dynamic user assignments: %w", err))
			}
			blobs.refreshRoles = func(roles []byte) ([]byte, error) {
				current, err := s.roleLister.Snapshot()
				if err != nil {
					return nil, err
				}
				return rbac.DropMissingDynamicUserAssignments(roles, current, s.staticAPIKeyUsers)
			}
		}
	}

	// A nil lister means that subsystem is disabled. Its blob stays empty, so
	// nothing is applied for it.
	if req.RbacRestoreOption != models.RestoreConfigRolesOptionsNoRestore {
		if s.roleLister != nil {
			blobs.roles = rbacBlob
		} else if len(rbacBlob) > 0 {
			s.logSubsystemDisabled(req.ID, "roles", "RBAC")
		}
	}
	if req.UserRestoreOption != models.RestoreConfigUsersOptionsNoRestore {
		if s.userLister != nil {
			blobs.users = userBlob
		} else if len(userBlob) > 0 {
			s.logSubsystemDisabled(req.ID, "users", "dynamic user management")
		}
	}

	// The restore descriptor records what this restore applies. The restore,
	// its status, and its cancellation all authorize from these flags.
	meta.SkipUsers = len(blobs.users) == 0
	meta.SkipRoles = len(blobs.roles) == 0
	// A restore that applies nothing would authorize nothing below, yet still
	// take the restore slot and overwrite the restore descriptor.
	if len(meta.Classes()) == 0 && meta.SkipUsers && meta.SkipRoles {
		return nil, backup.NewErrUnprocessable(errNothingToRestore)
	}

	// Authorize the blobs this restore applies before validateNamespaceStripping
	// and validateNamespaceReferences parse them, because their errors name the
	// users and roles inside.
	if err := s.authorizeBackupPrincipals(ctx, pr, authorization.CREATE, restorePrincipalResources(meta)); err != nil {
		return nil, err
	}
	if err := s.authorizeRestoredIDs(ctx, pr, meta, blobs); err != nil {
		return nil, err
	}

	if err := validateShardNames(schema, meta.Classes()); err != nil {
		return nil, backup.NewErrUnprocessable(err)
	}

	if err := s.validateNamespaceStripping(ctx, schema, blobs.users, blobs.roles, meta.Classes(), req.UserRestoreOption, req.RbacRestoreOption); err != nil {
		return nil, backup.NewErrUnprocessable(err)
	}

	if err := s.validateNamespaceReferences(blobs.users, blobs.roles, req.UserRestoreOption, req.RbacRestoreOption); err != nil {
		return nil, backup.NewErrUnprocessable(err)
	}

	status := string(backup.Started)
	data := &models.BackupRestoreResponse{
		Backend: req.Backend,
		ID:      req.ID,
		Path:    store.HomeDir(req.Bucket, req.Path),
		Classes: meta.Classes(),
	}

	rReq := Request{
		Method:                OpRestore,
		NodeMapping:           req.NodeMapping,
		ID:                    req.ID,
		Backend:               req.Backend,
		Compression:           req.Compression,
		Classes:               meta.Classes(),
		Bucket:                req.Bucket,
		Path:                  req.Path,
		UserRestoreOption:     req.UserRestoreOption,
		RbacRestoreOption:     req.RbacRestoreOption,
		RestoreOverwriteAlias: overwriteAlais,
	}
	err = s.restorer.Restore(ctx, store, &rReq, meta, schema, blobs)
	if err != nil {
		status = string(backup.Failed)
		data.Error = err.Error()
		return nil, err
	}

	data.Status = &status
	return data, nil
}

// filterBackupableClasses returns the classes authorized for the requested action.
// Empty input requires no authorization. If no supplied class is authorized, it
// returns Forbidden. Other authorization errors become Unprocessable.
func (s *Scheduler) filterBackupableClasses(ctx context.Context, pr *models.Principal, verb string, classes []string) ([]string, error) {
	if len(classes) == 0 {
		return classes, nil
	}
	resources := make([]string, len(classes))
	for i, c := range classes {
		resources[i] = authorization.Backups(c)[0]
	}
	permitted, err := s.permittedBackupResources(ctx, pr, verb, resources)
	if err != nil {
		return nil, backup.NewErrUnprocessable(err)
	}
	allowed := make([]string, 0, len(classes))
	for i, c := range classes {
		if permitted[resources[i]] {
			allowed = append(allowed, c)
		}
	}
	if len(allowed) == 0 {
		// Authorize writes one audit denial, for the wildcard resource the error names.
		// A grant can match the text "*" and still match none of these classes.
		// WithCover makes Authorize refuse that grant.
		if err := s.authorizer.Authorize(authorization.WithCover(ctx), pr, verb, authorization.Backups()...); err != nil && !errors.As(err, &authzerrors.Forbidden{}) {
			return nil, backup.NewErrUnprocessable(err)
		}
		return nil, backupsForbidden(pr, verb, authorization.Backups()[0])
	}
	return allowed, nil
}

// authorizeBackupResources checks verb on resources in the given order. authorize
// is the Authorizer's Authorize or AuthorizeSilent.
//
// A wildcard needs one grant that matches every ID, so it is checked under
// authorization.WithCover. A grant such as "[^x]*" matches the text "*" but not
// every ID, and WithCover refuses it.
//
// An ID is checked as a plain name. WithCover would read a '.' in the ID as a
// pattern.
//
// Empty resources make no call, because the rbac authorizer returns an error for
// a call without resources, even for root.
func authorizeBackupResources(ctx context.Context,
	authorize func(context.Context, *models.Principal, string, ...string) error,
	pr *models.Principal, verb string, resources []string,
) error {
	for len(resources) > 0 {
		callCtx, wildcard := ctx, isWildcardResource(resources[0])
		if wildcard {
			callCtx = authorization.WithCover(ctx)
		}
		n := slices.IndexFunc(resources, func(r string) bool { return isWildcardResource(r) != wildcard })
		if n < 0 {
			n = len(resources)
		}
		if err := authorize(callCtx, pr, verb, resources[:n]...); err != nil {
			return err
		}
		resources = resources[n:]
	}
	return nil
}

// isWildcardResource reports whether resource stands for every ID of its kind,
// such as "backups/users/*".
func isWildcardResource(resource string) bool {
	return strings.HasSuffix(resource, "/*")
}

// recordGrant writes the audit grant line for a permission AuthorizeSilent
// just found on the same verb and resources. The Authorizer has no grant-only
// audit call, so the line is written by re-authorizing.
func (s *Scheduler) recordGrant(ctx context.Context, pr *models.Principal, verb string, resources []string) error {
	return s.authorizer.Authorize(ctx, pr, verb, resources...)
}

// requireWholeStore fails unless pr may back up the whole store of kind, which
// an omitted includeUsers or includeRoles backs up. One grant of pr must match
// every ID the store could hold, so the answer does not depend on the IDs it
// holds. The check of ids, the store's current IDs, is a backstop: it refuses
// only if the cover check passed a grant that misses one of them.
func (s *Scheduler) requireWholeStore(ctx context.Context, pr *models.Principal, ids []string,
	kind authorization.BackupPrincipalKind,
) error {
	if err := s.authorizer.Authorize(authorization.WithCover(ctx), pr, authorization.CREATE, authorization.BackupPrincipals(kind)...); err != nil {
		return principalsRefusal(pr, kind, err)
	}
	return principalsRefusal(pr, kind, s.requirePermittedIDs(ctx, pr, ids, kind))
}

// requirePatternsCovered fails unless, for each pattern entry of include, one
// grant of pr matches every ID the pattern could match. The answer does not
// depend on the IDs the store holds.
func (s *Scheduler) requirePatternsCovered(ctx context.Context, pr *models.Principal, include []string,
	kind authorization.BackupPrincipalKind,
) error {
	patterns := s.canonicalIDs(slices.DeleteFunc(slices.Clone(include), func(id string) bool { return !isWildcard(id) }))
	for i, pattern := range patterns {
		patterns[i] = selectorToGrant(pattern)
	}
	return principalsRefusal(pr, kind, s.authorizer.Authorize(authorization.WithCover(ctx), pr, authorization.CREATE,
		authorization.BackupPrincipals(kind, patterns...)...))
}

// selectorToGrant writes a selector pattern as the regex a grant stores. The
// cover check reads no regex syntax beyond '.' and ".*", so a pattern holding
// other syntax, such as "[ab]*", becomes ".*", which matches more.
func selectorToGrant(pattern string) string {
	if strings.ContainsAny(pattern, `\+()[]{}|^$`) {
		return ".*"
	}
	return strings.NewReplacer("*", ".*", "?", ".").Replace(pattern)
}

// principalsRefusal turns a Forbidden err from a create's users or roles check
// into a Forbidden that names only the kind wildcard and the two ways out. Its
// text is the same whichever ID or pattern was refused. Any other err is
// returned as is.
func principalsRefusal(pr *models.Principal, kind authorization.BackupPrincipalKind, err error) error {
	if !errors.As(err, &authzerrors.Forbidden{}) {
		return err
	}
	field := "includeUsers"
	if kind == authorization.BackupPrincipalRoles {
		field = "includeRoles"
	}
	return fmt.Errorf("%w: the backup selects %s you may not back up; get one manage_backups permission that covers each wildcard you send, or '*' if you omit '%s', or send '%s': [] to leave them out",
		backupsForbidden(pr, authorization.CREATE, authorization.BackupPrincipals(kind)[0]), kind, field, field)
}

// permittedPrincipalIDs returns, sorted, the IDs among ids whose resource pr may
// act on with verb, and whether that is all of them. Each resource is built
// from the ID's canonical form.
func (s *Scheduler) permittedPrincipalIDs(ctx context.Context, pr *models.Principal, verb string, ids []string,
	kind authorization.BackupPrincipalKind,
) (permitted []string, all bool, err error) {
	ids = slices.Compact(slices.Sorted(slices.Values(ids)))
	if len(ids) == 0 {
		return nil, true, nil
	}
	canonical := make([]string, len(ids))
	for i, id := range ids {
		canonical[i] = s.canonicalID(id)
	}
	resources := authorization.BackupPrincipals(kind, canonical...)
	allowed, err := s.permittedBackupResources(ctx, pr, verb, slices.Compact(slices.Sorted(slices.Values(resources))))
	if err != nil {
		return nil, false, err
	}
	for i, id := range ids {
		if allowed[resources[i]] {
			permitted = append(permitted, id)
		}
	}
	return permitted, len(permitted) == len(ids), nil
}

// authorizeRestoredIDs requires CREATE on every user and role the restore
// writes or deletes: per applied subsystem, the IDs this cluster holds now,
// the IDs the snapshot carries, and the IDs meta names. A refusal names only
// the kind wildcard, so the error does not reveal which ID exists. Built-in role names
// in the snapshot rows count, since the restore writes their assignments. Of the
// roles this cluster holds now, admin and viewer count too: they are API-managed,
// and the restore replaces their API-made assignments. The env-configured
// built-ins do not count: the restore re-applies their assignments from config.
//
// The caller has already passed the wildcard check, which needs a grant that
// matches every ID. This second check refuses only if the first one passed a
// grant that misses one of these IDs.
func (s *Scheduler) authorizeRestoredIDs(ctx context.Context, pr *models.Principal,
	meta *backup.DistributedBackupDescriptor, blobs rolesAndUsersBlobs,
) error {
	if !meta.SkipUsers {
		ids, err := apikey.SnapshotUserIDs(blobs.users)
		if err != nil {
			return s.unreadableSnapshot(meta.ID, authorization.BackupPrincipalUsers, err)
		}
		ids = slices.Concat(ids, meta.UserList(), s.userLister.ListAllUsers())
		if err := s.requirePermittedIDs(ctx, pr, ids, authorization.BackupPrincipalUsers); err != nil {
			return err
		}
	}
	if !meta.SkipRoles {
		names, err := rbac.SnapshotRoleNames(blobs.roles)
		if err != nil {
			return s.unreadableSnapshot(meta.ID, authorization.BackupPrincipalRoles, err)
		}
		current, err := s.roleLister.ListAllRoles()
		if err != nil {
			return fmt.Errorf("list all roles: %w", err)
		}
		current = slices.DeleteFunc(slices.Clone(current), func(r string) bool {
			return slices.Contains(authorization.BuiltInRoles, r) && !slices.Contains(authorization.ApiManagedBuiltInRoles, r)
		})
		names = slices.Concat(names, meta.RoleList(), current)
		if err := s.requirePermittedIDs(ctx, pr, names, authorization.BackupPrincipalRoles); err != nil {
			return err
		}
	}
	return nil
}

// requirePermittedIDs fails with Forbidden on the kind wildcard unless pr may
// restore every ID in ids. The refusal is also audited on the kind wildcard,
// because FilterAuthorizedResources writes no denial and the earlier wildcard
// Authorize passed.
func (s *Scheduler) requirePermittedIDs(ctx context.Context, pr *models.Principal, ids []string,
	kind authorization.BackupPrincipalKind,
) error {
	_, all, err := s.permittedPrincipalIDs(ctx, pr, authorization.CREATE, ids, kind)
	if err != nil {
		return err
	}
	if !all {
		return s.denyPrincipals(ctx, pr, kind)
	}
	return nil
}

// denyPrincipals audits a CREATE denial on the kind wildcard and returns the
// Forbidden naming it.
func (s *Scheduler) denyPrincipals(ctx context.Context, pr *models.Principal, kind authorization.BackupPrincipalKind) error {
	wildcard := authorization.BackupPrincipals(kind)[0]
	if a, ok := s.authorizer.(denialAuditor); ok {
		if err := a.AuditDenial(ctx, pr, authorization.CREATE, wildcard); err != nil {
			return err
		}
	}
	return backupsForbidden(pr, authorization.CREATE, wildcard)
}

// denialAuditor is an Authorizer with an audit log, such as rbac.Manager.
type denialAuditor interface {
	AuditDenial(ctx context.Context, principal *models.Principal, verb, resource string) error
}

// unreadableSnapshot is the error for a users or roles snapshot that does not
// decode. It leaves out the decode error, since encoding/json names the map key
// of a mistyped value and the caller may not see that ID. The log keeps the
// full error.
func (s *Scheduler) unreadableSnapshot(backupID string, kind authorization.BackupPrincipalKind, err error) error {
	s.logger.WithField("action", "try_restore").WithField("backup_id", backupID).
		Warnf("cannot read the %s snapshot: %v", kind, err)
	return backup.NewErrUnprocessable(fmt.Errorf("the backup's %s snapshot cannot be read", kind))
}

// literalIDs returns the non-pattern entries of an includeUsers or includeRoles
// list, sorted and deduplicated.
func literalIDs(include []string) []string {
	ids := slices.DeleteFunc(slices.Clone(include), isWildcard)
	slices.Sort(ids)
	return slices.Compact(ids)
}

// restorePrincipalResources returns the users and roles resources a restore,
// its status, and its cancellation require: the kind wildcard of each
// subsystem the restore descriptor meta does not skip. Applying a snapshot
// replaces that subsystem's whole store, deleting every entry the snapshot
// does not carry, so the IDs meta names never narrow it. A nil meta means it
// could not be read; that requires both wildcards.
func restorePrincipalResources(meta *backup.DistributedBackupDescriptor) []string {
	if meta == nil {
		return append(authorization.BackupUsers(), authorization.BackupRoles()...)
	}
	var resources []string
	if !meta.SkipUsers {
		resources = append(resources, authorization.BackupUsers()...)
	}
	if !meta.SkipRoles {
		resources = append(resources, authorization.BackupRoles()...)
	}
	return resources
}

// backupPrincipalResources returns the users and roles resources the content
// of the backup descriptor meta requires: none for a skipped subsystem, the
// named IDs, or the kind wildcard for an empty list. A nil meta means it could
// not be read; that requires both wildcards.
func (s *Scheduler) backupPrincipalResources(meta *backup.DistributedBackupDescriptor) []string {
	if meta == nil {
		return append(authorization.BackupUsers(), authorization.BackupRoles()...)
	}
	var resources []string
	if !meta.SkipUsers {
		resources = append(resources, authorization.BackupUsers(s.canonicalIDs(meta.UserList())...)...)
	}
	if !meta.SkipRoles {
		resources = append(resources, authorization.BackupRoles(s.canonicalIDs(meta.RoleList())...)...)
	}
	return resources
}

// canonicalIDs returns ids in the one form the checks compare: sorted,
// deduplicated, and stripped of their namespace qualifier when this cluster
// has namespaces disabled, since permissions here name IDs as they exist
// here. Users and roles must strip identically. Empty in, empty out; the
// resource builders map an empty list to the kind wildcard.
func (s *Scheduler) canonicalIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, s.canonicalID(id))
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// canonicalID is canonicalIDs for one ID.
func (s *Scheduler) canonicalID(id string) string {
	if s.schema.NamespacesEnabled() {
		return id
	}
	return namespacing.StripQualification(id)
}

// permittedBackupResources returns which of resources pr may act on with verb,
// through FilterAuthorizedResources, which writes no denial to the audit log.
// adminlist refuses the whole list with Forbidden, which permits none of it.
//
// Unlike authorizeBackupResources, it does not treat wildcards differently from
// IDs. The caller passes wildcards in their own call, under authorization.WithCover.
func (s *Scheduler) permittedBackupResources(ctx context.Context, pr *models.Principal, verb string, resources []string) (map[string]bool, error) {
	permitted := make(map[string]bool, len(resources))
	if len(resources) == 0 {
		return permitted, nil
	}
	allowed, err := s.authorizer.FilterAuthorizedResources(ctx, pr, verb, resources...)
	if err != nil && !errors.As(err, &authzerrors.Forbidden{}) {
		return nil, err
	}
	for _, r := range allowed {
		permitted[r] = true
	}
	return permitted, nil
}

// authorizeBackupClasses authorizes verb on classes read from a backup
// descriptor and denies with backupsForbidden. With no classes, it authorizes
// verb on the collections wildcard.
func (s *Scheduler) authorizeBackupClasses(ctx context.Context, pr *models.Principal, verb string, classes []string) error {
	err := authorizeBackupResources(ctx, s.authorizer.Authorize, pr, verb, authorization.Backups(classes...))
	if errors.As(err, &authzerrors.Forbidden{}) {
		return backupsForbidden(pr, verb, authorization.Backups()[0])
	}
	return err
}

// backupsForbidden builds the Forbidden error for entities the caller did not
// name. The error names the wildcard resource, such as "backups/collections/*",
// because the caller may not see the entities themselves, and it names the
// action a role can grant, such as read_backups.
func backupsForbidden(pr *models.Principal, verb, resource string) error {
	action := verb
	if perm, err := conv.PathToPermission(verb, resource); err == nil && perm.Action != nil {
		action = *perm.Action
	}
	return authzerrors.NewForbidden(pr, action, resource)
}

// denyBackupByID adds to authErr, a denial of op on backup id, a reason that
// holds whether or not the backup, or its restore if restoreLookup, exists, so its
// text does not reveal which. It logs readErrs the denial hides: a backend failure,
// but not a missing or partial descriptor or a refused request.
func (s *Scheduler) denyBackupByID(authErr error, op Op, verb, id string, restoreLookup bool, readErrs ...error) error {
	if !errors.As(authErr, &authzerrors.Forbidden{}) {
		return authErr
	}
	for _, err := range readErrs {
		if descriptorReadFailed(err) && !errors.As(err, &backup.ErrUnprocessable{}) {
			s.logger.WithField("action", op).WithField("backup_id", id).
				Warnf("denied a caller without the wildcard backup permission, since the descriptor could not be read: %v", err)
		}
	}
	may := "manage"
	if verb == authorization.READ {
		may = "read"
	}
	if restoreLookup {
		return fmt.Errorf("%w: no restore of backup %q was found at this location, or it includes collections you may not %s",
			authErr, id, may)
	}
	return fmt.Errorf("%w: backup %q was not found at this location or includes collections you may not %s", authErr, id, may)
}

// descriptorReadFailed reports whether err is a backend failure to read a
// descriptor, rather than a missing one or a partial one mid-write.
func descriptorReadFailed(err error) bool {
	var syntaxErr *json.SyntaxError
	return err != nil && !errors.As(err, &backup.ErrNotFound{}) && !errors.As(err, &syntaxErr)
}

// authorizeBackupContent authorizes verb on what the descriptor meta records: its
// collections, and principals, its users and roles resources. For a backup that
// holds users or roles and no collection, grants covering principals are enough.
// Without them, such a backup is checked as a nil meta is, against the
// collections wildcard first, so a refusal does not reveal that it exists.
func (s *Scheduler) authorizeBackupContent(ctx context.Context, pr *models.Principal, verb string, op Op, id string,
	meta *backup.DistributedBackupDescriptor, principals []string, readErrs ...error,
) error {
	var classes []string
	if meta != nil {
		classes = meta.Classes()
	}
	if meta != nil && len(classes) == 0 && len(principals) > 0 {
		err := authorizeBackupResources(ctx, s.authorizer.AuthorizeSilent, pr, verb, principals)
		if err == nil {
			return s.recordGrant(ctx, pr, verb, principals)
		}
		if !errors.As(err, &authzerrors.Forbidden{}) {
			return err
		}
	}
	if err := s.authorizeBackupClasses(ctx, pr, verb, classes); err != nil {
		return s.denyBackupByID(err, op, verb, id, op == OpRestore, readErrs...)
	}
	return s.authorizeBackupPrincipals(ctx, pr, verb, principals)
}

// authorizeBackupByID authorizes the caller against the classes recorded in the
// first readable of filenames, and against the users and roles resources
// principals derives from that descriptor. Without a readable descriptor both
// checks fall back to their wildcards. Only a caller who passes gets a read
// error of filenames[0] other than not-found.
func (s *Scheduler) authorizeBackupByID(ctx context.Context, principal *models.Principal, verb string, op Op,
	store coordStore, overrideBucket, overridePath string,
	principals func(*backup.DistributedBackupDescriptor) []string, filenames ...string,
) error {
	var meta *backup.DistributedBackupDescriptor
	readErrs := make([]error, 0, len(filenames))
	for _, filename := range filenames {
		m, err := metaWithRetry(ctx, store, filename, overrideBucket, overridePath)
		if err == nil {
			meta = m
			break
		}
		readErrs = append(readErrs, err)
	}
	if err := s.authorizeBackupContent(ctx, principal, verb, op, store.backupId, meta, principals(meta), readErrs...); err != nil {
		return err
	}
	if len(readErrs) > 0 && descriptorReadFailed(readErrs[0]) {
		return readErrs[0]
	}
	return nil
}

// authorizeBackupPrincipals authorizes verb on users and roles resources. The
// error of a denial names a wildcard, never an ID. It names the users wildcard if
// any users resource is refused, and the roles wildcard otherwise.
func (s *Scheduler) authorizeBackupPrincipals(ctx context.Context, pr *models.Principal, verb string, resources []string) error {
	err := authorizeBackupResources(ctx, s.authorizer.Authorize, pr, verb, resources)
	if !errors.As(err, &authzerrors.Forbidden{}) {
		return err
	}
	usersWildcard := authorization.BackupUsers()[0]
	usersPrefix := strings.TrimSuffix(usersWildcard, "*")
	users := slices.DeleteFunc(slices.Clone(resources), func(r string) bool { return !strings.HasPrefix(r, usersPrefix) })
	if len(users) > 0 {
		err := authorizeBackupResources(ctx, s.authorizer.AuthorizeSilent, pr, verb, users)
		if errors.As(err, &authzerrors.Forbidden{}) {
			return backupsForbidden(pr, verb, usersWildcard)
		}
		if err != nil {
			return err
		}
	}
	return backupsForbidden(pr, verb, authorization.BackupRoles()[0])
}

const metaReadAttempts = 3

// metaWithRetry reads the backup meta, retrying briefly on a partial file mid-write
// (json.SyntaxError) so a class-scoped caller can resolve the real classes for a
// class-aware authz check. ErrNotFound and other errors return immediately.
func metaWithRetry(ctx context.Context, store coordStore, filename, overrideBucket, overridePath string,
) (*backup.DistributedBackupDescriptor, error) {
	var (
		meta *backup.DistributedBackupDescriptor
		err  error
	)
	for attempt := range metaReadAttempts {
		meta, err = store.Meta(ctx, filename, overrideBucket, overridePath)
		if err == nil {
			return meta, nil
		}
		var syntaxErr *json.SyntaxError
		if !errors.As(err, &syntaxErr) || attempt == metaReadAttempts-1 {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil, err
}

func (s *Scheduler) BackupStatus(ctx context.Context, principal *models.Principal,
	backend, backupID, overrideBucket, overridePath string,
) (_ *Status, err error) {
	defer func(begin time.Time) {
		logOperation(s.logger, "backup_status", backupID, backend, begin, err)
	}(time.Now())
	store, err := coordBackend(s.backends, backend, backupID, overrideBucket, overridePath)
	if err != nil {
		err = fmt.Errorf("no backup provider %q: %w, did you enable the right module?", backend, err)
		return nil, backup.NewErrUnprocessable(err)
	}

	if err := s.authorizeBackupByID(ctx, principal, authorization.READ, OpCreate, store, overrideBucket, overridePath,
		s.backupPrincipalResources, GlobalBackupFile); err != nil {
		return nil, err
	}

	req := &StatusRequest{Method: OpCreate, ID: backupID, Backend: backend, Bucket: store.bucket, Path: store.path}
	st, err := s.backupper.OnStatus(ctx, store, req)
	if err != nil {
		if errors.Is(err, errMetaNotFound) {
			return nil, backup.NewErrNotFound(err)
		}
		return nil, err
	}
	return st, nil
}

func (s *Scheduler) RestorationStatus(ctx context.Context, principal *models.Principal, backend, backupID, overrideBucket, overridePath string,
) (_ *Status, err error) {
	defer func(begin time.Time) {
		logOperation(s.logger, "restoration_status", backupID, backend, begin, err)
	}(time.Now())
	store, err := coordBackend(s.backends, backend, backupID, overrideBucket, overridePath)
	if err != nil {
		err = fmt.Errorf("no backup provider %q: %w, did you enable the right module?", backend, err)
		return nil, backup.NewErrUnprocessable(err)
	}
	// Before a restore starts, its status is authorized like CancelRestore's, against
	// the backup descriptor, so a caller who may read the backup gets 404, not 403.
	if err := s.authorizeBackupByID(ctx, principal, authorization.READ, OpRestore, store, overrideBucket, overridePath,
		restorePrincipalResources, GlobalRestoreFile, GlobalBackupFile); err != nil {
		return nil, err
	}
	req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backend, Bucket: overrideBucket, Path: overridePath}
	st, err := s.restorer.OnStatus(ctx, store, req)
	if err != nil {
		if errors.Is(err, errMetaNotFound) {
			return nil, backup.NewErrNotFound(err)
		}
		return nil, err
	}
	return st, nil
}

func (s *Scheduler) Cancel(ctx context.Context, principal *models.Principal, backend, backupID, overrideBucket, overridePath string,
) error {
	defer func(begin time.Time) {
		var err error
		logOperation(s.logger, "cancel_backup", backupID, backend, begin, err)
	}(time.Now())

	store, err := coordBackend(s.backends, backend, backupID, overrideBucket, overridePath)
	if err != nil {
		err = fmt.Errorf("no backup provider %q: %w, did you enable the right module?", backend, err)
		return backup.NewErrUnprocessable(err)
	}

	idErr := validateID(backupID)

	// Authorize before validating the id so an unpermitted caller gets 403, not a
	// hint about the id. The check covers the backup's recorded content when its
	// descriptor is readable; without one it requires the wildcards.
	var meta *backup.DistributedBackupDescriptor
	var metaErr error
	if idErr == nil {
		meta, metaErr = metaWithRetry(ctx, store, GlobalBackupFile, overrideBucket, overridePath)
	}
	if err := s.authorizeBackupContent(ctx, principal, authorization.DELETE, OpCreate, backupID, meta, s.backupPrincipalResources(meta), metaErr); err != nil {
		return err
	}
	if idErr != nil {
		return backup.NewErrUnprocessable(idErr)
	}
	// A refused path must not reach abortAll, which aborts by ID wherever the backup runs.
	if errors.As(metaErr, &backup.ErrUnprocessable{}) {
		return metaErr
	}

	if err := store.Initialize(ctx, overrideBucket, overridePath); err != nil {
		return fmt.Errorf("init uploader: %w", err)
	}

	if meta != nil {
		switch meta.Status {
		case backup.Cancelled:
			return nil
		case backup.Success:
			return backup.NewErrUnprocessable(fmt.Errorf("backup %q already succeeded", backupID))
		default:
			// do nothing and continue the cancellation
		}
	}

	// Participant aborts only reach nodes already committed to the op; the slot
	// signal is what stops a create still in its planning/convergence wait.
	if s.backupper.lastOp.cancelIfInFlight(backupID) {
		s.logger.WithField("backup_id", backupID).Info("cancel: signalled in-flight backup coordinator")
	}

	nodes, err := s.backupper.Nodes(ctx, &Request{
		Method:  OpCreate,
		Backend: backend,
		ID:      backupID,
		Classes: s.backupper.selector.ListClasses(ctx),
	})
	if err != nil {
		return err
	}
	s.backupper.abortAll(ctx,
		&AbortRequest{Method: OpCreate, ID: backupID, Backend: backend, Bucket: overrideBucket, Path: overridePath}, nodes)

	return nil
}

// cancelCoordinatorOp lets a remote DELETE's abort fan-out cancel a create this node
// coordinates; only user aborts qualify (empty AttemptID — coordinator cleanup aborts
// carry theirs and must not flag their own op cancelled).
func (s *Scheduler) cancelCoordinatorOp(method Op, id, attemptID string) bool {
	if method != OpCreate || attemptID != "" {
		return false
	}
	if s.backupper.lastOp.cancelIfInFlight(id) {
		s.logger.WithField("backup_id", id).Info("cancel: remote abort signalled in-flight backup coordinator")
		return true
	}
	return false
}

func (s *Scheduler) CancelRestore(ctx context.Context, principal *models.Principal, backend, backupID, overrideBucket, overridePath string,
) (err error) {
	defer func(begin time.Time) {
		logOperation(s.logger, "cancel_restore", backupID, backend, begin, err)
	}(time.Now())

	store, err := coordBackend(s.backends, backend, backupID, overrideBucket, overridePath)
	if err != nil {
		err = fmt.Errorf("no backup provider %q: %w, did you enable the right module?", backend, err)
		return backup.NewErrUnprocessable(err)
	}

	idErr := validateID(backupID)

	// Authorize before validating the id so an unpermitted caller gets 403, not a
	// hint about the id. Prefer the restore descriptor, else the backup descriptor;
	// if neither is readable, require wildcard DELETE.
	var meta, authMeta *backup.DistributedBackupDescriptor
	var metaErr, backupMetaErr error
	if idErr == nil {
		var backupMeta *backup.DistributedBackupDescriptor
		if meta, metaErr = metaWithRetry(ctx, store, GlobalRestoreFile, overrideBucket, overridePath); metaErr == nil {
			authMeta = meta
		} else if backupMeta, backupMetaErr = metaWithRetry(ctx, store, GlobalBackupFile, overrideBucket, overridePath); backupMetaErr == nil {
			authMeta = backupMeta
		}
	}
	if err := s.authorizeBackupContent(ctx, principal, authorization.DELETE, OpRestore, backupID, authMeta, restorePrincipalResources(authMeta), metaErr, backupMetaErr); err != nil {
		return err
	}
	if idErr != nil {
		return backup.NewErrUnprocessable(idErr)
	}
	// A refused path must not reach abortAll, which aborts by ID wherever the restore runs.
	if errors.As(metaErr, &backup.ErrUnprocessable{}) {
		return metaErr
	}

	if err := store.Initialize(ctx, overrideBucket, overridePath); err != nil {
		return fmt.Errorf("init uploader: %w", err)
	}

	if metaErr == nil {
		switch meta.Status {
		case backup.Cancelled, backup.Cancelling:
			// Cancellation already in progress or complete
			return nil
		case backup.Success:
			return backup.NewErrUnprocessable(fmt.Errorf("restore %q already succeeded", backupID))
		case backup.Finalizing:
			return backup.NewErrUnprocessable(fmt.Errorf("restore %q is applying schema changes and cannot be cancelled", backupID))
		default:
			// Transferring, Started - attempt to claim cancellation
		}

		// Attempt to claim cancellation by writing CANCELLING status first.
		// This acts as a distributed lock - the first coordinator to write CANCELLING wins.
		meta.Status = backup.Cancelling
		if err := store.PutMeta(ctx, GlobalRestoreFile, meta, overrideBucket, overridePath); err != nil {
			s.logger.WithField("action", "cancel_restore").
				WithField("backup_id", backupID).
				Warnf("failed to write cancelling status, another coordinator may be handling: %v", err)
			// Another coordinator may have won, let them handle it
			return nil
		}

		// Re-read to verify we won the race (another coordinator may have written simultaneously)
		verifyMeta, _ := store.Meta(ctx, GlobalRestoreFile, overrideBucket, overridePath)
		if verifyMeta != nil && verifyMeta.Status == backup.Cancelled {
			// Another coordinator already completed cancellation
			return nil
		}
		s.restorer.lastOp.set(backup.Cancelling)
	}

	// We've claimed cancellation (or meta was nil) - proceed with abort
	nodes, err := s.restorer.Nodes(ctx, &Request{
		Method:  OpRestore,
		Backend: backend,
		ID:      backupID,
		Classes: s.restorer.selector.ListClasses(ctx),
	})
	if err != nil {
		return err
	}
	s.restorer.abortAll(ctx,
		&AbortRequest{Method: OpRestore, ID: backupID, Backend: backend, Bucket: overrideBucket, Path: overridePath}, nodes)

	// Update coordinator's lastOp status to prevent stale reads from OnStatus()
	s.restorer.lastOp.set(backup.Cancelled)

	// Write final CANCELED status to restore_config.json
	if meta != nil {
		meta.Status = backup.Cancelled
		meta.Error = "restore canceled by user"
		meta.CompletedAt = time.Now().UTC()
		if err := store.PutMeta(ctx, GlobalRestoreFile, meta, overrideBucket, overridePath); err != nil {
			s.logger.WithField("action", "cancel_restore").
				WithField("backup_id", backupID).
				Errorf("failed to write canceled status to restore_config.json: %v", err)
			// Don't return error - cancellation signal has been sent to nodes
		}
	}

	return nil
}

func (s *Scheduler) List(ctx context.Context, principal *models.Principal, backend string, sortingOrder *string, includeBaseBackupID bool) (*models.BackupListResponse, error) {
	var err error
	defer func(begin time.Time) {
		logOperation(s.logger, "list_backup", "", backend, begin, err)
	}(time.Now())

	backupBackend, err := s.backends.BackupBackend(backend, modulecapabilities.BackendUseCaseBackup)
	if err != nil {
		err = fmt.Errorf("no backup backend %q: %w, did you enable the right module?", backend, err)
		return nil, backup.NewErrUnprocessable(err)
	}

	backups, err := backupBackend.AllBackups(ctx)
	if err != nil {
		return nil, err
	}

	slices.SortFunc(backups, sortBackups(AllBackupsOrder(*sortingOrder)))

	classes := make([][]string, len(backups))
	principals := make([][]string, len(backups))
	for i, b := range backups {
		classes[i] = b.Classes()
		principals[i] = s.backupPrincipalResources(b)
	}
	readable, err := s.canReadBackups(ctx, principal, classes, principals)
	if err != nil {
		return nil, err
	}

	response := make(models.BackupListResponse, 0, len(backups))
	for i, b := range backups {
		if !readable[i] {
			continue
		}
		item := &models.BackupListResponseItems0{
			ID:          b.ID,
			Classes:     classes[i],
			Status:      string(b.Status),
			StartedAt:   strfmt.DateTime(b.StartedAt.UTC()),
			CompletedAt: strfmt.DateTime(b.CompletedAt.UTC()),
			Size:        float64(b.PreCompressionSizeBytes) / (1024 * 1024 * 1024), // Convert bytes to GiB,
		}
		// Base backup ID is sensitive and only populated for callers the
		// handler has confirmed as root.
		if includeBaseBackupID {
			item.IncrementalBaseBackupID = b.BaseBackupID
		}
		response = append(response, item)
	}

	return &response, nil
}

// canReadBackups reports for each backup whether the caller may READ every
// collection it names, uppercasing those names in place as authorization.Backups
// does, and every users and roles resource in backupPrincipals. A backup that
// names none of these requires the collections wildcard. Each distinct
// resource is authorized once per listing, not once per backup. The trade-off
// is that it does not stop at the first denial and writes no audit record per denial.
func (s *Scheduler) canReadBackups(ctx context.Context, principal *models.Principal, backupClasses, backupPrincipals [][]string) ([]bool, error) {
	readable := make([]bool, len(backupClasses))
	// rbac.Manager rejects a call carrying no resources, so a listing with no
	// backups must not make one.
	if len(backupClasses) == 0 {
		return readable, nil
	}

	// rbac.Manager enforces one resource at a time, so check for a caller
	// holding backup READ outright before naming thousands of collections.
	// The probe uses AuthorizeSilent because a denial here is the ordinary route
	// to the per-resource check below, which re-raises any other error. The
	// blanket READ needs all three wildcards; otherwise a caller holding only
	// the collections wildcard would list backups carrying users and roles.
	// WithCover is needed because a grant can match the text "*" but not every name.
	blanket := append(authorization.Backups(), append(authorization.BackupUsers(), authorization.BackupRoles()...)...)
	if err := s.authorizer.AuthorizeSilent(authorization.WithCover(ctx), principal, authorization.READ, blanket...); err == nil {
		// Nothing else authorizes this endpoint, so the audit log must carry
		// the grant that permitted the whole listing.
		if err := s.recordGrant(ctx, principal, authorization.READ, blanket); err != nil {
			return nil, err
		}
		for i := range readable {
			readable[i] = true
		}
		return readable, nil
	}

	resources := make([][]string, len(backupClasses))
	named := make(map[string]struct{})
	for i, classes := range backupClasses {
		resources[i] = backupPrincipals[i]
		if len(classes) > 0 || len(backupPrincipals[i]) == 0 {
			resources[i] = append(authorization.Backups(classes...), backupPrincipals[i]...)
		}
		for _, resource := range resources[i] {
			named[resource] = struct{}{}
		}
	}

	var ids, wildcards []string
	for _, resource := range slices.Sorted(maps.Keys(named)) {
		if isWildcardResource(resource) {
			wildcards = append(wildcards, resource)
		} else {
			ids = append(ids, resource)
		}
	}
	mayRead, err := s.permittedBackupResources(ctx, principal, authorization.READ, ids)
	if err != nil {
		return nil, err
	}
	covered, err := s.permittedBackupResources(authorization.WithCover(ctx), principal, authorization.READ, wildcards)
	if err != nil {
		return nil, err
	}
	maps.Copy(mayRead, covered)

	for i := range backupClasses {
		readable[i] = true
		for _, resource := range resources[i] {
			if !mayRead[resource] {
				readable[i] = false
				break
			}
		}
	}
	return readable, nil
}

func sortBackups(order AllBackupsOrder) func(a, b *backup.DistributedBackupDescriptor) int {
	cmp := 1
	if order == AllBackupsOrderDesc {
		cmp = -1
	}

	return func(a, b *backup.DistributedBackupDescriptor) int {
		if a.StartedAt.Before(b.StartedAt) {
			return -cmp
		}
		if a.StartedAt.After(b.StartedAt) {
			return cmp
		}

		return 0
	}
}

func coordBackend(provider BackupBackendProvider, backend, id, overrideBucket, overridePath string) (coordStore, error) {
	caps, err := provider.BackupBackend(backend, modulecapabilities.BackendUseCaseBackup)
	if err != nil {
		return coordStore{}, err
	}
	cs := coordStore{objectStore{backend: caps, backupId: id, bucket: overrideBucket, path: overridePath}}
	return cs, nil
}

// backupSelections carries resolved names and snapshot exclusions. Empty names
// keep the full backend snapshot unless the corresponding skip flag is set.
type backupSelections struct {
	classes, users, roles []string
	// baseChainDeduped pins the restore floor at 3.0: restoring this artifact traverses a replica-deduped base.
	baseChainDeduped bool
	// baseDesignations is the immediate base's dedupeDesignations; nil for non-deduped or pre-feature bases.
	baseDesignations map[string]map[string]string
	// Set by an explicit empty list, a wildcard that matches nothing, and a
	// disabled store.
	skipUsers, skipRoles bool
	// userBuiltInAssignments and oidcBuiltInAssignments hold the admin and
	// viewer assignments an RBAC snapshot filtered by roles or skipped leaves
	// out: those of the backed-up db users, and those of the OIDC users in the
	// namespaces includeRoles names. Both are nil when the RBAC snapshot is the
	// full store, because it holds them. userBuiltInAssignments is nil when
	// skipUsers is set.
	userBuiltInAssignments []byte
	oidcBuiltInAssignments []byte
}

// validateBackupRequest resolves the request into classes, users, and roles.
// An empty or wildcard Include selects from the classes pr may back up, and no
// error names another. Users and roles stay empty when includeUsers or
// includeRoles is omitted, because an omitted selector backs up the whole
// store. pr must be permitted every user and role a selector selects, or the
// request fails with Forbidden.
func (s *Scheduler) validateBackupRequest(ctx context.Context, store coordStore, pr *models.Principal, req *BackupRequest) (selections backupSelections, err error) {
	if !store.backend.IsExternal() && s.backupper.nodeResolver.NodeCount() > 1 {
		return selections, errLocalBackendDBRO
	}

	if err = validateID(req.ID); err != nil {
		return selections, err
	}
	if req.BaseBackupID != "" {
		if err = validateID(req.BaseBackupID); err != nil {
			return selections, fmt.Errorf("base backup id: %w", err)
		}
		if req.ID == req.BaseBackupID {
			return selections, fmt.Errorf("base backup cannot be the same as the new backup ID: %s", req.BaseBackupID)
		}
	}
	if len(req.Include) > 0 && len(req.Exclude) > 0 {
		return selections, errIncludeExclude
	}

	if dup := findDuplicate(req.Include); dup != "" {
		return selections, fmt.Errorf("class list 'include' contains duplicate: %s", dup)
	}

	candidates := s.backupper.selector.ListClasses(ctx)
	// The authorizer checked Include's pattern text, not every class a wildcard
	// matches, so a wildcard expands only over classes pr may back up.
	if len(req.Include) == 0 || slices.ContainsFunc(req.Include, isWildcard) {
		if candidates, err = s.filterBackupableClasses(ctx, pr, authorization.CREATE, candidates); err != nil {
			return selections, err
		}
	}

	// Expand wildcards in Include list
	include := expandWildcards(req.Include, candidates)

	// Expand wildcards in Exclude list
	exclude := expandWildcards(req.Exclude, candidates)

	classes := include
	if len(req.Include) == 0 {
		classes = candidates
	}
	classes = filterClasses(classes, exclude)
	if len(classes) > 0 {
		if err := s.backupper.selector.Backupable(ctx, classes); err != nil {
			return selections, err
		}
	}

	// An omitted selector backs up the whole enabled store, so the caller must
	// be permitted all of it. wholeStoreIDs counts what those stores hold, built-in
	// roles included, for the empty-request check.
	wholeStoreIDs := 0
	users, err := s.resolveUsers(ctx, pr, req.IncludeUsers)
	if err != nil {
		return selections, err
	}
	selections.skipUsers = req.IncludeUsers != nil && len(users) == 0
	var allUsers []string
	if s.userLister == nil {
		selections.skipUsers = true
	} else if req.IncludeUsers == nil {
		allUsers = s.userLister.ListAllUsers()
		if err := s.requireWholeStore(ctx, pr, allUsers, authorization.BackupPrincipalUsers); err != nil {
			return selections, err
		}
		wholeStoreIDs += len(allUsers)
	}

	roles, err := s.resolveRoles(ctx, pr, req.IncludeRoles)
	if err != nil {
		return selections, err
	}
	selections.skipRoles = req.IncludeRoles != nil && len(roles) == 0
	if s.roleLister == nil {
		selections.skipRoles = true
	} else if req.IncludeRoles == nil {
		allRoles, err := s.roleLister.ListAllRoles()
		if err != nil {
			return selections, fmt.Errorf("list all roles: %w", err)
		}
		if err := s.requireWholeStore(ctx, pr, customRoles(allRoles), authorization.BackupPrincipalRoles); err != nil {
			return selections, err
		}
		wholeStoreIDs += len(allRoles)
	}

	if len(classes) == 0 && len(users) == 0 && len(roles) == 0 && wholeStoreIDs == 0 {
		if len(req.Include) > 0 && len(include) == 0 {
			return selections, fmt.Errorf("backup selects no collections, users, or roles: class list 'include' %v matches no class", req.Include)
		}
		return selections, fmt.Errorf("backup selects no collections, users, or roles: available collections: %v", candidates)
	}

	if err = s.checkIfBackupExists(ctx, store, req); err != nil {
		return selections, err
	}

	// validate base backup chain
	compressionType, err := CompressionTypeFromLevel(req.Level)
	if err != nil {
		return selections, fmt.Errorf("get compression type: %w", err)
	}
	chain, err := resolveBaseBackupChain(ctx, req.BaseBackupID, time.Now().UTC(), req.Bucket, req.Path, compressionType, store.GlobalMetaForBackupID)
	if err != nil {
		return selections, fmt.Errorf("resolve base backup chain: %w", err)
	}
	for _, base := range chain {
		if major, ok := parseMajor(base.GetVersion()); ok && major >= 3 {
			selections.baseChainDeduped = true
			break
		}
	}
	// only the immediate base constrains stickiness: any other chain shape leaves every replica able to skip
	if len(chain) > 0 {
		selections.baseDesignations = chain[0].DedupeDesignations
	}

	// The response does not report users or roles, so a selector that matched
	// nothing is only visible here.
	if selections.skipUsers && len(req.IncludeUsers) > 0 {
		s.logger.WithField("action", "try_backup").WithField("backup_id", req.ID).
			Warnf("'includeUsers' %v matches no dynamic user, backing up none", req.IncludeUsers)
	}
	if selections.skipRoles && len(req.IncludeRoles) > 0 {
		s.logger.WithField("action", "try_backup").WithField("backup_id", req.ID).
			Warnf("'includeRoles' %v matches no role, backing up no custom roles", req.IncludeRoles)
	}

	// The namespaces named by the includeRoles selectors and the roles they
	// resolve to. These namespaces key the carried OIDC grants and limit which
	// users an omitted includeUsers carries.
	var namespaces []string
	if req.IncludeRoles != nil {
		for _, name := range slices.Concat(req.IncludeRoles, roles) {
			if ns := namespacing.NamespaceFromQualified(name); ns != "" && !slices.Contains(namespaces, ns) {
				namespaces = append(namespaces, ns)
			}
		}
	}

	// Only a full RBAC snapshot holds the backed-up users' admin and viewer
	// assignments. A role-filtered or skipped snapshot needs them carried.
	if (req.IncludeRoles != nil || selections.skipRoles) && !selections.skipUsers && s.roleLister != nil {
		carried := users
		if req.IncludeUsers == nil {
			// An omitted includeUsers backs up every dynamic user. allUsers is
			// the listing requireWholeStore checked.
			carried = allUsers
			// If includeRoles names namespaces, only users from those
			// namespaces are carried.
			if len(namespaces) > 0 {
				carried = slices.DeleteFunc(slices.Clone(carried), func(id string) bool {
					return !slices.Contains(namespaces, namespacing.NamespaceFromQualified(id))
				})
			}
		}
		if len(carried) > 0 {
			if selections.userBuiltInAssignments, err = s.roleLister.BuiltInAssignments(carried...); err != nil {
				return selections, fmt.Errorf("collect built-in role assignments: %w", err)
			}
		}
	}

	// An OIDC grant has no user record to travel with, so it is keyed to the
	// selector-named namespaces and is carried even when users are skipped.
	if s.roleLister != nil && len(namespaces) > 0 {
		oidc, err := s.roleLister.OIDCBuiltInAssignments(namespaces...)
		if err != nil {
			return selections, fmt.Errorf("collect oidc built-in role assignments: %w", err)
		}
		selections.oidcBuiltInAssignments = oidc
	}

	selections.classes = classes
	selections.users = users
	selections.roles = roles

	return
}

// resolveUsers preserves nil and empty inputs without consulting the backend.
// A list holding a pattern resolves against every user. pr needs a grant that
// covers each pattern. The check of each user the list resolves to is a
// backstop, as in requireWholeStore. The pattern check runs before a disabled
// user store refuses the request.
func (s *Scheduler) resolveUsers(ctx context.Context, pr *models.Principal, includeUsers []string) ([]string, error) {
	if len(includeUsers) == 0 {
		return includeUsers, nil
	}
	var candidates []string
	if s.userLister != nil {
		candidates = s.userLister.ListAllUsers()
	}
	pattern := slices.ContainsFunc(includeUsers, isWildcard)
	if pattern {
		if err := s.requirePatternsCovered(ctx, pr, includeUsers, authorization.BackupPrincipalUsers); err != nil {
			return nil, err
		}
	}
	if s.userLister == nil {
		return nil, errors.New("'includeUsers' was set but dynamic DB users are not enabled")
	}
	users, err := resolveUserSelectors(includeUsers, candidates)
	if err != nil || !pattern {
		return users, err
	}
	return users, principalsRefusal(pr, authorization.BackupPrincipalUsers, s.requirePermittedIDs(ctx, pr, users, authorization.BackupPrincipalUsers))
}

// resolveUserSelectors mirrors class-selector semantics: '*'/'?' wildcards,
// dedup, exact selectors must exist. Wildcards matching nothing yield an empty
// result, which the caller turns into "back up no users". The caller handles
// omitted selectors separately to preserve full backend snapshots.
func resolveUserSelectors(includeUsers, allUsers []string) ([]string, error) {
	if dup := findDuplicate(includeUsers); dup != "" {
		return nil, fmt.Errorf("user list 'includeUsers' contains duplicate: %s", dup)
	}

	users := expandWildcards(includeUsers, allUsers)

	known := make(map[string]struct{}, len(allUsers))
	for _, u := range allUsers {
		known[u] = struct{}{}
	}
	for _, u := range users {
		if _, ok := known[u]; !ok {
			return nil, fmt.Errorf("user %q in 'includeUsers' does not exist", u)
		}
	}
	return users, nil
}

// resolveRoles preserves nil and empty inputs without consulting the backend.
// A list holding a pattern resolves against every custom role. pr needs a grant
// that covers each pattern. The check of each role the list resolves to is a
// backstop, as in requireWholeStore. The pattern check runs before disabled RBAC
// refuses the request.
func (s *Scheduler) resolveRoles(ctx context.Context, pr *models.Principal, includeRoles []string) ([]string, error) {
	if len(includeRoles) == 0 {
		return includeRoles, nil
	}
	var allRoles []string
	if s.roleLister != nil {
		var err error
		if allRoles, err = s.roleLister.ListAllRoles(); err != nil {
			return nil, fmt.Errorf("list all roles: %w", err)
		}
	}
	pattern := slices.ContainsFunc(includeRoles, isWildcard)
	if pattern {
		if err := s.requirePatternsCovered(ctx, pr, includeRoles, authorization.BackupPrincipalRoles); err != nil {
			return nil, err
		}
	}
	if s.roleLister == nil {
		return nil, errors.New("'includeRoles' was set but RBAC is not enabled")
	}
	roles, err := resolveRoleSelectors(includeRoles, allRoles)
	if err != nil || !pattern {
		return roles, err
	}
	return roles, principalsRefusal(pr, authorization.BackupPrincipalRoles, s.requirePermittedIDs(ctx, pr, roles, authorization.BackupPrincipalRoles))
}

// customRoles returns roles without the built-in ones: what an includeRoles
// pattern expands over and what an omitted includeRoles is checked over.
func customRoles(roles []string) []string {
	return slices.DeleteFunc(slices.Clone(roles), func(r string) bool {
		return slices.Contains(authorization.BuiltInRoles, r)
	})
}

// resolveRoleSelectors follows resolveUserSelectors: '*'/'?' wildcards, dedup,
// exact selectors must exist, and wildcards matching nothing yield an empty result.
//
// Built-in roles are the exception. Naming one explicitly is rejected, and
// wildcards expand over custom roles only, so '*' never picks up a built-in.
// Restore re-applies only the env-configured built-in assignments.
func resolveRoleSelectors(includeRoles, allRoles []string) ([]string, error) {
	if dup := findDuplicate(includeRoles); dup != "" {
		return nil, fmt.Errorf("role list 'includeRoles' contains duplicate: %s", dup)
	}

	for _, r := range includeRoles {
		if slices.Contains(authorization.BuiltInRoles, r) {
			return nil, fmt.Errorf("role %q in 'includeRoles' is a built-in role and cannot be backed up", r)
		}
	}

	candidates := customRoles(allRoles)
	roles := expandWildcards(includeRoles, candidates)

	known := make(map[string]struct{}, len(candidates))
	for _, r := range candidates {
		known[r] = struct{}{}
	}
	for _, r := range roles {
		if _, ok := known[r]; !ok {
			return nil, fmt.Errorf("role %q in 'includeRoles' does not exist", r)
		}
	}
	return roles, nil
}

func (s *Scheduler) checkIfBackupExists(ctx context.Context, store coordStore, req *BackupRequest) error {
	destPath := store.HomeDir(req.Bucket, req.Path)
	// there is no backup with given id on the backend, regardless of its state (valid or corrupted)
	meta, err := store.Meta(ctx, GlobalBackupFile, req.Bucket, req.Path)
	if err == nil && meta.Status != backup.Cancelled {
		return fmt.Errorf("backup %q already exists at %q", req.ID, destPath)
	}

	if !errors.As(err, &backup.ErrNotFound{}) {
		return fmt.Errorf("check if backup %q exists at %q: %w", req.ID, destPath, err)
	}
	return nil
}

// validateRestoreRequest reads and checks the backup meta and narrows it to the
// classes to restore. An empty or wildcard Include selects from the classes pr
// may restore, and no error names another class.
func (s *Scheduler) validateRestoreRequest(ctx context.Context, store coordStore, pr *models.Principal, req *BackupRequest) (*backup.DistributedBackupDescriptor, error) {
	if !store.backend.IsExternal() && s.restorer.nodeResolver.NodeCount() > 1 {
		return nil, errLocalBackendDBRO
	}
	if len(req.Include) > 0 && len(req.Exclude) > 0 {
		return nil, errIncludeExclude
	}
	// Check for duplicates in raw patterns early (before backend operations)
	if dup := findDuplicate(req.Include); dup != "" {
		return nil, fmt.Errorf("class list 'include' contains duplicate: %s", dup)
	}
	destPath := store.HomeDir(req.Bucket, req.Path)
	meta, err := store.Meta(ctx, GlobalBackupFile, req.Bucket, req.Path)
	if err != nil {
		// Restore authorized an explicit include already. Without one, the read error
		// would tell a caller lacking the wildcard backup permission what the path holds.
		if len(req.Include) == 0 {
			if authErr := s.authorizeBackupClasses(ctx, pr, authorization.CREATE, nil); authErr != nil {
				return nil, s.denyBackupByID(authErr, OpRestore, authorization.CREATE, req.ID, false, err)
			}
		}
		notFoundErr := backup.ErrNotFound{}
		if errors.As(err, &notFoundErr) {
			return nil, fmt.Errorf("backup id %q does not exist: %w: %w", req.ID, notFoundErr, errMetaNotFound)
		}
		return nil, fmt.Errorf("find backup %s: %w", destPath, err)
	}
	// Authorize before the checks below, whose errors describe the backup. A
	// class-less backup instead requires the users and roles wildcards, for each
	// kind this restore can apply. Roles can apply when only carried built-in
	// assignments exist, because Restore merges them into the roles blob.
	cs := meta.Classes()
	if (len(req.Include) == 0 || slices.ContainsFunc(req.Include, isWildcard)) && len(cs) > 0 {
		if cs, err = s.filterBackupableClasses(ctx, pr, authorization.CREATE, cs); err != nil {
			return nil, s.denyBackupByID(err, OpRestore, authorization.CREATE, req.ID, false)
		}
		meta.Include(cs)
	}
	if len(cs) == 0 {
		var wildcards []string
		if req.UserRestoreOption != models.RestoreConfigUsersOptionsNoRestore && s.userLister != nil && !meta.SkipUsers {
			wildcards = append(wildcards, authorization.BackupUsers()...)
		}
		if req.RbacRestoreOption != models.RestoreConfigRolesOptionsNoRestore && s.roleLister != nil &&
			(!meta.SkipRoles || len(meta.BuiltInRoleAssignments) > 0) {
			wildcards = append(wildcards, authorization.BackupRoles()...)
		}
		if len(wildcards) == 0 {
			return nil, errNothingToRestore
		}
		if err := s.authorizeBackupPrincipals(ctx, pr, authorization.CREATE, wildcards); err != nil {
			return nil, err
		}
	}
	if meta.ID != req.ID {
		return nil, fmt.Errorf("wrong backup file: restore request asked for %q but the descriptor at %q reports its ID as %q (someone placed metadata from a different backup into this slot, or the backup_config.json was overwritten by an aborted operation; remove the slot and retry with the original backup ID)",
			req.ID, path.Join(destPath, GlobalBackupFile), meta.ID)
	}
	if meta.Status != backup.Success {
		return nil, fmt.Errorf("invalid backup in scheduler %s status: %s", destPath, meta.Status)
	}
	if err := checkRestorableVersion(meta.Version, meta.ServerVersion); err != nil {
		return nil, err
	}
	if err := meta.Validate(); err != nil {
		return nil, fmt.Errorf("corrupted backup file: %w", err)
	}
	// dedupeReplicas requires the 3.x format; 3.x without the flag is a legacy-layout artifact whose base chain pins the floor.
	if major, ok := parseMajor(meta.Version); ok && meta.DedupeReplicas && major < 3 {
		return nil, fmt.Errorf("corrupted backup file: version %s inconsistent with dedupeReplicas=%v", meta.Version, meta.DedupeReplicas)
	}

	// Base backups are only read after the restore has started staging data.
	// Resolve the chain upfront so a missing or invalid base is rejected before
	// any side effects begin.
	if _, err := resolveBaseBackupChain(ctx, meta.BaseBackupID, meta.StartedAt, req.Bucket, req.Path, meta.GetCompressionType(), store.MetaForBackupID); err != nil {
		return nil, fmt.Errorf("resolve base backup chain: %w", err)
	}

	if len(cs) == 0 {
		if len(req.Include) > 0 {
			return nil, fmt.Errorf("class-less backup cannot be restored with 'include': %v", req.Include)
		}
		if len(req.Exclude) > 0 {
			return nil, fmt.Errorf("class-less backup cannot be restored with 'exclude': %v", req.Exclude)
		}
		if len(req.NodeMapping) > 0 {
			meta.NodeMapping = req.NodeMapping
		}
		return meta, nil
	}

	// Expand wildcards in Include list against backup's classes
	include := expandWildcards(req.Include, cs)
	// An include list that expands to nothing must not fall through to every class.
	if len(req.Include) > 0 && len(include) == 0 {
		return nil, fmt.Errorf("class list 'include' %v matches no class in the backup", req.Include)
	}

	// Expand wildcards in Exclude list against backup's classes
	exclude := expandWildcards(req.Exclude, cs)

	if len(req.Include) > 0 {
		if len(include) == 0 {
			return nil, fmt.Errorf("class list 'include' %v matches no class in the backup", req.Include)
		}
		if first := meta.AllExist(include); first != "" {
			return nil, fmt.Errorf("class %s doesn't exist in the backup", first)
		}
		meta.Include(include)
	} else {
		meta.Exclude(exclude)
	}
	if meta.RemoveEmpty().Count() == 0 {
		return nil, fmt.Errorf("nothing left to restore: please choose from : %v", cs)
	}
	if len(req.NodeMapping) > 0 {
		meta.NodeMapping = req.NodeMapping
	}
	return meta, nil
}

// validateShardNames refuses a selected class whose sharding state names an
// invalid shard. RestoreClass refuses it too, but only once every node has
// downloaded the backup and the classes before it were applied.
func validateShardNames(descriptors []backup.ClassDescriptor, selectedClasses []string) error {
	for i := range descriptors {
		d := &descriptors[i]
		if d.ShardingState == nil || !slices.Contains(selectedClasses, d.Name) {
			continue
		}
		var ss sharding.State
		if err := json.Unmarshal(d.ShardingState, &ss); err != nil {
			return fmt.Errorf("class %q: unmarshal sharding state: %w", d.Name, err)
		}
		if err := ss.ValidateShardNames(); err != nil {
			return fmt.Errorf("class %q: sharding state: %w", d.Name, err)
		}
	}
	return nil
}

// validateNamespaceStripping fails a restore into a namespace-disabled
// cluster when stripping the "<namespace>:" qualification would collide
// distinct backup entities (usecases/schema.Handler.RestoreClass and the
// dynamic-user snapshot restore strip at apply time).
//
// Everything is validated from the per-node descriptors (the payload nodes
// actually restore) filtered down to the selected classes.
func (s *Scheduler) validateNamespaceStripping(ctx context.Context, descriptors []backup.ClassDescriptor, userBlob, rbacBlob []byte, selectedClasses []string, userRestoreOption, rbacRestoreOption string) error {
	if s.schema.NamespacesEnabled() {
		return nil // restore does not strip namespaces
	}

	selected := make(map[string]struct{}, len(selectedClasses))
	for _, name := range selectedClasses {
		selected[name] = struct{}{}
	}

	type group struct {
		sources  []string
		short    string
		stripped bool
	}
	classes := make(map[string]*group, len(descriptors))
	aliases := make(map[string]*group, 8)
	collect := func(m map[string]*group, source, short string) *group {
		key := strings.ToLower(short)
		g, ok := m[key]
		if !ok {
			g = &group{short: short}
			m[key] = g
		}
		g.sources = append(g.sources, source)
		if short != source {
			g.stripped = true
		}
		return g
	}

	anyAliasStripped := false
	for i := range descriptors {
		d := &descriptors[i]
		if _, ok := selected[d.Name]; !ok {
			continue
		}
		collect(classes, d.Name, schema.UppercaseClassName(namespacing.StripQualification(d.Name)))
		if !d.AliasesIncluded || len(d.Aliases) == 0 {
			continue
		}
		var classAliases []*models.Alias
		if err := json.Unmarshal(d.Aliases, &classAliases); err != nil {
			return fmt.Errorf("unmarshal aliases of class %q: %w", d.Name, err)
		}
		for _, a := range classAliases {
			if collect(aliases, a.Alias, namespacing.StripQualification(a.Alias)).stripped {
				anyAliasStripped = true
			}
		}
	}

	var errs []string
	for _, g := range classes {
		if len(g.sources) > 1 {
			slices.Sort(g.sources)
			errs = append(errs, fmt.Sprintf("classes %v strip to the same name %q", g.sources, g.short))
		}
	}

	// A stripped class may also take the name of an entity already in the
	// cluster. Unqualified names are skipped: those keep the pre-existing lazy
	// per-class semantics, so namespace-free restores behave as before.
	for _, g := range classes {
		if !g.stripped {
			continue
		}
		if cur := s.schema.ClassEqual(g.short); cur != "" {
			slices.Sort(g.sources)
			errs = append(errs, fmt.Sprintf("classes %v strip to %q, which already exists in the cluster as %q", g.sources, g.short, cur))
		}
	}

	// A stripped alias landing on a live class errors in CreateAlias
	// after its class's data is already committed
	if anyAliasStripped {
		live := s.restorer.selector.ListClasses(ctx)
		liveByFold := make(map[string]string, len(live))
		for _, c := range live {
			liveByFold[strings.ToLower(c)] = c
		}
		for key, g := range aliases {
			if !g.stripped {
				continue
			}
			if cur, ok := liveByFold[key]; ok {
				slices.Sort(g.sources)
				errs = append(errs, fmt.Sprintf("aliases %v strip to %q, which already exists as class %q in the cluster", g.sources, g.short, cur))
			}
		}
	}

	// Without the checks below, two aliases stripping to the same name make
	// the later CreateAlias silently skip (or overwrite, with overwriteAlias),
	// and an alias stripping onto a restored class name fails that class
	// mid-restore after its data is already committed.
	for key, g := range aliases {
		if len(g.sources) > 1 {
			slices.Sort(g.sources)
			errs = append(errs, fmt.Sprintf("aliases %v strip to the same name %q", g.sources, g.short))
		}
		if cls, ok := classes[key]; ok && (g.stripped || cls.stripped) {
			slices.Sort(g.sources)
			errs = append(errs, fmt.Sprintf("aliases %v strip to %q, which collides with backup class %v", g.sources, g.short, cls.sources))
		}
	}

	// The user snapshot is opaque here; the dry-run reuses the exact
	// strip-and-collide logic the real restore runs, covering every id-keyed
	// field and both filtered (includeUsers) and whole-cluster snapshots.
	if userRestoreOption != models.RestoreConfigUsersOptionsNoRestore {
		if err := apikey.ValidateNamespaceStrip(userBlob); err != nil {
			errs = append(errs, fmt.Sprintf("dynamic users: %v", err))
		}
	}

	// casbin merges colliding rows on restore without reporting anything, so run
	// the RBAC snapshot through the same strip-and-collide logic the nodes apply.
	// This is the only check that runs before any node stages data. The same
	// strip runs again per node at apply time and refuses the blob there too.
	if s.roleLister != nil && rbacRestoreOption != models.RestoreConfigRolesOptionsNoRestore {
		if err := rbac.ValidateNamespaceStrip(rbacBlob, s.staticAPIKeyUsers); err != nil {
			errs = append(errs, fmt.Sprintf("roles: %v", err))
		}
	}

	if len(errs) == 0 {
		return nil
	}
	slices.Sort(errs)
	return fmt.Errorf("restoring into a cluster without namespaces strips namespace qualifications, which would cause name collisions: %s. Restore one namespace at a time using 'include'/'exclude', or remove the conflicting entities from the target cluster first", strings.Join(errs, "; "))
}

// validateNamespaceReferences rejects a restore whose blobs name a namespace that
// is missing or deleting on this cluster, before any node stages data. Suspended
// and resuming are accepted. The apply-time check is the one that counts; this one
// exists so the caller sees the error before any node does work.
func (s *Scheduler) validateNamespaceReferences(userBlob, rbacBlob []byte, userRestoreOption, rbacRestoreOption string) error {
	if !s.schema.NamespacesEnabled() {
		return nil // restore strips namespaces instead of resolving them
	}

	var errs []string
	if s.roleLister != nil && rbacRestoreOption != models.RestoreConfigRolesOptionsNoRestore {
		if err := rbac.RequireReferencedNamespacesExist(rbacBlob, s.staticAPIKeyUsers, s.namespaces); err != nil {
			errs = append(errs, fmt.Sprintf("roles: %v", err))
		}
	}

	if s.userLister != nil && userRestoreOption != models.RestoreConfigUsersOptionsNoRestore {
		if err := apikey.RequireReferencedNamespacesExist(userBlob, s.namespaces); err != nil {
			errs = append(errs, fmt.Sprintf("dynamic users: %v", err))
		}
	}

	if len(errs) == 0 {
		return nil
	}
	slices.Sort(errs)
	return fmt.Errorf("the restore would apply roles or users that reference namespaces missing or deleting on this cluster: %s. Create the namespaces first, or restore without 'rolesOptions'/'usersOptions'", strings.Join(errs, "; "))
}

// logSubsystemDisabled is the only signal that the restore skipped roles or
// users the request asked for because the subsystem is off on this cluster.
func (s *Scheduler) logSubsystemDisabled(backupID, artefact, subsystem string) {
	s.logger.WithField("action", "restore_roles_and_users").
		WithField("backup_id", backupID).
		Warnf("skipping %s from the backup: %s is disabled on this cluster", artefact, subsystem)
}

// fetchSchema retrieves and returns the latest schema for all classes
// In pre-raft scenarios where schema may diverge, some guesswork is necessary.
// It also returns the backup's user and role snapshots, each empty when the
// backup does not carry one.
//
// Only a descriptor that records a leader can carry those snapshots: the
// RbacBackups and UserBackups fields were added long after Leader was, so a
// descriptor without a leader predates both. The union below therefore reads
// classes alone.
func (s *Scheduler) fetchSchema(
	ctx context.Context,
	backend string,
	overrideBucket string,
	overridePath string,
	req *backup.DistributedBackupDescriptor,
) (_ []backup.ClassDescriptor, userBlob, rbacBlob []byte, _ error) {
	f := func(node string) (*backup.BackupDescriptor, error) {
		store, err := nodeBackend(node, s.backends, backend, req.ID, overrideBucket, overridePath)
		if err != nil {
			return nil, err
		}
		meta, err := store.Meta(ctx, req.ID, store.bucket, store.path)
		if err != nil {
			return nil, err
		}
		return meta, nil
	}

	if req.Leader != "" {
		meta, err := f(req.Leader) // raft version of the backup
		if err != nil {
			return nil, nil, nil, fmt.Errorf("fetch meta of node %q: %w", req.Leader, err)
		}
		return meta.Classes, meta.UserBackups, meta.RbacBackups, nil
	}

	// union
	m := make(map[string]backup.ClassDescriptor, 64)
	for k := range req.Nodes {
		meta, err := f(k)
		if err != nil {
			// Fail closed: a partial union would silently skip the missing
			// node's classes at restore time and blind the strip validation.
			return nil, nil, nil, fmt.Errorf("fetch meta of node %q: %w", k, err)
		}
		// guess the most up to date version
		for _, x := range meta.Classes {
			c, ok := m[x.Name]
			if !ok || len(x.ShardingState) > len(c.ShardingState) {
				m[x.Name] = x
				continue
			}
		}
	}
	xs := make([]backup.ClassDescriptor, len(m))
	i := 0
	for _, v := range m {
		xs[i] = v
		i++
	}
	return xs, nil, nil, nil
}

func logOperation(logger logrus.FieldLogger, name, id, backend string, begin time.Time, err error) {
	le := logger.WithField("action", name).
		WithField("backup_id", id).WithField("backend", backend).
		WithField("took", time.Since(begin))
	if err != nil {
		le.Error(err)
	} else {
		le.Info()
	}
}

// findDuplicate returns first duplicate if it is found, and "" otherwise
func findDuplicate(xs []string) string {
	m := make(map[string]struct{}, len(xs))
	for _, x := range xs {
		if _, ok := m[x]; ok {
			return x
		}
		m[x] = struct{}{}
	}
	return ""
}

// matchesWildcard checks if a class name matches a wildcard pattern.
// Patterns support '*' (matches any sequence) and '?' (matches any single character).
func matchesWildcard(pattern, className string) bool {
	matched, err := path.Match(pattern, className)
	if err != nil {
		return false
	}
	return matched
}

// isWildcard reports whether expandWildcards expands pattern against candidates.
func isWildcard(pattern string) bool {
	return strings.ContainsAny(pattern, "*?")
}

// expandWildcards expands patterns (which may contain wildcards) against a list of candidate classes.
// Non-wildcard patterns are passed through as-is. Wildcard patterns are expanded to matching classes.
func expandWildcards(patterns, candidates []string) []string {
	if len(patterns) == 0 {
		return patterns
	}

	result := make([]string, 0, len(patterns))
	seen := make(map[string]struct{}, len(patterns))

	for _, pattern := range patterns {
		// Check if pattern contains wildcard characters
		if isWildcard(pattern) {
			// Expand wildcard pattern against candidates
			for _, candidate := range candidates {
				if matchesWildcard(pattern, candidate) {
					if _, exists := seen[candidate]; !exists {
						seen[candidate] = struct{}{}
						result = append(result, candidate)
					}
				}
			}
		} else {
			// Non-wildcard pattern - add as-is
			if _, exists := seen[pattern]; !exists {
				seen[pattern] = struct{}{}
				result = append(result, pattern)
			}
		}
	}

	return result
}

// withReindexRefusalHint lives here, not in the storage-layer text, because replica movement reuses that text.
func withReindexRefusalHint(err error) error {
	if !errors.Is(err, backup.ErrBackupBlockedByInFlightReindex) {
		return err
	}
	return fmt.Errorf("%w; for the runtime-reindex refusals: if a reindex is running on a refused collection, "+
		"exclude that collection (other collections may be refused too); otherwise retry later", err)
}
