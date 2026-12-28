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

package schema

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/proto/api"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	modsloads3 "github.com/weaviate/weaviate/modules/offload-s3"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/filter"
	uco "github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

const (
	ErrMsgMaxAllowedTenants = "maximum number of tenants allowed to be updated simultaneously is 100. Please reduce the number of tenants in your request and try again"
)

// AddTenants is used to add new tenants to a class
// Class must exist and has partitioning enabled
func (h *Handler) AddTenants(ctx context.Context,
	principal *models.Principal,
	class string,
	tenants []*models.Tenant,
) (uint64, error) {
	class, err := namespacing.QualifyClass(principal, h.qualifier, class)
	if err != nil {
		return 0, err
	}

	tenantNames := make([]string, len(tenants))
	for i, tenant := range tenants {
		tenantNames[i] = tenant.Name
	}
	if err := h.Authorizer.Authorize(ctx, principal, authorization.CREATE, authorization.ShardsMetadata(class, tenantNames...)...); err != nil {
		return 0, err
	}

	validated, err := validateTenants(tenants, true)
	if err != nil {
		return 0, err
	}

	if err = h.validateActivityStatuses(ctx, validated, true, false); err != nil {
		return 0, err
	}

	// Per-collection tenant cap. Same pattern as the collection-count check
	// in class.go — count current tenants, compare against the cap, return
	// a typed *usagelimits.LimitExceededError on miss. Tenants are checked
	// at create time only (not on subsequent MT config changes).
	// Only truly-new tenants count toward the cap so re-asserting an existing
	// name (e.g. auto-tenant creation on object ingest) doesn't trip it.
	if dv := h.config.UsageLimits.MaxTenantsPerCollection; dv != nil {
		cap := dv.Get()
		if cap >= 0 {
			existing, _, err := h.schemaManager.TenantsFromLeader(class, nil)
			if err != nil {
				return 0, fmt.Errorf("count tenants for limit check: %w", err)
			}
			// Skip the dedup pass when the upper-bound sum already fits.
			if len(existing)+len(validated) > cap {
				existingNames := make(map[string]struct{}, len(existing))
				for _, t := range existing {
					existingNames[t.Name] = struct{}{}
				}
				incoming := 0
				for _, t := range validated {
					if _, ok := existingNames[t.Name]; !ok {
						incoming++
					}
				}
				if len(existing)+incoming > cap {
					return 0, usagelimits.NewLimitExceededError(
						h.errorMessageTemplate(), usagelimits.LimitTenants, int64(cap))
				}
			}
		}
	}

	nodes, err := h.tenantClusterNodes(class)
	if err != nil {
		return 0, err
	}
	request := api.AddTenantsRequest{
		ClusterNodes: nodes,
		Tenants:      make([]*api.Tenant, 0, len(validated)),
	}
	for i, tenant := range validated {
		request.Tenants = append(request.Tenants, &api.Tenant{
			Name:   tenant.Name,
			Status: schema.ActivityStatus(validated[i].ActivityStatus),
		})
	}

	return h.schemaManager.AddTenants(ctx, class, &request)
}

// tenantClusterNodes returns namespaceCandidates at the replication factor of
// qualifiedClass.
func (h *Handler) tenantClusterNodes(qualifiedClass string) ([]string, error) {
	if !h.config.Namespaces.Enabled {
		return h.membership.StorageCandidates(), nil
	}
	// TODO(v1.42): send nil for a namespaced class once every leader runs
	// SchemaManager.WriteTenantNodes. An older leader appends nil, which apply
	// fills from HomeNodes without skipping home nodes that are not storage candidates.
	factor := h.schemaReader.ClassInfo(qualifiedClass).ReplicationFactor
	return h.namespaceCandidates(qualifiedClass, int64(factor))
}

// updateTenantsClusterNodes returns tenantClusterNodes for a tenant update. For a
// namespaced class it returns them only when a tenant the leader holds FROZEN or
// FREEZING requests another status, and nil otherwise. It asks the leader because
// a node that lags a freeze reads the tenant as HOT.
func (h *Handler) updateTenantsClusterNodes(qualifiedClass string,
	tenants []*models.Tenant, names []string,
) ([]string, error) {
	if namespacing.NamespaceFromQualified(qualifiedClass) == "" {
		return h.tenantClusterNodes(qualifiedClass)
	}
	// TODO(v1.42): return nil without asking the leader, once tenantClusterNodes sends nil.
	held, _, err := h.schemaManager.TenantsShardsFromLeader(qualifiedClass, names...)
	if err != nil {
		return nil, err
	}
	for _, tenant := range tenants {
		if schema.TenantIsFrozenOrFreezing(held[tenant.Name]) && tenant.ActivityStatus != models.TenantActivityStatusFROZEN {
			return h.tenantClusterNodes(qualifiedClass)
		}
	}
	return nil, nil
}

func validateTenants(tenants []*models.Tenant, allowOverHundred bool) (validated []*models.Tenant, err error) {
	if !allowOverHundred && len(tenants) > 100 {
		err = uco.NewErrInvalidUserInput(ErrMsgMaxAllowedTenants)
		return validated, err
	}
	uniq := make(map[string]*models.Tenant)
	for i, requested := range tenants {
		if errMsg := schema.ValidateTenantName(requested.Name); errMsg != nil {
			err = uco.NewErrInvalidUserInput("tenant name at index %d: %s", i, errMsg.Error())
			return validated, err
		}
		_, found := uniq[requested.Name]
		if found {
			err = uco.NewErrInvalidUserInput("tenant name %s existed multiple times", requested.Name)
			return validated, err
		}
		uniq[requested.Name] = requested
	}
	validated = make([]*models.Tenant, len(uniq))
	i := 0
	for _, tenant := range uniq {
		validated[i] = tenant
		i++
	}
	return validated, err
}

func (h *Handler) validateActivityStatuses(ctx context.Context, tenants []*models.Tenant,
	allowEmpty, allowFrozen bool,
) error {
	msgs := make([]string, 0, len(tenants))

	for _, tenant := range tenants {
		tenant.ActivityStatus = convertNewTenantNames(tenant.ActivityStatus)
		switch status := tenant.ActivityStatus; status {
		case models.TenantActivityStatusHOT, models.TenantActivityStatusCOLD:
			continue
		case models.TenantActivityStatusFROZEN:
			if mod := h.moduleConfig.GetByName(modsloads3.Name); mod == nil {
				return fmt.Errorf(
					"can't offload tenants, because offload-s3 module is not enabled")
			}

			if allowFrozen && h.cloud != nil {
				if err := h.cloud.VerifyBucket(ctx); err != nil {
					return err
				}
			}

			if allowFrozen {
				continue
			}

		default:
			if status == "" && allowEmpty {
				continue
			}
		}
		msgs = append(msgs, fmt.Sprintf(
			"invalid activity status '%s' for tenant %q", tenant.ActivityStatus, tenant.Name))
	}

	if len(msgs) != 0 {
		return uco.NewErrInvalidUserInput("%s", strings.Join(msgs, ", "))
	}
	return nil
}

// UpdateTenants is used to set activity status of tenants of a class.
//
// Class must exist and has partitioning enabled
func (h *Handler) UpdateTenants(ctx context.Context, principal *models.Principal,
	class string, tenants []*models.Tenant,
) ([]*models.Tenant, error) {
	class, err := namespacing.QualifyClass(principal, h.qualifier, class)
	if err != nil {
		return nil, err
	}

	shardNames := make([]string, len(tenants))
	for idx := range tenants {
		shardNames[idx] = tenants[idx].Name
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.ShardsMetadata(class, shardNames...)...); err != nil {
		return nil, err
	}

	h.logger.WithFields(logrus.Fields{
		"class":   class,
		"tenants": tenants,
	}).Debug("update tenants status")

	validated, err := validateTenants(tenants, false)
	if err != nil {
		return nil, err
	}
	if err := h.validateActivityStatuses(ctx, validated, false, true); err != nil {
		return nil, err
	}

	// ClusterNodes is read only on unfreeze, so only an unfreeze checks the home
	// nodes.
	nodes, err := h.updateTenantsClusterNodes(class, tenants, shardNames)
	if err != nil {
		return nil, err
	}
	req := api.UpdateTenantsRequest{
		Tenants:      make([]*api.Tenant, len(tenants)),
		ClusterNodes: nodes,
	}
	tNames := make([]string, len(tenants))
	for i, tenant := range tenants {
		tNames[i] = tenant.Name
		req.Tenants[i] = &api.Tenant{Name: tenant.Name, Status: tenant.ActivityStatus}
	}

	version, err := h.schemaManager.UpdateTenants(ctx, class, &req)
	if err != nil {
		return nil, err
	}

	// we get the new state to return correct status
	// specially in FREEZING and UNFREEZING
	tenantsStatus, err := h.schemaReader.TenantsShardsStatusWithVersion(ctx, version, class, tNames...)
	if err != nil {
		return nil, err
	}
	uTenants := make([]*models.Tenant, 0, len(tenantsStatus))
	for name, status := range tenantsStatus {
		uTenants = append(uTenants, &models.Tenant{
			Name:           name,
			ActivityStatus: schema.ActivityStatus(status),
		})
	}
	return uTenants, err
}

// DeleteTenants is used to delete tenants of a class.
//
// Class must exist and has partitioning enabled
func (h *Handler) DeleteTenants(ctx context.Context, principal *models.Principal, class string, tenants []string) error {
	class, err := namespacing.QualifyClass(principal, h.qualifier, class)
	if err != nil {
		return err
	}

	if len(tenants) == 0 {
		return fmt.Errorf("no tenant names given")
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.ShardsMetadata(class, tenants...)...); err != nil {
		return err
	}

	for i, name := range tenants {
		if name == "" {
			return fmt.Errorf("empty tenant name at index %d", i)
		}
	}

	req := api.DeleteTenantsRequest{
		Tenants: tenants,
	}

	if _, err := h.schemaManager.DeleteTenants(ctx, class, &req); err != nil {
		return err
	}

	return nil
}

func (h *Handler) GetConsistentTenants(ctx context.Context, principal *models.Principal, class string, consistency bool, tenants []string) ([]*models.Tenant, error) {
	var err error

	if class, _, err = namespacing.Resolve(principal, h.schemaReader, h.qualifier, class); err != nil {
		return nil, err
	}

	// Requested names are authorized before anything is read so that the cost
	// of an unauthorized name does not depend on whether the tenant exists.
	requested := tenants
	named := len(requested) > 0
	if named {
		if tenants, err = h.authorizedTenantNames(ctx, principal, class, requested); err != nil {
			return nil, err
		}
		if len(tenants) == 0 {
			return []*models.Tenant{}, nil
		}
	}

	var allTenants []*models.Tenant
	switch {
	case consistency:
		allTenants, _, err = h.schemaManager.TenantsFromLeader(class, tenants)
	case named:
		allTenants, err = h.getTenantsByNames(class, tenants)
	default:
		allTenants, err = h.getAllTenants(class)
	}
	if err != nil {
		return h.maskUnauthorizedTenantsErr(ctx, principal, class, err)
	}
	if named {
		return inRequestedOrder(allTenants, requested), nil
	}

	resourceFilter := filter.New[*models.Tenant](h.Authorizer, h.config.Authorization.Rbac)
	return resourceFilter.Filter(
		ctx,
		principal,
		allTenants,
		authorization.READ,
		func(tenant *models.Tenant) string {
			return authorization.ShardsMetadata(class, tenant.Name)[0]
		},
	), nil
}

// authorizedTenantNames returns the distinct names the principal may read, in first-seen order.
// "" and "*" are dropped: ShardsMetadata maps them to the all-tenants resource, and no tenant has such a name.
// Forbidden leaves no names; any other authorization error is returned.
func (h *Handler) authorizedTenantNames(ctx context.Context, principal *models.Principal, class string, names []string) ([]string, error) {
	seen := make(map[string]struct{}, len(names))
	unique := make([]string, 0, len(names))
	for _, name := range names {
		if name == "" || name == "*" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		unique = append(unique, name)
	}
	if len(unique) == 0 {
		return nil, nil
	}

	resources := authorization.ShardsMetadata(class, unique...)
	nameByResource := make(map[string]string, len(unique))
	for i, name := range unique {
		nameByResource[resources[i]] = name
	}

	allowed, err := h.Authorizer.FilterAuthorizedResources(ctx, principal, authorization.READ, resources...)
	if err != nil {
		if errors.As(err, &authzerrors.Forbidden{}) {
			return nil, nil
		}
		return nil, err
	}

	out := make([]string, 0, len(allowed))
	for _, r := range allowed {
		out = append(out, nameByResource[r])
	}
	return out, nil
}

// inRequestedOrder returns one entry per occurrence of a name in requested, in
// request order, skipping names absent from found.
func inRequestedOrder(found []*models.Tenant, requested []string) []*models.Tenant {
	byName := make(map[string]*models.Tenant, len(found))
	for _, t := range found {
		byName[t.Name] = t
	}
	out := make([]*models.Tenant, 0, len(found))
	for _, name := range requested {
		if t, ok := byName[name]; ok {
			out = append(out, t)
		}
	}
	return out
}

// maskUnauthorizedTenantsErr hides a missing or non-multi-tenant collection
// from callers without READ on the collection's metadata or on all of its
// tenants: they get the empty list an existing multi-tenant collection yields
// when no tenant is visible. Other errors, such as an unreachable leader, are
// returned to every caller, and so is an authorization failure other than
// Forbidden.
//
// The error is classified rather than this node's schema, which can lag the
// leader. The sentinels survive the leader hop: cluster/rpc maps class-not-found
// to ErrNotFound and keeps ErrMTDisabled.
func (h *Handler) maskUnauthorizedTenantsErr(ctx context.Context, principal *models.Principal,
	class string, err error,
) ([]*models.Tenant, error) {
	if !errors.Is(err, ErrNotFound) && !errors.Is(err, clusterSchema.ErrClassNotFound) &&
		!errors.Is(err, clusterSchema.ErrMTDisabled) {
		return nil, err
	}
	for _, resources := range [][]string{authorization.CollectionsMetadata(class), authorization.ShardsMetadata(class)} {
		authzErr := h.Authorizer.AuthorizeSilent(ctx, principal, authorization.READ, resources...)
		if authzErr == nil {
			return nil, err
		}
		if !errors.As(authzErr, &authzerrors.Forbidden{}) {
			return nil, authzErr
		}
	}
	h.logger.WithField("action", "get_tenants").Debugf("tenants of %q unreadable, masked for unauthorized caller: %v", class, err)
	return []*models.Tenant{}, nil
}

func (h *Handler) GetConsistentTenant(ctx context.Context, principal *models.Principal, class string, consistency bool, tenant string) (*models.Tenant, error) {
	class, _, err := namespacing.Resolve(principal, h.schemaReader, h.qualifier, class)
	if err != nil {
		return nil, err
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.READ, authorization.ShardsMetadata(class, tenant)...); err != nil {
		return nil, err
	}

	var allTenants []*models.Tenant

	tenants := []string{tenant}
	if consistency {
		allTenants, _, err = h.schemaManager.TenantsFromLeader(class, tenants)
	} else {
		// If non consistent, fallback to the default implementation
		allTenants, err = h.getTenantsByNames(class, tenants)
	}
	if err != nil {
		return nil, err
	}
	if len(allTenants) == 0 {
		return nil, ErrNotFound
	}
	if len(allTenants) > 1 {
		return nil, ErrUnexpectedMultiple
	}
	return allTenants[0], nil
}

func (h *Handler) multiTenancy(class string) (clusterSchema.ClassInfo, error) {
	info := h.schemaReader.ClassInfo(class)
	if !info.Exists {
		return info, fmt.Errorf("class %q: %w", class, ErrNotFound)
	}
	if !info.MultiTenancy.Enabled {
		return info, fmt.Errorf("%w for class %q", clusterSchema.ErrMTDisabled, class)
	}
	return info, nil
}

// TenantExists is used to check if the tenant exists of a class
//
// Class must exist and has partitioning enabled
func (h *Handler) ConsistentTenantExists(ctx context.Context, principal *models.Principal, class string, consistency bool, tenant string) error {
	class, _, err := namespacing.Resolve(principal, h.schemaReader, h.qualifier, class)
	if err != nil {
		return err
	}

	if err := h.Authorizer.Authorize(ctx, principal, authorization.READ, authorization.ShardsMetadata(class, tenant)...); err != nil {
		return err
	}

	var tenants []*models.Tenant
	if consistency {
		tenants, _, err = h.schemaManager.TenantsFromLeader(class, []string{tenant})
	} else {
		// If non consistent, fallback to the default implementation
		tenants, err = h.getTenantsByNames(class, []string{tenant})
	}
	if err != nil {
		return err
	}
	if len(tenants) == 1 {
		return nil
	}

	return ErrNotFound
}

// getTenantsByNames reads the named tenants from the local schema. No names
// reads none; use getAllTenants to list them all.
func (h *Handler) getTenantsByNames(class string, names []string) ([]*models.Tenant, error) {
	info, err := h.multiTenancy(class)
	if err != nil || info.Tenants == 0 {
		return nil, err
	}

	ts := make([]*models.Tenant, 0, len(names))
	f := func(_ *models.Class, ss *sharding.State) error {
		for _, name := range names {
			if _, ok := ss.Physical[name]; !ok {
				continue
			}
			physical := ss.Physical[name]
			ts = append(ts, &models.Tenant{
				Name:           name,
				ActivityStatus: schema.ActivityStatus(physical.Status),
			})
		}
		return nil
	}
	return ts, h.schemaReader.Read(class, true, f)
}

// getAllTenants reads every tenant from the local schema.
func (h *Handler) getAllTenants(class string) ([]*models.Tenant, error) {
	info, err := h.multiTenancy(class)
	if err != nil || info.Tenants == 0 {
		return nil, err
	}

	var ts []*models.Tenant
	f := func(_ *models.Class, ss *sharding.State) error {
		ts = make([]*models.Tenant, 0, len(ss.Physical))
		for name, physical := range ss.Physical {
			ts = append(ts, &models.Tenant{
				Name:           name,
				ActivityStatus: schema.ActivityStatus(physical.Status),
			})
		}
		return nil
	}
	return ts, h.schemaReader.Read(class, true, f)
}

// convert the new tenant names (that are only used as input) to the old tenant names that are used throughout the code
func convertNewTenantNames(status string) string {
	if status == models.TenantActivityStatusACTIVE {
		return models.TenantActivityStatusHOT
	}
	if status == models.TenantActivityStatusINACTIVE {
		return models.TenantActivityStatusCOLD
	}
	if status == models.TenantActivityStatusOFFLOADED {
		return models.TenantActivityStatusFROZEN
	}
	return status
}
