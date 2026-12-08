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

package objects

import (
	"context"
	"fmt"
	"time"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/handlers/rest/filterext"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// DeleteObjects deletes objects in batch based on the match filter
func (b *BatchManager) DeleteObjects(ctx context.Context, principal *models.Principal,
	match *models.BatchDeleteMatch, deletionTimeUnixMilli *int64, dryRun *bool, output *string,
	repl *additional.ReplicationProperties, tenant string,
) (*BatchDeleteResponse, error) {
	class := "*"
	if match != nil {
		// resolveNS returns "" unchanged for an unconfined caller under Prefixing,
		// and for every caller under namespacing.Disabled. Authorization reads ""
		// as every collection.
		if match.Class == "" {
			return nil, NewErrInvalidUserInput("empty match.class clause")
		}
		resolved, _, err := b.resolveNS(principal, match.Class)
		if err != nil {
			return nil, userInputOrForbidden(err)
		}
		match.Class = resolved
		class = match.Class
	}

	err := b.authorizer.Authorize(ctx, principal, authorization.DELETE, authorization.ShardsData(class, tenant)...)
	if err != nil {
		return nil, err
	}

	ctx = classcache.ContextWithClassCache(ctx)

	b.metrics.BatchDeleteInc()
	defer b.metrics.BatchDeleteDec()

	return b.deleteObjects(ctx, principal, match, deletionTimeUnixMilli, dryRun, output, repl, tenant)
}

// DeleteObjectsFromGRPCAfterAuth deletes objects in batch based on the match filter
func (b *BatchManager) DeleteObjectsFromGRPCAfterAuth(ctx context.Context, principal *models.Principal,
	params BatchDeleteParams,
	repl *additional.ReplicationProperties, tenant string,
) (BatchDeleteResult, error) {
	b.metrics.BatchDeleteInc()
	defer b.metrics.BatchDeleteDec()

	ctx = classcache.ContextWithClassCache(ctx)
	className := string(params.ClassName)
	fetchedClasses, err := b.schemaManager.GetCachedClassNoAuth(ctx, className)
	if err != nil {
		return BatchDeleteResult{}, fmt.Errorf("could not get class %s: %w", className, err)
	}
	schemaVersion := fetchedClasses[className].Version

	deletionTime := time.UnixMilli(b.timeSource.Now())
	return b.vectorRepo.BatchDeleteObjects(ctx, params, deletionTime, repl, tenant, schemaVersion)
}

func (b *BatchManager) deleteObjects(ctx context.Context, principal *models.Principal,
	match *models.BatchDeleteMatch, deletionTimeUnixMilli *int64, dryRun *bool, output *string,
	repl *additional.ReplicationProperties, tenant string,
) (*BatchDeleteResponse, error) {
	params, schemaVersion, err := b.validateBatchDelete(ctx, principal, match, dryRun, output, tenant)
	if err != nil {
		return nil, errors.Wrap(err, "validate")
	}

	if tenant != "" {
		tenantSchemaVersion, err := b.schemaManager.EnsureTenantActiveForWrite(ctx, string(params.ClassName), tenant)
		if err != nil {
			return nil, fmt.Errorf("error ensuring tenant active for write: %w", err)
		}
		schemaVersion = max(schemaVersion, tenantSchemaVersion)
	}

	// Wait so tenant activation is visible locally before shard resolution and delete.
	if err := b.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
		return nil, fmt.Errorf("error waiting for local schema to catch up to version %d: %w", schemaVersion, err)
	}

	var deletionTime time.Time
	if deletionTimeUnixMilli != nil {
		deletionTime = time.UnixMilli(*deletionTimeUnixMilli)
	}

	result, err := b.vectorRepo.BatchDeleteObjects(ctx, *params, deletionTime, repl, tenant, schemaVersion)
	if err != nil {
		return nil, fmt.Errorf("batch delete objects: %w", err)
	}

	return b.toResponse(match, params.Output, result)
}

func (b *BatchManager) toResponse(match *models.BatchDeleteMatch, output string,
	result BatchDeleteResult,
) (*BatchDeleteResponse, error) {
	response := &BatchDeleteResponse{
		Match:        match,
		Output:       output,
		DeletionTime: result.DeletionTime,
		DryRun:       result.DryRun,
		Result: BatchDeleteResult{
			Matches: result.Matches,
			Limit:   result.Limit,
			Objects: result.Objects,
		},
	}
	return response, nil
}

func (b *BatchManager) validateBatchDelete(ctx context.Context, principal *models.Principal,
	match *models.BatchDeleteMatch, dryRun *bool, output *string, tenant string,
) (*BatchDeleteParams, uint64, error) {
	// Missing required match fields are caller input, so classify them as
	// ErrInvalidUserInput (→ 422). Otherwise the REST handler maps these to a
	// 500. The message wording is preserved for callers/tests.
	if match == nil {
		return nil, 0, NewErrInvalidUserInput("empty match clause")
	}

	if match.Where == nil {
		return nil, 0, NewErrInvalidUserInput("empty match.where clause")
	}

	// This is the READ GetCachedClassNoAuth skips. Its error returns unwrapped, so
	// REST answers 403 for a Forbidden and 422 for a namespace refusal.
	if err := b.authorizer.AuthorizeAndRequireActiveNamespace(ctx, principal, authorization.READ, match.Class, authorization.CollectionsMetadata(match.Class)...); err != nil {
		return nil, 0, err
	}

	// A lookup failure here is caller input (→ 422), not a fault.
	vclasses, err := b.schemaManager.GetCachedClassNoAuth(ctx, match.Class)
	if err != nil {
		return nil, 0, NewErrInvalidUserInput("failed to get class: %s: %v", match.Class, err)
	}
	if vclasses[match.Class].Class == nil {
		return nil, 0, NewErrInvalidUserInput("failed to get class: %s", match.Class)
	}
	class := vclasses[match.Class].Class

	// A malformed where filter (bad path, unknown property, foreign-namespace
	// class name, etc.) is caller input, so classify it as ErrInvalidUserInput
	// — otherwise the REST handler maps the parse/validation failure to a 500
	// instead of a 422. The message wording is preserved for callers/tests.
	filter, err := filterext.Parse(match.Where, class.Class, b.qualifier, principal)
	if err != nil {
		return nil, 0, NewErrInvalidUserInput("failed to parse where filter: %v", err)
	}

	// ValidateFilters reads the local schema, which may lag the leader the class came from
	schemaVersion := vclasses[match.Class].Version
	if err := b.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
		return nil, 0, fmt.Errorf("error waiting for local schema to catch up to version %d: %w", schemaVersion, err)
	}

	err = filters.ValidateFilters(b.classGetterFunc(ctx, principal, tenant), filter)
	if err != nil {
		// The schema lookup inside validation authorizes class reads, so a
		// Forbidden must stay a Forbidden (→ 403); everything else is a plain
		// validation failure and is caller input (→ 422, not 500).
		return nil, 0, userInputOrForbidden(fmt.Errorf("invalid where filter: %w", err))
	}

	dryRunParam := false
	if dryRun != nil {
		dryRunParam = *dryRun
	}

	outputParam, err := verbosity.ParseOutput(output)
	if err != nil {
		return nil, 0, err
	}

	params := &BatchDeleteParams{
		ClassName: schema.ClassName(class.Class),
		Filters:   filter,
		DryRun:    dryRunParam,
		Output:    outputParam,
	}
	return params, schemaVersion, nil
}

func (b *BatchManager) classGetterFunc(ctx context.Context, principal *models.Principal, tenant string) func(string) (*models.Class, error) {
	authorizedClasses := map[string]*models.Class{}
	return func(name string) (*models.Class, error) {
		class, ok := authorizedClasses[name]
		if !ok {
			if err := b.authorizer.Authorize(ctx, principal, authorization.READ, authorization.ShardsData(name, tenant)...); err != nil {
				return nil, err
			}
			class = b.schemaManager.ReadOnlyClass(name)
			// Without multi-tenancy the tenant does not narrow what a filter reads. This
			// second check runs after the lookup, because a lookup ahead of the first one
			// would let a 403 reveal whether the class exists.
			if tenant != "" && class != nil && !schema.MultiTenancyEnabled(class) {
				if err := b.authorizer.Authorize(ctx, principal, authorization.READ, authorization.CollectionsData(name)...); err != nil {
					return nil, err
				}
			}
			authorizedClasses[name] = class
		}
		if class == nil {
			return nil, fmt.Errorf("could not find class %s in schema", name)
		}
		return class, nil
	}
}
