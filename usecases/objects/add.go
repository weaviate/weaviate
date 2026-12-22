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
	"errors"
	"fmt"
	"strings"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

// AddObject Class Instance to the connected DB.
func (m *Manager) AddObject(ctx context.Context, principal *models.Principal, object *models.Object,
	repl *additional.ReplicationProperties,
) (*models.Object, error) {
	// checkIDOrAssignNew would pass an empty class to Exists, which searches every
	// collection for the id. resolveNS returns "" unchanged for an unconfined
	// caller under Prefixing, and for every caller under namespacing.Disabled.
	if object.Class == "" {
		return nil, NewErrInvalidUserInput("invalid object: %s", validation.ErrorMissingClass)
	}

	className, _, err := m.resolveNS(principal, object.Class)
	if err != nil {
		return nil, userInputOrForbidden(err)
	}
	object.Class = className

	if err := m.authorizer.AuthorizeAndRequireActiveNamespace(ctx, principal, authorization.CREATE, className, authorization.ShardsData(className, object.Tenant)...); err != nil {
		return nil, err
	}

	m.metrics.AddObjectInc()
	defer m.metrics.AddObjectDec()

	ctx = classcache.ContextWithClassCache(ctx)
	// we don't reveal any info that the end users cannot get through the structure of the data anyway
	fetchedClasses, err := m.schemaManager.GetCachedClassNoAuth(ctx, className)
	if err != nil {
		return nil, err
	}

	if err := m.allocChecker.CheckAlloc(memwatch.EstimateObjectMemory(object)); err != nil {
		m.logger.WithError(err).Errorf("memory pressure: cannot process add object")
		return nil, fmt.Errorf("cannot process add object: %w", err)
	}

	maxSchemaVersion := fetchedClasses[object.Class].Version
	if object.Tenant != "" {
		activationVersion, err := m.schemaManager.EnsureTenantActiveForWrite(ctx, object.Class, object.Tenant)
		if err != nil {
			return nil, err
		}
		maxSchemaVersion = max(maxSchemaVersion, activationVersion)
	}

	// Wait so tenant activation and auto-tenant schema changes are visible before shard resolution and write.
	if err := m.schemaManager.WaitForUpdate(ctx, maxSchemaVersion); err != nil {
		return nil, fmt.Errorf("error waiting for local schema to catch up to version %d: %w", maxSchemaVersion, err)
	}

	obj, err := m.addObjectToConnectorAndSchema(ctx, principal, object, repl, fetchedClasses, maxSchemaVersion)
	if err != nil {
		return nil, err
	}

	return obj, nil
}

func (m *Manager) addObjectToConnectorAndSchema(ctx context.Context, principal *models.Principal,
	object *models.Object, repl *additional.ReplicationProperties, fetchedClasses map[string]versioned.Class,
	maxSchemaVersion uint64,
) (*models.Object, error) {
	id, err := m.checkIDOrAssignNew(ctx, principal, object.Class, object.ID, repl, object.Tenant)
	if err != nil {
		return nil, err
	}
	object.ID = id

	autoSchemaVersion, err := m.autoSchemaManager.autoSchema(ctx, principal, m.authorizer, true, fetchedClasses, object)
	if err != nil {
		// Authorization failures and usage limits keep their own status. Every other error,
		// a cluster failure writing the schema included, is reported as invalid
		// input.
		if _, limited := usagelimits.AsLimitExceeded(err); limited ||
			errors.As(err, &authzerrs.Forbidden{}) || isAutoSchemaAuthorizationError(err) {
			return nil, fmt.Errorf("invalid object: %w", err)
		}
		return nil, NewErrInvalidUserInput("invalid object: %v", err)
	}
	maxSchemaVersion = max(maxSchemaVersion, autoSchemaVersion)

	// Ensure tenants are created if auto-tenant is enabled.
	autoTenantSchemaVersion, _, err := m.autoSchemaManager.autoTenants(ctx, principal, []*models.Object{object}, fetchedClasses)
	if err != nil {
		return nil, err
	}
	maxSchemaVersion = max(maxSchemaVersion, autoTenantSchemaVersion)

	class := fetchedClasses[object.Class].Class

	err = m.validateObjectAndNormalizeNames(ctx, principal, repl, object, nil, fetchedClasses)
	if err != nil {
		if errors.As(err, &authzerrs.Forbidden{}) {
			return nil, err
		}
		if validation.IsReferenceAuthorizationError(err) {
			return nil, NewErrInternal("validate object: %w", err)
		}
		if errors.Is(err, replicaerrors.ErrReplicas) {
			return nil, NewErrInternal("validate object: %w", err)
		}
		return nil, NewErrInvalidUserInput("invalid object: %v", err)
	}

	now := m.timeSource.Now()
	object.CreationTimeUnix = now
	object.LastUpdateTimeUnix = now
	if object.Properties == nil {
		object.Properties = map[string]interface{}{}
	}

	err = m.modulesProvider.UpdateVector(ctx, object, class, findObjectFor(m.vectorRepo, m.qualifier, class), m.logger)
	if err != nil {
		return nil, err
	}

	// Convert BlobHash properties from raw base64 to hashes after vectorization
	// so that vectorizers see the original media data, but only hashes are stored.
	schema.HashBlobHashProperties(class, object)

	vectors, multiVectors, err := dto.GetVectors(object.Vectors)
	if err != nil {
		return nil, fmt.Errorf("put object: cannot get vectors: %w", err)
	}
	err = m.vectorRepo.PutObject(ctx, object, object.Vector, vectors, multiVectors, repl, maxSchemaVersion)
	if err != nil {
		if isReadOnlyError(err) {
			return nil, &Error{"put object", StatusUnprocessableEntity, err}
		}
		return nil, fmt.Errorf("put object: %w", err)
	}

	return object, nil
}

func (m *Manager) checkIDOrAssignNew(ctx context.Context, principal *models.Principal,
	className string, id strfmt.UUID, repl *additional.ReplicationProperties, tenant string,
) (strfmt.UUID, error) {
	if id == "" {
		validatedID, err := generateUUID()
		if err != nil {
			return "", NewErrInternal("could not generate id: %w", err)
		}
		return validatedID, err
	}

	// IDs are always returned lowercase, but they are written
	// to disk as uppercase, when provided that way. Here we
	// ensure they are lowercase on disk as well, so things
	// like filtering are not affected.
	// See: https://github.com/weaviate/weaviate/issues/2647
	validatedID := strfmt.UUID(strings.ToLower(id.String()))
	if m.checkExactClass(className) != nil {
		return validatedID, nil
	}

	exists, err := m.vectorRepo.Exists(ctx, className, validatedID, repl, tenant)
	if err != nil {
		switch {
		case errors.As(err, &ErrInvalidUserInput{}):
			return "", err
		case errors.As(err, &ErrMultiTenancy{}):
			// This may be fine, the class is configured to create non-existing tenants.
			// A non-existing tenant will still be detected later on
			if enterrors.IsTenantNotFound(err) {
				break
			}
			return "", err
		default:
			return "", NewErrInternal("%w", err)
		}
	}
	if exists {
		return "", NewErrInvalidUserInput("id '%s' already exists", id)
	}

	return validatedID, nil
}

func (m *Manager) validateObjectAndNormalizeNames(ctx context.Context,
	principal *models.Principal,
	repl *additional.ReplicationProperties,
	incoming *models.Object, existing *models.Object, fetchedClasses map[string]versioned.Class,
) error {
	err := m.validateUUID(incoming)
	if err != nil {
		return err
	}

	if _, ok := fetchedClasses[incoming.Class]; !ok || fetchedClasses[incoming.Class].Class == nil {
		return fmt.Errorf("class %q not found in schema", incoming.Class)
	}
	class := fetchedClasses[incoming.Class].Class

	return validation.New(m.vectorRepo.Exists, m.config, repl,
		principal, m.authorizer, m.qualifier, m.metrics).
		Object(ctx, class, incoming, existing)
}

func (m *Manager) validateUUID(obj *models.Object) error {
	// Validate schema given in body with the weaviate schema
	_, err := uuid.Parse(obj.ID.String())
	return err
}
