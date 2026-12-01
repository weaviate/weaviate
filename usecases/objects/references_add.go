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

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	autherrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// AddObjectReference to an existing object. If the class contains a network
// ref, it has a side-effect on the schema: The schema will be updated to
// include this particular network ref class.
func (m *Manager) AddObjectReference(ctx context.Context, principal *models.Principal,
	input *AddReferenceInput, repl *additional.ReplicationProperties, tenant string,
) *Error {
	m.metrics.AddReferenceInc()
	defer m.metrics.AddReferenceDec()

	ctx = classcache.ContextWithClassCache(ctx)
	if input.Class != "" {
		class, _, err := m.resolveNS(principal, input.Class)
		if err != nil {
			return forbiddenOrUnprocessable(err)
		}
		input.Class = class
	}

	if err := m.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.ShardsData(input.Class, tenant)...); err != nil {
		return forbiddenOrUnprocessable(err)
	}

	deprecatedEndpoint := input.Class == ""
	if deprecatedEndpoint {
		// NS-enabled: refuse the legacy scan-all-collections fallback. The
		// REST layer rejects the deprecated route with 410 before this point;
		// this is defensive for direct callers.
		if m.config.Config.Namespaces.Enabled {
			err := fmt.Errorf("adding a reference without a class is not supported; use /objects/{className}/{id}/references/{propertyName}")
			return &Error{err.Error(), StatusGone, err}
		}
		// Non-NS clusters: legacy backward-compatibility scan.
		if err := m.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Collections()...); err != nil {
			return &Error{err.Error(), StatusForbidden, err}
		}
		objectRes, err := m.getObjectFromRepo(ctx, "", input.ID,
			additional.Properties{}, nil, tenant)
		if err != nil {
			errnf := ErrNotFound{} // treated as StatusBadRequest for backward comp
			if errors.As(err, &errnf) {
				return &Error{"source object deprecated", StatusBadRequest, err}
			} else if errors.As(err, &ErrMultiTenancy{}) {
				return &Error{"source object deprecated", StatusUnprocessableEntity, err}
			}
			return &Error{"source object deprecated", StatusInternalServerError, err}
		}
		input.Class = objectRes.Object().Class
	}

	if err := validateReferenceName(input.Class, input.Property); err != nil {
		return &Error{err.Error(), StatusBadRequest, err}
	}

	class, schemaVersion, fetchedClass, typedErr := m.getAuthorizedFromClass(ctx, principal, input.Class)
	if typedErr != nil {
		return typedErr
	}

	validator := validation.New(m.vectorRepo.Exists, m.config, repl,
		principal, m.authorizer, m.qualifier, m.metrics)
	targetRef, err := input.validate(validator, class)
	if err != nil {
		if errors.As(err, &ErrMultiTenancy{}) {
			return &Error{"validate inputs", StatusUnprocessableEntity, err}
		}
		var forbidden autherrs.Forbidden
		if errors.As(err, &forbidden) {
			return &Error{"validate inputs", StatusForbidden, err}
		}

		return &Error{"validate inputs", StatusBadRequest, err}
	}

	if input.Class != "" && targetRef.Class == "" {
		toClass, toBeacon, replace, err := m.autodetectToClass(class, input.Property, targetRef)
		if err != nil {
			return err
		}
		if replace {
			input.Ref.Class = toClass
			input.Ref.Beacon = toBeacon
			targetRef.Class = string(toClass)
		}
	}

	// With namespaces on, no DELETE could remove a stored classless beacon.
	if targetRef.Class == "" {
		if err := validation.CheckMultiTargetRefWithoutClass(m.config, m.metrics); err != nil {
			return &Error{err.Error(), StatusBadRequest, err}
		}
	}

	if targetRef.Class != "" {
		// Qualified for in-memory ops (authz + existence), short for the
		// stored beacon. QualifyRefTarget backs all four write paths.
		qualifiedTarget, shortTarget, err := namespacing.QualifyRefTarget(
			principal, m.qualifier, input.Class, targetRef.Class)
		if err != nil {
			return forbiddenOrUnprocessable(err)
		}
		targetRef.Class = qualifiedTarget
		input.Ref.Class = strfmt.URI(shortTarget)
		input.Ref.Beacon = strfmt.URI(crossref.NewLocalhost(shortTarget, targetRef.TargetID).String())
	}

	propertyTargets, typedErr := refPropertyTargets(class, input.Property)
	if typedErr != nil {
		return typedErr
	}
	targetClasses, targetTenant := validation.ReferenceTargetScope(targetRef.Class, propertyTargets, tenant)
	if err := m.authorizer.Authorize(ctx, principal, authorization.READ, validation.ReferenceTargetResources(targetClasses, targetTenant)...); err != nil {
		return referenceAuthorizationError(err)
	}
	// Wait before the reads below, so a class created through another node is
	// found. A failed wait for the source class is reported where this used to
	// wait, so every check keeps its status. A target class is waited for only
	// if this node lacks it, and a failed wait for it is not reported: the read
	// answers as it always did.
	waitErr := m.schemaManager.WaitForUpdate(ctx, schemaVersion)
	targetWaitFailed := false
	if waitErr == nil && targetRef.Class != "" && m.schemaManager.ReadOnlyClass(targetRef.Class) == nil {
		vclasses, err := m.schemaManager.GetCachedClassNoAuth(ctx, targetRef.Class)
		targetWaitFailed = err != nil || m.schemaManager.WaitForUpdate(ctx, vclasses[targetRef.Class].Version) != nil
	}
	if err := validator.ValidateExistenceIn(ctx, targetRef, targetClasses, "validate reference", tenant); err != nil {
		if errors.As(err, &autherrs.Forbidden{}) || validation.IsReferenceAuthorizationError(err) {
			return referenceAuthorizationError(err)
		}
		if errors.Is(err, replicaerrors.ErrReplicas) {
			return &Error{"validate existence", StatusInternalServerError, err}
		}
		return &Error{"validate existence", StatusBadRequest, err}
	}

	if !deprecatedEndpoint {
		ok, err := m.vectorRepo.Exists(ctx, input.Class, input.ID, repl, tenant)
		if err != nil {
			switch {
			case errors.As(err, &ErrMultiTenancy{}):
				return &Error{"source object", StatusUnprocessableEntity, err}
			default:
				return &Error{"source object", StatusInternalServerError, err}
			}
		}
		if !ok {
			return &Error{"source object", StatusNotFound, err}
		}
	}

	source := crossref.NewSource(schema.ClassName(input.Class),
		schema.PropertyName(input.Property), input.ID)

	target, err := crossref.ParseSingleRef(&input.Ref)
	if err != nil {
		return &Error{"parse target ref", StatusBadRequest, err}
	}

	if shouldValidateMultiTenantRef(tenant, source, target) {
		// MT validation uses targetRef (qualified); storage `target` is short.
		_, err = validateReferenceMultiTenancy(ctx, principal,
			m.schemaManager, m.authorizer, m.vectorRepo, source, targetRef, tenant,
			tenant, fetchedClass, &waitErr, &targetWaitFailed)
		if err != nil {
			switch {
			case errors.As(err, &autherrs.Forbidden{}):
				return &Error{"validation", StatusForbidden, err}
			default:
				return &Error{"multi-tenancy violation", StatusInternalServerError, err}
			}
		}
	}

	if waitErr != nil {
		return &Error{
			Msg:  fmt.Sprintf("error waiting for local schema to catch up to version %d", schemaVersion),
			Code: StatusInternalServerError,
			Err:  waitErr,
		}
	}
	if err := m.vectorRepo.AddReference(ctx, source, target, repl, tenant, schemaVersion); err != nil {
		return &Error{"add reference to repo", StatusInternalServerError, err}
	}

	if err := m.updateRefVector(ctx, input.Class, input.ID, tenant, class, schemaVersion); err != nil {
		return &Error{"update ref vector", StatusInternalServerError, err}
	}

	return nil
}

func shouldValidateMultiTenantRef(tenant string, source *crossref.RefSource, target *crossref.Ref) bool {
	return tenant != "" || (source != nil && target != nil && source.Class != "" && target.Class != "")
}

// AddReferenceInput represents required inputs to add a reference to an existing object.
type AddReferenceInput struct {
	// Class name
	Class string
	// ID of an object
	ID strfmt.UUID
	// Property name
	Property string
	// Ref cross reference
	Ref models.SingleRef
}

func (req *AddReferenceInput) validate(
	v *validation.Validator,
	class *models.Class,
) (*crossref.Ref, error) {
	ref, err := v.ValidateSingleRef(&req.Ref)
	if err != nil {
		return nil, err
	}

	return ref, validateReferenceSchema(class, req.Property)
}
