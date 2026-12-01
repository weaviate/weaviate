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

	"github.com/weaviate/weaviate/usecases/auth/authorization"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// PutReferenceInput represents required inputs to add a reference to an existing object.
type PutReferenceInput struct {
	// Class name
	Class string
	// ID of an object
	ID strfmt.UUID
	// Property name
	Property string
	// Ref cross reference
	Refs models.MultipleRef
}

// UpdateObjectReferences of a specific data object. If the class contains a network
// ref, it has a side-effect on the schema: The schema will be updated to
// include this particular network ref class.
func (m *Manager) UpdateObjectReferences(ctx context.Context, principal *models.Principal,
	input *PutReferenceInput, repl *additional.ReplicationProperties, tenant string,
) *Error {
	m.metrics.UpdateReferenceInc()
	defer m.metrics.UpdateReferenceDec()

	ctx = classcache.ContextWithClassCache(ctx)
	if input.Class != "" {
		class, _, err := m.resolveNS(principal, input.Class)
		if err != nil {
			return forbiddenOrUnprocessable(err)
		}
		input.Class = class
	}

	if err := m.authorizer.AuthorizeAndRequireActiveNamespace(ctx, principal, authorization.UPDATE, input.Class, authorization.ShardsData(input.Class, tenant)...); err != nil {
		return forbiddenOrUnprocessable(err)
	}

	if input.Class == "" {
		// NS-enabled: refuse the legacy scan-all-collections fallback. The
		// REST layer rejects the deprecated route with 410 before this point;
		// this is defensive for direct callers.
		if m.config.Config.Namespaces.Enabled {
			err := fmt.Errorf("replacing references without a class is not supported; use /objects/{className}/{id}/references/{propertyName}")
			return &Error{err.Error(), StatusGone, err}
		}
		if err := m.authorizer.Authorize(ctx, principal, authorization.READ, authorization.Collections()...); err != nil {
			return &Error{err.Error(), StatusForbidden, err}
		}
	}

	// Wait for the class before the reads below; getAuthorizedFromClass reuses
	// this lookup. A failed wait is reported where this used to wait, so every
	// check keeps its status. Target classes: see the loop below.
	var waitErr error
	if input.Class != "" {
		if vclasses, err := m.schemaManager.GetCachedClassNoAuth(ctx, input.Class); err == nil {
			waitErr = m.schemaManager.WaitForUpdate(ctx, vclasses[input.Class].Version)
		}
	}
	targetWaitFailed := false
	if err := m.checkExactClass(input.Class); err != nil {
		return &Error{"source object", StatusNotFound, err}
	}
	res, err := m.getObjectFromRepo(ctx, input.Class, input.ID, additional.Properties{}, nil, tenant)
	if err != nil {
		errnf := ErrNotFound{}
		if errors.As(err, &errnf) {
			if input.Class == "" { // for backward comp reasons
				return &Error{"source object deprecated", StatusBadRequest, err}
			}
			return &Error{"source object", StatusNotFound, err}
		} else if errors.As(err, &ErrMultiTenancy{}) {
			return &Error{"source object", StatusUnprocessableEntity, err}
		}
		return &Error{"source object", StatusInternalServerError, err}
	}
	input.Class = res.ClassName

	if err := validateReferenceName(input.Class, input.Property); err != nil {
		return &Error{err.Error(), StatusBadRequest, err}
	}

	class, schemaVersion, _, typedErr := m.getAuthorizedFromClass(ctx, principal, input.Class)
	if typedErr != nil {
		return typedErr
	}

	validator := validation.New(m.vectorRepo.Exists, m.config, repl,
		principal, m.qualifier, m.metrics)
	parsedTargetRefs, err := input.validate(validator, class)
	if err != nil {
		if errors.As(err, &ErrMultiTenancy{}) {
			return &Error{"bad inputs", StatusUnprocessableEntity, err}
		}
		return &Error{"bad inputs", StatusBadRequest, err}
	}

	previouslyAuthorized := map[string]struct{}{}
	for i := range input.Refs {
		if parsedTargetRefs[i].Class == "" {
			toClass, toBeacon, replace, err := m.autodetectToClass(class, input.Property, parsedTargetRefs[i])
			if err != nil {
				return err
			}

			if replace {
				input.Refs[i].Class = toClass
				input.Refs[i].Beacon = toBeacon
				parsedTargetRefs[i].Class = string(toClass)
			}
		}
		// A classless beacon on a multi-target prop would reach
		// validateExistence with Class=="", which scans every collection; with
		// NAMESPACES_ENABLED, DB.anyExists refuses that lookup, so refuse the
		// beacon as a bad request.
		if parsedTargetRefs[i].Class == "" {
			if err := validation.CheckMultiTargetRefWithoutClass(m.config, m.metrics); err != nil {
				return &Error{err.Error(), StatusBadRequest, err}
			}
		}
		if parsedTargetRefs[i].Class != "" {
			// Qualified for authz/existence, short for the stored beacon.
			qualifiedTarget, shortTarget, err := namespacing.QualifyRefTarget(
				principal, m.qualifier, input.Class, parsedTargetRefs[i].Class)
			if err != nil {
				return forbiddenOrUnprocessable(err)
			}
			parsedTargetRefs[i].Class = qualifiedTarget
			input.Refs[i].Class = strfmt.URI(shortTarget)
			input.Refs[i].Beacon = strfmt.URI(crossref.NewLocalhost(shortTarget, parsedTargetRefs[i].TargetID).String())
		}

		// only check authZ once per class/tenant combination
		checkName := parsedTargetRefs[i].Class + "#" + tenant
		if _, ok := previouslyAuthorized[checkName]; !ok {
			if err := m.authorizer.Authorize(ctx, principal, authorization.READ, authorization.ShardsData(parsedTargetRefs[i].Class, tenant)...); err != nil {
				return &Error{err.Error(), StatusForbidden, err}
			}
			previouslyAuthorized[checkName] = struct{}{}
		}

		// A target class is waited for only if this node lacks it, and a failed
		// wait for it is not reported: the read answers as it always did.
		if target := parsedTargetRefs[i].Class; waitErr == nil && !targetWaitFailed && target != "" && m.schemaManager.ReadOnlyClass(target) == nil {
			vclasses, err := m.schemaManager.GetCachedClassNoAuth(ctx, target)
			targetWaitFailed = err != nil || m.schemaManager.WaitForUpdate(ctx, vclasses[target].Version) != nil
		}
		if err := input.validateExistence(ctx, validator, tenant, parsedTargetRefs[i]); err != nil {
			if errors.Is(err, replicaerrors.ErrReplicas) {
				return &Error{"validate existence", StatusInternalServerError, err}
			}
			return &Error{"validate existence", StatusBadRequest, err}
		}
	}

	obj := res.Object()
	if obj.Properties == nil {
		obj.Properties = map[string]interface{}{input.Property: input.Refs}
	} else {
		obj.Properties.(map[string]interface{})[input.Property] = input.Refs
	}
	obj.LastUpdateTimeUnix = m.timeSource.Now()

	// Ensure that the local schema has caught up to the version we used to validate
	if waitErr == nil {
		waitErr = m.schemaManager.WaitForUpdate(ctx, schemaVersion)
	}
	if waitErr != nil {
		return &Error{
			Msg:  fmt.Sprintf("error waiting for local schema to catch up to version %d", schemaVersion),
			Code: StatusInternalServerError,
			Err:  waitErr,
		}
	}
	vectors, multiVectors, err := dto.GetVectors(res.Vectors)
	if err != nil {
		return &Error{"repo.putobject", StatusInternalServerError, fmt.Errorf("cannot get vectors: %w", err)}
	}
	err = m.vectorRepo.PutObject(ctx, obj, res.Vector, vectors, multiVectors, repl, schemaVersion)
	if err != nil {
		return &Error{"repo.putobject", StatusInternalServerError, err}
	}
	return nil
}

func (req *PutReferenceInput) validate(v *validation.Validator, class *models.Class) ([]*crossref.Ref, error) {
	refs, err := v.ValidateMultipleRef(req.Refs)
	if err != nil {
		return nil, err
	}

	return refs, validateReferenceSchema(class, req.Property)
}

func (req *PutReferenceInput) validateExistence(
	ctx context.Context,
	v *validation.Validator, tenant string, ref *crossref.Ref,
) error {
	return v.ValidateExistence(ctx, ref, "validate reference", tenant)
}

func validateReferenceSchema(c *models.Class, property string) error {
	prop, err := schema.GetPropertyByName(c, property)
	if err != nil {
		return err
	}

	classGetterFunc := func(string) *models.Class { return c }
	dt, err := schema.FindPropertyDataTypeWithRefs(classGetterFunc, prop.DataType, false, "")
	if err != nil {
		return err
	}

	if !dt.IsReference() {
		return fmt.Errorf("property '%s' is not a reference-type", property)
	}

	return nil
}
