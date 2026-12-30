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
	"slices"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/memwatch"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
)

type MergeDocument struct {
	Class                string                      `json:"class"`
	ID                   strfmt.UUID                 `json:"id"`
	PrimitiveSchema      map[string]interface{}      `json:"primitiveSchema"`
	References           BatchReferences             `json:"references"`
	Vector               []float32                   `json:"vector"`
	Vectors              models.Vectors              `json:"vectors"`
	UpdateTime           int64                       `json:"updateTime"`
	AdditionalProperties models.AdditionalProperties `json:"additionalProperties"`
	PropertiesToDelete   []string                    `json:"propertiesToDelete"`
}

func (m *Manager) MergeObject(ctx context.Context, principal *models.Principal,
	updates *models.Object, repl *additional.ReplicationProperties,
) *Error {
	if err := m.validateInputs(updates); err != nil {
		return &Error{"bad request", StatusBadRequest, err}
	}
	className, aliasName, err := m.resolveNS(principal, updates.Class)
	if err != nil {
		return &Error{err.Error(), StatusUnprocessableEntity, err}
	}
	updates.Class = className
	cls, id := updates.Class, updates.ID
	if err := m.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.Objects(cls, updates.Tenant)); err != nil {
		return &Error{err.Error(), StatusForbidden, err}
	}

	ctx = classcache.ContextWithClassCache(ctx)

	// we don't reveal any info that the end users cannot get through the structure of the data anyway
	fetchedClass, err := m.schemaManager.GetCachedClassNoAuth(ctx, className)
	if err != nil {
		if errors.As(err, &authzerrs.Forbidden{}) {
			return &Error{err.Error(), StatusForbidden, err}
		}

		return &Error{err.Error(), StatusBadRequest, NewErrInvalidUserInput("invalid object: %v", err)}
	}

	m.metrics.MergeObjectInc()
	defer m.metrics.MergeObjectDec()

	if err := m.allocChecker.CheckAlloc(memwatch.EstimateObjectMemory(updates)); err != nil {
		m.logger.WithError(err).Errorf("memory pressure: cannot process patch object")
		return &Error{err.Error(), StatusInternalServerError, err}
	}

	// Ensure tenant is active before read when AutoTenantActivation is enabled.
	// Otherwise replicas with loading shards can fail QUORUM reads.
	maxSchemaVersion := fetchedClass[cls].Version
	if updates.Tenant != "" {
		tenantSchemaVersion, err := m.schemaManager.EnsureTenantActiveForWrite(ctx, cls, updates.Tenant)
		if err != nil {
			return &Error{"repo.object", StatusInternalServerError, err}
		}
		maxSchemaVersion = max(maxSchemaVersion, tenantSchemaVersion)
	}

	if err := m.schemaManager.WaitForUpdate(ctx, maxSchemaVersion); err != nil {
		return &Error{"repo.object", StatusInternalServerError, err}
	}

	obj, err := m.vectorRepo.Object(ctx, cls, id, nil, additional.Properties{}, repl, updates.Tenant)
	if err != nil {
		switch {
		case errors.As(err, &ErrMultiTenancy{}):
			return &Error{"repo.object", StatusUnprocessableEntity, err}
		default:
			if errors.As(err, &ErrDirtyReadOfDeletedObject{}) || errors.As(err, &ErrDirtyWriteOfDeletedObject{}) {
				m.logger.WithError(err).Debugf("object %s/%s not found, possibly due to replication consistency races", cls, id)
				return &Error{"not found", StatusNotFound, err}
			}
			if errors.As(err, &authzerrs.Forbidden{}) {
				return &Error{"forbidden", StatusForbidden, err}
			}
			return &Error{"repo.object", StatusInternalServerError, err}
		}
	}
	if obj == nil {
		return &Error{"not found", StatusNotFound, err}
	}

	autoSchemaVersion, err := m.autoSchemaManager.autoSchema(ctx, principal, m.authorizer, false, fetchedClass, updates)
	if err != nil {
		// Extending the collection needs its own permission. Authorization
		// failures must retain their status instead of becoming invalid input.
		if errors.As(err, &authzerrs.Forbidden{}) {
			return &Error{err.Error(), StatusForbidden, err}
		}
		if isAutoSchemaAuthorizationError(err) {
			return &Error{"auto-schema authorization", StatusInternalServerError, err}
		}
		return &Error{"bad request", StatusBadRequest, NewErrInvalidUserInput("invalid object: %v", err)}
	}
	maxSchemaVersion = max(maxSchemaVersion, autoSchemaVersion)

	var propertiesToDelete []string
	if updates.Properties != nil {
		for key, val := range updates.Properties.(map[string]interface{}) {
			if val == nil {
				propertiesToDelete = append(propertiesToDelete, schema.LowercaseFirstLetter(key))
			}
		}
	}

	prevObj := obj.Object()
	if err := m.validateObjectAndNormalizeNames(ctx, principal, repl, updates, prevObj, fetchedClass); err != nil {
		if errors.Is(err, replicaerrors.ErrReplicas) {
			return &Error{"validate object", StatusInternalServerError, err}
		}
		return &Error{"bad request", StatusBadRequest, err}
	}

	if updates.Properties == nil {
		updates.Properties = map[string]interface{}{}
	}

	pathErr := m.patchObject(ctx, prevObj, updates, repl, propertiesToDelete, updates.Tenant, fetchedClass, maxSchemaVersion)
	if aliasName != "" {
		updates.Class = aliasName
	}
	return pathErr
}

// patchObject patches an existing object obj with updates
func (m *Manager) patchObject(ctx context.Context, prevObj, updates *models.Object, repl *additional.ReplicationProperties,
	propertiesToDelete []string, tenant string, fetchedClass map[string]versioned.Class, maxSchemaVersion uint64,
) *Error {
	cls, id := updates.Class, updates.ID
	class := fetchedClass[cls].Class
	primitive, refs := m.splitPrimitiveAndRefs(updates.Properties.(map[string]interface{}), cls, id)
	vectorizeProps := primitive
	if len(refs) > 0 {
		vectorizeProps = mergedReferenceProps(class, prevObj.Properties, primitive, refs)
	}
	objWithVec, err := m.mergeObjectSchemaAndVectorize(ctx, prevObj.Properties,
		vectorizeProps, prevObj.Vector, updates.Vector, prevObj.Vectors, updates.Vectors, updates.ID, tenant, class)
	if err != nil {
		return &Error{"merge and vectorize", StatusInternalServerError, err}
	}

	// Convert BlobHash properties from raw base64 to hashes after vectorization
	// so that vectorizers see the original media data, but only hashes are stored.
	schema.HashBlobHashPrimitiveProperties(class, primitive)

	// Only include vectors in the MergeDocument if they changed.
	// This  reduces network bandwidth when replicating patches
	// that don't trigger re-vectorization. The replica-side code in
	// shard_write_merge.go preserves existing vectors when Vector
	// is nil and len(Vectors) == 0
	var mergeVector []float32
	var mergeVectors models.Vectors

	if !common.VectorsEqual(prevObj.Vector, objWithVec.Vector) {
		mergeVector = objWithVec.Vector
	}

	if !namedVectorsEqual(prevObj.Vectors, objWithVec.Vectors) {
		mergeVectors = objWithVec.Vectors
	}

	mergeDoc := MergeDocument{
		Class:              cls,
		ID:                 id,
		PrimitiveSchema:    primitive,
		References:         refs,
		Vector:             mergeVector,
		Vectors:            mergeVectors,
		UpdateTime:         m.timeSource.Now(),
		PropertiesToDelete: propertiesToDelete,
	}

	if objWithVec.Additional != nil {
		mergeDoc.AdditionalProperties = objWithVec.Additional
	}

	if err := m.vectorRepo.Merge(ctx, mergeDoc, repl, tenant, maxSchemaVersion); err != nil {
		if errors.As(err, &ErrDirtyReadOfDeletedObject{}) || errors.As(err, &ErrDirtyWriteOfDeletedObject{}) {
			m.logger.WithError(err).Debugf("object %s/%s not found, possibly due to replication consistency races", cls, id)
			return &Error{"not found", StatusNotFound, err}
		}
		return &Error{"repo.merge", StatusInternalServerError, err}
	}

	return nil
}

// mergedReferenceProps returns primitive plus, for each property the patch's
// refs touch, the list the stored object holds after the merge: the previous
// references followed by the patch's, in the order the shard appends them.
func mergedReferenceProps(class *models.Class, prevProps models.PropertySchema,
	primitive map[string]interface{}, refs BatchReferences,
) map[string]interface{} {
	prev, _ := prevProps.(map[string]interface{})
	lists := map[string]models.MultipleRef{}
	for _, ref := range refs {
		propName := ref.From.Property.String()
		list, ok := lists[propName]
		if !ok {
			previous, _ := prev[propName].(models.MultipleRef)
			list = slices.Clone(previous)
		}
		lists[propName] = append(list, ref.To.SingleRef())
	}

	out := make(map[string]interface{}, len(primitive)+len(lists))
	for propName, value := range primitive {
		out[propName] = value
	}
	for propName, list := range lists {
		if prop, err := schema.GetPropertyByName(class, propName); err == nil &&
			prop.DisableDuplicatedReferences != nil && *prop.DisableDuplicatedReferences {
			list = DedupReferences(list)
		}
		out[propName] = list
	}
	return out
}

// DedupReferences drops repeated references, keeping the first occurrence of
// each beacon and class pair.
func DedupReferences(refs models.MultipleRef) models.MultipleRef {
	seen := make(map[string]struct{})
	var deduped models.MultipleRef
	for _, ref := range refs {
		key := fmt.Sprintf("%s|%s", ref.Beacon, ref.Class)
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			deduped = append(deduped, ref)
		}
	}
	return deduped
}

func (m *Manager) validateInputs(updates *models.Object) error {
	if updates == nil {
		return fmt.Errorf("empty updates")
	}
	if updates.Class == "" {
		return fmt.Errorf("empty class")
	}
	if updates.ID == "" {
		return fmt.Errorf("empty uuid")
	}
	return nil
}

func (m *Manager) mergeObjectSchemaAndVectorize(ctx context.Context, prevPropsSch models.PropertySchema,
	nextProps map[string]interface{}, prevVec, nextVec []float32, prevVecs models.Vectors, nextVecs models.Vectors,
	id strfmt.UUID, tenant string, class *models.Class,
) (*models.Object, error) {
	var mergedProps map[string]interface{}

	vector := nextVec
	vectors := nextVecs
	if prevPropsSch == nil {
		mergedProps = nextProps
	} else {
		prevProps, ok := prevPropsSch.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("expected previous schema to be map, but got %#v", prevPropsSch)
		}

		mergedProps = map[string]interface{}{}
		for propName, propValue := range prevProps {
			mergedProps[propName] = propValue
		}
		for propName, propValue := range nextProps {
			mergedProps[propName] = propValue
		}
	}

	// Note: vector could be a nil vector in case a vectorizer is configured,
	// then the vectorizer will set it
	obj := &models.Object{Class: class.Class, Properties: mergedProps, Vector: vector, Vectors: vectors, ID: id, Tenant: tenant}
	if err := m.modulesProvider.UpdateVector(ctx, obj, class, findObjectFor(m.vectorRepo, class), m.logger); err != nil {
		return nil, err
	}

	// If there is no vectorization module and no updated vector, use the previous vector(s)
	if obj.Vector == nil && class.Vectorizer == config.VectorizerModuleNone {
		obj.Vector = prevVec
	}

	if obj.Vectors == nil {
		obj.Vectors = models.Vectors{}
	}

	// check for each named vector if the previous vector should be used. This should only happen if
	// - the vectorizer is none, or the vector has no index, so no module computes it
	// - the vector is not set in the update
	// - the vector was set in the previous object
	for name, vectorConfig := range class.VectorConfig {
		_, isNone := vectorConfig.Vectorizer.(map[string]interface{})[config.VectorizerModuleNone]
		if !isNone && helpers.TargetVectorIndexable(name, vectorConfig.VectorIndexType) {
			continue
		}

		prevTargetVector, ok := prevVecs[name]
		if !ok {
			continue
		}

		if _, ok := obj.Vectors[name]; !ok {
			obj.Vectors[name] = prevTargetVector
		}
	}

	return obj, nil
}

func (m *Manager) splitPrimitiveAndRefs(in map[string]interface{}, sourceClass string,
	sourceID strfmt.UUID,
) (map[string]interface{}, BatchReferences) {
	primitive := map[string]interface{}{}
	var outRefs BatchReferences

	for prop, value := range in {
		refs, ok := value.(models.MultipleRef)

		if !ok {
			// this must be a primitive filed
			primitive[prop] = value
			continue
		}

		for _, ref := range refs {
			target, _ := crossref.Parse(ref.Beacon.String())
			// safe to ignore error as validation has already been passed

			source := &crossref.RefSource{
				Local:    true,
				PeerName: "localhost",
				Property: schema.PropertyName(prop),
				Class:    schema.ClassName(sourceClass),
				TargetID: sourceID,
			}

			outRefs = append(outRefs, BatchReference{From: source, To: target})
		}
	}

	return primitive, outRefs
}

// namedVectorsEqual compares two models.Vectors maps for equality.
// It handles both []float32 (single vectors) and [][]float32 (multi-vectors) values.
// Returns true if all vectors in both maps are equal.
func namedVectorsEqual(prevVectors, nextVectors models.Vectors) bool {
	if len(prevVectors) == 0 && len(nextVectors) == 0 {
		return true
	}

	if len(prevVectors) != len(nextVectors) {
		return false
	}

	for name, prevVec := range prevVectors {
		nextVec, exists := nextVectors[name]
		if !exists {
			return false
		}

		if !vectorEqual(prevVec, nextVec) {
			return false
		}
	}

	return true
}

// vectorEqual compares two models.Vector values for equality.
// models.Vector can be either []float32 or [][]float32.
func vectorEqual(prev, next models.Vector) bool {
	switch prevTyped := prev.(type) {
	case []float32:
		nextTyped, ok := next.([]float32)
		if !ok {
			return false
		}
		return common.VectorsEqual(prevTyped, nextTyped)
	case [][]float32:
		nextTyped, ok := next.([][]float32)
		if !ok {
			return false
		}
		return common.MultiVectorsEqual(prevTyped, nextTyped)
	default:
		// Unknown type, compare by reference (both nil means equal)
		return prev == next
	}
}
