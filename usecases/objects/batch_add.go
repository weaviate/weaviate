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
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

var errEmptyObjects = NewErrInvalidUserInput("invalid param 'objects': cannot be empty, need at least one object for batching")

// ErrEmptyClass fails one batch object that names no class.
var ErrEmptyClass = errors.New("object has an empty class")

// AddObjects Class Instances in batch to the connected DB
func (b *BatchManager) AddObjects(ctx context.Context, principal *models.Principal,
	objects []*models.Object, fields []*string, repl *additional.ReplicationProperties,
) (BatchObjects, error) {
	ctx = classcache.ContextWithClassCache(ctx)

	classesShards := make(map[string][]string)
	for _, obj := range objects {
		// validateAndGetVector fails a name with no class part, "" or "customer1:",
		// for this object alone. resolveNS refuses most such names, and authorizing a
		// "" it passes through checks every collection. Either fails the whole batch.
		if namespacing.StripQualification(obj.Class) == "" {
			continue
		}
		cls, _, err := b.resolveNS(principal, obj.Class)
		if err != nil {
			return nil, userInputOrForbidden(err)
		}
		obj.Class = cls
		classesShards[obj.Class] = append(classesShards[obj.Class], obj.Tenant)
	}
	knownClasses := map[string]versioned.Class{}

	// The whole request fails if any collection lacks a permission. Sorted order
	// returns the same error on every run.
	for _, className := range slices.Sorted(maps.Keys(classesShards)) {
		shards := classesShards[className]

		// we don't leak any info that someone who inserts data does not have anyway
		vClass, err := b.schemaManager.GetCachedClassNoAuth(ctx, className)
		if err != nil {
			return nil, err
		}
		knownClasses[className] = vClass[className]

		if err := b.authorizer.Authorize(ctx, principal, authorization.UPDATE, authorization.ShardsData(className, shards...)...); err != nil {
			return nil, err
		}
		if err := b.authorizer.AuthorizeAndRequireActiveNamespace(ctx, principal, authorization.CREATE, className, authorization.ShardsData(className, shards...)...); err != nil {
			return nil, err
		}
	}

	return b.addObjects(ctx, principal, objects, repl, knownClasses)
}

// AddObjectsGRPCAfterAuth bypasses the authentication in the REST endpoint as GRPC has its own checking
func (b *BatchManager) AddObjectsGRPCAfterAuth(ctx context.Context, principal *models.Principal,
	objects []*models.Object, repl *additional.ReplicationProperties, fetchedClasses map[string]versioned.Class,
) (BatchObjects, error) {
	return b.addObjects(ctx, principal, objects, repl, fetchedClasses)
}

func (b *BatchManager) addObjects(ctx context.Context, principal *models.Principal,
	objects []*models.Object, repl *additional.ReplicationProperties, fetchedClasses map[string]versioned.Class,
) (BatchObjects, error) {
	ctx = classcache.ContextWithClassCache(ctx)

	before := time.Now()
	b.metrics.BatchInc()
	defer b.metrics.BatchOp("total_uc_level", before.UnixNano())
	defer b.metrics.BatchDec()

	beforePreProcessing := time.Now()
	if len(objects) == 0 {
		return nil, errEmptyObjects
	}

	var maxSchemaVersion uint64
	for _, vc := range fetchedClasses {
		maxSchemaVersion = max(maxSchemaVersion, vc.Version)
	}

	// Wait once here, outside the auto-schema lock, so that a node whose schema
	// stays behind fails the batch instead of waiting again for every object.
	if err := b.schemaManager.WaitForUpdate(ctx, maxSchemaVersion); err != nil {
		return nil, fmt.Errorf("error waiting for local schema to catch up to version %d: %w", maxSchemaVersion, err)
	}

	batchObjects, schemaVersion := b.validateAndGetVector(ctx, principal, objects, repl, fetchedClasses)
	maxSchemaVersion = max(maxSchemaVersion, schemaVersion)

	schemaVersion, tenantCount, err := b.autoSchemaManager.autoTenants(ctx, principal, objects, fetchedClasses)
	if err != nil {
		return nil, fmt.Errorf("auto create tenants: %w", err)
	}

	maxSchemaVersion = max(maxSchemaVersion, schemaVersion)

	// ensure tenants are active when AutoTenantActivation is enabled. A failed
	// entry is skipped because BatchPutObjects does not write it.
	classTenants := make(map[string][]string)
	for i, obj := range objects {
		if obj.Tenant == "" || batchObjects[i].Err != nil {
			continue
		}
		classTenants[obj.Class] = append(classTenants[obj.Class], obj.Tenant)
	}
	for className, tenants := range classTenants {
		slices.Sort(tenants)
		tenants = slices.Compact(tenants)
		activationVersion, err := b.schemaManager.EnsureTenantActiveForWrite(ctx, className, tenants...)
		if err != nil {
			return nil, fmt.Errorf("ensure tenant active: %w", err)
		}
		maxSchemaVersion = max(maxSchemaVersion, activationVersion)
	}

	b.metrics.BatchTenants(tenantCount)
	b.metrics.BatchObjects(len(objects))
	b.metrics.BatchOp("total_preprocessing", beforePreProcessing.UnixNano())

	var res BatchObjects

	beforePersistence := time.Now()
	defer b.metrics.BatchOp("total_persistence_level", beforePersistence.UnixNano())

	if res, err = b.vectorRepo.BatchPutObjects(ctx, batchObjects, repl, maxSchemaVersion); err != nil {
		return nil, NewErrInternal("batch objects: %w", err)
	}

	// Reaggregate a unanimous limit-exceeded into a top-level error so
	// the REST/gRPC handler can map it to 429 / RESOURCE_EXHAUSTED.
	if le := unanimousLimitExceeded(res); le != nil {
		return nil, le
	}

	return res, nil
}

// unanimousLimitExceeded returns a *usagelimits.LimitExceededError if and
// only if every BatchObject in res carries the same limit-exceeded error
// (matching Limit + Value). Otherwise nil.
func unanimousLimitExceeded(res BatchObjects) *usagelimits.LimitExceededError {
	if len(res) == 0 {
		return nil
	}
	first, ok := usagelimits.AsLimitExceeded(res[0].Err)
	if !ok {
		return nil
	}
	for i := 1; i < len(res); i++ {
		got, ok := usagelimits.AsLimitExceeded(res[i].Err)
		if !ok || got.Limit != first.Limit || got.Value != first.Value {
			return nil
		}
	}
	return first
}

func (b *BatchManager) validateAndGetVector(ctx context.Context, principal *models.Principal,
	objects []*models.Object, repl *additional.ReplicationProperties, fetchedClasses map[string]versioned.Class,
) (BatchObjects, uint64) {
	var (
		now          = time.Now().UnixNano() / int64(time.Millisecond)
		batchObjects = make(BatchObjects, len(objects))

		objectsPerClass       = make(map[string][]*models.Object)
		originalIndexPerClass = make(map[string][]int)
		validator             = validation.New(b.vectorRepo.Exists, b.config, repl,
			principal, b.authorizer, b.qualifier, b.metrics)

		// Object IDs are unique per class and tenant. Repeated IDs in one
		// request are rejected instead of silently applying last-write-wins.
		duplicateIDs = duplicateObjectIDs(objects)
	)

	// validate each object and sort by class (==vectorizer)
	var maxSchemaVersion uint64
	for i, obj := range objects {
		batchObjects[i].OriginalIndex = i
		// BatchPutObjects and the REST response read Object on every entry, a
		// failed one too.
		batchObjects[i].Object = obj

		if namespacing.StripQualification(obj.Class) == "" {
			batchObjects[i].UUID = obj.ID
			batchObjects[i].Err = ErrEmptyClass
			continue
		}

		schemaVersion, err := b.autoSchemaManager.autoSchema(ctx, principal, b.authorizer, true, fetchedClasses, obj)
		if err != nil {
			batchObjects[i].Err = err
		}
		if schemaVersion > maxSchemaVersion {
			maxSchemaVersion = schemaVersion
		}

		if obj.ID == "" {
			// Generate UUID for the new object
			uid, err := generateUUID()
			obj.ID = uid
			// Do not overwrite the error autoSchema returned for this entry.
			if err != nil {
				batchObjects[i].Err = err
			}
		} else {
			if _, err := uuid.Parse(obj.ID.String()); err != nil {
				batchObjects[i].Err = err
			}
		}
		if obj.Properties == nil {
			obj.Properties = map[string]interface{}{}
		}
		obj.CreationTimeUnix = now
		obj.LastUpdateTimeUnix = now
		batchObjects[i].UUID = obj.ID
		if batchObjects[i].Err != nil {
			continue
		}

		if len(fetchedClasses) == 0 || fetchedClasses[obj.Class].Class == nil {
			batchObjects[i].Err = fmt.Errorf("class '%v' not present in schema", obj.Class)
			continue
		}

		if _, duplicate := duplicateIDs[batchObjectID{obj.Class, obj.Tenant, obj.ID.String()}]; duplicate {
			batchObjects[i].Err = NewErrInvalidUserInput(
				"duplicate object id '%s' in batch for class '%s'", obj.ID, obj.Class)
			continue
		}

		class := fetchedClasses[obj.Class].Class

		if err := validator.Object(ctx, class, obj, nil); err != nil {
			batchObjects[i].Err = err
			continue
		}

		if objectsPerClass[obj.Class] == nil {
			objectsPerClass[obj.Class] = make([]*models.Object, 0)
			originalIndexPerClass[obj.Class] = make([]int, 0)
		}
		objectsPerClass[obj.Class] = append(objectsPerClass[obj.Class], obj)
		originalIndexPerClass[obj.Class] = append(originalIndexPerClass[obj.Class], i)
	}

	for className, objectsForClass := range objectsPerClass {
		class := fetchedClasses[className]
		errorsPerObj, err := b.modulesProvider.BatchUpdateVector(ctx, class.Class, objectsForClass, findObjectFor(b.vectorRepo, b.qualifier, class.Class), b.logger)
		if err != nil {
			for i := range objectsForClass {
				origIndex := originalIndexPerClass[className][i]
				batchObjects[origIndex].Err = err
			}
		}
		for i, err := range errorsPerObj {
			origIndex := originalIndexPerClass[className][i]
			batchObjects[origIndex].Err = err
		}
		// Convert BlobHash properties from raw base64 to hashes after vectorization.
		for _, obj := range objectsForClass {
			schema.HashBlobHashProperties(class.Class, obj)
		}
	}

	return batchObjects, maxSchemaVersion
}

// batchObjectID identifies an object the way the store does: IDs must be
// unique within a class, and each tenant has its own shard.
type batchObjectID struct {
	class  string
	tenant string
	id     string
}

// duplicateObjectIDs returns the IDs that occur more than once in a single
// request. Objects with an unparsable ID are skipped; they are rejected by the
// per-object validation instead.
func duplicateObjectIDs(objects []*models.Object) map[batchObjectID]struct{} {
	counts := make(map[batchObjectID]int, len(objects))
	for _, obj := range objects {
		if obj == nil || obj.Class == "" || obj.ID == "" {
			continue
		}
		if _, err := uuid.Parse(obj.ID.String()); err != nil {
			continue
		}
		counts[batchObjectID{obj.Class, obj.Tenant, obj.ID.String()}]++
	}

	duplicates := make(map[batchObjectID]struct{})
	for id, count := range counts {
		if count > 1 {
			duplicates[id] = struct{}{}
		}
	}
	return duplicates
}
