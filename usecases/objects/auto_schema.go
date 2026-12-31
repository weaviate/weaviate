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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/classcache"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	autherrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// objectFinder looks an id up in the collections of one namespace.
type objectFinder interface {
	ObjectsByIDWithClassCheck(ctx context.Context, id strfmt.UUID, props search.SelectProperties,
		additional additional.Properties, tenant, namespace string,
		check func(class string) (bool, error)) (search.Results, error)
}

type autoSchemaAuthorizationError struct {
	err error
}

func (e *autoSchemaAuthorizationError) Error() string {
	return e.err.Error()
}

func (e *autoSchemaAuthorizationError) Unwrap() error {
	return e.err
}

func isAutoSchemaAuthorizationError(err error) bool {
	var authErr *autoSchemaAuthorizationError
	return errors.As(err, &authErr)
}

type AutoSchemaManager struct {
	mutex         sync.RWMutex
	schemaManager schemaManager
	objectFinder  objectFinder
	config        config.AutoSchema
	logger        logrus.FieldLogger

	// Metrics without labels to avoid cardinality issues
	opsDuration  *prometheus.HistogramVec
	tenantsCount prometheus.Counter
}

func NewAutoSchemaManager(schemaManager schemaManager, objectFinder objectFinder,
	config *config.WeaviateConfig, logger logrus.FieldLogger,
	reg prometheus.Registerer,
) *AutoSchemaManager {
	r := promauto.With(reg)

	tenantsCount := r.NewCounter(
		prometheus.CounterOpts{
			Name: "weaviate_auto_tenant_total",
			Help: "Total number of tenants processed",
		},
	)

	opDuration := r.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "weaviate_auto_tenant_duration_seconds",
			Help: "Time spent in auto tenant operations",
		},
		[]string{"operation"},
	)

	return &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  objectFinder,
		config:        config.Config.AutoSchema,
		logger:        logger,
		tenantsCount:  tenantsCount,
		opsDuration:   opDuration,
	}
}

func (m *AutoSchemaManager) autoSchema(ctx context.Context, principal *models.Principal,
	authorizer authorization.Authorizer, allowCreateClass bool,
	classes map[string]versioned.Class, objects ...*models.Object,
) (uint64, error) {
	enabled := m.config.Enabled.Get()

	if !enabled {
		return 0, nil
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	var maxSchemaVersion uint64

	for _, object := range objects {
		if object == nil {
			return 0, ErrInvalidUserInput{validation.ErrorMissingObject}
		}

		if len(object.Class) == 0 {
			// stop performing auto schema
			return 0, ErrInvalidUserInput{validation.ErrorMissingClass}
		}

		vclass := classes[object.Class]

		schemaClass := vclass.Class
		schemaVersion := vclass.Version

		if schemaClass == nil && !allowCreateClass {
			return 0, ErrInvalidUserInput{"given class does not exist"}
		}
		properties, err := m.getProperties(ctx, object, principal, authorizer, schemaClass)
		if err != nil {
			return 0, err
		}

		if schemaClass == nil {
			// it returns the newly created class and version
			schemaClass, schemaVersion, err = m.createClass(ctx, principal, namespacing.StripOwnNamespace(principal, object.Class), properties)
			if err != nil {
				return 0, fmt.Errorf("auto-schema: create collection: %w", err)
			}

			classes[object.Class] = versioned.Class{Class: schemaClass, Version: schemaVersion}
			classcache.RemoveClassFromContext(ctx, object.Class)
		} else {
			if newProperties := schema.DedupProperties(schemaClass.Properties, properties); len(newProperties) > 0 {
				// AddClassProperty reads the class from this node's schema, which can
				// lag the leader the class was fetched from or written through.
				if err := m.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
					return 0, fmt.Errorf("auto-schema: update collection: wait for schema version %d: %w", schemaVersion, err)
				}
				var addedAt uint64
				schemaClass, addedAt, err = m.schemaManager.AddClassProperty(ctx,
					principal, namespacing.StripOwnNamespace(principal, schemaClass.Class), true, newProperties...)
				if err != nil {
					return 0, fmt.Errorf("auto-schema: update collection: %w", err)
				}
				// Never gate the batch below the version the class was fetched at.
				schemaVersion = max(schemaVersion, addedAt)
				classes[object.Class] = versioned.Class{Class: schemaClass, Version: schemaVersion}
				classcache.RemoveClassFromContext(ctx, object.Class)
			}
		}

		maxSchemaVersion = max(maxSchemaVersion, schemaVersion)
	}
	return maxSchemaVersion, nil
}

func (m *AutoSchemaManager) createClass(ctx context.Context, principal *models.Principal,
	className string, properties []*models.Property,
) (*models.Class, uint64, error) {
	now := time.Now()
	class := &models.Class{
		Class:       className,
		Properties:  properties,
		Description: "This property was generated by Weaviate's auto-schema feature on " + now.Format(time.ANSIC),
		// Auto-schema only ever creates named vectors. The legacy collection-level
		// vector index is left unset so the class never gets one, which also keeps
		// the door open for adding further named vectors later.
		VectorConfig: map[string]models.VectorConfig{
			modelsext.DefaultNamedVectorName: {
				Vectorizer: map[string]interface{}{
					config.VectorizerModuleNone: map[string]interface{}{},
				},
				// VectorIndexType is left empty on purpose: the schema handler fills
				// it from DEFAULT_VECTOR_INDEX, falling back to hnsw.
			},
		},
	}
	m.logger.
		WithField("auto_schema", "createClass").
		Debugf("create class %s", className)
	newClass, schemaVersion, err := m.schemaManager.AddClass(ctx, principal, class)
	return newClass, schemaVersion, err
}

func (m *AutoSchemaManager) getProperties(ctx context.Context, object *models.Object,
	principal *models.Principal, authorizer authorization.Authorizer, schemaClass *models.Class,
) ([]*models.Property, error) {
	properties := []*models.Property{}
	namespace := namespacing.NamespaceFromQualified(object.Class)
	if props, ok := object.Properties.(map[string]interface{}); ok {
		for name, value := range props {
			now := time.Now()
			target := refTarget{
				class: schemaClass, property: name, sourceNamespace: namespace,
				principal: principal, authorizer: authorizer,
			}
			dt, err := m.determineType(ctx, target, value, false)
			if err != nil {
				return nil, fmt.Errorf("property '%s' on class '%s': %w", name, object.Class, err)
			}

			var nestedProperties []*models.NestedProperty
			if len(dt) == 1 {
				switch dt[0] {
				case schema.DataTypeObject:
					nestedProperties, err = m.determineNestedProperties(ctx, target, value.(map[string]interface{}), now)
				case schema.DataTypeObjectArray:
					nestedProperties, err = m.determineNestedPropertiesOfArray(ctx, target, value.([]interface{}), now)
				default:
					// do nothing
				}
			}
			if err != nil {
				return nil, fmt.Errorf("property '%s' on class '%s': %w", name, object.Class, err)
			}

			property := &models.Property{
				Name:             name,
				DataType:         m.getDataTypes(dt),
				Description:      "This property was generated by Weaviate's auto-schema feature on " + now.Format(time.ANSIC),
				NestedProperties: nestedProperties,
			}
			properties = append(properties, property)
		}
	}
	// asRef can return a class name qualified with its namespace, which
	// QualifyPropertyDataTypes rejects, so the caller's own prefix comes off here.
	for _, p := range properties {
		for i, dt := range p.DataType {
			p.DataType[i] = namespacing.StripOwnNamespace(principal, dt)
		}
	}
	return properties, nil
}

func (m *AutoSchemaManager) getDataTypes(dataTypes []schema.DataType) []string {
	dtypes := make([]string, len(dataTypes))
	for i := range dataTypes {
		dtypes[i] = string(dataTypes[i])
	}
	return dtypes
}

// couldBeRFC3339 reports whether s has the shape of an RFC3339 timestamp: '-' at
// 4 and 7, 'T'/'t' at 10, length >= len("2006-01-02T15:04:05Z"). Necessary
// condition only — it must never reject a value time.Parse would accept.
func couldBeRFC3339(s string) bool {
	return len(s) >= 20 && s[4] == '-' && s[7] == '-' && (s[10] == 'T' || s[10] == 't')
}

// couldBeUUID reports whether s has a length uuid.Parse could accept: 32 (no
// hyphens), 36 (canonical), 38 ({} braced), or 45 (urn:uuid: prefixed).
// Necessary condition only — it must never reject a valid UUID.
func couldBeUUID(s string) bool {
	l := len(s)
	return l == 32 || l == 36 || l == 38 || l == 45
}

func (m *AutoSchemaManager) determineType(ctx context.Context, target refTarget,
	value interface{}, ofNestedProp bool,
) ([]schema.DataType, error) {
	fallbackDataType := []schema.DataType{schema.DataTypeText}
	fallbackArrayDataType := []schema.DataType{schema.DataTypeTextArray}

	switch typedValue := value.(type) {
	case string:
		// Guard the parses: on the common non-date/non-uuid string, time.Parse and
		// uuid.Parse clone the input into a discarded error on failure, the dominant
		// auto-schema allocation. The shape checks skip that for values that cannot match.
		if couldBeRFC3339(typedValue) {
			if _, err := time.Parse(time.RFC3339, typedValue); err == nil {
				return []schema.DataType{schema.DataType(m.config.DefaultDate)}, nil
			}
		}
		if couldBeUUID(typedValue) {
			if _, err := uuid.Parse(typedValue); err == nil {
				return []schema.DataType{schema.DataTypeUUID}, nil
			}
		}
		if m.config.DefaultString != "" {
			return []schema.DataType{schema.DataType(m.config.DefaultString)}, nil
		}
		return []schema.DataType{schema.DataTypeText}, nil
	case json.Number:
		return []schema.DataType{schema.DataType(m.config.DefaultNumber)}, nil
	case float64:
		return []schema.DataType{schema.DataTypeNumber}, nil
	case int64:
		return []schema.DataType{schema.DataTypeInt}, nil
	case bool:
		return []schema.DataType{schema.DataTypeBoolean}, nil
	case map[string]interface{}:
		// nested properties does not support phone and geo data types
		if !ofNestedProp {
			if dt, ok := m.asGeoCoordinatesType(typedValue); ok {
				return dt, nil
			}
			if dt, ok := m.asPhoneNumber(typedValue); ok {
				return dt, nil
			}
		}
		return []schema.DataType{schema.DataTypeObject}, nil
	case []interface{}:
		if len(typedValue) == 0 {
			return fallbackArrayDataType, nil
		}

		refDataTypes := []schema.DataType{}
		var isRef bool
		var determinedDataType schema.DataType

		for i := range typedValue {
			dataType, refDataType, err := m.determineArrayType(ctx, target, typedValue[i], ofNestedProp)
			if err != nil {
				return nil, fmt.Errorf("element [%d]: %w", i, err)
			}
			if i == 0 {
				isRef = refDataType != ""
				determinedDataType = dataType
			}
			if dataType != "" {
				// if an array contains text and UUID/Date, the type should be text
				if determinedDataType == schema.DataTypeTextArray && (dataType == schema.DataTypeUUIDArray || dataType == schema.DataTypeDateArray) {
					continue
				}
				if determinedDataType == schema.DataTypeDateArray && (dataType == schema.DataTypeUUIDArray || dataType == schema.DataTypeTextArray) {
					determinedDataType = schema.DataTypeTextArray
					continue
				}
				if determinedDataType == schema.DataTypeUUIDArray && (dataType == schema.DataTypeDateArray || dataType == schema.DataTypeTextArray) {
					determinedDataType = schema.DataTypeTextArray
					continue
				}

				if isRef {
					return nil, fmt.Errorf("element [%d]: mismatched data type - reference expected, got '%s'",
						i, asSingleDataType(dataType))
				}
				if dataType != determinedDataType {
					return nil, fmt.Errorf("element [%d]: mismatched data type - '%s' expected, got '%s'",
						i, asSingleDataType(determinedDataType), asSingleDataType(dataType))
				}
			} else {
				if !isRef {
					return nil, fmt.Errorf("element [%d]: mismatched data type - '%s' expected, got reference",
						i, asSingleDataType(determinedDataType))
				}
				refDataTypes = append(refDataTypes, refDataType)
			}
		}
		if len(refDataTypes) > 0 {
			return refDataTypes, nil
		}
		return []schema.DataType{determinedDataType}, nil
	case nil:
		return fallbackDataType, nil
	default:
		allowed := []string{
			schema.DataTypeText.String(),
			schema.DataTypeNumber.String(),
			schema.DataTypeInt.String(),
			schema.DataTypeBoolean.String(),
			schema.DataTypeDate.String(),
			schema.DataTypeUUID.String(),
			schema.DataTypeObject.String(),
		}
		if !ofNestedProp {
			allowed = append(allowed, schema.DataTypePhoneNumber.String(), schema.DataTypeGeoCoordinates.String())
		}
		return nil, fmt.Errorf("unrecognized data type of value '%v' - one of '%s' expected",
			typedValue, strings.Join(allowed, "', '"))
	}
}

func asSingleDataType(arrayDataType schema.DataType) schema.DataType {
	if dt, isArray := schema.IsArrayType(arrayDataType); isArray {
		return dt
	}
	return arrayDataType
}

func (m *AutoSchemaManager) determineArrayType(ctx context.Context, target refTarget,
	value interface{}, ofNestedProp bool,
) (schema.DataType, schema.DataType, error) {
	switch typedValue := value.(type) {
	case string:
		// Shape checks skip the allocating parse for non-matches, as in determineType.
		if couldBeRFC3339(typedValue) {
			if _, err := time.Parse(time.RFC3339, typedValue); err == nil {
				return schema.DataTypeDateArray, "", nil
			}
		}
		if couldBeUUID(typedValue) {
			if _, err := uuid.Parse(typedValue); err == nil {
				return schema.DataTypeUUIDArray, "", nil
			}
		}
		if schema.DataType(m.config.DefaultString) == schema.DataTypeString {
			return schema.DataTypeStringArray, "", nil
		}
		return schema.DataTypeTextArray, "", nil
	case json.Number:
		if schema.DataType(m.config.DefaultNumber) == schema.DataTypeInt {
			return schema.DataTypeIntArray, "", nil
		}
		return schema.DataTypeNumberArray, "", nil
	case float64:
		return schema.DataTypeNumberArray, "", nil
	case int64:
		return schema.DataTypeIntArray, "", nil
	case bool:
		return schema.DataTypeBooleanArray, "", nil
	case map[string]interface{}:
		if ofNestedProp {
			return schema.DataTypeObjectArray, "", nil
		}
		refDataType, isRef, err := m.asRef(ctx, target, typedValue)
		if err != nil {
			return "", "", err
		}
		if isRef {
			return "", refDataType, nil
		}
		return schema.DataTypeObjectArray, "", nil
	default:
		allowed := []string{
			schema.DataTypeText.String(),
			schema.DataTypeNumber.String(),
			schema.DataTypeInt.String(),
			schema.DataTypeBoolean.String(),
			schema.DataTypeDate.String(),
			schema.DataTypeUUID.String(),
			schema.DataTypeObject.String(),
		}
		if !ofNestedProp {
			allowed = append(allowed, schema.DataTypeCRef.String())
		}
		return "", "", fmt.Errorf("unrecognized data type of value '%v' - one of '%s' expected",
			typedValue, strings.Join(allowed, "', '"))
	}
}

func (m *AutoSchemaManager) asGeoCoordinatesType(val map[string]interface{}) ([]schema.DataType, bool) {
	if len(val) == 2 {
		if val["latitude"] != nil && val["longitude"] != nil {
			return []schema.DataType{schema.DataTypeGeoCoordinates}, true
		}
	}
	return nil, false
}

func (m *AutoSchemaManager) asPhoneNumber(val map[string]interface{}) ([]schema.DataType, bool) {
	if val["input"] != nil {
		if len(val) == 1 {
			return []schema.DataType{schema.DataTypePhoneNumber}, true
		}
		if len(val) == 2 {
			if _, ok := val["defaultCountry"]; ok {
				return []schema.DataType{schema.DataTypePhoneNumber}, true
			}
		}
	}

	return nil, false
}

// refTarget tells asRef which property a beacon is written to. class is the
// collection as it stands, nil while it is being created, and sourceNamespace
// is the namespace that collection sits in.
type refTarget struct {
	class           *models.Class
	property        string
	sourceNamespace string
	principal       *models.Principal
	authorizer      authorization.Authorizer
}

// recordedDataType returns the data type class records for the property, or nil
// while class or the property does not exist yet.
func recordedDataType(class *models.Class, propName string) []string {
	if class == nil {
		return nil
	}
	prop, err := schema.GetPropertyByName(class, schema.LowercaseFirstLetter(propName))
	if err != nil {
		return nil
	}
	return prop.DataType
}

// asRef reports the class a cross-reference beacon targets. A property that
// exists is typed by what it records. Otherwise a beacon naming no class takes
// a collection holding the id in the source namespace.
func (m *AutoSchemaManager) asRef(ctx context.Context, target refTarget,
	val map[string]interface{},
) (schema.DataType, bool, error) {
	beacon, ok := val["beacon"].(string)
	if !ok {
		return "", false, nil
	}
	ref, err := crossref.Parse(beacon)
	if err != nil {
		return "", false, nil
	}
	// An existing property keeps its type, because DedupProperties drops whatever
	// is derived here, so looking the id up would only cost a search per write.
	// object[] is the exception: its nested properties are merged, so the beacon is
	// typed as an object and "beacon" becomes a nested property the write can pass.
	if recorded := recordedDataType(target.class, target.property); len(recorded) > 0 {
		if schema.IsRefDataType(recorded) &&
			namespacing.NamespaceFromQualified(recorded[0]) == target.sourceNamespace {
			return schema.DataType(recorded[0]), true, nil
		}
		return "", false, nil
	}
	if ref.Class != "" {
		return schema.DataType(ref.Class), true, nil
	}
	// Asking a multi-tenant collection for a tenant can activate that tenant, so
	// the lookup names none. The repository skips multi-tenant and unreadable
	// collections before reading them.
	results, err := m.objectFinder.ObjectsByIDWithClassCheck(ctx, ref.TargetID, search.SelectProperties{},
		additional.Properties{}, "", target.sourceNamespace, func(class string) (bool, error) {
			err := target.authorizer.AuthorizeSilent(ctx, target.principal, authorization.READ,
				authorization.Collections(class)...)
			if err == nil {
				return true, nil
			}
			if errors.As(err, &autherrs.Forbidden{}) {
				return false, nil
			}
			return false, &autoSchemaAuthorizationError{err: err}
		})
	if err != nil {
		if isAutoSchemaAuthorizationError(err) {
			return "", false, err
		}
		// Typing the property from a lookup that did not run stores every later
		// beacon on it as text. The repo error names the index it failed on,
		// which is a qualified class name, so only the log may carry it.
		m.logger.WithField("auto_schema", "asRef").
			Warnf("resolve the collection of beacon %q: %v", beacon, err)
		return "", false, fmt.Errorf("cannot resolve the collection of beacon %q; name it in the beacon", beacon)
	}
	if len(results) == 0 {
		// Typing the property as object[] would store every later beacon on it
		// as text. The same error for an unknown id and an unreadable one keeps
		// the response from revealing which it was.
		return "", false, fmt.Errorf("cannot resolve the collection of beacon %q; name it in the beacon", beacon)
	}
	// Which of several collections holding the id comes first is unordered.
	return schema.DataType(results[0].ClassName), true, nil
}

func (m *AutoSchemaManager) determineNestedProperties(ctx context.Context, target refTarget,
	values map[string]interface{}, now time.Time,
) ([]*models.NestedProperty, error) {
	i := 0
	nestedProperties := make([]*models.NestedProperty, len(values))
	for name, value := range values {
		np, err := m.determineNestedProperty(ctx, target, name, value, now)
		if err != nil {
			return nil, fmt.Errorf("nested property '%s': %w", name, err)
		}
		nestedProperties[i] = np
		i++
	}
	return nestedProperties, nil
}

func (m *AutoSchemaManager) determineNestedProperty(ctx context.Context, target refTarget,
	name string, value interface{}, now time.Time,
) (*models.NestedProperty, error) {
	dt, err := m.determineType(ctx, target, value, true)
	if err != nil {
		return nil, err
	}

	var np []*models.NestedProperty
	if len(dt) == 1 {
		switch dt[0] {
		case schema.DataTypeObject:
			np, err = m.determineNestedProperties(ctx, target, value.(map[string]interface{}), now)
		case schema.DataTypeObjectArray:
			np, err = m.determineNestedPropertiesOfArray(ctx, target, value.([]interface{}), now)
		default:
			// do nothing
		}
	}
	if err != nil {
		return nil, err
	}

	return &models.NestedProperty{
		Name:     name,
		DataType: m.getDataTypes(dt),
		Description: "This nested property was generated by Weaviate's auto-schema feature on " +
			now.Format(time.ANSIC),
		NestedProperties: np,
	}, nil
}

func (m *AutoSchemaManager) determineNestedPropertiesOfArray(ctx context.Context, target refTarget,
	valArray []interface{}, now time.Time,
) ([]*models.NestedProperty, error) {
	if len(valArray) == 0 {
		return []*models.NestedProperty{}, nil
	}
	nestedProperties, err := m.determineNestedProperties(ctx, target, valArray[0].(map[string]interface{}), now)
	if err != nil {
		return nil, err
	}
	if len(valArray) == 1 {
		return nestedProperties, nil
	}

	nestedPropertiesIndexMap := make(map[string]int, len(nestedProperties))
	for index := range nestedProperties {
		nestedPropertiesIndexMap[nestedProperties[index].Name] = index
	}

	for i := 1; i < len(valArray); i++ {
		values := valArray[i].(map[string]interface{})
		for name, value := range values {
			index, ok := nestedPropertiesIndexMap[name]
			if !ok {
				np, err := m.determineNestedProperty(ctx, target, name, value, now)
				if err != nil {
					return nil, err
				}
				nestedPropertiesIndexMap[name] = len(nestedProperties)
				nestedProperties = append(nestedProperties, np)
			} else if _, isNested := schema.AsNested(nestedProperties[index].DataType); isNested {
				np, err := m.determineNestedProperty(ctx, target, name, value, now)
				if err != nil {
					return nil, err
				}
				if mergedNestedProperties, merged := schema.MergeRecursivelyNestedProperties(
					nestedProperties[index].NestedProperties, np.NestedProperties,
				); merged {
					nestedProperties[index].NestedProperties = mergedNestedProperties
				}
			}
		}
	}

	return nestedProperties, nil
}

// refusedTenants maps a class to the tenant names auto tenant creation refused, each with its reason.
type refusedTenants map[string]map[string]error

func (r refusedTenants) err(obj *models.Object) error {
	return r[obj.Class][obj.Tenant]
}

func (r *refusedTenants) add(class, name string, err error) {
	if *r == nil {
		*r = make(refusedTenants)
	}
	if (*r)[class] == nil {
		(*r)[class] = make(map[string]error)
	}
	(*r)[class][name] = err
}

// autoTenants creates the missing tenants objects name, skipping objects for which skip,
// if set, reports true. A tenant with an invalid name, or one the leader refuses by name,
// is refused alone, so the caller can fail just the objects naming it.
func (m *AutoSchemaManager) autoTenants(ctx context.Context,
	principal *models.Principal,
	objects []*models.Object, fetchedClasses map[string]versioned.Class, skip func(i int) bool,
) (uint64, int, refusedTenants, error) {
	start := time.Now()
	defer func() {
		m.opsDuration.With(prometheus.Labels{
			"operation": "total",
		}).Observe(time.Since(start).Seconds())
	}()

	// Queue tenants by class in batch order, so of two case variants in one call the first
	// one wins. Skipped objects' tenants are counted but neither created nor queued.
	classTenants := make(map[string][]string)
	queued := make(map[string]map[string]bool)
	for i, obj := range objects {
		names := queued[obj.Class]
		if names == nil {
			names = map[string]bool{}
			queued[obj.Class] = names
		}
		if !names[obj.Tenant] {
			passed := skip == nil || !skip(i)
			if passed {
				classTenants[obj.Class] = append(classTenants[obj.Class], obj.Tenant)
			}
			names[obj.Tenant] = passed
		}
	}

	totalTenants := 0
	var refused refusedTenants
	// skip invalid classes, non-MT classes, no auto tenant creation classes
	maxSchemaVersion := fetchedClasses[objects[0].Class].Version
	for className, names := range queued {
		vclass, exists := fetchedClasses[className]
		if !exists || // invalid class
			vclass.Class == nil { // class is nil
			continue
		}
		totalTenants += len(names)

		if !schema.MultiTenancyEnabled(vclass.Class) || // non-MT class
			!vclass.Class.MultiTenancyConfig.AutoTenantCreation { // no auto tenant creation
			continue
		}
		tenantNames := classTenants[className]
		tenants := make([]*models.Tenant, 0, len(tenantNames))
		for _, name := range tenantNames {
			// An invalid name is refused here, because the handler refuses the whole
			// request for it without a RefusedTenantsError naming it.
			if err := schema.ValidateTenantName(name); err != nil {
				refused.add(className, name, NewErrInvalidUserInput("tenant name: %v", err))
				continue
			}
			tenants = append(tenants, &models.Tenant{Name: name})
		}
		if len(tenants) == 0 {
			continue
		}
		addStart := time.Now()
		autoTenantVersion, added, err := m.addTenantsSkippingRefused(ctx, principal, className, tenants, &refused)
		if err != nil {
			return 0, totalTenants, nil, fmt.Errorf("auto-tenant: add tenants to collection %q: %w", className, err)
		}
		m.tenantsCount.Add(float64(added))
		m.opsDuration.With(prometheus.Labels{
			"operation": "add",
		}).Observe(time.Since(addStart).Seconds())

		maxSchemaVersion = max(maxSchemaVersion, autoTenantVersion)
	}

	if totalTenants == 0 {
		// if we exclusively hit non-MT classes, count them as a single tenant
		totalTenants = 1
	}

	return maxSchemaVersion, totalTenants, refused, nil
}

// addTenantsSkippingRefused adds tenants, retrying without the names the leader
// refuses until it accepts the rest. It returns how many were added.
func (m *AutoSchemaManager) addTenantsSkippingRefused(ctx context.Context, principal *models.Principal,
	class string, tenants []*models.Tenant, refused *refusedTenants,
) (uint64, int, error) {
	var reasons map[string]string
	for len(tenants) > 0 {
		version, err := m.addTenants(ctx, principal, class, tenants)
		if err == nil {
			return version, len(tenants), nil
		}
		var refusal *schema.RefusedTenantsError
		if !errors.As(err, &refusal) {
			return 0, 0, err
		}
		if reasons == nil {
			reasons = make(map[string]string, len(refusal.Refused))
		}
		clear(reasons)
		for _, r := range refusal.Refused {
			reasons[r.Name] = r.Reason
		}
		before := len(tenants)
		tenants = slices.DeleteFunc(tenants, func(t *models.Tenant) bool {
			reason, ok := reasons[t.Name]
			if ok {
				refused.add(class, t.Name, NewErrInvalidUserInput("%s", reason))
			}
			return ok
		})
		// The leader names only tenants it was sent. A refusal naming none of them would be retried forever.
		if len(tenants) == before {
			return 0, 0, err
		}
	}
	return 0, 0, nil
}

func (m *AutoSchemaManager) addTenants(ctx context.Context, principal *models.Principal,
	class string, tenants []*models.Tenant,
) (uint64, error) {
	if len(tenants) == 0 {
		return 0, fmt.Errorf(
			"tenants must be included for multitenant-enabled class %q", class)
	}
	version, err := m.schemaManager.AddTenants(ctx, principal, namespacing.StripOwnNamespace(principal, class), tenants)
	if err != nil {
		return 0, err
	}

	err = m.schemaManager.WaitForUpdate(ctx, version)
	if err != nil {
		return 0, fmt.Errorf("could not wait for update: %w", err)
	}

	return version, nil
}
