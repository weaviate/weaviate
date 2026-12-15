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

package batch

import (
	"fmt"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/weaviate/weaviate/usecases/byteops"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const BEACON_START = "weaviate://localhost/"

func sliceToInterface[T any](values []T) []interface{} {
	tmpArray := make([]interface{}, len(values))
	for k := range values {
		tmpArray[k] = values[k]
	}
	return tmpArray
}

func BatchObjectsFromProto(req *pb.BatchObjectsRequest, authorizedGetClass func(string, string) (string, *models.Class, error), principal *models.Principal, qualifier namespacing.Qualifier) ([]*models.Object, map[int]int, map[int]error) {
	objectsBatch := req.Objects
	objs := make([]*models.Object, 0, len(objectsBatch))
	objOriginalIndex := make(map[int]int)
	objectErrors := make(map[int]error, len(objectsBatch))

	insertCounter := 0
objects:
	for i, obj := range objectsBatch {
		var props map[string]interface{}

		collection := schema.UppercaseClassName(obj.Collection)
		// An empty collection fails this object alone, before anything is parsed.
		// Resolving passes "" through for an unconfined caller under Prefixing and for
		// every caller under namespacing.Disabled. Authorizing "" checks every collection.
		if collection == "" {
			objectErrors[i] = objects.ErrEmptyClass
			continue
		}
		resolved, class, err := authorizedGetClass(collection, obj.Tenant)
		if err != nil {
			objectErrors[i] = err
			continue
		}
		// resolved is namespace-qualified even before the class exists, so an
		// auto-schema create and the object write agree on the qualified name.
		// resolved is not written back to obj.Collection. The worker re-sends these
		// same request objects on retry, and a collection name that already carries
		// the namespace prefix fails the namespace check on the second pass.
		if class != nil {
			resolved = class.Class
		}

		if obj.Properties != nil {
			props, err = extractPrimitiveProperties(&pb.ObjectPropertiesValue{
				NonRefProperties:       obj.Properties.NonRefProperties,
				BooleanArrayProperties: obj.Properties.BooleanArrayProperties,
				NumberArrayProperties:  obj.Properties.NumberArrayProperties,
				TextArrayProperties:    obj.Properties.TextArrayProperties,
				IntArrayProperties:     obj.Properties.IntArrayProperties,
				ObjectProperties:       obj.Properties.ObjectProperties,
				ObjectArrayProperties:  obj.Properties.ObjectArrayProperties,
				EmptyListProps:         obj.Properties.EmptyListProps,
			})
			if err != nil {
				objectErrors[i] = err
				continue
			}
			// If class is not in schema, continue as there is no ref to extract
			if class != nil {
				if err := extractSingleRefTarget(class, obj.Properties.SingleTargetRefProps, props); err != nil {
					objectErrors[i] = err
					continue
				}
				if err := extractMultiRefTarget(class, obj.Properties.MultiTargetRefProps, props, principal, qualifier); err != nil {
					objectErrors[i] = err
					continue
				}
			}
		}

		if _, err := uuid.Parse(obj.Uuid); err != nil {
			objectErrors[i] = err
			continue
		}

		var vector []float32 = nil
		// bytes vector has precedent for being more efficient
		if len(obj.VectorBytes) > 0 {
			vector, err = byteops.Fp32SliceFromBytesChecked(obj.VectorBytes)
			if err != nil {
				objectErrors[i] = fmt.Errorf("vector_bytes: %w", err)
				continue
			}
		} else if len(obj.Vector) > 0 {
			vector = obj.Vector
		}

		var vectors models.Vectors = nil
		if len(obj.Vectors) > 0 {
			parsedVectors := make(map[string][]float32)
			parsedMultiVectors := make(map[string][][]float32)
			for _, vec := range obj.Vectors {
				switch vec.Type {
				case *pb.Vectors_VECTOR_TYPE_UNSPECIFIED.Enum(), *pb.Vectors_VECTOR_TYPE_SINGLE_FP32.Enum():
					single, err := byteops.Fp32SliceFromBytesChecked(vec.VectorBytes)
					if err != nil {
						objectErrors[i] = fmt.Errorf("vector %q: %w", vec.Name, err)
						continue objects
					}
					parsedVectors[vec.Name] = single
				case *pb.Vectors_VECTOR_TYPE_MULTI_FP32.Enum():
					out, err := byteops.Fp32SliceOfSlicesFromBytes(vec.VectorBytes)
					if err != nil {
						objectErrors[i] = fmt.Errorf("vector %q: %w", vec.Name, err)
						continue objects
					}
					parsedMultiVectors[vec.Name] = out
				default:
					// do nothing
				}
			}
			vectors = make(models.Vectors, len(parsedVectors)+len(parsedMultiVectors))
			for targetVector, vector := range parsedVectors {
				vectors[targetVector] = vector
			}
			for targetVector, multiVector := range parsedMultiVectors {
				vectors[targetVector] = multiVector
			}
		}

		objOriginalIndex[insertCounter] = i
		objs = append(objs, &models.Object{
			Class:      resolved,
			Tenant:     obj.Tenant,
			Vector:     vector,
			Properties: props,
			ID:         strfmt.UUID(obj.Uuid),
			Vectors:    vectors,
		})
		insertCounter += 1
	}
	return objs[:insertCounter], objOriginalIndex, objectErrors
}

func extractSingleRefTarget(class *models.Class, properties []*pb.BatchObject_SingleTargetRefProps, props map[string]interface{}) error {
	for _, refSingle := range properties {
		propName := refSingle.GetPropName()
		prop, err := schema.GetPropertyByName(class, propName)
		if err != nil {
			return err
		}
		if len(prop.DataType) > 1 {
			return fmt.Errorf("target is a multi-target reference, need single target %v", prop.DataType)
		}
		// Storage-shape rule: short class in the beacon.
		toClass := namespacing.StripQualification(prop.DataType[0])
		beacons := make([]interface{}, len(refSingle.Uuids))
		for j, uuid := range refSingle.Uuids {
			beacons[j] = map[string]interface{}{"beacon": BEACON_START + toClass + "/" + uuid}
		}
		props[propName] = beacons
	}
	return nil
}

func extractMultiRefTarget(class *models.Class, properties []*pb.BatchObject_MultiTargetRefProps, props map[string]interface{}, principal *models.Principal, qualifier namespacing.Qualifier) error {
	// props may already hold a non-reference value under the same name; the
	// first reference entry replaces it and later entries append.
	setByRefs := make(map[string]struct{}, len(properties))
	for _, refMulti := range properties {
		propName := refMulti.GetPropName()
		prop, err := schema.GetPropertyByName(class, propName)
		if err != nil {
			return err
		}
		if len(prop.DataType) < 2 {
			return fmt.Errorf("target is a single-target reference, need multi-target %v", prop.DataType)
		}
		// TargetCollection is user-supplied; route through QualifyRefTarget
		// for cross-NS policy + storage-shape rule. An empty one stays a classless beacon,
		// which validation.CheckMultiTargetRefWithoutClass counts and refuses with namespaces on.
		targetCollection := schema.UppercaseClassName(refMulti.TargetCollection)
		var shortTarget string
		if targetCollection != "" {
			_, shortTarget, err = namespacing.QualifyRefTarget(principal, qualifier, class.Class, targetCollection)
			if err != nil {
				return err
			}
		}
		beacons := make([]interface{}, len(refMulti.Uuids))
		for j, uid := range refMulti.Uuids {
			beacons[j] = map[string]interface{}{"beacon": BEACON_START + shortTarget + "/" + uid}
		}
		if _, ok := setByRefs[propName]; ok {
			props[propName] = append(props[propName].([]interface{}), beacons...)
		} else {
			props[propName] = beacons
			setByRefs[propName] = struct{}{}
		}
	}
	return nil
}

func extractPrimitiveProperties(properties *pb.ObjectPropertiesValue) (map[string]interface{}, error) {
	if properties == nil {
		return map[string]interface{}{}, nil
	}
	var props map[string]interface{}
	if properties.NonRefProperties != nil {
		props = properties.NonRefProperties.AsMap()
	} else {
		props = make(map[string]interface{})
	}

	// arrays cannot be part of a GRPC map, so we need to handle each type separately
	for j := range properties.BooleanArrayProperties {
		props[properties.BooleanArrayProperties[j].PropName] = sliceToInterface(properties.BooleanArrayProperties[j].Values)
	}

	for j := range properties.NumberArrayProperties {
		inputValuesBytes := properties.NumberArrayProperties[j].ValuesBytes
		var values []float64

		if len(inputValuesBytes) > 0 {
			var err error
			values, err = byteops.Fp64SliceFromBytesChecked(inputValuesBytes)
			if err != nil {
				return nil, fmt.Errorf("number array property %q: %w", properties.NumberArrayProperties[j].PropName, err)
			}
		} else {
			values = properties.NumberArrayProperties[j].Values
		}

		props[properties.NumberArrayProperties[j].PropName] = sliceToInterface(values)
	}

	for j := range properties.TextArrayProperties {
		props[properties.TextArrayProperties[j].PropName] = sliceToInterface(properties.TextArrayProperties[j].Values)
	}

	for j := range properties.IntArrayProperties {
		props[properties.IntArrayProperties[j].PropName] = sliceToInterface(properties.IntArrayProperties[j].Values)
	}

	for j := range properties.ObjectProperties {
		nested, err := extractPrimitiveProperties(properties.ObjectProperties[j].Value)
		if err != nil {
			return nil, err
		}
		props[properties.ObjectProperties[j].PropName] = nested
	}

	for _, prop := range properties.ObjectArrayProperties {
		nested := make([]interface{}, len(prop.Values))
		for k := range prop.Values {
			item, err := extractPrimitiveProperties(prop.Values[k])
			if err != nil {
				return nil, err
			}
			nested[k] = item
		}
		props[prop.PropName] = nested
	}

	for _, propName := range properties.EmptyListProps {
		props[propName] = []interface{}{}
	}

	return props, nil
}

func BatchReferencesFromProto(req *pb.BatchReferencesRequest) []*models.BatchReference {
	refs := make([]*models.BatchReference, 0, len(req.GetReferences()))
	for _, ref := range req.GetReferences() {
		var to string
		if ref.ToCollection == nil {
			to = fmt.Sprintf("%s%s", BEACON_START, ref.ToUuid)
		} else {
			to = fmt.Sprintf("%s%s/%s", BEACON_START, *ref.ToCollection, ref.ToUuid)
		}
		from := fmt.Sprintf("%s%s/%s/%s", BEACON_START, ref.FromCollection, ref.FromUuid, ref.Name)
		refs = append(refs, &models.BatchReference{
			From:   strfmt.URI(from),
			To:     strfmt.URI(to),
			Tenant: ref.Tenant,
		})
	}
	return refs
}
