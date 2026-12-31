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

package modules

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/storobj"
)

func reVectorize(ctx context.Context,
	cfg moduletools.ClassConfig,
	mod modulecapabilities.Vectorizer[[]float32],
	object *models.Object,
	class *models.Class,
	sourceProperties []string,
	targetVector string,
	findObjectFn modulecapabilities.FindObjectFn,
	reVectorizeDisabled bool,
) (bool, models.AdditionalProperties, []float32, error) {
	// TODO(dyma): if _revectorization check_ is disabled, we shouldn't call
	// this function at all.
	if reVectorizeDisabled {
		return true, nil, nil, nil
	}

	shouldReVectorize, oldObject := reVectorizeEmbeddings(
		ctx,
		cfg,
		mod,
		object,
		class,
		sourceProperties,
		findObjectFn,
	)
	if shouldReVectorize {
		return shouldReVectorize, nil, nil, nil
	}

	if targetVector == "" {
		return false, oldObject.AdditionalProperties, oldObject.Vector, nil
	} else {
		vector, err := getVector(oldObject.Vectors[targetVector])
		if err != nil {
			return false, nil, nil, fmt.Errorf("get vector: %w", err)
		}
		return false, oldObject.AdditionalProperties, vector, nil
	}
}

func getVector(v models.Vector) ([]float32, error) {
	switch vector := v.(type) {
	case nil:
		return nil, nil
	case []float32:
		return vector, nil
	default:
		return nil, fmt.Errorf("unrecognized vector type: %T", v)
	}
}

func reVectorizeMulti(ctx context.Context,
	cfg moduletools.ClassConfig,
	mod modulecapabilities.Vectorizer[[][]float32],
	object *models.Object,
	class *models.Class,
	sourceProperties []string,
	targetVector string,
	findObjectFn modulecapabilities.FindObjectFn,
	reVectorizeDisabled bool,
) (bool, models.AdditionalProperties, [][]float32, error) {
	if reVectorizeDisabled {
		return true, nil, nil, nil
	}

	shouldReVectorize, oldObject := reVectorizeEmbeddings(ctx,
		cfg,
		mod,
		object,
		class,
		sourceProperties,
		findObjectFn,
	)
	if shouldReVectorize {
		return shouldReVectorize, nil, nil, nil
	}

	if targetVector == "" {
		return false, oldObject.AdditionalProperties, nil, nil
	} else {
		multiVector, err := getMultiVector(oldObject.Vectors[targetVector])
		if err != nil {
			return false, nil, nil, fmt.Errorf("get multi vector: %w", err)
		}
		return false, oldObject.AdditionalProperties, multiVector, nil
	}
}

func getMultiVector(v models.Vector) ([][]float32, error) {
	switch vector := v.(type) {
	case nil:
		return nil, nil
	case [][]float32:
		return vector, nil
	default:
		return nil, fmt.Errorf("unrecognized multi vector type: %T", v)
	}
}

// renderSourceValue renders a value as a string, so the same value arriving in
// different Go types compares equal.
func renderSourceValue(v any) string {
	switch val := v.(type) {
	case time.Time:
		return val.Format(time.RFC3339)
	case string:
		// A date comes back from disk as a string but arrives in the request as a
		// time.Time. Format both as RFC3339 so the same instant compares equal.
		if t, err := time.Parse(time.RFC3339, val); err == nil {
			return t.Format(time.RFC3339)
		}
		return val
	case map[string]any:
		// Disk reads turn geo/phone shaped maps into structs. Convert the same way
		// here so both sides round floats and drop empty fields identically.
		if shaped, err := storobj.ShapeConvertMap(val); err == nil {
			return renderJSON(shaped)
		}
		return renderJSON(val)
	case []any,
		[]map[string]any,
		[]float64,
		[]int,
		[]int64,
		[]bool,
		[]string,
		[]time.Time,
		*models.GeoCoordinates,
		*models.PhoneNumber:
		// Arrays, objects, geo and phone values are compared as JSON. []time.Time
		// marshals to the same strings a date array reads back from disk.
		// Single dates compare at second precision because that is what gets
		// vectorized; date arrays keep sub-seconds, which at worst re-vectorizes
		// once too often.
		return renderJSON(val)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func renderJSON(v any) string {
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return fmt.Sprintf("%v", v)
}

func reVectorizeEmbeddings[T dto.Embedding](ctx context.Context,
	cfg moduletools.ClassConfig,
	mod modulecapabilities.Vectorizer[T],
	object *models.Object,
	class *models.Class,
	sourceProperties []string,
	findObjectFn modulecapabilities.FindObjectFn,
) (bool, *search.Result) {
	textProps, mediaProps, err := mod.VectorizableProperties(cfg)
	if err != nil {
		return true, nil
	}

	propsToCompare := make([]propertyDescriptor, 0)

	var sourcePropsSet map[string]struct{} = nil
	if len(sourceProperties) > 0 {
		sourcePropsSet = make(map[string]struct{}, len(sourceProperties))
		for _, sourceProp := range sourceProperties {
			sourcePropsSet[sourceProp] = struct{}{}
		}
	}
	mediaPropsSet := make(map[string]struct{}, len(mediaProps))
	for _, mediaProp := range mediaProps {
		mediaPropsSet[mediaProp] = struct{}{}
	}

	for _, prop := range class.Properties {
		if len(prop.DataType) > 1 {
			continue // multi cref
		}

		// for named vectors with explicit source properties, skip if not in the list
		if sourcePropsSet != nil {
			if _, ok := sourcePropsSet[prop.Name]; !ok {
				continue
			}
		}

		// skip:true only counts when no source properties are set. With source
		// properties, being on the list alone decides what gets vectorized.
		if sourcePropsSet == nil {
			if skip, ok := cfg.Property(prop.Name)["skip"]; ok && skip == true {
				continue
			}
		}

		if prop.DataType[0] == schema.DataTypeText.String() && textProps {
			propsToCompare = append(propsToCompare, propertyDescriptor{
				Name:        prop.Name,
				DataType:    schema.DataTypeText,
				IsTextArray: false,
			})
			continue
		}

		if prop.DataType[0] == schema.DataTypeTextArray.String() && textProps {
			propsToCompare = append(propsToCompare, propertyDescriptor{
				Name:        prop.Name,
				DataType:    schema.DataTypeTextArray,
				IsTextArray: true,
			})
			continue
		}

		if _, ok := mediaPropsSet[prop.Name]; ok {
			propsToCompare = append(propsToCompare, propertyDescriptor{
				Name:        prop.Name,
				DataType:    schema.DataType(prop.DataType[0]),
				IsTextArray: schema.IsArrayDataType(prop.DataType),
				IsBlobHash:  schema.IsBlobHashDataType(prop.DataType),
			})
			continue
		}

		// Blob values are vectorized like any other string, so compare them too;
		// for blobHash the stored value is a hash, so compare hashes. Modules that
		// do not vectorize text never see blobs, unless source properties list them.
		if (textProps || sourcePropsSet != nil) && schema.IsBlobLikeDataType(prop.DataType) {
			propsToCompare = append(propsToCompare, propertyDescriptor{
				Name:       prop.Name,
				DataType:   schema.DataType(prop.DataType[0]),
				IsBlobHash: schema.IsBlobHashDataType(prop.DataType),
			})
			continue
		}

		// With source properties set, non-text values (numbers, bools, dates,
		// objects and their arrays) get vectorized too, so compare them as well.
		if sourcePropsSet != nil {
			switch schema.DataType(prop.DataType[0]) {
			case schema.DataTypeInt,
				schema.DataTypeNumber,
				schema.DataTypeBoolean,
				schema.DataTypeDate,
				schema.DataTypeIntArray,
				schema.DataTypeNumberArray,
				schema.DataTypeBooleanArray,
				schema.DataTypeDateArray,
				schema.DataTypeObject,
				schema.DataTypeObjectArray:
				propsToCompare = append(propsToCompare, propertyDescriptor{
					Name:      prop.Name,
					IsNotText: true,
					DataType:  schema.DataType(prop.DataType[0]),
				})
			default:
			}
		}
	}

	// if no properties to compare, we can skip the comparison. Return vectors of old object if present
	if len(propsToCompare) == 0 {
		oldObject, err := findObjectFn(ctx, class.Class, "", object.ID, nil, additional.Properties{}, object.Tenant)
		if err != nil || oldObject == nil {
			return true, nil
		}
		return false, oldObject
	}

	returnProps := make(search.SelectProperties, 0, len(propsToCompare))
	for _, prop := range propsToCompare {
		returnProps = append(returnProps, search.SelectProperty{Name: prop.Name, IsPrimitive: true, IsObject: false})
	}
	oldObject, err := findObjectFn(ctx, class.Class, "", object.ID, returnProps, additional.Properties{}, object.Tenant)
	if err != nil || oldObject == nil {
		return true, nil
	}
	oldProps := oldObject.Schema.(map[string]any)
	var newProps map[string]any
	if object.Properties == nil {
		newProps = make(map[string]any)
	} else {
		newProps = object.Properties.(map[string]any)
	}
	for _, propStruct := range propsToCompare {
		valNew, isPresentNew := newProps[propStruct.Name]
		valOld, isPresentOld := oldProps[propStruct.Name]

		if isPresentNew != isPresentOld {
			return true, nil
		}

		if !isPresentNew {
			continue
		}

		if propertyChanged2(propStruct, valOld, valNew) {
			return true, nil
		}
	}
	return false, oldObject
}

type propertyDescriptor struct {
	Name        string
	DataType    schema.DataType
	IsTextArray bool
	IsBlobHash  bool
	// IsNotText marks a non-text source property, compared via renderSourceValue.
	IsNotText bool
}

func propertyChanged(propStruct propertyDescriptor, valOld, valNew any) bool {
	if propStruct.IsNotText {
		// Compare as strings so different Go types for the same value match.
		if renderSourceValue(valOld) != renderSourceValue(valNew) {
			return true
		}
		return false
	}

	if propStruct.IsTextArray {
		// empty strings do not have type information saved with them - the new value can also come from disk if
		// an update happens
		if _, ok := valOld.([]any); ok && len(valOld.([]any)) == 0 {
			valOld = []string{}
		}
		if _, ok := valNew.([]any); ok && len(valNew.([]any)) == 0 {
			valNew = []string{}
		}

		if len(valOld.([]string)) != len(valNew.([]string)) {
			return true
		}
		for i, val := range valOld.([]string) {
			if val != valNew.([]string)[i] {
				return true
			}
		}
	} else {
		// For BlobHash properties, the stored (old) value is a hash while
		// the incoming (new) value is the raw base64 data. Hash the new
		// value so we compare hashes consistently.
		if propStruct.IsBlobHash {
			// TODO(dyma): the hash of the blob property should be calculated before
			// The valNew that we calculate here is lost work.
			if newStr, ok := valNew.(string); ok {
				if !schema.IsLikelySHA256Hash(newStr) {
					valNew = schema.HashBlob(newStr)
				}
			}
		}
		if valOld != valNew {
			return true
		}
	}
	return false
}

// This is what we need to do, high level:
// 1. Collect all properties that are vectorized for the object (across all modules)
// 2. Compare each of these properties for objNew and objOld. Mark changed properties and vectors that need to be updated.
// 3. Update each vector.
func propertyChanged2(desc propertyDescriptor, v1, v2 any) bool {
	if desc.DataType == schema.DataTypeBlobHash {
		s2, ok := v2.(string)
		if ok {
			// TODO(dyma): should we store the generated blob hash?
			// We don't want to do the job twice; we need to keep the original
			// around for generating the vector.
			v2 = schema.HashBlob(s2)
		}
	}

	// TODO(dyma): we're going to do the conversion here for now,
	// but in the next step we should make sure to convert the properties
	// before calling this function. It should not have to deal with all
	// kind of permutations.
	if desc.DataType == schema.DataTypeDate {
		switch v := v1.(type) {
		case time.Time:
		case string:
			v1, _ = time.Parse(time.RFC3339, v)
		default:
			log.Fatalf("time v1 what? %T", v1)
		}

		switch v := v2.(type) {
		case time.Time:
		case string:
			v2, _ = time.Parse(time.RFC3339, v)
		default:
			log.Fatalf("time v2 what? %T", v1)
		}
	} else if desc.DataType == schema.DataTypeDateArray {
		switch v := v1.(type) {
		case []time.Time:
		case []string:
			ts := make([]time.Time, len(v))
			for i := range v {
				ts[i], _ = time.Parse(time.RFC3339, v[i])
			}
			v1 = ts
		default:
			log.Fatalf("time v1 what? %T", v1)
		}

		switch v := v2.(type) {
		case []time.Time:
		case []string:
			ts := make([]time.Time, len(v))
			for i := range v {
				ts[i], _ = time.Parse(time.RFC3339, v[i])
			}
			v2 = ts
		default:
			log.Fatalf("time v2 what? %T", v2)
		}
	}
	switch v1 := v1.(type) {
	case nil, string, int, float64, bool:
		// TODO(dyma): should I check the data type for NIL?
		// TODO(dyma): consider adding all number types because who knows
		return v1 != v2
	case time.Time:
		t1 := v1.Truncate(time.Second)
		t2 := v2.(time.Time).Truncate(time.Second)
		return t1 != t2
	case []string:
		return !equalSlice(v1, v2)
	case []float64:
		return !equalSlice(v1, v2)
	case []time.Time:
		s2, ok := v2.([]time.Time)
		return !ok || !slices.EqualFunc(v1, s2, func(t1, t2 time.Time) bool {
			t1 = t1.Truncate(time.Second)
			t2 = t2.Truncate(time.Second)
			return t1 == t2
		})
	case map[string]any:
		// TODO(dyma): walk
		return equalMap(v1, v2)
	}
	return false
}

func equalSlice[S ~[]E, E comparable](s1 S, v any) bool {
	s2, ok := v.(S)
	return ok && slices.Equal(s1, s2)
}

func equalMap(m1 map[string]any, v any) bool {
	m2, ok := v.(map[string]any)
	return ok && maps.EqualFunc(m1, m2, func(v1, v2 any) bool {
		return propertyChanged2(propertyDescriptor{}, v1, v2)
	})
}
