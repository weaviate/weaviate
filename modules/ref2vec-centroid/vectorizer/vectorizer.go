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

package vectorizer

import (
	"context"
	"fmt"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/modules/ref2vec-centroid/config"
)

type calcFn func(vecs ...[]float32) ([]float32, error)

type Vectorizer struct {
	config       *config.Config
	calcFn       calcFn
	findObjectFn modulecapabilities.FindObjectFn
}

func New(cfg moduletools.ClassConfig, findFn modulecapabilities.FindObjectFn) (*Vectorizer, error) {
	v := &Vectorizer{
		config:       config.New(cfg),
		findObjectFn: findFn,
	}

	method, err := v.config.CalculationMethod()
	if err != nil {
		return nil, err
	}
	switch method {
	case config.MethodMean:
		v.calcFn = calculateMean
	default:
		v.calcFn = calculateMean
	}

	return v, nil
}

func (v *Vectorizer) Object(ctx context.Context, obj *models.Object) ([]float32, error) {
	props := v.config.ReferenceProperties()

	refVecs, err := v.referenceVectorSearch(ctx, obj, props)
	if err != nil {
		return nil, err
	}

	if len(refVecs) == 0 {
		return nil, nil
	}

	vec, err := v.calcFn(refVecs...)
	if err != nil {
		return nil, fmt.Errorf("calculate vector: %w", err)
	}

	return vec, nil
}

func (v *Vectorizer) referenceVectorSearch(ctx context.Context,
	obj *models.Object, refProps map[string]struct{},
) ([][]float32, error) {
	var refVecs [][]float32
	props := obj.Properties.(map[string]interface{})

	// use the ids from parent's beacons to find the referenced objects
	beacons := beaconsForVectorization(props, refProps)
	for _, beacon := range beacons {
		res, err := v.findReferenceObject(ctx, beacon.property, beacon.uri, obj.Tenant)
		if err != nil {
			return nil, err
		}

		if res == nil {
			continue
		}
		if vec := v.referenceVector(res); len(vec) > 0 {
			refVecs = append(refVecs, vec)
		}
	}

	return refVecs, nil
}

// referenceVector returns the referenced object's default vector: the named
// vector "default" if present, otherwise the legacy vector, which migration to
// named vectors moves under "default".
func (v *Vectorizer) referenceVector(res *search.Result) []float32 {
	if vec, ok := res.Vectors[modelsext.DefaultNamedVectorName].([]float32); ok && len(vec) > 0 {
		return vec
	}
	return res.Vector
}

func (v *Vectorizer) findReferenceObject(ctx context.Context, property string, beacon strfmt.URI, tenant string) (res *search.Result, err error) {
	ref, err := crossref.Parse(beacon.String())
	if err != nil {
		return nil, fmt.Errorf("parse beacon %q: %w", beacon, err)
	}

	// A missing target (deleted after the reference was set) contributes no vector.
	res, err = v.findObjectFn(ctx, ref.Class, property, ref.TargetID,
		search.SelectProperties{}, additional.Properties{}, tenant)
	if err != nil {
		return nil, fmt.Errorf("find object with beacon %q': %w", beacon, err)
	}
	return res, nil
}

type refBeacon struct {
	property string
	uri      strfmt.URI
}

func beaconsForVectorization(allProps map[string]interface{},
	targetRefProps map[string]struct{},
) []refBeacon {
	var beacons []refBeacon

	// add any refs that were supplied as a part of the parent
	// object, like when caller is AddObject/UpdateObject
	for prop, val := range allProps {
		if _, ok := targetRefProps[prop]; ok {
			switch refs := val.(type) {
			case []interface{}:
				// due to the fix introduced in https://github.com/weaviate/weaviate/pull/2320,
				// MultipleRef's can appear as empty []interface{} when no actual refs are provided for
				// an object's reference property.
				//
				// if we encounter []interface{}, assume it indicates an empty ref prop, and skip it.
				continue
			case models.MultipleRef:
				for _, ref := range refs {
					beacons = append(beacons, refBeacon{property: prop, uri: ref.Beacon})
				}
			}
		}
	}

	return beacons
}
