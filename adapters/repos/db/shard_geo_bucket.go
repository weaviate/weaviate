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

package db

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
)

// A geoCoordinates property with geoIndexType "bkd" is served by a geopoints
// bucket instead of the default HNSW graph of shard_geo_props.go. The type is
// fixed when the property is created, so a property never has both.

// usesGeoBucket: prop's geo index is a geopoints bucket.
func usesGeoBucket(prop *models.Property) bool {
	return inverted.HasGeoBucketIndex(prop)
}

// ErrGeoRebuildUnsupported: the debug rebuild is for the HNSW geo index only.
var ErrGeoRebuildUnsupported = errors.New(`rebuild is not supported for a geo index of type "bkd"`)

func (s *Shard) propUsesGeoBucket(propName string) bool {
	class := s.index.getSchema.ReadOnlyClass(s.index.Config.ClassName.String())
	if class == nil {
		return false
	}
	// the exact name only: GetPropertyByName matches on the text before the first dot
	prop, err := schema.GetPropertyByName(class, propName)
	return err == nil && prop.Name == propName && usesGeoBucket(prop)
}

func (s *Shard) initGeoBucket(ctx context.Context, prop *models.Property,
	makeBucketOptions lsmkv.MakeBucketOptions,
) error {
	return s.store.CreateOrLoadBucket(ctx, helpers.BucketGeoFromPropNameLSM(prop.Name),
		makeBucketOptions(lsmkv.StrategyGeoPoints)...)
}

func geoBucketProps(class *models.Class) []*models.Property {
	var out []*models.Property
	for _, prop := range class.Properties {
		if usesGeoBucket(prop) {
			out = append(out, prop)
		}
	}
	return out
}

// geoPointOfProp returns propName's coordinates, or nil if the object has
// none. A merge produces the value as a map rather than the model type.
func geoPointOfProp(obj *storobj.Object, propName string) (*models.GeoCoordinates, error) {
	props, ok := obj.Properties().(map[string]interface{})
	if !ok {
		return nil, nil
	}

	prop, ok := props[propName]
	if !ok || prop == nil {
		return nil, nil
	}

	var coordinates *models.GeoCoordinates
	switch val := prop.(type) {
	case *models.GeoCoordinates:
		coordinates = val
	case map[string]any:
		asBytes, err := json.Marshal(val)
		if err != nil {
			return nil, fmt.Errorf("adjust geo property type: marshal geo property map: %w", err)
		}
		var adjusted models.GeoCoordinates
		if err := json.Unmarshal(asBytes, &adjusted); err != nil {
			return nil, fmt.Errorf("adjust geo property type: unmarshal geo property map: %w", err)
		}
		coordinates = &adjusted
	default:
		return nil, fmt.Errorf("expected property %q to be of type %T, got: %T",
			propName, &models.GeoCoordinates{}, prop)
	}

	if coordinates.Latitude == nil {
		return nil, fmt.Errorf("property %q: latitude must be set", propName)
	}
	if coordinates.Longitude == nil {
		return nil, fmt.Errorf("property %q: longitude must be set", propName)
	}
	return coordinates, nil
}

// geoBucketWrite is one geo bucket a write touches, pinned until released.
type geoBucketWrite struct {
	prop        string
	bucket      *lsmkv.Bucket
	coordinates *models.GeoCoordinates // nil when the new version has none
	release     func()
}

type geoBucketWrites []geoBucketWrite

func (w geoBucketWrites) release() {
	for i := range w {
		w[i].release()
	}
}

// pinGeoBuckets resolves the geo buckets a write of next over prev touches. It
// runs before the object row is stored: a row stored without its geo write is
// skipped as unchanged on the retry, and the indexes written after the geo
// buckets never see it. A property with coordinates in neither version is left
// out, so a bucket that is not there yet, as for a property being added, fails
// only the writes that need it. The caller releases the result.
func (s *Shard) pinGeoBuckets(next, prev *storobj.Object) (geoBucketWrites, error) {
	class := s.index.getSchema.ReadOnlyClass(next.Class().String())
	if class == nil {
		return nil, fmt.Errorf("could not find class %s in schema", next.Class().String())
	}

	var writes geoBucketWrites
	for _, prop := range geoBucketProps(class) {
		coordinates, err := geoPointOfProp(next, prop.Name)
		if err != nil {
			writes.release()
			return nil, err
		}
		if coordinates == nil && !hasGeoPoint(prev, prop.Name) {
			continue
		}
		bucket, release := s.store.AcquireBucketForRead(helpers.BucketGeoFromPropNameLSM(prop.Name))
		if bucket == nil {
			writes.release()
			return nil, fmt.Errorf("no geo bucket for prop %q found", prop.Name)
		}
		writes = append(writes, geoBucketWrite{
			prop: prop.Name, bucket: bucket, coordinates: coordinates, release: release,
		})
	}
	return writes, nil
}

// hasGeoPoint: obj may have a point in propName's bucket. A value that does
// not parse counts, as it says nothing about what an earlier write indexed.
func hasGeoPoint(obj *storobj.Object, propName string) bool {
	if obj == nil {
		return false
	}
	coordinates, err := geoPointOfProp(obj, propName)
	return err != nil || coordinates != nil
}

// updateGeoBuckets writes the object's coordinates to the pinned geo buckets,
// after removing its previous doc ID from each (the update may have dropped
// the property). The caller holds the doc ID lock, so a delete of the same
// object cannot retire the doc ID this adds in between.
func (s *Shard) updateGeoBuckets(writes geoBucketWrites, status objectInsertStatus) error {
	if err := s.isReadOnly(); err != nil {
		return err
	}

	// geo props were not changed
	if status.docIDPreserved || status.skipUpsert {
		return nil
	}

	for _, w := range writes {
		if status.docIDChanged {
			if err := w.bucket.GeoPointsRemove(status.oldDocID); err != nil {
				return errors.Wrapf(err, "delete old doc id from geo index of prop %q", w.prop)
			}
		}
		if w.coordinates == nil {
			continue
		}
		if err := w.bucket.GeoPointsAdd(status.docID, *w.coordinates.Latitude, *w.coordinates.Longitude); err != nil {
			return errors.Wrapf(err, "insert into geo index of prop %q", w.prop)
		}
	}
	return nil
}

func (s *Shard) deleteFromGeoBuckets(previous *storobj.Object, docID uint64) error {
	class := s.index.getSchema.ReadOnlyClass(previous.Class().String())
	if class == nil {
		return fmt.Errorf("could not find class %s in schema", previous.Class().String())
	}

	for _, prop := range geoBucketProps(class) {
		coordinates, err := geoPointOfProp(previous, prop.Name)
		if err != nil {
			return err
		}
		if coordinates == nil {
			continue
		}
		// a missing bucket holds no point. The object row is already gone, so
		// failing here would strand the doc ID in every index cleaned up after
		// this one.
		bucket := s.store.Bucket(helpers.BucketGeoFromPropNameLSM(prop.Name))
		if bucket == nil {
			continue
		}
		if err := bucket.GeoPointsRemove(docID); err != nil {
			return errors.Wrapf(err, "delete from geo index of prop %q", prop.Name)
		}
	}
	return nil
}
