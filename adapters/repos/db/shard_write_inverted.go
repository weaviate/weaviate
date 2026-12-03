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
	"fmt"
	"maps"

	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
)

func isPropertyForLength(dt schema.DataType) bool {
	switch dt {
	case schema.DataTypeInt, schema.DataTypeNumber, schema.DataTypeBoolean, schema.DataTypeDate:
		return false
	case schema.DataTypeObject, schema.DataTypeObjectArray:
		// Nested types have dedicated nested buckets; no flat length bucket is created.
		return false
	default:
		return true
	}
}

func (s *Shard) analyzeObjectCommon(object *storobj.Object, c *models.Class) (map[string]interface{}, []inverted.NilProperty, error) {
	var schemaMap map[string]interface{}

	if object.Properties() == nil {
		schemaMap = make(map[string]interface{})
	} else {
		maybeSchemaMap, ok := object.Properties().(map[string]interface{})
		if !ok {
			return nil, nil, fmt.Errorf("expected schema to be map, but got %T", object.Properties())
		}
		schemaMap = maybeSchemaMap
	}

	// nilProps lists the indexed properties the object lacks, so each is recorded as null under IndexNullState
	// and, for a type with a length, as length 0 under IndexPropertyLength
	var nilProps []inverted.NilProperty
	if s.index.invertedIndexConfig.IndexNullState || s.index.invertedIndexConfig.IndexPropertyLength {
		for _, prop := range c.Properties {
			dt := schema.DataType(prop.DataType[0])
			switch dt {
			case schema.DataTypeGeoCoordinates, schema.DataTypePhoneNumber, schema.DataTypeBlob, schema.DataTypeBlobHash:
				// not added to the inverted index
				continue
			case schema.DataTypeObject, schema.DataTypeObjectArray:
				// nested types use dedicated nested buckets — no flat null/length buckets are created for them
				continue
			default:
			}

			// Add props as nil props if
			// 1. They are not in the schema map ( == nil)
			// 2. Their inverted index is enabled
			_, ok := schemaMap[prop.Name]
			if !ok && inverted.HasAnyInvertedIndex(prop) {
				nilProps = append(nilProps, inverted.NilProperty{
					Name:                prop.Name,
					AddToPropertyLength: isPropertyForLength(dt),
				})
			}
		}
	}

	if s.index.invertedIndexConfig.IndexTimestamps {
		if schemaMap == nil {
			schemaMap = make(map[string]interface{})
		}
		// The map is shared with goroutines that read it concurrently; write only a private clone.
		schemaMap = maps.Clone(schemaMap)
		schemaMap[filters.InternalPropCreationTimeUnix] = object.Object.CreationTimeUnix
		schemaMap[filters.InternalPropLastUpdateTimeUnix] = object.Object.LastUpdateTimeUnix
	}

	return schemaMap, nilProps, nil
}

func (s *Shard) AnalyzeObject(object *storobj.Object) ([]inverted.Property, []inverted.NilProperty, []inverted.NestedProperty, error) {
	c := s.index.getSchema.ReadOnlyClass(object.Class().String())
	if c == nil {
		return nil, nil, nil, fmt.Errorf("could not find class %s in schema", object.Class().String())
	}
	return s.analyzeObjectWithClass(object, c)
}

func (s *Shard) analyzeObjectWithClass(object *storobj.Object, c *models.Class) ([]inverted.Property, []inverted.NilProperty, []inverted.NestedProperty, error) {
	schemaMap, nilProps, err := s.analyzeObjectCommon(object, c)
	if err != nil {
		return nil, nil, nil, err
	}

	analyzer := inverted.NewAnalyzer(s.isFallbackToSearchable, object.Class().String())
	// Applies the shard's migration override where the live schema lacks it, so a
	// write in a swap window is analyzed the way the migrated index is built.
	if overlay := s.writePathAnalyzerOverlay(c.Properties); overlay != nil {
		analyzer = analyzer.WithSchemaOverlay(overlay)
	}
	props, nestedProps, err := analyzer.Object(schemaMap, c.Properties, object.ID())
	return props, nilProps, nestedProps, err
}

func (s *Shard) writePathAnalyzerOverlay(props []*models.Property) map[string]inverted.PropertyOverlay {
	if len(props) == 0 {
		return nil
	}
	propNames := make([]string, 0, len(props))
	live := make(map[string]*models.Property, len(props))
	for _, p := range props {
		if p == nil {
			continue
		}
		propNames = append(propNames, p.Name)
		live[p.Name] = p
	}
	snap := s.SnapshotPropertyOverlay(propNames)
	if len(snap) == 0 {
		return nil
	}
	var out map[string]inverted.PropertyOverlay
	for name, o := range snap {
		pending := o.BeyondLiveSchema(live[name])
		if pending.Empty() {
			continue
		}
		if out == nil {
			out = make(map[string]inverted.PropertyOverlay, len(snap))
		}
		out[name] = pending
	}
	return out
}

// AnalyzeObjectForMigrationWithOverlay is the migration-time variant of
// [Shard.AnalyzeObject]. Unlike AnalyzeObject it captures raw
// (pre-tokenization) text values in Property.RawValues, which the
// retokenize strategies need to apply the new tokenization without
// re-fetching the source object. The overlay forces the analyzer to treat
// specific properties as if their inverted-index flag (and optionally their
// tokenization) were already updated, even though the live RAFT-stored
// schema still has them in the pre-migration state. The live schema is
// never mutated.
//
// This is required by runtime reindex strategies that build a brand-new
// inverted bucket (e.g. EnableFilterableStrategy, EnableSearchableStrategy,
// FilterableToRangeableStrategy): during the backfill scan the target
// schema flag is still false, so without the overlay the analyzer would
// either skip the very property the migration is trying to populate, or
// emit it with the wrong HasXIndex flags, producing an empty target
// bucket and a silent FINISHED-with-empty-bucket failure.
//
// Pass overlay == nil for migrations that do not need a schema override
// (e.g. retokenize / map→blockmax, where the source bucket already exists
// and the schema flag is already true).
func (s *Shard) AnalyzeObjectForMigrationWithOverlay(object *storobj.Object,
	overlay map[string]inverted.PropertyOverlay,
) ([]inverted.Property, []inverted.NilProperty, error) {
	c := s.index.getSchema.ReadOnlyClass(object.Class().String())
	if c == nil {
		return nil, nil, fmt.Errorf("could not find class %s in schema", object.Class().String())
	}

	schemaMap, nilProps, err := s.analyzeObjectCommon(object, c)
	if err != nil {
		return nil, nil, err
	}

	analyzer := inverted.NewAnalyzerWithRawValues(s.isFallbackToSearchable, object.Class().String())
	if len(overlay) > 0 {
		analyzer = analyzer.WithSchemaOverlay(overlay)
	}
	props, _, err := analyzer.Object(schemaMap, c.Properties, object.ID())
	return props, nilProps, err
}

// schemaFingerprint hashes the property fields the write analysis reads.
func schemaFingerprint(props []*models.Property) uint64 {
	h := fnvHash(14695981039346656037)
	for _, p := range props {
		if p == nil {
			h.byte(0)
			continue
		}
		h.byte(1)
		h.string(p.Name)
		h.strings(p.DataType)
		h.bool(p.IndexFilterable)
		h.bool(p.IndexSearchable)
		h.bool(p.IndexRangeFilters)
		h.string(p.Tokenization)
		h.textAnalyzer(p.TextAnalyzer)
		h.nested(p.NestedProperties)
	}
	return uint64(h)
}

type fnvHash uint64

const fnvPrime = 1099511628211

func (h *fnvHash) byte(b byte) { *h = (*h ^ fnvHash(b)) * fnvPrime }

func (h *fnvHash) string(s string) {
	for i := 0; i < len(s); i++ {
		h.byte(s[i])
	}
	h.byte(0xff)
}

func (h *fnvHash) strings(ss []string) {
	for _, s := range ss {
		h.string(s)
	}
	h.byte(0xfe)
}

func (h *fnvHash) bool(b *bool) {
	switch {
	case b == nil:
		h.byte(2)
	case *b:
		h.byte(1)
	default:
		h.byte(0)
	}
}

func (h *fnvHash) textAnalyzer(c *models.TextAnalyzerConfig) {
	if c == nil {
		h.byte(0)
		return
	}
	h.byte(1)
	h.bool(&c.ASCIIFold)
	h.strings(c.ASCIIFoldIgnore)
	h.string(c.StopwordPreset)
}

func (h *fnvHash) nested(nps []*models.NestedProperty) {
	for _, np := range nps {
		if np == nil {
			h.byte(0)
			continue
		}
		h.byte(1)
		h.string(np.Name)
		h.strings(np.DataType)
		h.bool(np.IndexFilterable)
		h.bool(np.IndexSearchable)
		h.bool(np.IndexRangeFilters)
		h.string(np.Tokenization)
		h.textAnalyzer(np.TextAnalyzer)
		h.nested(np.NestedProperties)
	}
	h.byte(0xfd)
}
