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
	"fmt"
	"maps"
	"reflect"
	"slices"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
)

// maxRefVectorAttempts bounds how often updateRefVector writes the reference
// vectors of an object whose references keep changing under it.
const maxRefVectorAttempts = 20

// updateRefVector recomputes the reference vectors of an object after its
// references changed. It writes only those vectors, so references and
// properties written concurrently are kept, and it re-reads after every write
// until a read shows vectors that match the references stored with them: a
// writer that computed from an older read is corrected by the next round. If
// the references still change after maxRefVectorAttempts writes, it returns an
// error; the references are stored, but the vectors may lag behind them.
func (m *Manager) updateRefVector(ctx context.Context,
	className string, id strfmt.UUID, tenant string, class *models.Class, schemaVersion uint64,
) error {
	targets := m.modulesProvider.RefVectorTargets(class)
	if len(targets) == 0 {
		return nil
	}

	if err := m.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
		return fmt.Errorf("error waiting for local schema to catch up to version %d: %w", schemaVersion, err)
	}

	var written *models.Object
	var writtenFrom models.PropertySchema
	for attempt := 0; ; attempt++ {
		stored, err := m.readRefVectorParent(ctx, className, id, tenant)
		if err != nil || stored == nil {
			return err
		}

		// Nothing changed since the previous write: skip recomputing.
		if written != nil && reflect.DeepEqual(stored.Properties, writtenFrom) {
			if _, changed := m.refVectorMergeDoc(class, targets, stored, written); !changed {
				return nil
			}
		}

		next := &models.Object{
			Class:      className,
			ID:         id,
			Tenant:     tenant,
			Properties: stored.Properties,
			Vector:     stored.Vector,
			Vectors:    maps.Clone(stored.Vectors),
		}
		if err := m.modulesProvider.UpdateRefVector(
			ctx, next, class, findObjectFor(m.vectorRepo, class), m.logger); err != nil {
			return fmt.Errorf("calculate ref vector for '%s/%s': %w", className, id, err)
		}

		doc, changed := m.refVectorMergeDoc(class, targets, stored, next)
		if !changed {
			return nil
		}
		if attempt == maxRefVectorAttempts {
			return fmt.Errorf("references of '%s/%s' kept changing while computing its reference vectors, "+
				"gave up after %d attempts; the references are stored but its reference vectors may be outdated",
				className, id, maxRefVectorAttempts)
		}
		if err := m.vectorRepo.Merge(ctx, doc, nil, tenant, schemaVersion); err != nil {
			// A delete that landed after the read leaves nothing to update.
			if parent, readErr := m.readRefVectorParent(ctx, className, id, tenant); readErr == nil && parent == nil {
				return nil
			}
			return fmt.Errorf("store ref vector for '%s/%s': %w", className, id, err)
		}
		written, writtenFrom = next, stored.Properties
	}
}

func (m *Manager) readRefVectorParent(ctx context.Context, className string, id strfmt.UUID, tenant string,
) (*models.Object, error) {
	parent, err := m.vectorRepo.Object(ctx, className, id,
		search.SelectProperties{}, additional.Properties{}, nil, tenant)
	if err != nil {
		return nil, fmt.Errorf("find parent '%s/%s': %w", className, id, err)
	}
	if parent == nil {
		return nil, nil
	}
	return parent.Object(), nil
}

// refVectorMergeDoc returns the merge that turns the targets of stored into
// those of next, and whether any of them differ. The legacy vector is cleared
// with an empty, not nil, vector, since a merge keeps a nil one.
func (m *Manager) refVectorMergeDoc(class *models.Class, targets []string, stored, next *models.Object,
) (MergeDocument, bool) {
	doc := MergeDocument{Class: next.Class, ID: next.ID, UpdateTime: m.timeSource.Now()}
	changed := false
	for _, targetVector := range targets {
		if targetVector == "" {
			if !common.VectorsEqual(stored.Vector, next.Vector) {
				changed = true
				doc.Vector = next.Vector
				if doc.Vector == nil {
					doc.Vector = []float32{}
				}
			}
			continue
		}
		if !vectorEqual(stored.Vectors[targetVector], next.Vectors[targetVector]) {
			changed = true
			doc.VectorsToUpdate = append(doc.VectorsToUpdate, targetVector)
		}
	}
	if len(doc.VectorsToUpdate) > 0 {
		doc.Vectors = m.withoutDroppedVectors(class, next.Vectors)
	}
	return doc, changed
}

// withoutDroppedVectors returns vectors without the named vectors whose index
// is mid-drop. A read still returns them until the background strip finishes,
// but PutObject rejects any object carrying one, so a read-modify-write must
// leave them out. The input map is not modified.
func (m *Manager) withoutDroppedVectors(class *models.Class, vectors models.Vectors) models.Vectors {
	var kept models.Vectors
	for name, cfg := range class.VectorConfig {
		if _, ok := vectors[name]; !ok || !modelsext.IsVectorIndexDropped(cfg) {
			continue
		}
		if kept == nil {
			kept = maps.Clone(vectors)
		}
		delete(kept, name)
	}
	if kept == nil {
		return vectors
	}
	return kept
}

// findObjectFor returns the lookup that vectorizing an object of sourceClass
// uses. A beacon without a class is looked up only in the collections its
// property targets, the only ones writing it authorizes reading.
func findObjectFor(repo VectorRepo, sourceClass *models.Class) modulecapabilities.FindObjectFn {
	return func(ctx context.Context, class, property string, id strfmt.UUID,
		props search.SelectProperties, addl additional.Properties, tenant string,
	) (*search.Result, error) {
		if class != "" {
			return repo.Object(ctx, class, id, props, addl, nil, tenant)
		}
		var targets []string
		if prop, err := schema.GetPropertyByName(sourceClass, property); err == nil {
			targets = prop.DataType
		}
		results, err := repo.ObjectsByIDWithClassCheck(ctx, id, props, addl, tenant, "",
			func(class string) (bool, error) { return slices.Contains(targets, class), nil })
		if err != nil || len(results) == 0 {
			return nil, err
		}
		return &results[0], nil
	}
}
