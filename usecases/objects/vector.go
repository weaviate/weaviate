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
	"slices"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func (m *Manager) updateRefVector(ctx context.Context,
	className string, id strfmt.UUID, tenant string, class *models.Class, schemaVersion uint64,
) error {
	if m.modulesProvider.UsingRef2Vec(className) {
		parent, err := m.vectorRepo.Object(ctx, className, id,
			search.SelectProperties{}, additional.Properties{}, nil, tenant)
		if err != nil {
			return fmt.Errorf("find parent '%s/%s': %w",
				className, id, err)
		}

		obj := parent.Object()

		if err := m.modulesProvider.UpdateRefVector(
			ctx, obj, class, findObjectFor(m.vectorRepo, m.qualifier, class), m.logger); err != nil {
			return fmt.Errorf("calculate ref vector for '%s/%s': %w",
				className, id, err)
		}

		if err := m.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
			return fmt.Errorf("error waiting for local schema to catch up to version %d: %w", schemaVersion, err)
		}

		// One past the time read lets repair replace a copy that missed this write.
		// Now() can equal the time read, or beat a concurrent write obj lacks.
		obj.LastUpdateTimeUnix++
		obj.Vectors = m.withoutDroppedVectors(class, obj.Vectors)
		vectors, multiVectors, err := dto.GetVectors(obj.Vectors)
		if err != nil {
			return fmt.Errorf("put object: cannot get vectors: %w", err)
		}

		if err := m.vectorRepo.PutObject(ctx, obj, obj.Vector, vectors, multiVectors, nil, schemaVersion); err != nil {
			return fmt.Errorf("put object: %w", err)
		}

		return nil
	}

	// nothing to do
	return nil
}

// withoutDroppedVectors returns vectors without the named vectors whose index
// is mid-drop. A read still returns them until the background strip finishes,
// but PutObject rejects any object carrying one, so a read-modify-write must
// leave them out. The input map is not modified.
func withoutDroppedVectors(class *models.Class, vectors models.Vectors) models.Vectors {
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

func (m *Manager) withoutDroppedVectors(class *models.Class, vectors models.Vectors) models.Vectors {
	return withoutDroppedVectors(class, vectors)
}

// findObjectFor returns the lookup a vectorizer module gets when it vectorizes
// an object of sourceClass. References cannot cross namespaces, so sourceClass's
// namespace decides where a beacon's short class is read. A beacon without a
// class is looked up only in the collections its property targets, the only ones
// writing it authorizes reading.
func findObjectFor(repo VectorRepo, q namespacing.Qualifier, sourceClass *models.Class) modulecapabilities.FindObjectFn {
	return func(ctx context.Context, class, property string, id strfmt.UUID,
		props search.SelectProperties, addl additional.Properties, tenant string,
	) (*search.Result, error) {
		if class != "" {
			qualified, _, err := q.QualifyRefTarget(sourceClass.Class, class)
			if err != nil {
				return nil, err
			}
			return repo.Object(ctx, qualified, id, props, addl, nil, tenant)
		}
		var targets []string
		if prop, err := schema.GetPropertyByName(sourceClass, property); err == nil {
			targets = prop.DataType
		}
		// To clarify, this "check" only applies to reference properties. I.e., repo
		// will not search collections which aren't configured as possible targets for this
		// property.
		namespace := namespacing.NamespaceFromQualified(sourceClass.Class)
		results, err := repo.ObjectsByIDWithClassCheck(ctx, id, props, addl, tenant, namespace,
			func(class string) (bool, error) { return slices.Contains(targets, class), nil })
		if err != nil || len(results) == 0 {
			return nil, err
		}
		return &results[0], nil
	}
}
