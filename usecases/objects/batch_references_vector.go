//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package objects

import (
	"context"
	"fmt"
	"maps"
	"runtime"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
)

type refVectorSource struct {
	class  string
	id     strfmt.UUID
	tenant string
}

// updateRefVectors recomputes the vector of every ref2vec source that has a
// reference written in refs. A failure is reported on that source's references.
func (b *BatchManager) updateRefVectors(ctx context.Context, refs BatchReferences,
	repl *additional.ReplicationProperties, fetchedClasses map[string]versioned.Class, schemaVersion uint64,
) {
	usesRef2Vec := map[string]bool{}
	groups := map[refVectorSource][]int{}
	for i, ref := range refs {
		if ref.Err != nil || ref.From == nil {
			continue
		}
		className := ref.From.Class.String()
		using, ok := usesRef2Vec[className]
		if !ok {
			using = b.modulesProvider.UsingRef2Vec(className)
			usesRef2Vec[className] = using
		}
		if !using {
			continue
		}
		src := refVectorSource{class: className, id: ref.From.TargetID, tenant: ref.Tenant}
		groups[src] = append(groups[src], i)
	}
	if len(groups) == 0 {
		return
	}

	eg := enterrors.NewErrorGroupWrapper(b.logger)
	eg.SetLimit(runtime.GOMAXPROCS(0))
	for src, indices := range groups {
		eg.Go(func() error {
			// eg.Go would recover a panic too, but could not report it on src's references.
			err := eg.RunRecovered(func() error {
				return b.updateRefVector(ctx, src, fetchedClasses[src.class].Class, repl, schemaVersion)
			}, src.class, src.id)
			if err != nil {
				for _, i := range indices {
					refs[i].Err = fmt.Errorf("update ref vector: %w", err)
				}
			}
			return nil
		})
	}
	_ = eg.Wait()
}

// updateRefVector recomputes the vector of one source object and writes it
// only if it changed.
func (b *BatchManager) updateRefVector(ctx context.Context, src refVectorSource,
	class *models.Class, repl *additional.ReplicationProperties, schemaVersion uint64,
) error {
	parent, err := b.vectorRepo.Object(ctx, src.class, src.id,
		search.SelectProperties{}, additional.Properties{}, nil, src.tenant)
	if err != nil {
		return fmt.Errorf("find parent '%s/%s': %w", src.class, src.id, err)
	}
	if parent == nil {
		return fmt.Errorf("find parent '%s/%s': not found", src.class, src.id)
	}

	obj := parent.Object()
	prevVector := obj.Vector
	prevVectors := maps.Clone(obj.Vectors)

	if err := b.modulesProvider.UpdateRefVector(
		ctx, obj, class, findObjectFor(b.vectorRepo, b.qualifier, class), b.logger); err != nil {
		return fmt.Errorf("calculate ref vector for '%s/%s': %w", src.class, src.id, err)
	}

	// A merge cannot remove a vector, so an object that lost one is written
	// whole. Otherwise only the vectors are merged, so a concurrent write
	// between the read and this write keeps its properties and references.
	if refVectorRemoved(prevVector, prevVectors, obj) {
		return b.putRefVector(ctx, src, obj, class, repl, schemaVersion)
	}
	// Now() can equal the time read, and repair skips a copy whose time matches.
	updateTime := max(b.timeSource.Now(), obj.LastUpdateTimeUnix+1)
	merge := MergeDocument{Class: src.class, ID: src.id, UpdateTime: updateTime}
	vectorChanged := !common.VectorsEqual(prevVector, obj.Vector)
	vectorsChanged := !namedVectorsEqual(prevVectors, obj.Vectors)
	if !vectorChanged && !vectorsChanged {
		return nil
	}
	if vectorChanged {
		merge.Vector = obj.Vector
	}
	if vectorsChanged {
		merge.Vectors = withoutDroppedVectors(class, obj.Vectors)
	}

	if err := b.vectorRepo.Merge(ctx, merge, repl, src.tenant, schemaVersion); err != nil {
		return fmt.Errorf("merge ref vector for '%s/%s': %w", src.class, src.id, err)
	}
	return nil
}

func (b *BatchManager) putRefVector(ctx context.Context, src refVectorSource, obj *models.Object,
	class *models.Class, repl *additional.ReplicationProperties, schemaVersion uint64,
) error {
	if err := b.schemaManager.WaitForUpdate(ctx, schemaVersion); err != nil {
		return fmt.Errorf("error waiting for local schema to catch up to version %d: %w", schemaVersion, err)
	}

	obj.Tenant = src.tenant
	// Manager.updateRefVector says why this is not Now().
	obj.LastUpdateTimeUnix++
	obj.Vectors = withoutDroppedVectors(class, obj.Vectors)
	vectors, multiVectors, err := dto.GetVectors(obj.Vectors)
	if err != nil {
		return fmt.Errorf("put ref vector for '%s/%s': cannot get vectors: %w", src.class, src.id, err)
	}
	if err := b.vectorRepo.PutObject(ctx, obj, obj.Vector, vectors, multiVectors, repl, schemaVersion); err != nil {
		return fmt.Errorf("put ref vector for '%s/%s': %w", src.class, src.id, err)
	}
	return nil
}

// refVectorRemoved reports whether the recompute dropped the legacy vector or
// a named vector that the object had before.
func refVectorRemoved(prevVector []float32, prevVectors models.Vectors, obj *models.Object) bool {
	if len(prevVector) > 0 && len(obj.Vector) == 0 {
		return true
	}
	for name := range prevVectors {
		if _, ok := obj.Vectors[name]; !ok {
			return true
		}
	}
	return false
}
