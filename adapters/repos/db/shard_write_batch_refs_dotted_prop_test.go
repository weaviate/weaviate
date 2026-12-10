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

//go:build integrationTest

package db

import (
	"math/rand"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestShardBatchReferencesDottedSourceProperty(t *testing.T) {
	tests := []struct {
		name      string
		refIndex  *bool
		fromProp  string
		wantError bool
	}{
		{name: "indexed ref, dotted source property", fromProp: "ref.x", wantError: true},
		{name: "unindexed ref, dotted source property", refIndex: boolPtr(false), fromProp: "ref.x", wantError: true},
		{name: "control: unindexed ref, exact source property", refIndex: boolPtr(false), fromProp: "ref"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			class := docIDRaceClassDef()
			class.InvertedIndexConfig.UsingBlockMaxWAND = true
			for _, p := range class.Properties {
				if p.Name == "ref" {
					p.IndexFilterable = tt.refIndex
					require.Equal(t, tt.refIndex == nil, inverted.HasAnyInvertedIndex(p))
				}
			}
			shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false,
				func(i *Index) {
					i.Config.TrackVectorDimensions = true
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						docIDRaceNamed: enthnsw.UserConfig{Skip: true},
					}
				})
			t.Cleanup(func() { _ = shardLike.Shutdown(ctx) })
			s := concreteShard(t, shardLike)

			id := strfmt.UUID(uuid.NewString())
			require.NoError(t, docIDRacePut(ctx, s, rand.New(rand.NewSource(1)), id, ""))

			to := strfmt.UUID(uuid.NewString())
			errs := s.AddReferencesBatch(ctx, objects.BatchReferences{{
				From: &crossref.RefSource{
					Local: true, PeerName: "localhost",
					Class: schema.ClassName(docIDRaceClass), Property: schema.PropertyName(tt.fromProp), TargetID: id,
				},
				To:         &crossref.Ref{Local: true, PeerName: "localhost", Class: docIDRaceClass, TargetID: to},
				UpdateTime: time.Now().UnixMilli(),
			}})
			require.Len(t, errs, 1)

			props := batchRefsEmptyListStored(t, s, id).Properties().(map[string]interface{})
			if tt.wantError {
				require.ErrorContains(t, errs[0], "property '"+tt.fromProp+"' not found in schema")
				return
			}
			require.NoError(t, errs[0])
			refs, ok := props["ref"].(models.MultipleRef)
			require.True(t, ok, "got %T", props["ref"])
			require.Len(t, refs, 1)
		})
	}
}
