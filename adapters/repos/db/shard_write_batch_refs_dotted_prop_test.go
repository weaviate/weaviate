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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestShardBatchReferencesSourceProperty(t *testing.T) {
	tests := []struct {
		name      string
		refIndex  *bool
		unsetText bool
		fromProp  string
		wantErr   string
	}{
		{name: "unindexed ref, dotted source property", refIndex: boolPtr(false), fromProp: "ref.x", wantErr: "property ref.x does not exist for class"},
		{name: "ref in another letter case", fromProp: "Ref", wantErr: "property Ref does not exist for class"},
		{name: "unknown property", fromProp: "missing", wantErr: "property missing does not exist for class"},
		{name: "text property holding a value", fromProp: "text", wantErr: "property 'text' is not a reference property"},
		{name: "text property without a value", unsetText: true, fromProp: "text", wantErr: "property 'text' is not a reference property"},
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
			shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false,
				func(i *Index) {
					i.Config.TrackVectorDimensions = true
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						docIDRaceNamed: enthnsw.UserConfig{Skip: true},
					}
				})
			t.Cleanup(func() { _ = shardLike.Shutdown(ctx) })
			s := concreteShard(t, shardLike)

			id, validID := strfmt.UUID(uuid.NewString()), strfmt.UUID(uuid.NewString())
			for _, seedID := range []strfmt.UUID{id, validID} {
				props := docIDRaceProps(rand.New(rand.NewSource(1)))
				if tt.unsetText {
					delete(props, "text")
				}
				require.NoError(t, s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object:            models.Object{ID: seedID, Class: docIDRaceClass, Properties: props},
					Vector:            docIDRaceFixedVector(seedID),
				}))
			}
			textBucket := helpers.BucketFromPropNameLSM("text")
			textTermsBefore := docIDRaceFilterableTerms(t, s, textBucket)

			refFrom := func(from strfmt.UUID, prop string) objects.BatchReference {
				return objects.BatchReference{
					From: &crossref.RefSource{
						Local: true, PeerName: "localhost",
						Class: schema.ClassName(docIDRaceClass), Property: schema.PropertyName(prop), TargetID: from,
					},
					To: &crossref.Ref{
						Local: true, PeerName: "localhost", Class: docIDRaceClass,
						TargetID: strfmt.UUID(uuid.NewString()),
					},
					UpdateTime: time.Now().UnixMilli(),
				}
			}

			errs := s.AddReferencesBatch(ctx, objects.BatchReferences{refFrom(id, tt.fromProp), refFrom(validID, "ref")})
			require.Len(t, errs, 2)
			require.NoError(t, errs[1], "the valid reference after it")
			props := batchRefsEmptyListStored(t, s, validID).Properties().(map[string]interface{})
			refs, ok := props["ref"].(models.MultipleRef)
			require.True(t, ok, "got %T", props["ref"])
			require.Len(t, refs, 1)
			assert.ErrorContains(t, errs[0], tt.wantErr)
			assert.Equal(t, textTermsBefore, docIDRaceFilterableTerms(t, s, textBucket), "text postings")
		})
	}
}
