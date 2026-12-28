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
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

func TestShardBatchReferencesClassMissing(t *testing.T) {
	tests := []struct {
		name string
		refs int
	}{
		{name: "single reference", refs: 1},
		{name: "several references", refs: 3},
	}
	for _, tt := range tests {
		nRefs := tt.refs
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			refProp := &models.Property{Name: "ref", DataType: []string{schemaRaceClass}}
			s, live := newSchemaRaceShardWithProps(t, ctx, schemaRaceTextProp("text"), refProp)

			id := strfmt.UUID(uuid.NewString())
			require.NoError(t, s.PutObject(ctx, &storobj.Object{
				MarshallerVersion: 1,
				Object: models.Object{
					ID: id, Class: schemaRaceClass,
					Properties: map[string]interface{}{"text": "a"},
				},
				Vector: schemaRaceVec,
			}))
			before, err := s.ObjectByID(ctx, id, nil, additional.Properties{})
			require.NoError(t, err)
			require.NotNil(t, before)

			live.class.Store(nil)

			refs := make(objects.BatchReferences, nRefs)
			for i := range refs {
				refs[i] = objects.BatchReference{
					From: &crossref.RefSource{
						Local: true, PeerName: "localhost", Class: schema.ClassName(schemaRaceClass),
						Property: "ref", TargetID: id,
					},
					To: &crossref.Ref{
						Local: true, PeerName: "localhost", Class: schemaRaceClass,
						TargetID: strfmt.UUID(uuid.NewString()),
					},
					UpdateTime: time.Now().UnixMilli(),
				}
			}
			errs := s.AddReferencesBatch(ctx, refs)
			require.Len(t, errs, nRefs)
			after, err := s.ObjectByID(ctx, id, nil, additional.Properties{})
			require.NoError(t, err)
			require.NotNil(t, after)
			require.Equal(t, before.LastUpdateTimeUnix(), after.LastUpdateTimeUnix())
			require.Nil(t, after.Object.Properties.(map[string]interface{})["ref"])

			for i, err := range errs {
				require.Error(t, err, "reference %d", i)
				require.Contains(t, err.Error(), "getting schema properties: could not find class "+schemaRaceClass+" in schema")
			}
		})
	}
}
