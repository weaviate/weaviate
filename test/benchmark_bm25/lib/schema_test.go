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

package lib

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
)

func TestSchemaFromDatasetDeclaresPropertyCopies(t *testing.T) {
	tests := []struct {
		name     string
		multiply int
		want     []string
	}{
		{
			name:     "no copies",
			multiply: 1,
			want:     []string{"title", "text", "__id", "modulo_10", "modulo_100", "modulo_1000"},
		},
		{
			name:     "zero is treated as no copies",
			multiply: 0,
			want:     []string{"title", "text", "__id", "modulo_10", "modulo_100", "modulo_1000"},
		},
		{
			name:     "copies of every indexed property",
			multiply: 3,
			want: []string{
				"title", "title_copy_1", "title_copy_2", "text", "text_copy_1", "text_copy_2",
				"__id", "modulo_10", "modulo_100", "modulo_1000",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ds := Dataset{ID: "demo"}
			ds.Corpus.IndexedProperties = []string{"title", "text"}
			ds.Corpus.UnindexedProperties = []string{"_id"}

			class := SchemaFromDataset(ds, false, tt.multiply)

			var got []string
			for _, p := range class.Properties {
				got = append(got, p.Name)
			}
			assert.Equal(t, tt.want, got)

			byName := map[string]*models.Property{}
			for _, p := range class.Properties {
				byName[p.Name] = p
			}
			for i := 1; i < tt.multiply; i++ {
				p, ok := byName[CopyPropName("title", i)]
				require.True(t, ok)
				assert.Equal(t, byName["title"], &models.Property{
					Name: "title", DataType: p.DataType, Tokenization: p.Tokenization,
					IndexFilterable: p.IndexFilterable, IndexSearchable: p.IndexSearchable,
				}, "copies have the settings of the original")
			}
		})
	}
}

func TestSchemaCoversCorpusProperties(t *testing.T) {
	const multiply = 4
	ds := Dataset{ID: "demo"}
	ds.Corpus.IndexedProperties = []string{"title", "_hidden"}
	ds.Corpus.UnindexedProperties = []string{"_id"}

	declared := map[string]struct{}{}
	for _, p := range SchemaFromDataset(ds, false, multiply).Properties {
		declared[p.Name] = struct{}{}
	}
	for _, prop := range ds.Corpus.IndexedProperties {
		require.Contains(t, declared, SanitizePropName(prop))
		for i := 1; i < multiply; i++ {
			require.Contains(t, declared, CopyPropName(prop, i))
		}
	}
}
