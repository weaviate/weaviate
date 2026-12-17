package inverted

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/config"
)

func TestExtractTokenizablePropNotEqualMultiToken(t *testing.T) {
	class := &models.Class{
		Class:               "NotEqualRepro",
		VectorIndexConfig:   hnsw.UserConfig{},
		InvertedIndexConfig: &models.InvertedIndexConfig{},
		Properties: []*models.Property{
			{
				Name:         "cat",
				DataType:     schema.DataTypeText.PropString(),
				Tokenization: models.PropertyTokenizationWord,
			},
		},
	}
	fakeSchema := schema.Schema{
		Objects: &models.Schema{Classes: []*models.Class{class}},
	}
	bitmapFactory := roaringset.NewBitmapFactory(roaringset.NewBitmapBufPoolNoop(), func() uint64 { return 10 })
	s := NewSearcher(
		nil, nil, fakeSchema.GetClass, nil, nil,
		stopwords.NewProvider(fakeStopwordDetector{}, nil),
		2, func() bool { return false }, nil, "",
		config.DefaultQueryNestedCrossReferenceLimit, bitmapFactory,
	)

	prop := class.Properties[0]

	eqPVP, err := s.extractTokenizableProp(prop, schema.DataTypeText, "cat_alpha", filters.OperatorEqual, class)
	require.NoError(t, err)
	assert.Equal(t, filters.OperatorAnd, eqPVP.operator)
	require.Len(t, eqPVP.children, 2)

	nePVP, err := s.extractTokenizableProp(prop, schema.DataTypeText, "cat_alpha", filters.OperatorNotEqual, class)
	require.NoError(t, err)
	assert.Equal(t, filters.OperatorOr, nePVP.operator)
	require.Len(t, nePVP.children, 2)
	for _, child := range nePVP.children {
		assert.Equal(t, filters.OperatorNotEqual, child.operator)
	}

	// Verify bitmap merge semantics for:
	// doc 1: "cat_alpha", doc 2: "cat_beta", doc 3: "dog_alpha", doc 4: missing
	tokenDocs := map[string][]uint64{
		"cat":   {1, 2},
		"alpha": {1, 3},
	}
	evalLeaf := func(pv *propValuePair) *docBitmap {
		bm := newDocBitmap()
		for _, id := range tokenDocs[string(pv.value)] {
			bm.docIDs.Set(id)
		}
		bm.isDenyList = pv.operator == filters.OperatorNotEqual
		return &bm
	}

	eqMerged := mergeDocIDs(eqPVP.operator, []*docBitmap{evalLeaf(eqPVP.children[0]), evalLeaf(eqPVP.children[1])}, 1)
	require.Len(t, eqMerged, 1)
	assert.False(t, eqMerged[0].IsDenyList())
	assert.Equal(t, []uint64{1}, eqMerged[0].docIDs.ToArray())

	neMerged := mergeDocIDs(nePVP.operator, []*docBitmap{evalLeaf(nePVP.children[0]), evalLeaf(nePVP.children[1])}, 1)
	require.Len(t, neMerged, 1)
	assert.True(t, neMerged[0].IsDenyList())
	assert.Equal(t, []uint64{1}, neMerged[0].docIDs.ToArray())
}
