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
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	entcfg "github.com/weaviate/weaviate/entities/config"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/config"
)

// createsGeoIndex decides which props leave the per-property fan-out, so it has
// to agree with the branch createPropertyValueIndex actually takes.
func TestCreatesGeoIndex(t *testing.T) {
	geoDataType := []string{string(schema.DataTypeGeoCoordinates)}

	tests := []struct {
		name string
		prop *models.Property
		want bool
	}{
		{
			name: "geo prop with filterable defaulted",
			prop: &models.Property{Name: "location", DataType: geoDataType},
			want: true,
		},
		{
			name: "geo prop with filterable set",
			prop: &models.Property{Name: "location", DataType: geoDataType, IndexFilterable: boolPtr(true)},
			want: true,
		},
		{
			// createPropertyValueIndex never reaches initGeoProp for these, so
			// batching them would claim work that is not happening
			name: "geo prop with filterable off",
			prop: &models.Property{Name: "location", DataType: geoDataType, IndexFilterable: boolPtr(false)},
			want: false,
		},
		{
			name: "text prop",
			prop: &models.Property{Name: "name", DataType: schema.DataTypeText.PropString()},
			want: false,
		},
		{
			name: "int prop",
			prop: &models.Property{Name: "count", DataType: schema.DataTypeInt.PropString()},
			want: false,
		},
		{
			name: "reference prop",
			prop: &models.Property{Name: "parkedAt", DataType: []string{"MultiRefParkingGarage"}},
			want: false,
		},
		{
			name: "prop naming two datatypes",
			prop: &models.Property{Name: "parkedAt", DataType: []string{"MultiRefParkingGarage", "MultiRefParkingLot"}},
			want: false,
		},
		{
			name: "prop with no datatype",
			prop: &models.Property{Name: "broken"},
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, createsGeoIndex(test.prop))
		})
	}
}

// Naming a property takes every filterable bucket it has off pread, not only its value bucket.
func TestShardFilterableMMapCoversEveryFilterableBucket(t *testing.T) {
	t.Setenv(entcfg.EnvNestedFilteringPreview, "true")

	buckets := map[string][]string{
		"title": {
			helpers.BucketFromPropNameLSM("title"),
			helpers.BucketFromPropNameNullLSM("title"),
			helpers.BucketFromPropNameLengthLSM("title"),
		},
		"author": {
			helpers.BucketFromPropNameLSM("author"),
			helpers.BucketFromPropNameMetaCountLSM("author"),
		},
		"owner": {
			helpers.BucketNestedFromPropNameLSM("owner"),
			helpers.BucketNestedMetaFromPropNameLSM("owner"),
		},
		"other":                                {helpers.BucketFromPropNameLSM("other")},
		filters.InternalPropID:                 {helpers.BucketFromPropNameLSM(filters.InternalPropID)},
		filters.InternalPropCreationTimeUnix:   {helpers.BucketFromPropNameLSM(filters.InternalPropCreationTimeUnix)},
		filters.InternalPropLastUpdateTimeUnix: {helpers.BucketFromPropNameLSM(filters.InternalPropLastUpdateTimeUnix)},
	}

	tests := []struct {
		name     string
		props    []string
		wantMMap []string
	}{
		{
			name: "nothing named",
		},
		{
			name:     "named properties",
			props:    []string{"title", "author", "owner", filters.InternalPropID},
			wantMMap: []string{"title", "author", "owner", filters.InternalPropID},
		},
		{
			name:  "every property",
			props: []string{config.AllProperties},
			wantMMap: []string{
				"title", "author", "owner", "other", filters.InternalPropID,
				filters.InternalPropCreationTimeUnix, filters.InternalPropLastUpdateTimeUnix,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			shard := newFilterableMMapShard(t, ctx, tt.props)
			assertPread := func(phase string) {
				for propName, names := range buckets {
					wantPread := !slices.Contains(tt.wantMMap, propName)
					for _, name := range names {
						bucket := shard.store.Bucket(name)
						require.NotNil(t, bucket, "%s: %s", phase, name)
						assert.Equal(t, wantPread, bucket.UsesPread(), "%s: %s", phase, name)
					}
				}
				searchable := shard.store.Bucket(helpers.BucketSearchableFromPropNameLSM("title"))
				require.NotNil(t, searchable, "%s: searchable", phase)
				assert.True(t, searchable.UsesPread(), "%s: a searchable bucket stays on pread", phase)
			}
			assertPread("init")

			// ShardInvertedReindexer swaps in buckets built with the temp bucket's options
			// schema properties only: nested buckets are never rebuilt, internal ones are emptied
			reindexed := map[string]struct{}{"title": {}, "author": {}, "other": {}}
			reindexer := NewShardInvertedReindexer(shard, shard.index.logger, &keyDocColumnDrops{})
			reindexer.AddTask(&ShardInvertedReindexTask_SpecifiedIndex{
				classNamesWithPropertyNames: map[string]map[string]struct{}{
					shard.class.Class: reindexed,
				},
			})
			require.NoError(t, reindexer.Do(ctx))
			assertPread("ShardInvertedReindexer")
		})
	}
}

// newFilterableMMapShard builds a pread shard whose properties between them have
// every kind of filterable bucket.
func newFilterableMMapShard(t *testing.T, ctx context.Context, props []string) *Shard {
	t.Helper()
	text := schema.DataTypeText.PropString()
	class := &models.Class{
		Class:             "FilterableMMap" + uuid.NewString()[:8],
		VectorIndexConfig: enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: &models.InvertedIndexConfig{
			CleanupIntervalSeconds: 60,
			Stopwords:              &models.StopwordConfig{Preset: "none"},
			IndexNullState:         true,
			IndexPropertyLength:    true,
			IndexTimestamps:        true,
		},
		Properties: []*models.Property{
			{Name: "title", DataType: text, Tokenization: "word"},
			{Name: "author", DataType: []string{"Person"}},
			{
				Name:     "owner",
				DataType: schema.DataTypeObject.PropString(),
				NestedProperties: []*models.NestedProperty{
					{Name: "name", DataType: text, Tokenization: "word", IndexFilterable: boolPtr(true)},
				},
			},
			{Name: "other", DataType: text, Tokenization: "word"},
		},
	}

	shd, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true},
		false, false, func(idx *Index) {
			idx.Config.AvoidMMap = true
			idx.Config.IndexFilterableMMapProps = props
		})
	shard := shd.(*Shard)
	t.Cleanup(func() { shard.Shutdown(ctx) })
	return shard
}
