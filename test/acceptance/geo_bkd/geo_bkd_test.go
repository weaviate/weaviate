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

package geo_bkd_test

import (
	"context"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clschema "github.com/weaviate/weaviate/client/schema"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/compactions"
)

const (
	className = "GeoBkd"
	// more than the 800 results the HNSW geo index returns at most
	berlinObjects = 1000
	sydneyObjects = 200
	// the geo bucket of "location", as helpers.BucketGeoFromPropNameLSM names it
	geoBucket = "property.geo_location"
)

type place struct{ lat, lon float32 }

var (
	berlin = place{52.52, 13.405}
	sydney = place{-33.8688, 151.2093}
)

func ptrTo[T any](v T) *T { return &v }

func geoProps(p place) map[string]interface{} {
	coords := map[string]interface{}{"latitude": p.lat, "longitude": p.lon}
	return map[string]interface{}{"location": coords, "legacy": coords}
}

// objectsAround returns n objects within about 2 km of center.
func objectsAround(center place, n int) []*models.Object {
	objects := make([]*models.Object, n)
	for i := range objects {
		p := place{center.lat + float32(i%40-20)*0.0005, center.lon + float32(i/40-12)*0.0005}
		objects[i] = &models.Object{
			Class:      className,
			ID:         strfmt.UUID(uuid.NewString()),
			Properties: geoProps(p),
		}
	}
	return objects
}

// countWithin counts the objects whose prop lies within 20 km of center.
func countWithin(t *testing.T, prop string, center place) int {
	t.Helper()
	resp, err := helper.ClientGRPC(t).Aggregate(context.Background(), &pb.AggregateRequest{
		Collection:   className,
		ObjectsCount: true,
		Filters: &pb.Filters{
			Operator: pb.Filters_OPERATOR_WITHIN_GEO_RANGE,
			Target:   &pb.FilterTarget{Target: &pb.FilterTarget_Property{Property: prop}},
			TestValue: &pb.Filters_ValueGeo{ValueGeo: &pb.GeoCoordinatesFilter{
				Latitude: center.lat, Longitude: center.lon, Distance: 20_000,
			}},
		},
	})
	require.NoError(t, err)
	return int(resp.GetSingleResult().GetObjectsCount())
}

func shardName(t *testing.T) string {
	t.Helper()
	res, err := helper.Client(t).Schema.SchemaObjectsShardsGet(
		clschema.NewSchemaObjectsShardsGetParams().WithClassName(className), nil)
	require.NoError(t, err)
	require.NotEmpty(t, res.Payload)
	return res.Payload[0].Name
}

// TestGeoBkdProperty takes a geoCoordinates property with geoIndexType "bkd"
// through its life on a real node: schema validation, import, filters,
// updates and deletes, a flushed segment, a clean restart and a kill.
func TestGeoBkdProperty(t *testing.T) {
	ctx := context.Background()
	compose, err := docker.New().
		WithWeaviateWithGRPC().
		WithWeaviateEnv("PERSISTENCE_MEMTABLES_FLUSH_DIRTY_AFTER_SECONDS", "2").
		Start(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, compose.Terminate(ctx)) }()
	setupClients := func() {
		helper.SetupClient(compose.GetWeaviate().URI())
		helper.SetupGRPCClient(t, compose.GetWeaviate().GrpcURI())
	}
	setupClients()
	defer helper.ResetClient()

	geo := []string{"geoCoordinates"}
	class := &models.Class{
		Class:      className,
		Vectorizer: "none",
		Properties: []*models.Property{
			{Name: "location", DataType: geo, GeoIndexType: models.PropertyGeoIndexTypeBkd},
			{Name: "legacy", DataType: geo},
		},
	}
	helper.CreateClass(t, class)

	t.Run("schema", func(t *testing.T) {
		got := helper.GetClass(t, className)
		types := map[string]string{}
		for _, prop := range got.Properties {
			types[prop.Name] = prop.GeoIndexType
		}
		assert.Equal(t, models.PropertyGeoIndexTypeBkd, types["location"])
		assert.Empty(t, types["legacy"], "an unset geoIndexType stays unset")

		tests := []struct {
			name string
			prop *models.Property
		}{
			{"on a text property", &models.Property{Name: "p", DataType: []string{"text"}, GeoIndexType: models.PropertyGeoIndexTypeBkd}},
			{"unknown value", &models.Property{Name: "p", DataType: geo, GeoIndexType: "rtree"}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				bad := &models.Class{Class: "GeoBkdRejected", Vectorizer: "none", Properties: []*models.Property{test.prop}}
				_, err := helper.Client(t).Schema.SchemaObjectsCreate(
					clschema.NewSchemaObjectsCreateParams().WithObjectClass(bad), nil)
				require.Error(t, err)
			})
		}

		t.Run("cannot be changed", func(t *testing.T) {
			changed := helper.GetClass(t, className)
			for _, prop := range changed.Properties {
				if prop.Name == "location" {
					prop.GeoIndexType = models.PropertyGeoIndexTypeHnsw
				}
			}
			_, err := helper.Client(t).Schema.SchemaObjectsUpdate(
				clschema.NewSchemaObjectsUpdateParams().WithClassName(className).WithObjectClass(changed), nil)
			require.Error(t, err)
		})
	})

	inBerlin := objectsAround(berlin, berlinObjects)
	helper.CreateObjectsBatch(t, inBerlin)
	helper.CreateObjectsBatch(t, objectsAround(sydney, sydneyObjects))
	wantBerlin, wantSydney := berlinObjects, sydneyObjects

	requireCounts := func(t *testing.T, msg string) {
		t.Helper()
		require.Equal(t, wantBerlin, countWithin(t, "location", berlin), msg)
		require.Equal(t, wantSydney, countWithin(t, "location", sydney), msg)
	}

	t.Run("filter is exact past 800 results", func(t *testing.T) {
		requireCounts(t, "after the import")
		assert.Equal(t, sydneyObjects, countWithin(t, "legacy", sydney),
			"the hnsw property beside it answers its own filter")
	})

	t.Run("update, patch and delete", func(t *testing.T) {
		moved := &models.Object{Class: className, ID: inBerlin[0].ID, Properties: geoProps(sydney)}
		require.NoError(t, helper.UpdateObject(t, moved))
		patched := &models.Object{Class: className, ID: inBerlin[1].ID, Properties: geoProps(sydney)}
		require.NoError(t, helper.PatchObject(t, patched))
		helper.DeleteObject(t, inBerlin[2])
		wantBerlin, wantSydney = wantBerlin-3, wantSydney+2
		requireCounts(t, "after an update, a patch and a delete")
	})

	t.Run("served from a flushed segment", func(t *testing.T) {
		container, shard := compose.GetWeaviate().Container(), shardName(t)
		require.Eventually(t, func() bool {
			return compactions.TotalSegmentFileCount(ctx, container, className, shard, geoBucket) >= 1
		}, 60*time.Second, time.Second, "no segment appeared in %s", geoBucket)
		requireCounts(t, "after the flush")
	})

	t.Run("clean restart", func(t *testing.T) {
		require.NoError(t, compose.StopAt(ctx, 0, nil))
		require.NoError(t, compose.StartAt(ctx, 0))
		setupClients()
		requireCounts(t, "after a clean restart")
	})

	t.Run("kill after a write", func(t *testing.T) {
		// written right before the kill, so it is in the commit log or in a
		// segment the dirty flush just wrote; either must bring it back
		helper.CreateObjectsBatch(t, objectsAround(berlin, 50))
		helper.DeleteObject(t, inBerlin[3])
		wantBerlin += 49
		requireCounts(t, "before the kill")

		require.NoError(t, compose.StopAt(ctx, 0, ptrTo(time.Duration(0))))
		require.NoError(t, compose.StartAt(ctx, 0))
		setupClients()
		requireCounts(t, "after a kill")
		assert.Equal(t, wantSydney, countWithin(t, "legacy", sydney))
	})
}
