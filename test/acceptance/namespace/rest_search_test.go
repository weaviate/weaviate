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

package namespace

import (
	"errors"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/aggregate"
	"github.com/weaviate/weaviate/client/search"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/test/helper"
)

// TestNamespaces_RESTSearchAndAggregate pins that POST /v1/search/{collection}/bm25
// and POST /v1/aggregate/{collection} resolve a reference-path where filter in
// the caller's namespace. Both namespaces hold the same IDs with swapped series
// titles, so a filter resolved in the other namespace matches different movies.
func TestNamespaces_RESTSearchAndAggregate(t *testing.T) {
	t.Parallel()
	ns1, ns2, user1Key, user2Key := twoNamespaces(t)
	const (
		class  = "RestSearchMovies"
		series = "RestSearchSeries"
	)
	setupClassInBothNamespaces(t, ns1, ns2, series, user1Key, user2Key)
	for _, key := range []string{user1Key, user2Key} {
		helper.CreateClassAuth(t, &models.Class{
			Class: class,
			Properties: []*models.Property{
				{Name: "title", DataType: []string{"text"}},
				{Name: "partOf", DataType: []string{series}},
			},
		}, key)
	}
	t.Cleanup(func() {
		helper.DeleteClassAuth(t, ns1+":"+class, adminKey)
		helper.DeleteClassAuth(t, ns2+":"+class, adminKey)
	})

	trilogyInNs1ID := strfmt.UUID("dddddddd-4444-4444-4444-000000000003")
	trilogyInNs2ID := strfmt.UUID("dddddddd-4444-4444-4444-000000000004")
	seedTwo(t, series, trilogyInNs1ID, "Trilogy", "Anthology", user1Key, user2Key)
	seedTwo(t, series, trilogyInNs2ID, "Anthology", "Trilogy", user1Key, user2Key)

	matrixID := strfmt.UUID("dddddddd-4444-4444-4444-000000000001")
	reloadedID := strfmt.UUID("dddddddd-4444-4444-4444-000000000002")
	seedTwo(t, class, matrixID, "The Matrix", "The Matrix Resurrections", user1Key, user2Key)
	_, err := helper.CreateObjectWithResponseAuth(t, &models.Object{
		ID: reloadedID, Class: class, Properties: map[string]any{"title": "Matrix Reloaded"},
	}, user1Key)
	require.NoError(t, err)

	link := func(key string, movieID, seriesID strfmt.UUID) {
		t.Helper()
		_, err := helper.AddReferenceReturn(t,
			&models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/" + series + "/" + string(seriesID))},
			movieID, class, "partOf", "", helper.CreateAuth(key))
		require.NoError(t, err)
	}
	link(user1Key, matrixID, trilogyInNs1ID)
	link(user1Key, reloadedID, trilogyInNs2ID)
	link(user2Key, matrixID, trilogyInNs2ID)

	where := &models.WhereFilter{
		Operator:  models.WhereFilterOperatorEqual,
		Path:      []string{"partOf", series, "title"},
		ValueText: new("trilogy"),
	}

	cases := []struct {
		name       string
		key        string
		wantTitles map[strfmt.UUID]string
	}{
		{
			name:       "ns1 user",
			key:        user1Key,
			wantTitles: map[strfmt.UUID]string{matrixID: "The Matrix"},
		},
		{
			name:       "ns2 user",
			key:        user2Key,
			wantTitles: map[strfmt.UUID]string{matrixID: "The Matrix Resurrections"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name+" bm25", func(t *testing.T) {
			res, err := helper.Client(t).Search.SearchBm25(
				search.NewSearchBm25Params().WithCollection(class).WithBody(&models.SearchBm25Request{
					SearchCommon: models.SearchCommon{Where: where},
					Query:        new("matrix"),
				}),
				helper.CreateAuth(tc.key),
			)
			require.NoError(t, err)

			got := map[strfmt.UUID]string{}
			for _, hit := range res.Payload.Results {
				require.NotNil(t, hit.ID)
				got[*hit.ID], _ = hit.Properties["title"].(string)
			}
			assert.Equal(t, tc.wantTitles, got)
		})

		t.Run(tc.name+" aggregate", func(t *testing.T) {
			res, err := helper.Client(t).Aggregate.Aggregate(
				aggregate.NewAggregateParams().WithCollection(class).WithBody(&models.AggregateRequest{
					Where:         where,
					ReturnMetrics: []string{"count"},
				}),
				helper.CreateAuth(tc.key),
			)
			require.NoError(t, err)
			require.NotNil(t, res.Payload.Count)
			assert.Equal(t, int64(len(tc.wantTitles)), *res.Payload.Count)
		})
	}
}

// TestNamespaces_NearObjectWithForeignID pins that near-object looks up its
// source object in the caller's namespace only. ns1's search on an id only ns2
// holds fails on every surface. Its own id anchors a search that matches its one
// object and not ns2's object at the same vector.
func TestNamespaces_NearObjectWithForeignID(t *testing.T) {
	t.Parallel()
	ns1, ns2, user1Key, user2Key := twoNamespaces(t)
	const class = "NearObjectMovies"
	for _, key := range []string{user1Key, user2Key} {
		helper.CreateClassAuth(t, &models.Class{
			Class:      class,
			Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
			VectorConfig: map[string]models.VectorConfig{"vec": {
				Vectorizer:      map[string]any{"none": map[string]any{}},
				VectorIndexType: "hnsw",
			}},
		}, key)
	}
	t.Cleanup(func() {
		helper.DeleteClassAuth(t, ns1+":"+class, adminKey)
		helper.DeleteClassAuth(t, ns2+":"+class, adminKey)
	})

	ownID := strfmt.UUID("eeeeeeee-5555-5555-5555-000000000001")
	foreignID := strfmt.UUID("eeeeeeee-5555-5555-5555-000000000002")
	for _, o := range []struct {
		id  strfmt.UUID
		key string
	}{{id: ownID, key: user1Key}, {id: foreignID, key: user2Key}} {
		_, err := helper.CreateObjectWithResponseAuth(t, &models.Object{
			ID: o.id, Class: class, Properties: map[string]any{"title": "Matrix"},
			Vectors: models.Vectors{"vec": []float32{1, 0, 0}},
		}, o.key)
		require.NoError(t, err)
	}

	grpcClient, conn := newGrpcClient(t)
	defer conn.Close()
	objectLimit := uint32(10)

	surfaces := []struct {
		name string
		// count runs ns1's near-object search on id and returns how many objects match.
		count func(t *testing.T, id strfmt.UUID) (int, error)
	}{
		{name: "REST near-object", count: func(t *testing.T, id strfmt.UUID) (int, error) {
			res, err := helper.Client(t).Search.SearchNearObject(
				search.NewSearchNearObjectParams().WithCollection(class).
					WithBody(&models.SearchNearObjectRequest{ID: &id}),
				helper.CreateAuth(user1Key))
			// The client's error text omits the payload, which carries the reason.
			var badReq *search.SearchNearObjectBadRequest
			if errors.As(err, &badReq) && len(badReq.Payload.Error) > 0 {
				return 0, errors.New(badReq.Payload.Error[0].Message)
			}
			if err != nil {
				return 0, err
			}
			return len(res.Payload.Results), nil
		}},
		{name: "gRPC search", count: func(t *testing.T, id strfmt.UUID) (int, error) {
			req := searchReq(class, 10)
			req.NearObject = &pb.NearObject{Id: id.String()}
			resp, err := grpcClient.Search(authCtx(user1Key), req)
			if err != nil {
				return 0, err
			}
			return len(resp.Results), nil
		}},
		{name: "gRPC aggregate", count: func(t *testing.T, id strfmt.UUID) (int, error) {
			resp, err := grpcClient.Aggregate(authCtx(user1Key), &pb.AggregateRequest{
				Collection:   class,
				ObjectsCount: true,
				ObjectLimit:  &objectLimit,
				Search:       &pb.AggregateRequest_NearObject{NearObject: &pb.NearObject{Id: id.String()}},
			})
			if err != nil {
				return 0, err
			}
			return int(resp.GetSingleResult().GetObjectsCount()), nil
		}},
	}
	for _, s := range surfaces {
		t.Run(s.name+" on its own id", func(t *testing.T) {
			hits, err := s.count(t, ownID)
			require.NoError(t, err)
			assert.Equal(t, 1, hits)
		})
		t.Run(s.name+" on a foreign id", func(t *testing.T) {
			_, err := s.count(t, foreignID)
			require.ErrorContains(t, err, "search-object with id "+foreignID.String()+" not found")
		})
	}
}
