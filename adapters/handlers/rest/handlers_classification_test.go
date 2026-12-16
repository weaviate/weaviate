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

package rest

import (
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/classifications"
	"github.com/weaviate/weaviate/deprecations"
)

func TestClassificationEndpointsAreGone(t *testing.T) {
	logger, _ := test.NewNullLogger()
	api := &operations.WeaviateAPI{}
	setupClassificationHandlers(api, nil, logger)
	want := deprecations.Err("classification").Error()

	post := api.ClassificationsClassificationsPostHandler.Handle(classifications.ClassificationsPostParams{}, nil)
	postGone, ok := post.(*classifications.ClassificationsPostGone)
	require.True(t, ok, "POST /v1/classifications must answer 410, got %T", post)
	require.Equal(t, want, postGone.Payload.Error[0].Message)

	get := api.ClassificationsClassificationsGetHandler.Handle(classifications.ClassificationsGetParams{ID: "c3b9c6a0-35c4-4e9e-9c8b-5b4f5c5f6a00"}, nil)
	getGone, ok := get.(*classifications.ClassificationsGetGone)
	require.True(t, ok, "GET /v1/classifications/{id} must answer 410, got %T", get)
	require.Equal(t, want, getGone.Payload.Error[0].Message)
}
