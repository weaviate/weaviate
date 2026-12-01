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

package test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/test/helper"
)

func featureProjectionRejected(t *testing.T) {
	listParams := objects.NewObjectsListParams().WithInclude(ptString("featureProjection"))
	_, err := helper.Client(t).Objects.ObjectsList(listParams, nil)
	var badRequest *objects.ObjectsListBadRequest
	require.ErrorAs(t, err, &badRequest)
	require.NotEmpty(t, badRequest.Payload.Error)
	assert.Contains(t, badRequest.Payload.Error[0].Message, "featureProjection")
}

func ptString(in string) *string {
	return &in
}
