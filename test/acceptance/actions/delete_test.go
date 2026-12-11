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

// Acceptance tests for objects

import (
	"errors"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
)

func removingObjects(t *testing.T) {
	objectId := helper.AssertCreateObject(t, "TestObject", map[string]interface{}{})

	// Yes, it's created
	_ = helper.AssertGetObjectEventually(t, "TestObject", objectId)

	// Now perorm the the deletion
	delResp, err := helper.Client(t).Objects.ObjectsDelete(objects.NewObjectsDeleteParams().WithID(objectId), nil)
	helper.AssertRequestOk(t, delResp, err, nil)

	_ = helper.AssertGetObjectFailsEventually(t, "TestObject", objectId)

	// And verify that the object is gone
	getResp, err := helper.Client(t).Objects.ObjectsGet(objects.NewObjectsGetParams().WithID(objectId), nil)
	helper.AssertRequestFail(t, getResp, err, nil)
}

func TestDeleteMissingObjectUnreplicated(t *testing.T) {
	className := "DeleteMissingObjectUnreplicated"
	helper.DeleteClassObject(t, className)
	helper.AssertCreateObjectClass(t, &models.Class{
		Class:      className,
		Vectorizer: "none",
	})
	defer helper.DeleteClassObject(t, className)

	objectID := helper.AssertCreateObject(t, className, map[string]interface{}{})

	params := objects.NewObjectsClassDeleteParams().WithClassName(className).WithID(objectID)
	delResp, err := helper.Client(t).Objects.ObjectsClassDelete(params, nil)
	helper.AssertRequestOk(t, delResp, err, nil)

	for _, id := range []strfmt.UUID{
		objectID,
		"11110000-0000-0000-0000-000011110000",
	} {
		params := objects.NewObjectsClassDeleteParams().WithClassName(className).WithID(id)
		_, err := helper.Client(t).Objects.ObjectsClassDelete(params, nil)
		var notFound *objects.ObjectsClassDeleteNotFound
		require.True(t, errors.As(err, &notFound), "expected 404 deleting %s, got %v", id, err)
	}
}
