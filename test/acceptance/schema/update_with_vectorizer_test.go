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

	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/books"
)

func Test_UpdateClassWithText2VecOpenAI(t *testing.T) {
	defaultCluster.Use(t)

	t.Run("update description of legacy vectorizer class", func(t *testing.T) {
		cls := books.ClassOpenAIWithOptions()
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		// The update reads the local schema, which lags the create on a follower.
		helper.WaitForClassLocal(t, cls.Class, "")
		cls.Description = "updated description"
		helper.UpdateClass(t, cls)
	})

	t.Run("update description of named vectors class", func(t *testing.T) {
		cls := books.ClassNamedOpenAIWithOptions()
		// Not the first subtest's name: a follower may still hold that class.
		cls.Class = "BooksNamedVectors"
		helper.CreateClass(t, cls)
		defer helper.DeleteClass(t, cls.Class)

		helper.WaitForClassLocal(t, cls.Class, "")
		cls.Description = "updated description"
		helper.UpdateClass(t, cls)
	})
}
