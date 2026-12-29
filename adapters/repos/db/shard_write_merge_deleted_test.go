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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/objects"
)

// A merge that finds the object deleted since the caller read it must report
// a dirty write of a deleted object, which the API maps to 404, instead of an
// error it maps to 500 (seen as "repo.merge code:500 ... object not found" in
// weaviate/weaviate#14418).
func TestShard_MergeIntoDeletedObjectIsDirtyWrite(t *testing.T) {
	ctx := testCtx()
	className := "MergeIntoDeletedObject"
	shd, _ := testShard(t, ctx, className)

	obj := testObject(className)
	require.NoError(t, shd.PutObject(ctx, obj))
	require.NoError(t, shd.DeleteObject(ctx, obj.ID(), time.Time{}))

	err := shd.MergeObject(ctx, objects.MergeDocument{
		Class:      className,
		ID:         obj.ID(),
		Vector:     []float32{1, 2, 3},
		UpdateTime: time.Now().UnixMilli(),
	})
	require.Error(t, err)
	require.True(t, errors.As(err, &objects.ErrDirtyWriteOfDeletedObject{}),
		"want a dirty write of a deleted object, got %v", err)
	require.ErrorIs(t, err, errObjectNotFound)
}
