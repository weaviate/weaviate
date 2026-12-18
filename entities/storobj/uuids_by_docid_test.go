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

package storobj

import (
	"context"
	"errors"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUUIDsByDocID(t *testing.T) {
	bucket := genFakeBucket(t, 5)

	t.Run("resolves present ids and leaves missing ones empty", func(t *testing.T) {
		got, err := UUIDsByDocID(context.Background(), bucket, []uint64{3, 99, 0})
		require.NoError(t, err)
		assert.Equal(t, []strfmt.UUID{
			"73f2eb5f-5abf-447a-81ca-74b1dd100003",
			"",
			"73f2eb5f-5abf-447a-81ca-74b1dd100000",
		}, got)
	})

	t.Run("releases the view it acquired", func(t *testing.T) {
		views, released := bucket.views, bucket.released
		_, err := UUIDsByDocID(context.Background(), bucket, []uint64{1})
		require.NoError(t, err)
		assert.Equal(t, views+1, bucket.views)
		assert.Equal(t, released+1, bucket.released)
	})

	t.Run("empty input", func(t *testing.T) {
		got, err := UUIDsByDocID(context.Background(), bucket, nil)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("lookup error is returned", func(t *testing.T) {
		boom := errors.New("boom")
		failing := &fakeBucket{objects: map[uint64][]byte{}, lookupErr: boom}
		_, err := UUIDsByDocID(context.Background(), failing, []uint64{1})
		require.ErrorIs(t, err, boom)
	})

	t.Run("nil bucket", func(t *testing.T) {
		_, err := UUIDsByDocID(context.Background(), nil, []uint64{1})
		require.Error(t, err)
	})
}
