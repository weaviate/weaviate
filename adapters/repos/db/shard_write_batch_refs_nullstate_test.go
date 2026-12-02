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
	"math/rand"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
)

func TestShardBatchReferencesMaintainRefNullAndLength(t *testing.T) {
	ctx := testCtx()
	s := newDocIDRaceShard(t, ctx, true)

	id := strfmt.UUID(uuid.NewString())
	require.NoError(t, docIDRacePut(ctx, s, rand.New(rand.NewSource(1)), id, ""))
	require.NoError(t, docIDRaceAddRef(ctx, s, id))

	live := docIDRaceLiveObjects(t, s)
	require.Len(t, live, 1)
	require.Equal(t, 1, live[0].refs)
	meta := docIDRaceExpectedMeta(t, live)

	docIDRaceAssertTerms(t, meta.refCount,
		docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameMetaCountLSM("ref")), "ref count")
	docIDRaceAssertTerms(t, meta.nullRef,
		docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameNullLSM("ref")), "ref null state")
	docIDRaceAssertTerms(t, meta.lengthRef,
		docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameLengthLSM("ref")), "ref length")
}
