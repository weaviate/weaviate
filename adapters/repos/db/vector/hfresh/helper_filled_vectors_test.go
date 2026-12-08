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

package hfresh

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// The vectors populateRandomSingleVectorIndex serves are read while they are
// filled: the fill adds one vector at a time to a running index, whose
// workers split and reassign next to it and read, through VectorForIDThunk,
// the vectors put so far. With enough vectors for a reassign during the fill
// (TestSearchByDistanceIsOneSearch fills 2 000) the race detector saw the fill
// write the map a worker was reading, in the unit job of the CI. Here a reader
// reads next to the fill, as a worker does: under the race detector it fails
// unless the two take turns.
func TestFilledVectorsAreReadWhileTheyAreFilled(t *testing.T) {
	const n = 20000
	ctx := context.Background()
	stored := newFilledVectors(n)
	logger, _ := test.NewNullLogger()
	stop := make(chan struct{})
	read := make(chan error, 1)
	enterrors.GoWrapper(func() {
		var err error
		for id := uint64(0); err == nil; id = (id + 1) % n {
			select {
			case <-stop:
				read <- nil
				return
			default:
			}
			_, err = stored.get(ctx, id)
		}
		read <- err
	}, logger)
	vec := []float32{1, 2, 3}
	for id := uint64(0); id < n; id++ {
		stored.put(id, vec)
	}
	close(stop)
	require.NoError(t, <-read)
	got, err := stored.get(ctx, n-1)
	require.NoError(t, err)
	require.Equal(t, vec, got)
	missing, err := stored.get(ctx, n)
	require.NoError(t, err, "an id that was not put has no vector, and no error")
	require.Nil(t, missing)
}
