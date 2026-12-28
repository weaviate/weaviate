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

package replica_test

import (
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/usecases/replica"
)

// TestFinderClientReadsCarryTheClassVersion checks every finder read sends the
// class version as it is at the time of the read, and 0 without a version source.
func TestFinderClientReadsCarryTheClassVersion(t *testing.T) {
	id := strfmt.UUID("8d4f2c1a-3b5e-4f6a-9c7d-1e2f3a4b5c6d")
	logger, _ := test.NewNullLogger()
	ctx := t.Context()

	for _, tc := range []struct {
		name         string
		classVersion func() uint64
		want         uint64
	}{
		{name: "with a class version", classVersion: func() uint64 { return 7 }, want: 7},
		{name: "without a class version source", want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc := replica.NewMockRClient(t)
			rc.EXPECT().FetchObject(mock.Anything, "A", "C1", "S1", id, mock.Anything, mock.Anything, 0, tc.want).
				Return(replica.Replica{ID: id}, nil).Once()
			rc.EXPECT().FetchObjects(mock.Anything, "A", "C1", "S1", []strfmt.UUID{id}, tc.want).
				Return([]replica.Replica{{ID: id}}, nil).Once()
			rc.EXPECT().DigestObjects(mock.Anything, "A", "C1", "S1", []strfmt.UUID{id}, 0, tc.want).
				Return([]types.RepairResponse{{ID: id.String()}}, nil).Once()
			rc.EXPECT().DigestObjectsInRange(mock.Anything, "A", "C1", "S1", id, id, 10, tc.want).
				Return(nil, nil).Once()
			fc := replica.NewFinderClient(rc, tc.classVersion, logger)

			_, err := fc.FullRead(ctx, "A", "C1", "S1", id, nil, additional.Properties{}, 0)
			require.NoError(t, err)
			_, err = fc.FullReads(ctx, "A", "C1", "S1", []strfmt.UUID{id})
			require.NoError(t, err)
			_, err = fc.DigestReads(ctx, "A", "C1", "S1", []strfmt.UUID{id}, 0)
			require.NoError(t, err)
			_, err = fc.DigestObjectsInRange(ctx, "A", "C1", "S1", id, id, 10)
			require.NoError(t, err)
		})
	}
}
