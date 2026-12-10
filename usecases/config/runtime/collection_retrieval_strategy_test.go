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

package runtime

import (
	"os"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func TestCollectionRetrievalStrategyFromEnv(t *testing.T) {
	tests := []struct {
		name     string
		env      *string
		expected CollectionRetrievalStrategy
		warns    bool
	}{
		{name: "unset", env: nil, expected: LeaderOnly},
		{name: "LeaderOnly", env: ptr("LeaderOnly"), expected: LeaderOnly},
		{name: "LocalOnly", env: ptr("LocalOnly"), expected: LocalOnly},
		{name: "LeaderOnMismatch", env: ptr("LeaderOnMismatch"), expected: LeaderOnMismatch},
		{name: "empty", env: ptr(""), expected: LeaderOnly, warns: true},
		{name: "wrong case", env: ptr("localonly"), expected: LeaderOnly, warns: true},
		{name: "unknown", env: ptr("Nope"), expected: LeaderOnly, warns: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(CollectionRetrievalStrategyEnvVariable, "")
			if tt.env == nil {
				require.NoError(t, os.Unsetenv(CollectionRetrievalStrategyEnvVariable))
			} else {
				t.Setenv(CollectionRetrievalStrategyEnvVariable, *tt.env)
			}
			logger, hook := test.NewNullLogger()

			require.Equal(t, tt.expected, CollectionRetrievalStrategyFromEnv(logger))

			if tt.warns {
				require.Len(t, hook.AllEntries(), 1)
				require.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
			} else {
				require.Empty(t, hook.AllEntries())
			}
		})
	}
}

func ptr(s string) *string { return &s }
