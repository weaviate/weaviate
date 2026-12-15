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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
)

// The dropped-vector sweep of a named vector called "" must leave the legacy
// vector's state alone.
func TestEmptyTargetVectorName_SweepLeavesLegacyStateAlone(t *testing.T) {
	f := newEmptyNamedVectorFixture(t)

	dropped := *f.class
	dropped.VectorConfig = map[string]models.VectorConfig{
		"good": f.class.VectorConfig["good"],
		"":     f.droppedEmptyNamedVectorConfig(),
	}
	f.shard = reloadAfter(t, testCtx(), f.shard, f.class, func() {
		require.NoError(t, newVectorDropIndexHelper().ensureFilesAreRemovedForDroppedVectorIndexes(
			f.index.path(), f.shard.name, &dropped))
	})
	f.requireLegacyIntact(t)
}

// A schema marking a named vector called "" dropped must not make a load
// finish a drop of it: the record the load would delete is the legacy
// vector's.
func TestEmptyTargetVectorName_LoadLeavesLegacyStateAlone(t *testing.T) {
	f := newEmptyNamedVectorFixture(t)

	f.class.VectorConfig[""] = f.droppedEmptyNamedVectorConfig()
	f.shard = reload(t, testCtx(), f.shard, f.class)
	f.requireLegacyIntact(t)
}
