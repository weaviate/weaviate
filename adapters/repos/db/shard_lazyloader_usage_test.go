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

package db

import (
	"testing"

	"github.com/stretchr/testify/require"

	shardusage "github.com/weaviate/weaviate/adapters/repos/db/shard_usage"
	"github.com/weaviate/weaviate/entities/models"
)

func exportedObjectCount(t *testing.T, f *unloadFixture, exact bool) int64 {
	t.Helper()
	configs := map[string]models.VectorConfig{}
	fingerprint, err := shardusage.VectorConfigsFingerprint(configs)
	require.NoError(t, err)
	usage, err := f.index.usageForShard(testCtx(), f.name, exact, configs, fingerprint)
	require.NoError(t, err)
	return usage.ObjectsCount
}

func TestUsageExportOfAnIdleUnloadedShardCountsWhatAReloadWould(t *testing.T) {
	tests := []struct {
		name        string
		multiTenant bool
		exact       bool
		flushed     bool
	}{
		{name: "single tenant, unflushed"},
		{name: "single tenant, unflushed, exact count", exact: true},
		{name: "multi tenant, unflushed", multiTenant: true},
		{name: "single tenant, flushed then more writes", flushed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdleDimensionsFixture(t, tt.multiTenant, true, false, legacyVectorClass(nil))
			want := int64(idleDimsObjects)
			if tt.flushed {
				putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(8)})
				require.NoError(t, f.lazy.currentShard().Store().FlushMemtables(testCtx()))
				want *= 2
			}
			putVectors(t, f, idleDimsObjects, objectVectors{legacy: filledVector(8)})
			for round := 0; round < 2; round++ {
				require.True(t, f.lazy.TryUnload(testCtx(), UnloadRequest{}))
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				require.False(t, f.lazy.isLoaded())
				forceLoad(t, f)
				require.Equal(t, want, exportedObjectCount(t, f, tt.exact))
				putVectors(t, f, 1, objectVectors{legacy: filledVector(8)})
				want++
			}
		})
	}
}
