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
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkObserveObjectCount measures one object count tick over cold shards
// whose counts are already cached.
func BenchmarkObserveObjectCount(b *testing.B) {
	const shardCount = 1000

	index := newActivityTestIndex("Col1", true)
	index.Config.RootPath = b.TempDir()
	index.closeRequestedCtx, index.signalCloseRequested = context.WithCancelCause(context.Background())
	index.allShardsReady.Store(true)

	for i := range shardCount {
		name := fmt.Sprintf("tenant-%d", i)
		// A tick lists none of these folders. Listing one costs time and allocations per
		// entry, so each holds entries a real shard's folder has, in case a tick ever does.
		dir := shardPath(index.path(), name)
		for _, subDir := range []string{"lsm", "main.hnsw.commitlog.d"} {
			require.NoError(b, os.MkdirAll(filepath.Join(dir, subDir), 0o755))
		}
		for _, file := range []string{"version", "indexcount", "proplengths"} {
			require.NoError(b, os.WriteFile(filepath.Join(dir, file), nil, 0o644))
		}

		count := int64(1)
		index.shards.Store(name, &LazyLoadShard{unloadedCount: &count})
	}
	observer, _, _ := newObjectCountObserver(index)

	b.ReportAllocs()
	for b.Loop() {
		observer.observeObjectCount()
	}

	// Every shard holds one object, so a tick that skipped a shard falls short.
	require.EqualValues(b, shardCount, observer.previousObjectCounts[""])
}
