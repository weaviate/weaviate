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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vectormanifest"
)

// waitForWaitingChange waits until a change to the shard's vector indexes
// waits for the guard that l's caller holds for reading.
func waitForWaitingChange(t *testing.T, l *vectorIndexLifecycle) {
	t.Helper()
	require.Eventually(t, func() bool {
		if l.guard.TryRLock() {
			l.guard.RUnlock()
			return false
		}
		return true
	}, 10*time.Second, time.Millisecond)
}

// A rebuild begins only once no snapshot holds the shard, and a second
// rebuild of the same vector is refused while the first one runs.
func TestVectorIndexLifecycle_OneRebuildPerVector(t *testing.T) {
	ctx := testCtx()
	shard, _, _ := rebuildTestShard(t, ctx)
	l := shard.vectorLifecycle
	r := vectormanifest.Rebuild{TaskID: "task-1", TaskVersion: 1, CandidateID: testCandidateID, Config: flatRebuildConfig()}

	l.guard.RLock() // as a snapshot does
	done := make(chan error, 1)
	go func() { done <- l.Rebuild(ctx, "foo", r) }()
	waitForWaitingChange(t, l)
	requireNoTasks(t, shard)

	require.ErrorContains(t, l.Rebuild(ctx, "foo", r), `vector "foo" is already being rebuilt`)

	l.guard.RUnlock()
	require.NoError(t, <-done)
	assert.EqualValues(t, common.IndexTypeFlat, fooIndexType(t, shard))
	requireNoTasks(t, shard)
	l.mu.Lock()
	assert.Empty(t, l.rebuilds)
	l.mu.Unlock()
}
