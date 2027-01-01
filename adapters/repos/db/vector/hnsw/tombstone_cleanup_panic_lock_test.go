//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package hnsw

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw/packedconn"
	"github.com/weaviate/weaviate/usecases/memwatch"
)

type panickingCommitLogger struct {
	NoopCommitLogger
	panicOnDeleteNode *atomic.Bool
}

func (c *panickingCommitLogger) DeleteNode(id uint64) error {
	if c.panicOnDeleteNode.Load() {
		panic("injected panic in delete node")
	}
	return nil
}

// TestCleanupTombstones_PanicReleasesResetLock: a panic during tombstone
// cleanup is recovered, so the process keeps running. If resetLock stays held
// the next cycle blocks forever, and so does the delete of the entrypoint,
// which holds deleteVsInsertLock while it waits and thereby blocks every
// insert into the index.
func TestCleanupTombstones_PanicReleasesResetLock(t *testing.T) {
	// test/run.sh turns panic recovery off, and recovery is what this test needs.
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false")

	var panicOnVectorForID, panicOnDeleteNode atomic.Bool

	tests := []struct {
		name  string
		armed *atomic.Bool
	}{
		{name: "panic while reassigning neighbors", armed: &panicOnVectorForID},
		{name: "panic while removing nodes", armed: &panicOnDeleteNode},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vectors := [][]float32{{0.1, 0.2}, {0.3, 0.4}, {0.5, 0.6}}
			index, err := New(Config{
				RootPath: "doesnt-matter-as-committlogger-is-mocked-out",
				ID:       "cleanup-panic-lock-test",
				MakeCommitLoggerThunk: func(...CommitlogOption) (CommitLogger, error) {
					return &panickingCommitLogger{panicOnDeleteNode: &panicOnDeleteNode}, nil
				},
				DistanceProvider: distancer.NewCosineDistanceProvider(),
				VectorForIDThunk: func(ctx context.Context, id uint64) ([]float32, error) {
					if panicOnVectorForID.Load() {
						panic("injected panic in vector for id")
					}
					return vectors[id], nil
				},
				GetViewThunk:                 GetViewThunk,
				TempVectorForIDWithViewThunk: TempVectorForIDWithViewThunk(vectors),
				AllocChecker:                 memwatch.NewDummyMonitor(),
			}, ent.UserConfig{
				MaxConnections:        30,
				EFConstruction:        128,
				EF:                    36,
				VectorCacheMaxObjects: 100000,
			}, cyclemanager.NewCallbackGroupNoop(), testinghelpers.NewDummyStore(t))
			require.Nil(t, err)
			t.Cleanup(func() { index.Drop(context.Background()) })

			// node 1 links to the tombstoned node 2, so cleanup has to
			// reassign node 1 and then remove node 2
			conns0, err := packedconn.NewWithElements([][]uint64{{1}})
			require.Nil(t, err)
			conns1, err := packedconn.NewWithElements([][]uint64{{0, 2}})
			require.Nil(t, err)
			conns2, err := packedconn.NewWithElements([][]uint64{{1}})
			require.Nil(t, err)
			index.Lock()
			index.entryPointID = 0
			index.currentMaximumLayer = 0
			index.nodes = []*vertex{
				vertexWithConnections(0, conns0),
				vertexWithConnections(0, conns1),
				vertexWithConnections(0, conns2),
			}
			index.Unlock()
			index.tombstoneLock.Lock()
			index.tombstones = map[uint64]struct{}{2: {}}
			index.tombstoneLock.Unlock()

			tt.armed.Store(true)
			err = index.CleanUpTombstonedNodes(func() bool { return false })
			tt.armed.Store(false)
			require.Error(t, err, "the injected panic must fail the cycle")

			require.True(t, index.resetLock.TryLock(),
				"resetLock must be free after a panicking cleanup")
			index.resetLock.Unlock()

			// the next cycle takes resetLock for writing
			require.Nil(t, index.CleanUpTombstonedNodes(func() bool { return false }))
		})
	}
}
