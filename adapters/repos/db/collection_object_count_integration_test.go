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
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/shardmeta"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

const countClassName = "CollectionCount"

// countHarness is node1 with lazy shard loading and one multi-tenant class. Its
// schema reader serves the sharding state held in state, which a test may
// replace. When wait is set, the schema reader's WaitForUpdate calls it.
type countHarness struct {
	root     string
	opts     []func(*Config)
	state    atomic.Pointer[sharding.State]
	wait     atomic.Pointer[func(ctx context.Context, version uint64) error]
	logger   *logrus.Logger
	logs     *test.Hook
	repo     *DB
	migrator *Migrator
	idx      *Index
}

// countState places each tenant on the nodes given, all HOT.
func countState(tenants map[string][]string) *sharding.State {
	state := &sharding.State{Physical: map[string]sharding.Physical{}, PartitioningEnabled: true}
	for name, nodes := range tenants {
		state.Physical[name] = sharding.Physical{Name: name, BelongsToNodes: nodes, Status: models.TenantActivityStatusHOT}
	}
	state.SetLocalName("node1")
	return state
}

func countClass() *models.Class {
	return &models.Class{
		Class:               countClassName,
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
		MultiTenancyConfig:  &models.MultiTenancyConfig{Enabled: true},
	}
}

// newCountHarness starts the harness. Each opt edits the DB config before the DB opens.
func newCountHarness(t *testing.T, tenants map[string][]string, opts ...func(*Config)) *countHarness {
	t.Helper()
	h := &countHarness{root: t.TempDir(), opts: opts}
	h.state.Store(countState(tenants))
	h.open(t)
	return h
}

// open starts a repo at h.root, which builds the class's index.
func (h *countHarness) open(t *testing.T) {
	t.Helper()
	repo := h.newRepo(t)
	require.NoError(t, repo.init(testCtx()))
	repo.startupComplete.Store(true)
	t.Cleanup(func() {
		if h.repo == repo {
			require.NoError(t, repo.Shutdown(context.Background()))
		}
	})
	h.repo, h.migrator = repo, NewMigrator(repo, h.logger, "node1")
	h.idx = repo.GetIndex(testCtx(), countClassName)
	require.NotNil(t, h.idx)
}

// newRepo builds a repo at h.root that has not built its indexes yet.
func (h *countHarness) newRepo(t *testing.T) *DB {
	t.Helper()
	logger, hook := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	h.logger, h.logs = logger, hook

	metricsCopy := *monitoring.GetMetrics()
	metricsCopy.Registerer = monitoring.NoopRegisterer

	schemaReader := local.NewMockSchemaReader(t)
	schemaReader.EXPECT().Shards(mock.Anything).RunAndReturn(func(string) ([]string, error) {
		return h.state.Load().AllPhysicalShards(), nil
	}).Maybe()
	schemaReader.EXPECT().LocalActiveShardsCount(mock.Anything).RunAndReturn(func(string) (int, error) {
		return len(h.state.Load().Physical), nil
	}).Maybe()
	schemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(className string, _ bool, readFunc func(*models.Class, *sharding.State) error) error {
			return readFunc(&models.Class{Class: className}, h.state.Load())
		}).Maybe()
	schemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{}).Maybe()
	schemaReader.EXPECT().ReadOnlyVersionedClass(mock.Anything).Return(versioned.Class{}).Maybe()
	schemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{"node1"}, nil).Maybe()
	schemaReader.EXPECT().WaitForUpdate(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, version uint64) error {
		if wait := h.wait.Load(); wait != nil {
			return (*wait)(ctx, version)
		}
		return nil
	}).Maybe()
	fsm := replicationTypes.NewMockReplicationFSMReader(t)
	fsm.EXPECT().FilterOneShardReplicasRead(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	fsm.EXPECT().FilterOneShardReplicasWrite(mock.Anything, mock.Anything, mock.Anything).Return([]string{"node1"}).Maybe()
	fsm.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	fsm.EXPECT().HasActiveSourceReplicationForShard(mock.Anything, mock.Anything, mock.Anything).Return(false).Maybe()
	fsm.EXPECT().HasActiveTargetReplicationForShard(mock.Anything, mock.Anything, mock.Anything).Return(false).Maybe()
	nodes := cluster.NewMockNodeSelector(t)
	nodes.EXPECT().LocalName().Return("node1").Maybe()
	nodes.EXPECT().NodeHostname(mock.Anything).Return("node1", true).Maybe()

	cfg := Config{
		RootPath:                      h.root,
		QueryMaximumResults:           10000,
		MaxImportGoroutinesFactor:     1,
		EnableLazyLoadShards:          boolPtr(true),
		LazyLoadShardWarmupMinObjects: -1,
		MemtablesFlushDirtyAfter:      int(time.Hour.Seconds()),
	}
	for _, opt := range h.opts {
		opt(&cfg)
	}
	repo, err := New(logger, "node1", cfg, &FakeRemoteClient{}, nodes, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, &metricsCopy,
		memwatch.NewDummyMonitor(), nodes, schemaReader, fsm, nil)
	require.NoError(t, err)
	repo.SetSchemaGetter(&fakeSchemaGetter{
		schema:     schema.Schema{Objects: &models.Schema{Classes: []*models.Class{countClass()}}},
		shardState: h.state.Load(),
	})
	installNoLiveReindexLookup(repo)
	return repo
}

func (h *countHarness) restart(t *testing.T) {
	t.Helper()
	require.NoError(t, h.repo.Shutdown(context.Background()))
	h.open(t)
}

// write puts n objects into tenant, which loads it. With flush set, the loaded
// shard's async count includes the new objects.
func (h *countHarness) write(t *testing.T, tenant string, n int, flush bool) {
	t.Helper()
	shard, release, err := h.idx.GetShard(testCtx(), tenant)
	require.NoError(t, err)
	defer release()
	for range n {
		require.NoError(t, shard.PutObject(testCtx(), testObject(countClassName)))
	}
	if flush {
		require.NoError(t, shard.Store().FlushMemtables(testCtx()))
	}
}

func (h *countHarness) lazy(t *testing.T, tenant string) *LazyLoadShard {
	t.Helper()
	lazy, ok := h.idx.shards.Load(tenant).(*LazyLoadShard)
	require.True(t, ok, "tenant %q should be a lazy shard", tenant)
	return lazy
}

func (h *countHarness) unload(t *testing.T, tenant string) {
	t.Helper()
	require.NoError(t, h.lazy(t, tenant).Shutdown(testCtx()))
}

func (h *countHarness) setStatus(t *testing.T, status string, tenants ...string) {
	t.Helper()
	updates := make([]*schemaUC.UpdateTenantPayload, 0, len(tenants))
	for _, name := range tenants {
		updates = append(updates, &schemaUC.UpdateTenantPayload{Name: name, Status: status})
	}
	require.NoError(t, h.migrator.UpdateTenants(testCtx(), countClass(), updates, false))
}

func (h *countHarness) count(t *testing.T, answering ...string) int64 {
	t.Helper()
	if len(answering) == 0 {
		answering = []string{"node1"}
	}
	count, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, answering, 0)
	require.NoError(t, err)
	return count
}

// requireEventualCount polls until node1 alone counts want, because the gather runs in the background.
func (h *countHarness) requireEventualCount(t *testing.T, want int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		count, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, []string{"node1"}, 0)
		return err == nil && count == want
	}, 10*time.Second, 20*time.Millisecond)
}

// countWithoutGather returns what LocalCollectionObjectCount sums for node1
// alone and the shards it would gather, without starting the gather.
func (h *countHarness) countWithoutGather(t *testing.T) (int64, []string) {
	t.Helper()
	owned, err := h.idx.ownedShards("node1", []string{"node1"})
	require.NoError(t, err)
	sum, missing, err := h.repo.localObjectCount(h.idx, owned)
	require.NoError(t, err)
	return sum, missing
}

func (h *countHarness) stored(t *testing.T, tenant string) (count int64, ok bool) {
	t.Helper()
	require.NoError(t, h.idx.objectCounts.view(func(lookup func(string) (int64, bool)) {
		count, ok = lookup(tenant)
	}))
	return count, ok
}

// countReturning runs count for node1 and fails the test if the call does not
// return within 5 seconds.
func (h *countHarness) countReturning(t *testing.T) int64 {
	t.Helper()
	type result struct {
		count int64
		err   error
	}
	done := make(chan result, 1)
	enterrors.GoWrapper(func() {
		count, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, []string{"node1"}, 0)
		done <- result{count, err}
	}, h.idx.logger)
	select {
	case got := <-done:
		require.NoError(t, got.err)
		return got.count
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the request did not return")
		return 0
	}
}

func (h *countHarness) requireGatherDone(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return !h.idx.gatheringObjectCounts.Load() }, 5*time.Second, 10*time.Millisecond)
}

func requireClosedWithin(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		require.FailNow(t, msg)
	}
}

func (h *countHarness) logged(msg string) bool {
	for _, entry := range h.logs.AllEntries() {
		if strings.Contains(entry.Message, msg) {
			return true
		}
	}
	return false
}

func TestLocalCollectionObjectCount(t *testing.T) {
	node1 := []string{"node1"}

	t.Run("Loaded shards", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1})
		require.FileExists(t, filepath.Join(h.idx.path(), objectCountsFileName), "the index start creates the store file")
		// Every commit writes the meta page, which bbolt counts as a write.
		writes := func() int64 {
			stats := h.idx.objectCounts.db.Stats()
			return stats.TxStats.GetWrite()
		}
		// delete reaches its key check only once the bucket exists.
		require.NoError(t, h.idx.objectCounts.put("other", 1))
		require.NoError(t, h.idx.objectCounts.delete("other"))
		before := writes()
		require.False(t, h.lazy(t, "t0").isLoaded())
		require.False(t, h.lazy(t, "t1").isLoaded())
		h.write(t, "t0", 3, true)
		h.write(t, "t1", 2, true)
		require.True(t, h.lazy(t, "t0").isLoaded())
		require.True(t, h.lazy(t, "t1").isLoaded())
		require.Equal(t, before, writes(), "a load with no stored count commits nothing to the store")

		sum, missing := h.countWithoutGather(t)
		require.EqualValues(t, 5, sum)
		require.Empty(t, missing)
	})

	t.Run("Not stored yet", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1, "t2": node1, "t3": node1})
		h.write(t, "t0", 3, true)
		h.unload(t, "t0")
		h.write(t, "t1", 2, true)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t1", "t2")
		// Mimic shards from before the count store existed: t0 unloaded but in the shard map, t1 inactive.
		// t2 (inactive) and t3 (in the map) were never loaded and have no directory.
		require.NoError(t, h.idx.objectCounts.delete("t0"))
		require.NoError(t, h.idx.objectCounts.delete("t1"))

		require.Zero(t, h.count(t))
		h.requireEventualCount(t, 5)
		for _, tenant := range []string{"t2", "t3"} {
			count, ok := h.stored(t, tenant)
			require.True(t, ok, "a tenant without a directory stores 0")
			require.Zero(t, count)
		}
		h.requireGatherDone(t)
		_, missing := h.countWithoutGather(t)
		require.Empty(t, missing)
	})

	t.Run("Deactivation captures unflushed writes", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 4, false)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t0")

		sum, missing := h.countWithoutGather(t)
		require.EqualValues(t, 4, sum)
		require.Empty(t, missing)
	})

	t.Run("Request does not wait for its gather", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 3, true)
		h.unload(t, "t0")
		require.NoError(t, h.idx.objectCounts.delete("t0"))

		// The gather takes this lock for reading before it reads t0.
		h.idx.shardCreateLocks.Lock("t0")
		locked := true
		defer func() {
			if locked {
				h.idx.shardCreateLocks.Unlock("t0")
			}
		}()
		require.Zero(t, h.countReturning(t))
		require.True(t, h.idx.gatheringObjectCounts.Load(), "the gather waits on the lock")
		locked = false
		h.idx.shardCreateLocks.Unlock("t0")

		h.requireGatherDone(t)
		count, ok := h.stored(t, "t0")
		require.True(t, ok)
		require.EqualValues(t, 3, count)
	})

	t.Run("Gather keeps a stored count", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 3, true)
		// Left unflushed. The deactivation's flush writes a new segment, and a disk read does not count it.
		h.write(t, "t0", 2, false)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t0")

		h.idx.gatherObjectCounts([]string{"t0"})
		h.requireGatherDone(t)
		count, ok := h.stored(t, "t0")
		require.True(t, ok)
		require.EqualValues(t, 5, count, "the gather must not replace the count the teardown stored")

		// Without a stored count the same gather stores what the disk read gives.
		require.NoError(t, h.idx.objectCounts.delete("t0"))
		h.idx.gatherObjectCounts([]string{"t0"})
		h.requireGatherDone(t)
		count, ok = h.stored(t, "t0")
		require.True(t, ok)
		require.EqualValues(t, 3, count)
	})

	t.Run("Counts survive a restart", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1})
		h.write(t, "t0", 3, true)
		h.unload(t, "t0")
		h.write(t, "t1", 2, true)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t1")
		require.NoError(t, h.idx.objectCounts.delete("t0"))
		require.NoError(t, h.idx.objectCounts.delete("t1"))
		h.requireEventualCount(t, 5)

		h.restart(t)

		sum, missing := h.countWithoutGather(t)
		require.EqualValues(t, 5, sum)
		require.Empty(t, missing)
	})

	t.Run("Reactivated tenant", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 2, true)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
		h.setStatus(t, models.TenantActivityStatusHOT, "t0")
		_, ok := h.stored(t, "t0")
		require.True(t, ok, "the count holds while the reactivated tenant is cold")

		h.write(t, "t0", 3, false)
		_, ok = h.stored(t, "t0")
		require.False(t, ok, "a loaded shard has no stored count")

		h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
		count, ok := h.stored(t, "t0")
		require.True(t, ok)
		require.EqualValues(t, 5, count)
	})

	t.Run("Copy rename", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 2, true)
		h.unload(t, "t0")
		_, ok := h.stored(t, "t0")
		require.True(t, ok)

		h.lazy(t, "t0").clearLoadBlock()

		_, ok = h.stored(t, "t0")
		require.False(t, ok)
	})

	t.Run("Dropped tenant", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1})
		h.write(t, "t0", 2, true)
		h.write(t, "t1", 3, true)
		h.setStatus(t, models.TenantActivityStatusCOLD, "t0", "t1")

		require.NoError(t, h.migrator.DeleteTenants(testCtx(), countClassName, []*models.Tenant{{Name: "t0"}}))
		h.state.Store(countState(map[string][]string{"t1": node1}))

		_, ok := h.stored(t, "t0")
		require.False(t, ok)
		sum, missing := h.countWithoutGather(t)
		require.EqualValues(t, 3, sum)
		require.Empty(t, missing)
	})

	t.Run("Owner selection", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": {"node1", "node2"}, "t1": {"node2", "node1"}})
		h.write(t, "t0", 2, true)
		h.write(t, "t1", 3, true)

		require.EqualValues(t, 2, h.count(t, "node1", "node2"), "node2 counts t1")
		require.EqualValues(t, 5, h.count(t, "node1"), "node1 counts t1 while node2 does not answer")
	})

	t.Run("Waits for class version", func(t *testing.T) {
		const version = 7
		answering := []string{"node1", "node2"}
		h := newCountHarness(t, map[string][]string{"t0": {"node2", "node1"}})
		h.write(t, "t0", 2, true)

		t.Run("version applies", func(t *testing.T) {
			entered, applied := make(chan struct{}), make(chan struct{})
			wait := func(ctx context.Context, v uint64) error {
				if v != version {
					return nil
				}
				close(entered)
				select {
				case <-applied:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			h.wait.Store(&wait)
			t.Cleanup(func() { h.wait.Store(nil) })

			type result struct {
				count int64
				err   error
			}
			done := make(chan result, 1)
			enterrors.GoWrapper(func() {
				count, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, answering, version)
				done <- result{count, err}
			}, h.idx.logger)

			requireClosedWithin(t, entered, "the call should wait for the class version")
			// Apply the replica change that version 7 carries: node1 becomes t0's first replica.
			h.state.Store(countState(map[string][]string{"t0": {"node1", "node2"}}))
			close(applied)

			got := <-done
			require.NoError(t, got.err)
			require.EqualValues(t, 2, got.count)
		})

		t.Run("context expires first", func(t *testing.T) {
			wait := func(ctx context.Context, _ uint64) error {
				<-ctx.Done()
				return ctx.Err()
			}
			h.wait.Store(&wait)
			t.Cleanup(func() { h.wait.Store(nil) })

			ctx, cancel := context.WithTimeout(testCtx(), 50*time.Millisecond)
			defer cancel()
			_, err := h.repo.LocalCollectionObjectCount(ctx, countClassName, answering, version)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	})

	t.Run("Load survives a failing store", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			breakStore func(t *testing.T, h *countHarness)
			check      func(t *testing.T, h *countHarness)
		}{
			{
				name: "closed",
				breakStore: func(t *testing.T, h *countHarness) {
					require.NoError(t, h.idx.objectCounts.close())
				},
				check: func(t *testing.T, h *countHarness) {
					_, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, []string{"node1"}, 0)
					require.ErrorIs(t, err, errObjectCountsClosed, "a closed store fails the reply")
					require.NotPanics(t, func() {
						require.ErrorIs(t, h.idx.objectCounts.put("t0", 1), errObjectCountsClosed)
					})
					require.Zero(t, openDescriptorCount(t, filepath.Join(h.idx.path(), objectCountsFileName)),
						"the store must not reopen")
				},
			},
			{
				name: "cannot open",
				breakStore: func(t *testing.T, h *countHarness) {
					require.NoError(t, h.repo.Shutdown(context.Background()))
					path := filepath.Join(h.idx.path(), objectCountsFileName)
					require.NoError(t, os.Remove(path))
					require.NoError(t, os.Mkdir(path, os.ModePerm))
					h.open(t)
				},
				check: func(t *testing.T, h *countHarness) {
					h.write(t, "t1", 3, false)
					require.EqualValues(t, 3, h.count(t), "loaded t1 still counts, cold t0 adds 0, the request does not fail")
					require.ErrorContains(t, h.idx.objectCounts.put("t0", 1), "open object count store")
					var opens []*logrus.Entry
					for _, entry := range h.logs.AllEntries() {
						if entry.Data["action"] == "open_object_counts" {
							opens = append(opens, entry)
						}
					}
					require.Len(t, opens, 1, "the index start logs the failed open once")
					require.Equal(t, logrus.WarnLevel, opens[0].Level)
					require.Contains(t, opens[0].Message, objectCountsFileName, "the error is in the message")
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1})
				tc.breakStore(t, h)

				h.write(t, "t0", 2, true)
				require.True(t, h.lazy(t, "t0").isLoaded())
				require.True(t, h.logged("delete stored object count"), "the load's delete only logs")
				h.unload(t, "t0")
				require.True(t, h.logged("store object count"), "the teardown's put only logs")
				tc.check(t, h)
			})
		}
	})

	t.Run("Failed init cleans up", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		require.NoError(t, h.idx.objectCounts.put("t0", 9))
		// A directory at the metadata DB path makes NewShard fail before it sets the store.
		require.NoError(t, os.MkdirAll(filepath.Join(shardPath(h.idx.path(), "t0"), shardmeta.FileName), os.ModePerm))

		require.NotPanics(t, func() {
			_, _, err := h.lazy(t, "t0").loadIfCold(testCtx())
			require.Error(t, err)
		})
		count, ok := h.stored(t, "t0")
		require.True(t, ok, "a failed load keeps the stored count")
		require.EqualValues(t, 9, count, "the failed load's cleanup stores no count")
	})

	t.Run("Failed index start releases the store", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1}, func(cfg *Config) { cfg.EnableLazyLoadShards = boolPtr(false) })
		h.write(t, "t0", 1, true)
		require.NoError(t, h.repo.Shutdown(context.Background()))
		h.repo = nil
		// A directory at t0's metadata DB path makes the eager load of t0 fail, so NewIndex fails.
		meta := filepath.Join(shardPath(h.idx.path(), "t0"), shardmeta.FileName)
		require.NoError(t, os.Remove(meta))
		require.NoError(t, os.Mkdir(meta, os.ModePerm))

		repo := h.newRepo(t)
		t.Cleanup(func() { require.NoError(t, repo.Shutdown(context.Background())) })
		require.Error(t, repo.init(testCtx()))
		require.Zero(t, openDescriptorCount(t, filepath.Join(h.idx.path(), objectCountsFileName)),
			"an index that NewIndex did not return must not hold the store open")
	})

	t.Run("Single count on idle unload", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1})
		h.write(t, "t0", 2, false)

		require.True(t, h.lazy(t, "t0").TryUnload(testCtx(), UnloadRequest{}))
		stored, ok := h.stored(t, "t0")
		require.True(t, ok)
		require.EqualValues(t, 2, stored)
		require.Equal(t, stored, h.lazy(t, "t0").coldCount.Load(), "the cold count and the stored count are one read")

		// Counting a shard with no objects bucket logs one failure per count.
		// So the number of failure logs is the number of counts the unload made.
		h.write(t, "t1", 1, false)
		lazy := h.lazy(t, "t1")
		require.NoError(t, lazy.currentShard().Store().ShutdownBucket(testCtx(), helpers.ObjectsBucketLSM))
		h.logs.Reset()

		require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
		failed := 0
		for _, entry := range h.logs.AllEntries() {
			if strings.Contains(entry.Message, "count objects before the teardown") {
				failed++
			}
		}
		require.Equal(t, 1, failed, "an idle unload counts the shard once")
		require.EqualValues(t, -1, lazy.coldCount.Load())
		_, ok = h.stored(t, "t1")
		require.False(t, ok)
	})

	t.Run("Count panic leaves the shard serving", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": node1})
		h.write(t, "t0", 1, false)
		lazy := h.lazy(t, "t0")
		s := lazy.currentShard()
		// With the objects bucket shut, the count fails and logs. The hook below
		// turns that log into a panic inside the count. logrus fires hooks
		// outside its own mutex.
		require.NoError(t, s.Store().ShutdownBucket(testCtx(), helpers.ObjectsBucketLSM))
		hooks := make(logrus.LevelHooks)
		hooks.Add(h.logs)
		hooks.Add(panicOnMessage("count objects before the teardown"))
		original := h.logger.ReplaceHooks(hooks)

		func() {
			defer func() { require.NotNil(t, recover(), "the count should panic") }()
			lazy.TryUnload(testCtx(), UnloadRequest{})
		}()
		h.logger.ReplaceHooks(original)

		require.False(t, s.shut.Load(), "a panic in the count leaves the shard serving")
		require.Same(t, s, lazy.currentShard())
		require.True(t, lazy.isLoaded())
		require.False(t, lazy.idleUnloaded.Load())

		require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}), "the shard still tears down")
	})

	t.Run("Idle unload reads the disk like a shutdown", func(t *testing.T) {
		// AvoidMMap makes segments read with pread. With pread, the metric counts
		// every segment node that an exact count reads.
		h := newCountHarness(t, map[string][]string{"t0": node1, "t1": node1, "t2": node1},
			func(cfg *Config) { cfg.AvoidMMap = true })
		ids := make([]strfmt.UUID, 20)
		for i := range ids {
			ids[i] = strfmt.UUID(uuid.NewString())
		}
		// t0 and t1 get the same keys twice: once flushed to disk, then again in
		// the memtable. An exact count then reads one segment node per key.
		for _, tenant := range []string{"t0", "t1"} {
			h.putIDs(t, tenant, ids, true)
			h.putIDs(t, tenant, ids, false)
		}
		// t2 holds the same keys in its memtable only. It has no segment, so its
		// count reads no segment node. Its teardown's reads are then the
		// teardown's own cost, with no count in them.
		// A running flush checks the existing segments for its keys. A shutdown
		// writes the memtable out without those checks, so it reads no metered
		// segment node. A teardown's reads minus t2's are therefore its exact count.
		h.putIDs(t, "t2", ids, false)

		reads := func(op func()) int64 {
			before := segmentNodeReads(t)
			op()
			return int64(segmentNodeReads(t) - before)
		}
		countReads := func(tenant string) int64 {
			return reads(func() {
				_, err := h.lazy(t, tenant).currentShard().ObjectCount(testCtx())
				require.NoError(t, err)
			})
		}

		perCount := countReads("t0")
		require.NotZero(t, perCount, "an exact count must read metered segment nodes")
		require.Zero(t, countReads("t2"), "a count with no segments must read no segment node")
		flushOnly := reads(func() { h.unload(t, "t2") })
		unload := reads(func() { require.True(t, h.lazy(t, "t0").TryUnload(testCtx(), UnloadRequest{})) })
		shutdown := reads(func() { h.unload(t, "t1") })

		require.Equal(t, shutdown, unload, "an idle unload takes no count beside the teardown's (one count reads %d)", perCount)
		require.Equal(t, perCount, shutdown-flushOnly, "a shutdown takes one exact count")
		require.Equal(t, perCount, unload-flushOnly, "an idle unload takes one exact count")
	})

	// 4096 is the production reuse size. Under it, a small commit log is never
	// flushed. A shutdown keeps it as a log, and the next load replays it into
	// the memtable.
	reuseWAL := func(cfg *Config) { cfg.MaxReuseWalSize = 4096 }
	newIDs := func(n int) []strfmt.UUID {
		ids := make([]strfmt.UUID, n)
		for i := range ids {
			ids[i] = strfmt.UUID(uuid.NewString())
		}
		return ids
	}
	segmentCount := func(t *testing.T, h *countHarness) int {
		t.Helper()
		return h.lazy(t, "t0").currentShard().Store().Bucket(helpers.ObjectsBucketLSM).CountAsync()
	}
	deleteID := func(t *testing.T, h *countHarness, id strfmt.UUID) {
		t.Helper()
		shard, release, err := h.idx.GetShard(testCtx(), "t0")
		require.NoError(t, err)
		defer release()
		require.NoError(t, shard.DeleteObject(testCtx(), id, time.Time{}))
	}
	// neverFlushed is t0 loaded with three objects, all of them in the memtable.
	neverFlushed := func(t *testing.T, opts ...func(*Config)) *countHarness {
		t.Helper()
		h := newCountHarness(t, map[string][]string{"t0": node1}, append([]func(*Config){reuseWAL}, opts...)...)
		ids := newIDs(4)
		h.putIDs(t, "t0", ids, false)
		deleteID(t, h, ids[3])
		require.Zero(t, segmentCount(t, h), "the writes must stay out of the segments")
		return h
	}

	t.Run("Unflushed writes", func(t *testing.T) {
		unflushedTail := func(t *testing.T) *countHarness {
			t.Helper()
			h := newCountHarness(t, map[string][]string{"t0": node1}, reuseWAL)
			flushed := newIDs(5)
			h.putIDs(t, "t0", flushed, true)
			deleteID(t, h, flushed[0])
			h.putIDs(t, "t0", newIDs(2), false)
			require.Equal(t, 5, segmentCount(t, h), "the tail must stay out of the segments")
			return h
		}
		// requireCountAcrossRestart restarts h and counts t0 twice. The first count
		// comes from the store, before t0 loads. The second comes from the loaded
		// shard, after the load replayed the log.
		requireCountAcrossRestart := func(t *testing.T, h *countHarness, want int64, segments int) {
			t.Helper()
			h.restart(t)
			require.False(t, h.lazy(t, "t0").isLoaded(), "the first count must be taken before the load")
			sum, missing := h.countWithoutGather(t)
			require.Equal(t, want, sum)
			require.Empty(t, missing)

			_, release, err := h.idx.GetShard(testCtx(), "t0")
			require.NoError(t, err)
			release()
			require.Equal(t, segments, segmentCount(t, h), "the load must replay the tail into the memtable")
			require.Equal(t, want, h.count(t))
		}

		t.Run("loaded, never flushed", func(t *testing.T) {
			h := neverFlushed(t)
			require.EqualValues(t, 3, h.count(t))
		})

		t.Run("loaded, never flushed, after a restart", func(t *testing.T) {
			requireCountAcrossRestart(t, neverFlushed(t), 3, 0)
		})

		t.Run("loaded with segments and an unflushed tail", func(t *testing.T) {
			h := unflushedTail(t)
			require.EqualValues(t, 6, h.count(t))
		})

		t.Run("loaded with segments and an unflushed tail, after a restart", func(t *testing.T) {
			requireCountAcrossRestart(t, unflushedTail(t), 6, 5)
		})

		t.Run("deactivated, after a restart", func(t *testing.T) {
			h := unflushedTail(t)
			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
			h.restart(t)
			require.False(t, h.lazy(t, "t0").isLoaded(), "the count must come from the store")

			sum, missing := h.countWithoutGather(t)
			require.EqualValues(t, 6, sum)
			require.Empty(t, missing)
		})

		t.Run("usage limit keeps the async count", func(t *testing.T) {
			h := neverFlushed(t)
			limitCount, err := h.repo.LocalObjectCount(testCtx(), "")
			require.NoError(t, err)
			require.Zero(t, limitCount)
			require.EqualValues(t, 3, h.count(t))
		})
	})

	t.Run("State changes during the read", func(t *testing.T) {
		t.Run("idle unload, before the shard is marked shut", func(t *testing.T) {
			h := neverFlushed(t)
			lazy := h.lazy(t, "t0")
			// Parks the unload in the capture of its figures, before the shard is marked shut.
			p := parkedCompressedIndex{first: &atomic.Bool{}, entered: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(p.release) })
			defer release()
			replaceLegacyVectorIndex(t, lazy.currentShard(), func(v VectorIndex) VectorIndex {
				p.VectorIndex = v
				return p
			})
			unloaded := make(chan bool, 1)
			enterrors.GoWrapper(func() { unloaded <- lazy.TryUnload(testCtx(), UnloadRequest{}) }, h.idx.logger)
			<-p.entered
			require.False(t, lazy.currentShard().shut.Load())

			require.EqualValues(t, 3, h.countReturning(t))
			release()
			require.True(t, <-unloaded)
		})

		t.Run("idle unload, after the shard is marked shut", func(t *testing.T) {
			h := neverFlushed(t)
			lazy := h.lazy(t, "t0")
			var got int64
			s := lazy.currentShard()
			onTeardownFlush(t, lazy, func() {
				require.True(t, s.shut.Load())
				got = h.countReturning(t)
			})

			require.True(t, lazy.TryUnload(testCtx(), UnloadRequest{}))
			require.EqualValues(t, 3, got)
		})

		t.Run("node shutdown, after the shard is marked shut", func(t *testing.T) {
			h := neverFlushed(t)
			s := h.lazy(t, "t0").currentShard()
			// The teardown marks the shard shut, then waits on this pin to shut the bucket down.
			b, unpin := s.Store().AcquireBucketForRead(helpers.ObjectsBucketLSM)
			require.NotNil(t, b)
			var unpinOnce sync.Once
			release := func() { unpinOnce.Do(unpin) }
			defer release()

			shutdown := make(chan error, 1)
			enterrors.GoWrapper(func() { shutdown <- h.idx.Shutdown(testCtx()) }, h.idx.logger)
			require.Eventually(t, s.shut.Load, 5*time.Second, 10*time.Millisecond)

			require.EqualValues(t, 3, h.countReturning(t))
			require.Empty(t, shutdown, "the teardown is still held open")
			release()
			select {
			case err := <-shutdown:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "the shutdown did not return once the pin was released")
			}
		})

		t.Run("a node whose index has shut down fails its reply", func(t *testing.T) {
			h := neverFlushed(t)
			require.NoError(t, h.idx.Shutdown(testCtx()))

			_, err := h.repo.LocalCollectionObjectCount(testCtx(), countClassName, node1, 0)
			require.ErrorIs(t, err, errObjectCountsClosed)
		})

		t.Run("a load, queued and then running", func(t *testing.T) {
			h := neverFlushed(t, func(cfg *Config) { cfg.MaximumConcurrentShardLoads = 1 })
			h.unload(t, "t0")
			lazy := h.lazy(t, "t0")

			// Blocks the load at this log line, partway through NewShard. The stored
			// count must still be there while the shard is not in the map.
			reached, unblock := make(chan struct{}), make(chan struct{})
			var reachedOnce, unblockOnce sync.Once
			release := func() { unblockOnce.Do(func() { close(unblock) }) }
			t.Cleanup(release)
			h.hookLogs(t, onMessage{msg: "loaded non-vector", fire: func(*logrus.Entry) {
				reachedOnce.Do(func() { close(reached) })
				<-unblock
			}})

			require.NoError(t, h.repo.shardLoadLimiter.Acquire(testCtx()))
			var permitOnce sync.Once
			releasePermit := func() { permitOnce.Do(h.repo.shardLoadLimiter.Release) }
			t.Cleanup(releasePermit)

			loaded := make(chan error, 1)
			enterrors.GoWrapper(func() {
				_, _, err := lazy.loadIfCold(testCtx())
				loaded <- err
			}, h.idx.logger)

			// Queued: the load holds the wrapper's mutex and waits for the permit.
			require.Eventually(t, func() bool {
				if lazy.mutex.TryLock() {
					lazy.mutex.Unlock()
					return false
				}
				return true
			}, 5*time.Second, 10*time.Millisecond)
			require.EqualValues(t, 3, h.countReturning(t))

			// Running: the load is inside NewShard.
			releasePermit()
			requireClosedWithin(t, reached, "the load should reach NewShard's log line")
			require.EqualValues(t, 3, h.countReturning(t))

			release()
			select {
			case err := <-loaded:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "the load did not finish")
			}
			require.EqualValues(t, 3, h.count(t))
			_, ok := h.stored(t, "t0")
			require.False(t, ok, "the finished load deletes the stored count")
		})

		t.Run("a load that finishes between the read of the shard and the store read", func(t *testing.T) {
			h := neverFlushed(t)
			h.unload(t, "t0")
			_, _, err := h.lazy(t, "t0").loadIfCold(testCtx())
			require.NoError(t, err)

			// The request read t0 as cold before the load.
			sum, missing, err := h.repo.storedObjectCount(h.idx, []string{"t0"})
			require.NoError(t, err)
			require.EqualValues(t, 3, sum)
			require.Empty(t, missing)
			_, ok := h.stored(t, "t0")
			require.False(t, ok, "the 3 comes from the loaded shard, not the store")
		})

		t.Run("a tenant reactivated and loaded between the read of the shard and the store read", func(t *testing.T) {
			h := neverFlushed(t)
			h.unload(t, "t0")
			old := h.lazy(t, "t0")
			// After these lines the map holds a new, loaded wrapper for t0.
			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
			h.setStatus(t, models.TenantActivityStatusHOT, "t0")
			_, _, err := h.lazy(t, "t0").loadIfCold(testCtx())
			require.NoError(t, err)

			// The request read the old wrapper as cold before the reactivation.
			sum, missing, err := h.repo.storedObjectCount(h.idx, []string{"t0"})
			require.NoError(t, err)
			require.EqualValues(t, 3, sum)
			require.Empty(t, missing)
			require.NotSame(t, old, h.lazy(t, "t0"), "the map holds a new wrapper")
			_, ok := h.stored(t, "t0")
			require.False(t, ok, "the 3 comes from the new wrapper's shard, not the store")
		})

		t.Run("the store holds the count from before the mark until after the publish", func(t *testing.T) {
			h := neverFlushed(t)
			lazy := h.lazy(t, "t0")
			s := lazy.currentShard()
			// With the store closed, the teardown's put and the load's delete each log their failure.
			require.NoError(t, h.idx.objectCounts.view(func(func(string) (int64, bool)) {}))
			require.NoError(t, h.idx.objectCounts.close())
			var shutAtStore, loadedAtDelete []bool
			h.hookLogs(t,
				onMessage{msg: "store object count", fire: func(*logrus.Entry) {
					shutAtStore = append(shutAtStore, s.shut.Load())
				}},
				onMessage{msg: "delete stored object count", fire: func(*logrus.Entry) {
					loadedAtDelete = append(loadedAtDelete, lazy.currentShard() != nil)
				}},
			)

			h.unload(t, "t0")
			_, _, err := lazy.loadIfCold(testCtx())
			require.NoError(t, err)

			require.Equal(t, []bool{false}, shutAtStore, "the teardown stores the count before it marks the shard shut")
			require.Equal(t, []bool{true}, loadedAtDelete, "the load deletes the count after it publishes the shard")
		})

		t.Run("tenant deactivation, after the shard left the map", func(t *testing.T) {
			h := neverFlushed(t)
			// The deactivation logs this line after the shard leaves the map and
			// before it shuts the shard down.
			reached, unblock := make(chan struct{}), make(chan struct{})
			var reachedOnce, unblockOnce sync.Once
			release := func() { unblockOnce.Do(func() { close(unblock) }) }
			t.Cleanup(release)
			h.hookLogs(t, onMessage{msg: "starting shutdown", fire: func(*logrus.Entry) {
				reachedOnce.Do(func() { close(reached) })
				<-unblock
			}})

			deactivated := make(chan error, 1)
			enterrors.GoWrapper(func() {
				deactivated <- h.migrator.UpdateTenants(testCtx(), countClass(),
					[]*schemaUC.UpdateTenantPayload{{Name: "t0", Status: models.TenantActivityStatusCOLD}}, false)
			}, h.idx.logger)
			requireClosedWithin(t, reached, "the deactivation should reach its shutdown log line")
			require.Nil(t, h.idx.shards.Load("t0"), "the shard has left the map")
			require.EqualValues(t, 3, h.countReturning(t))

			release()
			select {
			case err := <-deactivated:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "the deactivation did not finish")
			}
			require.EqualValues(t, 3, h.count(t))
		})

		t.Run("the count is stored before the shard leaves the map", func(t *testing.T) {
			h := neverFlushed(t)
			// A closed store makes the put before the removal fail and log.
			require.NoError(t, h.idx.objectCounts.close())
			var inMapAtSave []bool
			h.hookLogs(t, onMessage{msg: "save object count before the shutdown", fire: func(*logrus.Entry) {
				inMapAtSave = append(inMapAtSave, h.idx.shards.Load("t0") != nil)
			}})

			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")

			require.Equal(t, []bool{true}, inMapAtSave, "the count is stored while the shard is in the map")
			require.Nil(t, h.idx.shards.Load("t0"), "a failed put does not stop the removal")
		})

		t.Run("the teardown replaces the deactivation's figure with the exact count", func(t *testing.T) {
			h := newCountHarness(t, map[string][]string{"t0": node1})
			// Each unflushed put rewrites a flushed key, which the approximate count counts twice.
			ids := newIDs(3)
			h.putIDs(t, "t0", ids, true)
			h.putIDs(t, "t0", ids, false)
			require.EqualValues(t, 6, h.count(t))

			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")

			count, ok := h.stored(t, "t0")
			require.True(t, ok)
			require.EqualValues(t, 3, count)
		})

		t.Run("another path, after the shard left the map", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				run  func(h *countHarness) error
			}{
				{
					name: "Index.UnloadLocalShard",
					run: func(h *countHarness) error {
						_, err := h.idx.UnloadLocalShard(testCtx(), "t0")
						return err
					},
				},
				{
					name: "Index.IncomingReinitShard",
					run: func(h *countHarness) error {
						return h.idx.IncomingReinitShard(testCtx(), "t0")
					},
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					h := neverFlushed(t)
					// While this reference is held, the shutdown finds the shard in
					// use and retries for about two seconds before it gives up.
					_, unpin, err := h.idx.GetShard(testCtx(), "t0")
					require.NoError(t, err)
					var unpinOnce sync.Once
					release := func() { unpinOnce.Do(unpin) }
					t.Cleanup(release)

					done := make(chan error, 1)
					enterrors.GoWrapper(func() { done <- tc.run(h) }, h.idx.logger)
					require.Eventually(t, func() bool { return h.idx.shards.Load("t0") == nil },
						5*time.Second, time.Millisecond, "the path should take the shard out of the map")
					got := h.countReturning(t)
					stillOut := h.idx.shards.Load("t0") == nil
					release()
					require.True(t, stillOut, "the read must fall between the removal and the shutdown")
					require.EqualValues(t, 3, got)

					select {
					case err := <-done:
						require.NoError(t, err)
					case <-time.After(10 * time.Second):
						require.FailNow(t, "the path did not finish")
					}
					require.EqualValues(t, 3, h.count(t))
				})
			}
		})

		t.Run("a removal waits for a load in flight", func(t *testing.T) {
			h := neverFlushed(t)
			h.unload(t, "t0")
			lazy := h.lazy(t, "t0")

			// The first hook blocks the load at this log line, inside NewShard,
			// while the load holds the wrapper's mutex. The second blocks the
			// deactivation after the shard leaves the map and before it shuts the
			// shard down.
			reached, unblock := make(chan struct{}), make(chan struct{})
			removed, unblockShutdown := make(chan struct{}), make(chan struct{})
			var reachedOnce, unblockOnce, removedOnce, unblockShutdownOnce sync.Once
			release := func() { unblockOnce.Do(func() { close(unblock) }) }
			releaseShutdown := func() { unblockShutdownOnce.Do(func() { close(unblockShutdown) }) }
			t.Cleanup(release)
			t.Cleanup(releaseShutdown)
			h.hookLogs(t,
				onMessage{msg: "loaded non-vector", fire: func(*logrus.Entry) {
					reachedOnce.Do(func() { close(reached) })
					<-unblock
				}},
				onMessage{msg: "starting shutdown", fire: func(*logrus.Entry) {
					removedOnce.Do(func() { close(removed) })
					<-unblockShutdown
				}},
			)

			loaded := make(chan error, 1)
			enterrors.GoWrapper(func() {
				_, _, err := lazy.loadIfCold(testCtx())
				loaded <- err
			}, h.idx.logger)
			requireClosedWithin(t, reached, "the load should reach NewShard's log line")

			deactivated := make(chan error, 1)
			enterrors.GoWrapper(func() {
				deactivated <- h.migrator.UpdateTenants(testCtx(), countClass(),
					[]*schemaUC.UpdateTenantPayload{{Name: "t0", Status: models.TenantActivityStatusCOLD}}, false)
			}, h.idx.logger)
			// The deactivation takes the write lock of shardCreateLocks just before
			// it removes the shard. Nothing else in this subtest takes it.
			require.Eventually(t, func() bool {
				if h.idx.shardCreateLocks.TryRLock("t0") {
					h.idx.shardCreateLocks.RUnlock("t0")
					return false
				}
				return true
			}, 5*time.Second, time.Millisecond, "the deactivation should take the create lock")
			require.Never(t, func() bool { return h.idx.shards.Load("t0") == nil },
				200*time.Millisecond, 5*time.Millisecond, "the removal must wait for the load")
			require.EqualValues(t, 3, h.countReturning(t))

			release()
			requireClosedWithin(t, removed, "the deactivation should reach its shutdown log line")
			require.Nil(t, h.idx.shards.Load("t0"), "the shard has left the map")
			require.EqualValues(t, 3, h.countReturning(t), "the count is stored for the shard the load published")

			releaseShutdown()
			for _, done := range []chan error{loaded, deactivated} {
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					require.FailNow(t, "the load and the deactivation should finish")
				}
			}
			require.EqualValues(t, 3, h.count(t))
			count, ok := h.stored(t, "t0")
			require.True(t, ok)
			require.EqualValues(t, 3, count)
		})

		t.Run("a tenant deactivated while not loaded keeps its stored count", func(t *testing.T) {
			h := neverFlushed(t)
			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
			h.setStatus(t, models.TenantActivityStatusHOT, "t0")
			require.False(t, h.lazy(t, "t0").isLoaded(), "the reactivated tenant is in the map and not loaded")
			count, ok := h.stored(t, "t0")
			require.True(t, ok)
			require.EqualValues(t, 3, count)

			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")

			count, ok = h.stored(t, "t0")
			require.True(t, ok)
			require.EqualValues(t, 3, count)
		})
	})

	t.Run("Loads that do not go through a wrapper in the map", func(t *testing.T) {
		t.Run("eager startup load", func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				opts    []func(*Config)
				wrapped bool
			}{
				{
					name: "bare shard",
					opts: []func(*Config){func(cfg *Config) { cfg.EnableLazyLoadShards = boolPtr(false) }},
				},
				{
					name: "loaded wrapper",
					opts: []func(*Config){
						func(cfg *Config) {
							cfg.EnableLazyLoadShards = nil
							cfg.LazyLoadShardCountThreshold = 1000
						},
						withShardUnloader(newFakeShardUnloader()),
					},
					wrapped: true,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					h := newCountHarness(t, map[string][]string{"t0": node1}, tc.opts...)
					h.write(t, "t0", 3, false)
					h.restart(t)
					shard := h.idx.shards.Load("t0")
					if tc.wrapped {
						lazy, ok := shard.(*LazyLoadShard)
						require.True(t, ok)
						require.NotNil(t, lazy.currentShard(), "the startup loads the wrapper")
					} else {
						require.IsType(t, &Shard{}, shard)
					}

					_, ok := h.stored(t, "t0")
					require.False(t, ok, "the startup load deletes the stored count once the shard is in the map")
					require.EqualValues(t, 3, h.count(t))
				})
			}
		})

		t.Run("activation through publishShard", func(t *testing.T) {
			h := newCountHarness(t, map[string][]string{"t0": node1}, func(cfg *Config) { cfg.EnableLazyLoadShards = boolPtr(false) })
			h.write(t, "t0", 3, false)
			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
			h.setStatus(t, models.TenantActivityStatusHOT, "t0")
			require.IsType(t, &Shard{}, h.idx.shards.Load("t0"), "the activation loads the shard")

			_, ok := h.stored(t, "t0")
			require.False(t, ok, "the activation deletes the stored count once the shard is in the map")
			require.EqualValues(t, 3, h.count(t))
		})

		t.Run("a wrapper loaded before it enters the map", func(t *testing.T) {
			h := newCountHarness(t, map[string][]string{"t0": node1})
			h.write(t, "t0", 3, false)
			h.setStatus(t, models.TenantActivityStatusCOLD, "t0")
			require.Nil(t, h.idx.shards.Load("t0"))

			// As initLoadedLazyShard's callers do.
			h.idx.shardCreateLocks.Lock("t0")
			locked := true
			defer func() {
				if locked {
					h.idx.shardCreateLocks.Unlock("t0")
				}
			}()
			wrapper, err := h.idx.initLoadedLazyShard(testCtx(), "t0", h.idx.getClass(), h.idx.metrics.baseMetrics, loadOpts{})
			require.NoError(t, err)
			require.NotNil(t, wrapper.currentShard())

			count, ok := h.stored(t, "t0")
			require.True(t, ok, "a wrapper loaded outside the map keeps the stored count")
			require.EqualValues(t, 3, count)
			require.EqualValues(t, 3, h.count(t))

			h.idx.publishShard("t0", wrapper)
			locked = false
			h.idx.shardCreateLocks.Unlock("t0")
			_, ok = h.stored(t, "t0")
			require.False(t, ok, "publishing the loaded wrapper deletes the stored count")
			require.EqualValues(t, 3, h.count(t))
		})
	})
}

// hookLogs adds hooks to the harness logger, beside h.logs, until the test ends.
func (h *countHarness) hookLogs(t *testing.T, extra ...logrus.Hook) {
	t.Helper()
	hooks := make(logrus.LevelHooks)
	hooks.Add(h.logs)
	for _, hook := range extra {
		hooks.Add(hook)
	}
	original := h.logger.ReplaceHooks(hooks)
	t.Cleanup(func() { h.logger.ReplaceHooks(original) })
}

func TestRoutingClientLocalCollectionObjectCount(t *testing.T) {
	t.Run("Local host is counted by the local DB", func(t *testing.T) {
		const version = 7
		h := newCountHarness(t, map[string][]string{"t0": {"node1", "node2"}, "t1": {"node2", "node1"}})
		h.write(t, "t0", 2, true)
		h.write(t, "t1", 3, true)
		var waited atomic.Uint64
		wait := func(_ context.Context, v uint64) error {
			waited.Store(v)
			return nil
		}
		h.wait.Store(&wait)
		remote := &recordingRemote{}
		c := newRoutingReplicationClient(remote, h.repo, stubResolver{localAddr: localHostAddr}, replLocalNode)

		both, err := c.LocalCollectionObjectCount(testCtx(), localHostAddr, countClassName, []string{"node1", "node2"}, version)
		require.NoError(t, err)
		alone, err := c.LocalCollectionObjectCount(testCtx(), localHostAddr, countClassName, []string{"node1"}, version)
		require.NoError(t, err)

		require.EqualValues(t, 2, both, "node2 owns t1 while it answers")
		require.EqualValues(t, 5, alone, "node1 owns t1 while node2 does not answer")
		require.EqualValues(t, version, waited.Load())
		require.Empty(t, remote.calledHost, "a local host makes no network call")
	})
}

// countReplicaClient records each LocalCollectionObjectCount call. It returns
// err if set, else the count held for the host the call is sent to. Its other
// methods come from the nil embedded replica.Client and panic if called.
type countReplicaClient struct {
	replica.Client
	counts map[string]int64
	err    error

	mu    sync.Mutex
	calls []countReplicaCall
}

type countReplicaCall struct {
	host, index string
	answering   []string
}

func (c *countReplicaClient) LocalCollectionObjectCount(_ context.Context, host, index string,
	answering []string, _ uint64,
) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, countReplicaCall{host: host, index: index, answering: answering})
	if c.err != nil {
		return 0, c.err
	}
	return c.counts[host], nil
}

// useReplicaClient makes the index's replicator send its calls to client. Each
// node resolves to a host of its own name.
func (h *countHarness) useReplicaClient(t *testing.T, client replica.Client) {
	t.Helper()
	resolver := cluster.NewMockNodeResolver(t)
	resolver.EXPECT().NodeHostname(mock.Anything).RunAndReturn(func(node string) (string, bool) {
		return node, true
	}).Maybe()
	rep, err := replica.NewReplicator(countClassName, nil, resolver, "node1", nil, client, nil, nil, h.logger)
	require.NoError(t, err)
	h.idx.replicator = rep
}

func TestCollectionObjectCount(t *testing.T) {
	t.Run("Unknown collection", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": {"node1"}})
		client := &countReplicaClient{}
		h.useReplicaClient(t, client)

		_, err := h.repo.CollectionObjectCount(testCtx(), "Unknown")

		require.ErrorContains(t, err, `collection "Unknown" not found`)
		require.Empty(t, client.calls)
	})

	t.Run("Node list is a union without duplicates", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{
			"t0": {"node1", "node2"},
			"t1": {"node2", "node3"},
			"t2": {"node3", "node1"},
		})
		client := &countReplicaClient{counts: map[string]int64{"node1": 1, "node2": 10, "node3": 100}}
		h.useReplicaClient(t, client)

		count, err := h.repo.CollectionObjectCount(testCtx(), countClassName)

		require.NoError(t, err)
		require.EqualValues(t, 111, count, "each node's answer is summed once")
		hosts := make([]string, 0, len(client.calls))
		for _, call := range client.calls {
			hosts = append(hosts, call.host)
			require.Equal(t, countClassName, call.index)
			require.ElementsMatch(t, []string{"node1", "node2", "node3"}, call.answering)
		}
		require.ElementsMatch(t, []string{"node1", "node2", "node3"}, hosts)
	})

	t.Run("Every node fails", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{"t0": {"node1", "node2"}})
		client := &countReplicaClient{err: errors.New("node unavailable")}
		h.useReplicaClient(t, client)

		_, err := h.repo.CollectionObjectCount(testCtx(), countClassName)

		require.ErrorContains(t, err, "no node answered the object count")
		require.NotEmpty(t, client.calls)
	})

	t.Run("No shards", func(t *testing.T) {
		h := newCountHarness(t, map[string][]string{})
		client := &countReplicaClient{}
		h.useReplicaClient(t, client)

		count, err := h.repo.CollectionObjectCount(testCtx(), countClassName)

		require.NoError(t, err)
		require.Zero(t, count)
		require.Empty(t, client.calls)
	})
}

// putIDs writes one object per id into tenant.
func (h *countHarness) putIDs(t *testing.T, tenant string, ids []strfmt.UUID, flush bool) {
	t.Helper()
	shard, release, err := h.idx.GetShard(testCtx(), tenant)
	require.NoError(t, err)
	defer release()
	for _, id := range ids {
		obj := testObject(countClassName)
		obj.Object.ID = id
		require.NoError(t, shard.PutObject(testCtx(), obj))
	}
	if flush {
		require.NoError(t, shard.Store().FlushMemtables(testCtx()))
	}
}

// segmentNodeReads returns how many segment node reads lsmkv has metered so far
// in this process. A pread bucket records each read under the label
// ReadFromSegmentcopyNode.
func segmentNodeReads(t *testing.T) uint64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(monitoring.GetMetrics().FileIOReads))
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetValue() == "ReadFromSegmentcopyNode" {
					return metric.GetSummary().GetSampleCount()
				}
			}
		}
	}
	return 0
}

// panicOnMessage is a logrus hook that panics on any entry whose message contains its string.
type panicOnMessage string

func (panicOnMessage) Levels() []logrus.Level { return logrus.AllLevels }

func (p panicOnMessage) Fire(entry *logrus.Entry) error {
	if strings.Contains(entry.Message, string(p)) {
		panic(entry.Message)
	}
	return nil
}

// onMessage is a logrus hook that calls fire with each entry whose message contains msg.
type onMessage struct {
	msg  string
	fire func(*logrus.Entry)
}

func (onMessage) Levels() []logrus.Level { return logrus.AllLevels }

func (o onMessage) Fire(entry *logrus.Entry) error {
	if strings.Contains(entry.Message, o.msg) {
		o.fire(entry)
	}
	return nil
}
