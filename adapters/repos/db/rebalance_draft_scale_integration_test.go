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
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/memwatch"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestRebalanceDraft_Scale(t *testing.T) {
	t.Run("50,000 tenant shards, HOT and COLD mixed, are all drafted and no COLD tenant is loaded", func(t *testing.T) {
		const (
			nodeName      = "node1"
			className     = "RebalanceDraftScale"
			hotCount      = 1000
			coldDataCount = 1000
			coldCount     = 48000
			// Caps how many COLD-with-data shards are open at once.
			coldDataBatch = 100
		)
		ctx := context.Background()
		logger, _ := test.NewNullLogger()
		dataPath := t.TempDir()

		names := func(prefix string, n int) []string {
			out := make([]string, n)
			for i := range out {
				out[i] = fmt.Sprintf("%s-%05d", prefix, i)
			}
			return out
		}
		hot, coldData, cold := names("hot", hotCount), names("colddata", coldDataCount), names("cold", coldCount)

		class := newClassWithWarmProp(className)
		class.MultiTenancyConfig = &models.MultiTenancyConfig{Enabled: true}
		class.ReplicationConfig = &models.ReplicationConfig{Factor: 1}

		// The test writes this state between steps while the DB reads it, as
		// schema apply and the DB do in production.
		var stateMu sync.RWMutex
		shardState := &sharding.State{Physical: map[string]sharding.Physical{}, PartitioningEnabled: true}
		shardState.SetLocalName(nodeName)
		setStatus := func(status string, tenants []string) {
			stateMu.Lock()
			defer stateMu.Unlock()
			for _, name := range tenants {
				shardState.Physical[name] = sharding.Physical{Name: name, BelongsToNodes: []string{nodeName}, Status: status}
			}
		}

		mockSchemaReader := local.NewMockSchemaReader(t)
		mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ string, _ bool, readFunc func(*models.Class, *sharding.State) error) error {
				stateMu.RLock()
				defer stateMu.RUnlock()
				return readFunc(class, shardState)
			}).Maybe()
		mockSchemaReader.EXPECT().LocalActiveShardsCount(mock.Anything).Return(0, nil).Maybe()
		mockSchemaReader.EXPECT().ReadOnlySchema().Return(models.Schema{}).Maybe()
		mockSchemaReader.EXPECT().ShardReplicas(mock.Anything, mock.Anything).Return([]string{nodeName}, nil).Maybe()
		mockReplicationFSMReader := replicationTypes.NewMockReplicationFSMReader(t)
		mockNodeSelector := cluster.NewMockNodeSelector(t)
		mockNodeSelector.EXPECT().LocalName().Return(nodeName).Maybe()
		mockNodeSelector.EXPECT().NodeHostname(mock.Anything).Return(nodeName, true).Maybe()

		repo, err := New(logger, nodeName, Config{
			RootPath:                  dataPath,
			QueryMaximumResults:       10,
			MaxImportGoroutinesFactor: 1,
			MemtablesFlushDirtyAfter:  60,
			// LocalActiveShardsCount is mocked to 0, so auto-detection would load eagerly.
			EnableLazyLoadShards: boolPtr(true),
		}, &FakeRemoteClient{}, mockNodeSelector, &FakeRemoteNodeClient{}, &FakeReplicationClient{}, nil,
			memwatch.NewDummyMonitor(), mockNodeSelector, mockSchemaReader, mockReplicationFSMReader, nil)
		require.NoError(t, err)
		schemaGetter := &fakeSchemaGetter{schema: schema.Schema{Objects: &models.Schema{}}}
		repo.SetSchemaGetter(schemaGetter)
		require.NoError(t, repo.WaitForStartup(ctx))
		defer func() { require.NoError(t, repo.Shutdown(context.Background())) }()

		migrator := NewMigrator(repo, logger, nodeName)
		require.NoError(t, migrator.AddClass(ctx, class))
		// Startup opens any class already in the schema, so the class goes in after AddClass.
		schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}}
		idx := repo.GetIndex(ctx, schema.ClassName(className))
		require.NotNil(t, idx)

		newTenants := func(status string, tenants []string) {
			setStatus(status, tenants)
			creates := make([]*schemaUC.CreateTenantPayload, len(tenants))
			for i, name := range tenants {
				creates[i] = &schemaUC.CreateTenantPayload{Name: name, Status: status}
			}
			require.NoError(t, migrator.NewTenants(ctx, class, creates))
		}
		// Each write loads its tenant's shard, so the writes run in parallel.
		writeOne := func(tenants []string) {
			eg := enterrors.NewErrorGroupWrapper(logger)
			eg.SetLimit(_NUMCPU)
			for _, name := range tenants {
				eg.Go(func() error {
					shard := idx.shards.Load(name)
					if shard == nil {
						return fmt.Errorf("tenant %s has no shard", name)
					}
					obj := coldTestObject(className)
					obj.Object.Tenant = name
					return shard.PutObject(ctx, obj)
				})
			}
			require.NoError(t, eg.Wait())
		}

		for batch := range slices.Chunk(coldData, coldDataBatch) {
			newTenants(models.TenantActivityStatusHOT, batch)
			writeOne(batch)
			setStatus(models.TenantActivityStatusCOLD, batch)
			updates := make([]*schemaUC.UpdateTenantPayload, len(batch))
			for i, name := range batch {
				updates[i] = &schemaUC.UpdateTenantPayload{Name: name, Status: models.TenantActivityStatusCOLD}
			}
			require.NoError(t, migrator.UpdateTenants(ctx, class, updates, false))
		}
		newTenants(models.TenantActivityStatusCOLD, cold)
		newTenants(models.TenantActivityStatusHOT, hot)
		writeOne(hot)

		hasDir := func(name string) bool {
			_, err := os.Stat(shardPath(idx.path(), name))
			if errors.Is(err, fs.ErrNotExist) {
				return false
			}
			require.NoError(t, err)
			return true
		}
		// Load, not Loaded: a registered lazy shard counts even if it never loaded.
		registeredCold := func() []string {
			var out []string
			for _, name := range slices.Concat(coldData, cold) {
				if idx.shards.Load(name) != nil {
					out = append(out, name)
				}
			}
			return out
		}
		var notLoaded, coldDataNoDir, coldWithDir []string
		for _, name := range hot {
			if idx.shards.Loaded(name) == nil {
				notLoaded = append(notLoaded, name)
			}
		}
		for _, name := range coldData {
			if !hasDir(name) {
				coldDataNoDir = append(coldDataNoDir, name)
			}
		}
		for _, name := range cold {
			if hasDir(name) {
				coldWithDir = append(coldWithDir, name)
			}
		}
		require.Empty(t, notLoaded, "HOT tenants without a loaded shard")
		require.Empty(t, registeredCold(), "COLD tenants with a shard in the index")
		require.Empty(t, coldDataNoDir, "COLD tenants with data but no directory")
		require.Empty(t, coldWithDir, "COLD tenants without data but with a directory")

		provider := NewRebalanceDraftProvider(repo, func() []*models.Class { return []*models.Class{class} },
			dataPath, nodeName, logger, ctx)
		rec := &draftTestRecorder{}
		provider.SetCompletionRecorder(rec)
		h, err := provider.StartTask(&distributedtask.Task{
			Namespace:      replicationTypes.RebalanceDraftNamespace,
			TaskDescriptor: distributedtask.TaskDescriptor{ID: "plan-1", Version: 1},
			Status:         distributedtask.TaskStatusStarted,
			Units: map[string]*distributedtask.Unit{
				nodeName: {ID: nodeName, Status: distributedtask.UnitStatusPending},
				// Another node's unit: the provider must not record an outcome for it.
				"node2": {ID: "node2", Status: distributedtask.UnitStatusPending},
			},
		})
		require.NoError(t, err)
		select {
		case <-h.Done():
		case <-time.After(10 * time.Minute):
			h.Terminate()
			select {
			case <-h.Done():
			case <-time.After(time.Minute):
				t.Fatal("drafting did not stop after Terminate")
			}
			t.Fatal("drafting did not finish")
		}

		var outcomes []draftTestCall
		for _, c := range rec.kinds() {
			if c.kind != "progress" {
				outcomes = append(outcomes, c)
			}
		}
		assert.Equal(t, []draftTestCall{{kind: "completion", unit: nodeName}}, outcomes)

		shards, err := ReadRebalanceDraft(dataPath, "plan-1", 1)
		require.NoError(t, err)
		want := slices.Concat(hot, coldData, cold)
		seen := make(map[string]bool, len(want))
		for _, name := range want {
			seen[name] = false
		}
		var missing, unexpected, coldDataUnsized []string
		for _, s := range shards {
			if done, ok := seen[s.Shard]; !ok || done {
				unexpected = append(unexpected, s.Shard)
				continue
			}
			seen[s.Shard] = true
			// Zero bytes means sizing skipped the COLD shard's files.
			if strings.HasPrefix(s.Shard, "colddata-") && s.Bytes <= 0 {
				coldDataUnsized = append(coldDataUnsized, s.Shard)
			}
		}
		for _, name := range want {
			if !seen[name] {
				missing = append(missing, name)
			}
		}
		require.Empty(t, missing, "%d entries drafted, want %d; tenants missing from the draft", len(shards), len(want))
		require.Empty(t, unexpected, "%d entries drafted, want %d; entries not a tenant or drafted twice", len(shards), len(want))
		require.Empty(t, coldDataUnsized, "COLD tenants with data drafted at 0 bytes")

		assert.Empty(t, registeredCold(), "COLD tenants loaded by drafting")
	})
}
