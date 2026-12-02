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

package idleshardcollector

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiclient "github.com/weaviate/weaviate/client"
)

func TestUnlicensedKeepsEveryShardLoaded(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	compose := start(ctx, t, newCompose(t, false, 1, "1s"))
	node := compose.GetWeaviate()
	cl := newClient(node.URI())
	tenants := seedClass(ctx, t, cl, newLedger(), "UnlicensedParity", 30, 3, 1, nil)

	someUnloaded := func() bool {
		shards, err := nodeShards(ctx, cl, "UnlicensedParity", node.Name())
		if err != nil || len(shards) != len(tenants) {
			return true
		}
		for _, s := range shards {
			if !s.Loaded {
				return true
			}
		}
		return false
	}
	require.False(t, someUnloaded(), "every shard is loaded")
	require.Never(t, someUnloaded, 10*time.Second, 500*time.Millisecond, "an unlicensed node never unloads a shard")
	_, published, err := metric(ctx, node, metricLoaded, "")
	require.NoError(t, err)
	require.False(t, published, "an unlicensed node builds no unloader")
}

func TestManyTenantsUnloadOnceIdle(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	const class, large, tenantCount, singleCount, grpcTenants = "ManyTenants", "Large", 300, 40, 20
	compose := start(ctx, t, newCompose(t, true, 1, idleTTL).
		WithWeaviateEnv("PROMETHEUS_MONITORING_GROUP", "true").
		WithWeaviateEnv("TRACK_VECTOR_DIMENSIONS", "true").
		WithWeaviateEnv("TRACK_VECTOR_DIMENSIONS_INTERVAL", "1s"))
	node := compose.GetWeaviate()
	cl := newClient(node.URI())
	ceiling := append(overrides(idleTTL), []byte("idle_shard_collector_max_shard_objects: 50\n")...)
	require.NoError(t, node.Container().CopyToContainer(ctx, ceiling, overridesPath, 0o644))
	l := newLedger()
	singles := make([]string, singleCount)
	for i := range singles {
		singles[i] = fmt.Sprintf("Single%02d", i)
		seedClass(ctx, t, cl, l, singles[i], 0, 6, 1, nil)
	}
	seedClass(ctx, t, cl, l, large, 0, 60, 1, nil)
	tenants := seedClass(ctx, t, cl, l, class, tenantCount, 3, 1, nil)
	var polls atomic.Int64
	every(ctx, t, 200*time.Millisecond, func(ctx context.Context) error {
		_, err := nodeShards(ctx, cl, class, node.Name())
		polls.Add(1)
		return err
	})
	require.NoError(t, randomWorkload(ctx, cl, l, class, tenants, 2000, 8), "every request succeeds while shards unload")

	acked := len(l.ids(large, ""))
	for _, single := range singles {
		acked += len(l.ids(single, ""))
	}
	for _, tenant := range tenants {
		acked += len(l.ids(class, tenant))
	}
	grouped := func(ctx context.Context) error {
		v, ok, err := metric(ctx, node, "vector_dimensions_sum", `class_name="n/a",collection_namespace=""`)
		switch {
		case err != nil:
			return err
		case !ok || v != float64(acked*8):
			return fmt.Errorf("grouped vector_dimensions_sum reads %v (published %v), want %d", v, ok, acked*8)
		}
		return nil
	}
	gaugeHolds := func(msg string) {
		t.Helper()
		require.Never(t, func() bool { return grouped(ctx) != nil }, 3*time.Second, 250*time.Millisecond, msg)
	}
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		require.NoError(ct, grouped(ctx))
	}, time.Minute, 250*time.Millisecond, "the grouped gauge counts every acknowledged vector")
	stopGauge := every(ctx, t, 250*time.Millisecond, grouped)

	polls.Store(0)
	eventuallyLoaded(ctx, t, compose, 1, 1, "idle shards unload although the verbose nodes API reads them continuously, the one above max_shard_objects stays")
	require.GreaterOrEqual(t, polls.Load(), int64(15), "the poll ran across the idle ttl")
	r, err := singleShardReport(ctx, cl, large, node.Name())
	require.NoError(t, err)
	require.True(t, r.Loaded, "a collection above max_shard_objects stays loaded while the rest unload")
	require.Equal(t, "READY", r.Status)
	for _, single := range singles {
		r, err := singleShardReport(ctx, cl, single, node.Name())
		require.NoError(t, err)
		require.Equal(t, shardReport{Status: "READY", ObjectCount: 6}, r, "an idle-unloaded shard reports what a reload would")
	}
	gaugeHolds("the grouped gauge holds over several passes with the shards unloaded")
	require.NoError(t, stopGauge(), "the grouped gauge held while shards unloaded")
	verifyGRPC(ctx, t, node.GrpcURI(), l, class, tenants[:grpcTenants])
	shards, err := nodeShards(ctx, cl, class, node.Name())
	require.NoError(t, err)
	for _, tenant := range tenants[:grpcTenants] {
		require.True(t, shards[tenant].Loaded, "the gRPC search reloaded %s", tenant)
	}
	requireAllHot(ctx, t, cl, class, tenantCount)
	verify(ctx, t, cl, l, class, tenants, true)
	for _, single := range append(singles, large) {
		verify(ctx, t, cl, l, single, []string{""}, true)
	}
	gaugeHolds("the grouped gauge after a reload equals the gauge before the unload")
	eventuallyLoaded(ctx, t, compose, 1, 1, "idle shards unload after a full read")
	setOverrides(ctx, t, compose, 1, idleTTL)
	eventuallyLoaded(ctx, t, compose, 1, 0, "back at the default max_shard_objects the large collection unloads once idle")
}

// TestKillsWhileUnloadingKeepAcknowledgedWrites is best effort on timing; db's TestLazyLoadShard_CrashImageDuringUnloadKeepsAcknowledgedWrites pins the crash points.
func TestKillsWhileUnloadingKeepAcknowledgedWrites(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	compose := start(ctx, t, newCompose(t, true, 1, idleTTL))
	node := compose.GetWeaviate()
	var client atomic.Pointer[apiclient.Weaviate]
	client.Store(newClient(node.URI()))
	const class = "Kill"
	l := newLedger()
	tenants := seedClass(ctx, t, client.Load(), l, class, 40, 2, 1, nil)

	var killing atomic.Bool
	started := time.Now()
	stopWriters := make([]func() error, 4)
	for i := range stopWriters {
		stopWriters[i] = every(ctx, t, 200*time.Millisecond, func(ctx context.Context) error {
			cl := client.Load()
			tenant := tenants[(int(time.Since(started)/(3*time.Second))+rand.Intn(10))%len(tenants)]
			if err := writeObjects(ctx, cl, l, class, tenant, 1, nil); err != nil && !killing.Load() && cl == client.Load() {
				return err
			}
			return nil
		})
	}

	zero := time.Duration(0)
	for round := range 3 {
		prev := -1.0
		require.EventuallyWithT(t, func(ct *assert.CollectT) {
			v, _, err := metric(ctx, node, metricUnloads, `result="ok"`)
			require.NoError(ct, err)
			advanced := prev >= 0 && v > prev
			prev = v
			require.True(ct, advanced, "no unload completed since the previous scrape")
		}, 5*time.Minute, 250*time.Millisecond, "round %d: shards are unloading under the write load", round)

		killing.Store(true)
		require.NoError(t, compose.RestartAt(ctx, 0, &zero))
		client.Store(newClient(compose.GetWeaviate().URI()))
		killing.Store(false)
	}
	for _, stop := range stopWriters {
		require.NoError(t, stop(), "a write failed outside a kill")
	}

	verify(ctx, t, client.Load(), l, class, tenants, false)
	eventuallyLoaded(ctx, t, compose, 1, len(tenants), "the read-back loads every shard")
	eventuallyLoaded(ctx, t, compose, 1, 0, "the restarted collector unloads startup-loaded and on-demand-loaded shards")
}
