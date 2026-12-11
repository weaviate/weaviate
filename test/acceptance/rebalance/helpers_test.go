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

// Package rebalance holds the end-to-end tests of licensed cluster rebalancing.
package rebalance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	httptransport "github.com/go-openapi/runtime/client"
	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiclient "github.com/weaviate/weaviate/client"
	"github.com/weaviate/weaviate/client/cluster"
	"github.com/weaviate/weaviate/client/replication"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
)

const (
	clusterSize   = 3
	overridesPath = "/etc/weaviate/runtime-overrides.yaml"
	// memLimit is the same on every node, so the planner's memory precondition holds.
	memLimit = "2GiB"
)

func newCompose() *docker.Compose {
	return docker.New().
		WithWeaviateCluster(clusterSize).
		WithWeaviateLicense().
		WithWeaviateEnv("REPLICA_MOVEMENT_ENABLED", "true").
		WithWeaviateEnv("GOMEMLIMIT", memLimit)
}

func start(ctx context.Context, t *testing.T, b *docker.Compose) *docker.DockerCompose {
	t.Helper()
	compose, err := b.Start(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			compose.DumpWeaviateLogs(context.Background(), &testLogWriter{t: t}, 150)
		}
		if err := compose.Terminate(context.Background()); err != nil {
			t.Errorf("terminate test containers: %v", err)
		}
	})
	return compose
}

type testLogWriter struct{ t *testing.T }

func (w *testLogWriter) Write(p []byte) (int, error) {
	w.t.Log(string(p))
	return len(p), nil
}

func newClient(uri string) *apiclient.Weaviate {
	return apiclient.New(httptransport.New(uri, "/v1", []string{"http"}), strfmt.Default)
}

func overrides(enabled bool) []byte {
	return fmt.Appendf(nil, "replica_rebalance_enabled: %t\n", enabled)
}

func planBody() *models.ReplicationRebalanceRequest {
	return &models.ReplicationRebalanceRequest{
		SourceNodes: []string{docker.Weaviate0},
		TargetNodes: []string{docker.Weaviate1, docker.Weaviate2},
	}
}

// createPlan returns an HTTP error answer as a status code, not an error. The plan ID is set only on 202.
func createPlan(ctx context.Context, cl *apiclient.Weaviate) (int, string, error) {
	resp, err := cl.Replication.CreateRebalancePlan(replication.NewCreateRebalancePlanParams().WithContext(ctx).WithBody(planBody()), nil)
	if err == nil {
		return http.StatusAccepted, resp.Payload.ID, nil
	}
	var coded interface{ Code() int }
	if errors.As(err, &coded) {
		return coded.Code(), "", nil
	}
	return 0, "", err
}

func eventuallyCreated(ctx context.Context, t *testing.T, cl *apiclient.Weaviate) string {
	t.Helper()
	var id string
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		code, planID, err := createPlan(ctx, cl)
		require.NoError(ct, err)
		require.Equal(ct, http.StatusAccepted, code)
		id = planID
	}, time.Minute, 250*time.Millisecond, "create never answered 202")
	return id
}

// consistentPlan reads the leader's plan through cl.
func consistentPlan(ctx context.Context, cl *apiclient.Weaviate) (*models.ReplicationRebalancePlan, error) {
	consistent := true
	resp, err := cl.Replication.GetRebalancePlan(replication.NewGetRebalancePlanParams().WithContext(ctx).WithConsistency(&consistent), nil)
	if err != nil {
		return nil, err
	}
	return resp.Payload, nil
}

func leaderName(ctx context.Context, t *testing.T, cl *apiclient.Weaviate) string {
	t.Helper()
	var leader string
	require.EventuallyWithT(t, func(ct *assert.CollectT) {
		resp, err := cl.Cluster.ClusterGetStatistics(cluster.NewClusterGetStatisticsParams().WithContext(ctx), nil)
		require.NoError(ct, err)
		for _, s := range resp.Payload.Statistics {
			if name, ok := s.LeaderID.(string); ok && name != "" {
				leader = name
				return
			}
		}
		require.Fail(ct, "no node reports a leader")
	}, time.Minute, 250*time.Millisecond, "/v1/cluster/statistics never reported a leader")
	return leader
}

func describe(p *models.ReplicationRebalancePlan) string {
	var b strings.Builder
	fmt.Fprintf(&b, "state %s, reason %q", p.State, p.Reason)
	for _, n := range p.Nodes {
		fmt.Fprintf(&b, "; %s: diskTotal=%d diskAvailable=%d diskWarning=%d%% memoryLimit=%d error=%q",
			n.Node, n.DiskTotalBytes, n.DiskAvailableBytes, n.DiskWarningPercentage, n.MemoryLimitBytes, n.Error)
	}
	for _, r := range p.Baseline {
		fmt.Fprintf(&b, "; baseline %s: disk=%.4f replicas=%d", r.Node, r.DiskUtilisation, r.ReplicaCount)
	}
	return b.String()
}
