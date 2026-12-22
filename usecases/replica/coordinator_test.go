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

package replica_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
)

type errorType string

const (
	broadcastError          errorType = "broadcast"
	commitError             errorType = "commit"
	broadcastAndCommitError errorType = "both"
)

func Test_coordinatorPush(t *testing.T) {
	class := "C1"
	shard := "S1"
	requestId := "R1"

	fakeObj := &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:    "8c29da7a-600a-43dc-85fb-83ab2b08c294",
			Class: class,
			Properties: map[string]interface{}{
				"stringField": "somevalue",
			},
		},
	}

	logger, _ := test.NewNullLogger()

	promMetrics := monitoring.GetMetrics()
	metrics, err := replica.NewMetrics(promMetrics)
	require.NoError(t, err)

	setupRouter := func(cl types.ConsistencyLevel, replicas []types.Replica) *types.MockRouter {
		mockRouter := types.NewMockRouter(t)

		routingPlanOptions := types.RoutingPlanBuildOptions{Shard: shard, Tenant: "", ConsistencyLevel: cl, DirectCandidateNode: ""}
		mockRouter.EXPECT().BuildRoutingPlanOptions(shard, shard, cl, "").Return(routingPlanOptions).Once()
		writeRoutingPlan := types.WriteRoutingPlan{
			Shard:               shard,
			Tenant:              "",
			ReplicaSet:          types.WriteReplicaSet{Replicas: replicas},
			ConsistencyLevel:    cl,
			IntConsistencyLevel: cl.ToInt(len(replicas)),
		}
		mockRouter.EXPECT().BuildWriteRoutingPlan(routingPlanOptions).Return(writeRoutingPlan, nil).Once()

		return mockRouter
	}

	broadcast := func(client replica.Client) func(ctx context.Context, host, requestID string) error {
		return func(ctx context.Context, host, requestID string) error {
			resp, err := client.PutObject(ctx, host, class, shard, requestID, fakeObj, 0)
			if err == nil {
				err = resp.FirstError()
			}
			if err != nil {
				return fmt.Errorf("%q: %w", host, err)
			}
			return nil
		}
	}

	commit := func(client replica.Client) func(ctx context.Context, host, requestID string) (replica.SimpleResponse, error) {
		return func(ctx context.Context, host, requestID string) (replica.SimpleResponse, error) {
			resp := replica.SimpleResponse{}
			err := client.Commit(ctx, host, class, shard, requestID, &resp)
			if err == nil {
				err = resp.FirstError()
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", host, err)
			}
			return resp, err
		}
	}

	success := func(w http.ResponseWriter, r *http.Request) {
		b, err := json.Marshal(replica.SimpleResponse{})
		require.NoError(t, err)
		w.Write(b)
	}

	failure := func(status int, msg string, typ errorType) func(w http.ResponseWriter, r *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) {
			if typ == broadcastError && strings.Contains(r.URL.Path, "commit") {
				success(w, r)
				return
			}
			if typ == commitError && !strings.Contains(r.URL.Path, "commit") {
				success(w, r)
				return
			}
			w.WriteHeader(status)
			b, err := json.Marshal(replica.SimpleResponse{
				Errors: []replicaerrors.Error{{Msg: msg}},
			})
			require.NoError(t, err)
			w.Write(b)
		}
	}

	read := func(x replica.Result[replica.SimpleResponse], successes []replica.SimpleResponse, failures []replica.SimpleResponse) ([]replica.SimpleResponse, []replica.SimpleResponse, bool, error) {
		var err error
		decreaseLevel := true
		if x.Err != nil {
			failures = append(failures, x.Value)
			if len(x.Value.Errors) == 0 {
				err = x.Err
			}
			decreaseLevel = false
		}
		return successes, failures, decreaseLevel, err
	}

	flatten := func(batchSize int, rs []replica.SimpleResponse, defaultError error) []error {
		errs := make([]error, 0, batchSize)
		for _, r := range rs {
			if e := r.FirstError(); e != nil {
				errs = append(errs, e)
			}
		}
		if len(errs) == 0 && defaultError != nil {
			for i := 0; i < batchSize; i++ {
				errs = append(errs, defaultError)
			}
		}
		return errs
	}

	eventualSuccess := func(failures int, typ errorType) func(w http.ResponseWriter, r *http.Request) {
		count := 0
		return func(w http.ResponseWriter, r *http.Request) {
			if count < failures {
				failure(http.StatusInternalServerError, "temporary failure", typ)(w, r)
				count++
				return
			}
			success(w, r)
		}
	}

	newServer := func(handler func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(handler))
	}

	teapotFailure := failure(http.StatusTeapot, "what a weird error", broadcastError)
	internalBroadcastFailure := failure(http.StatusInternalServerError, "internal server error", broadcastError)
	internalCommitFailure := failure(http.StatusInternalServerError, "internal server error", commitError)

	for _, tt := range []struct {
		name      string
		cl        types.ConsistencyLevel
		node1     *httptest.Server
		node2     *httptest.Server
		node3     *httptest.Server
		shouldErr bool
	}{
		{
			"SUCCESS:CL.ALL;eventually successful broadcast and commit errors",
			types.ConsistencyLevelAll,
			newServer(eventualSuccess(0, broadcastAndCommitError)),
			newServer(eventualSuccess(1, broadcastAndCommitError)),
			newServer(eventualSuccess(2, broadcastAndCommitError)),
			false,
		},
		{
			"FAILURE:CL.ALL;non-retriable broadcast error",
			types.ConsistencyLevelAll,
			newServer(success),
			newServer(success),
			newServer(teapotFailure),
			true,
		},
		{
			"SUCCESS:CL.QUORUM;broadcast failure on one node",
			types.ConsistencyLevelQuorum,
			newServer(success),
			newServer(success),
			newServer(internalBroadcastFailure),
			false,
		},
		{
			"SUCCESS:CL.QUORUM;commit failure on one node",
			types.ConsistencyLevelQuorum,
			newServer(success),
			newServer(success),
			newServer(internalCommitFailure),
			false,
		},
		{
			"SUCCESS:CL.ONE;two broadcast failures",
			types.ConsistencyLevelOne,
			newServer(success),
			newServer(internalBroadcastFailure),
			newServer(internalBroadcastFailure),
			false,
		},
		{
			"SUCCESS:CL.ONE;one broadcast and one commit failures",
			types.ConsistencyLevelOne,
			newServer(success),
			newServer(internalBroadcastFailure),
			newServer(internalCommitFailure),
			false,
		},
		{
			"SUCCESS:CL.ONE;two commit failures",
			types.ConsistencyLevelOne,
			newServer(success),
			newServer(internalCommitFailure),
			newServer(internalCommitFailure),
			false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cl := tt.cl
			defer func() {
				tt.node1.Close()
				tt.node2.Close()
				tt.node3.Close()
			}()

			replicas := []types.Replica{
				{NodeName: "node1", ShardName: shard, HostAddr: tt.node1.URL[7:]},
				{NodeName: "node2", ShardName: shard, HostAddr: tt.node2.URL[7:]},
				{NodeName: "node3", ShardName: shard, HostAddr: tt.node3.URL[7:]},
			}
			// shuffle the replicas to ensure no ordering dependency
			for i := range replicas {
				j := rand.Intn(i + 1)
				replicas[i], replicas[j] = replicas[j], replicas[i]
			}

			client, err := clients.NewReplicationClient(&http.Client{})
			require.NoError(t, err)
			coordinator := replica.NewWriteCoordinator[replica.SimpleResponse, error](
				client,
				setupRouter(cl, replicas),
				metrics,
				class,
				shard,
				requestId,
				logger,
			)

			errs, err := coordinator.Push(context.Background(), cl, broadcast(client), commit(client), read, flatten, 1)
			if tt.shouldErr {
				require.NoError(t, err)
				require.Greater(t, len(errs), 0)
				return
			}
			require.NoError(t, err)
			require.Len(t, errs, 0)
		})
	}
}

func Test_coordinatorPull(t *testing.T) {
	class := "C1"
	shard := "S1"
	requestId := "R1"

	fakeObj := &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:    "8c29da7a-600a-43dc-85fb-83ab2b08c294",
			Class: class,
			Properties: map[string]interface{}{
				"stringField": "somevalue",
			},
		},
	}

	logger, _ := test.NewNullLogger()

	promMetrics := monitoring.GetMetrics()
	metrics, err := replica.NewMetrics(promMetrics)
	require.NoError(t, err)

	setupRouter := func(cl types.ConsistencyLevel, replicas []types.Replica) *types.MockRouter {
		mockRouter := types.NewMockRouter(t)

		routingPlanOptions := types.RoutingPlanBuildOptions{Shard: shard, Tenant: "", ConsistencyLevel: cl, DirectCandidateNode: "", AllowTenantActivation: true}
		mockRouter.EXPECT().BuildRoutingPlanOptions(shard, shard, cl, "").Return(routingPlanOptions).Once()
		readRoutingPlan := types.ReadRoutingPlan{
			Shard:               shard,
			Tenant:              "",
			ReplicaSet:          types.ReadReplicaSet{Replicas: replicas},
			ConsistencyLevel:    cl,
			IntConsistencyLevel: cl.ToInt(len(replicas)),
		}
		mockRouter.EXPECT().BuildReadRoutingPlan(routingPlanOptions).Return(readRoutingPlan, nil).Once()

		return mockRouter
	}

	op := func(client replica.Client) func(ctx context.Context, host string, fullRead bool) (types.RepairResponse, error) {
		return func(ctx context.Context, host string, fullRead bool) (types.RepairResponse, error) {
			xs, err := client.DigestObjects(ctx, host, class, shard, []strfmt.UUID{fakeObj.Object.ID}, 0, 0)
			var x types.RepairResponse
			if len(xs) == 1 {
				x = xs[0]
			}
			return x, err
		}
	}

	success := func(w http.ResponseWriter, r *http.Request) {
		b, err := json.Marshal([]types.RepairResponse{{
			ID: fakeObj.Object.ID.String(),
		}})
		require.NoError(t, err)
		w.Write(b)
	}

	failure := func(status int, msg string) func(w http.ResponseWriter, r *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, msg, status)
		}
	}

	eventualSuccess := func(failures int) func(w http.ResponseWriter, r *http.Request) {
		count := 0
		return func(w http.ResponseWriter, r *http.Request) {
			if count < failures {
				failure(http.StatusInternalServerError, "temporary failure")(w, r)
				count++
				return
			}
			success(w, r)
		}
	}

	newServer := func(handler func(w http.ResponseWriter, r *http.Request)) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(handler))
	}

	teapotFailure := failure(http.StatusTeapot, "what a weird error")
	internalServerFailure := failure(http.StatusInternalServerError, "internal server error")

	for _, tt := range []struct {
		name      string
		cl        types.ConsistencyLevel
		node1     *httptest.Server
		node2     *httptest.Server
		node3     *httptest.Server
		shouldErr bool
	}{
		{
			"SUCCESS:CL.ALL;eventually successful errors",
			types.ConsistencyLevelAll,
			newServer(eventualSuccess(0)),
			newServer(eventualSuccess(1)),
			newServer(eventualSuccess(2)),
			false,
		},
		{
			"SUCCESS:CL.QUORUM;retriable failure on first node",
			types.ConsistencyLevelQuorum,
			newServer(internalServerFailure),
			newServer(success),
			newServer(success),
			false,
		},
		{
			"SUCCESS:CL.ONE;retriable failures on first and second nodes",
			types.ConsistencyLevelOne,
			newServer(internalServerFailure),
			newServer(internalServerFailure),
			newServer(success),
			false,
		},
		{
			"SUCCESS:CL.ONE;non-retriable error on first node",
			types.ConsistencyLevelOne,
			newServer(teapotFailure),
			newServer(success),
			newServer(success),
			false,
		},
		// TODO(tommy/mooga): This test immediately below currently succeeds after ~6-7 seconds. Is this expected or is it a bug?
		{
			"SUCCESS:CL.ONE;first is eventually successful, others fail",
			types.ConsistencyLevelOne,
			newServer(eventualSuccess(3)),
			newServer(internalServerFailure),
			newServer(internalServerFailure),
			false,
		},
		// {
		// 	"FAILURE:CL.ALL;one non-retriable error",
		// 	types.ConsistencyLevelAll,
		// 	newServer(success),
		// 	newServer(success),
		// 	newServer(teapotFailure),
		// 	true,
		// },
		// {
		// 	"FAILURE:CL.QUORUM;two non-retriable errors",
		// 	types.ConsistencyLevelQuorum,
		// 	newServer(success),
		// 	newServer(teapotFailure),
		// 	newServer(teapotFailure),
		// 	true,
		// },
		// {
		// 	"FAILURE:CL.ONE;all non-retriable errors",
		// 	types.ConsistencyLevelOne,
		// 	newServer(teapotFailure),
		// 	newServer(teapotFailure),
		// 	newServer(teapotFailure),
		// 	true,
		// },
	} {
		t.Run(tt.name, func(t *testing.T) {
			cl := tt.cl
			defer func() {
				tt.node1.Close()
				tt.node2.Close()
				tt.node3.Close()
			}()

			replicas := []types.Replica{
				{NodeName: "node1", ShardName: shard, HostAddr: tt.node1.URL[7:]},
				{NodeName: "node2", ShardName: shard, HostAddr: tt.node2.URL[7:]},
				{NodeName: "node3", ShardName: shard, HostAddr: tt.node3.URL[7:]},
			}

			client, err := clients.NewReplicationClient(&http.Client{})
			require.NoError(t, err)
			coordinator := replica.NewReadCoordinator[types.RepairResponse](
				setupRouter(cl, replicas),
				metrics,
				class,
				shard,
				requestId,
				logger,
			)

			ch, _, err := coordinator.Pull(context.Background(), cl, op(client), "", 100*time.Second)
			resps := []replica.Result[types.RepairResponse]{}
			level := cl.ToInt(len(replicas))
			for {
				res, ok := <-ch
				if !ok {
					break
				}
				resps = append(resps, res)
				level--
				if level == 0 {
					break
				}
			}
			var firstError error
			ids := []string{}
			for _, resp := range resps {
				if firstError == nil {
					firstError = resp.Err
				}
				if resp.Err == nil {
					ids = append(ids, resp.Value.ID)
				}
			}
			if tt.shouldErr {
				require.NoError(t, err)
				require.Error(t, firstError)
				return
			}
			require.NoError(t, err)
			require.Len(t, ids, cl.ToInt(len(replicas)))
			for i, id := range ids {
				require.Equal(t, fakeObj.Object.ID.String(), id, i)
			}
		})
	}
}

// The other half of the rule: a replica that is merely behind answers unprocessable, which carries
// no readiness marker, so it must not count against the level -- during a rolling restart a quorum
// lags for a moment and the ladder is there to outlast it.
func TestPullOutlastsReplicasThatAreMerelyBehindTheSchema(t *testing.T) {
	const (
		cls   = "C1"
		shard = "S1"
	)

	hosts := []types.Replica{
		{NodeName: "A", ShardName: shard, HostAddr: "a:7001"},
		{NodeName: "B", ShardName: shard, HostAddr: "b:7001"},
		{NodeName: "C", ShardName: shard, HostAddr: "c:7001"},
	}

	logger, _ := test.NewNullLogger()
	metrics, err := replica.NewMetrics(nil)
	require.NoError(t, err)

	options := types.RoutingPlanBuildOptions{Shard: shard, ConsistencyLevel: types.ConsistencyLevelQuorum, AllowTenantActivation: true}
	router := types.NewMockRouter(t)
	router.EXPECT().BuildRoutingPlanOptions(shard, shard, types.ConsistencyLevelQuorum, "").Return(options).Once()
	router.EXPECT().BuildReadRoutingPlan(options).Return(types.ReadRoutingPlan{
		Shard:               shard,
		ReplicaSet:          types.ReadReplicaSet{Replicas: hosts},
		ConsistencyLevel:    types.ConsistencyLevelQuorum,
		IntConsistencyLevel: 2,
	}, nil).Once()

	c := replica.NewReadCoordinator[int](router, metrics, cls, shard, "", logger)

	// This is what a node that has not caught up answers. It contains no not-ready message,
	// and each host sends it four times before it serves.
	lagging := &clients.HTTPError{
		Code: http.StatusUnprocessableEntity,
		Body: []byte("local " + shard + " shard not found"),
	}
	const refusalsPerHost = 4
	var mu sync.Mutex
	asked := map[string]int{}
	op := func(ctx context.Context, host string, _ bool) (int, error) {
		mu.Lock()
		asked[host]++
		behind := asked[host] <= refusalsPerHost
		mu.Unlock()
		if behind {
			return 0, lagging
		}
		return 1, nil
	}

	replyCh, level, err := c.Pull(context.Background(), types.ConsistencyLevelQuorum, op, "", time.Minute)
	require.NoError(t, err)
	require.Equal(t, 2, level)

	var successes int
	for res := range replyCh {
		if res.Err == nil {
			successes++
		}
	}

	require.Equal(t, level, successes,
		"a quorum that was behind for several retries must still be reached, not abandoned")
}

// TestPullFailsOverOffARefusingReplica pins that Pull still reaches the one replica that serves
// when the other two refuse with node not ready, and returns well before the caller's timeout.
func TestPullFailsOverOffARefusingReplica(t *testing.T) {
	const (
		cls   = "C1"
		shard = "S1"
	)

	hosts := []types.Replica{
		{NodeName: "A", ShardName: shard, HostAddr: "a:7001"},
		{NodeName: "B", ShardName: shard, HostAddr: "b:7001"},
		{NodeName: "C", ShardName: shard, HostAddr: "c:7001"},
	}

	logger, _ := test.NewNullLogger()
	metrics, err := replica.NewMetrics(nil)
	require.NoError(t, err)

	options := types.RoutingPlanBuildOptions{Shard: shard, ConsistencyLevel: types.ConsistencyLevelQuorum, AllowTenantActivation: true}
	router := types.NewMockRouter(t)
	router.EXPECT().BuildRoutingPlanOptions(shard, shard, types.ConsistencyLevelQuorum, "").Return(options).Once()
	router.EXPECT().BuildReadRoutingPlan(options).Return(types.ReadRoutingPlan{
		Shard:               shard,
		ReplicaSet:          types.ReadReplicaSet{Replicas: hosts},
		ConsistencyLevel:    types.ConsistencyLevelQuorum,
		IntConsistencyLevel: 2,
	}, nil).Once()

	c := replica.NewReadCoordinator[int](router, metrics, cls, shard, "", logger)

	// Only B can answer; A and C are restarting and say so.
	notReady := fmt.Errorf("status code: 503, error: 503 %s", replica.NodeNotReadyMsg)
	op := func(ctx context.Context, host string, _ bool) (int, error) {
		if host == "b:7001" {
			return 1, nil
		}
		return 0, notReady
	}

	started := time.Now()
	replyCh, level, err := c.Pull(context.Background(), types.ConsistencyLevelQuorum, op, "", time.Minute)
	require.NoError(t, err)
	require.Equal(t, 2, level)

	var replies, succeeded int
	for r := range replyCh {
		replies++
		if r.Err == nil {
			succeeded++
		}
	}
	elapsed := time.Since(started)

	require.Equal(t, level, replies, "one reply per worker, as the caller depends on")
	require.NotZero(t, succeeded,
		"the replica that can serve must be reached, so a caller needing one answer gets it")
	require.Less(t, elapsed, 10*time.Second,
		"a refusing replica must not be retried into the caller's timeout (took %s)", elapsed)
}

const (
	metricReadsSucceedAll  = "weaviate_replication_coordinator_reads_succeed_all"
	metricReadsSucceedSome = "weaviate_replication_coordinator_reads_succeed_some"
	metricReadsFailed      = "weaviate_replication_coordinator_reads_failed"
	metricReadDuration     = "weaviate_replication_coordinator_reads_duration_seconds"
)

func TestPullCountsEverySuccessfulReply(t *testing.T) {
	const (
		cls   = "C1"
		shard = "S1"
	)
	a := types.Replica{NodeName: "A", ShardName: shard, HostAddr: "a:7001"}
	b := types.Replica{NodeName: "B", ShardName: shard, HostAddr: "b:7001"}
	c := types.Replica{NodeName: "C", ShardName: shard, HostAddr: "c:7001"}

	transient := errors.New("connection reset by peer")
	notReady := fmt.Errorf("status code: 503, error: 503 %s", replica.NodeNotReadyMsg)
	ok := func(int) error { return nil }
	always := func(err error) func(int) error { return func(int) error { return err } }
	failsOnce := func(attempt int) error {
		if attempt == 1 {
			return transient
		}
		return nil
	}

	tests := []struct {
		name     string
		cl       types.ConsistencyLevel
		replicas []types.Replica
		// answer returns the error a host gives on its nth attempt, counted from 1.
		answer      map[string]func(attempt int) error
		wantCounter string
	}{
		{
			name:        "one: backup answers after the first host fails",
			cl:          types.ConsistencyLevelOne,
			replicas:    []types.Replica{a, b, c},
			answer:      map[string]func(int) error{a.HostAddr: always(transient), b.HostAddr: ok, c.HostAddr: ok},
			wantCounter: metricReadsSucceedAll,
		},
		{
			name:        "one: the only host answers on retry",
			cl:          types.ConsistencyLevelOne,
			replicas:    []types.Replica{a},
			answer:      map[string]func(int) error{a.HostAddr: failsOnce},
			wantCounter: metricReadsSucceedAll,
		},
		{
			name:        "one: backup answers after the first host cannot serve",
			cl:          types.ConsistencyLevelOne,
			replicas:    []types.Replica{a, b, c},
			answer:      map[string]func(int) error{a.HostAddr: always(notReady), b.HostAddr: ok, c.HostAddr: ok},
			wantCounter: metricReadsSucceedAll,
		},
		{
			name:        "quorum: one first try, one from the retry queue",
			cl:          types.ConsistencyLevelQuorum,
			replicas:    []types.Replica{a, b, c},
			answer:      map[string]func(int) error{a.HostAddr: ok, b.HostAddr: always(transient), c.HostAddr: ok},
			wantCounter: metricReadsSucceedAll,
		},
		{
			name:        "all: both workers answer on retry",
			cl:          types.ConsistencyLevelAll,
			replicas:    []types.Replica{a, b},
			answer:      map[string]func(int) error{a.HostAddr: failsOnce, b.HostAddr: failsOnce},
			wantCounter: metricReadsSucceedAll,
		},
		{
			name:        "quorum: only one replica can serve",
			cl:          types.ConsistencyLevelQuorum,
			replicas:    []types.Replica{a, b, c},
			answer:      map[string]func(int) error{a.HostAddr: always(notReady), b.HostAddr: ok, c.HostAddr: always(notReady)},
			wantCounter: metricReadsSucceedSome,
		},
		{
			name:        "one: no replica can serve",
			cl:          types.ConsistencyLevelOne,
			replicas:    []types.Replica{a, b, c},
			answer:      map[string]func(int) error{a.HostAddr: always(notReady), b.HostAddr: always(notReady), c.HostAddr: always(notReady)},
			wantCounter: metricReadsFailed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			reg := prometheus.NewPedanticRegistry()
			metrics, err := replica.NewMetrics(&monitoring.PrometheusMetrics{Registerer: reg})
			require.NoError(t, err)

			options := types.RoutingPlanBuildOptions{Shard: shard, ConsistencyLevel: tc.cl, AllowTenantActivation: true}
			router := types.NewMockRouter(t)
			router.EXPECT().BuildRoutingPlanOptions(shard, shard, tc.cl, "").Return(options).Once()
			router.EXPECT().BuildReadRoutingPlan(options).Return(types.ReadRoutingPlan{
				Shard:               shard,
				ReplicaSet:          types.ReadReplicaSet{Replicas: tc.replicas},
				ConsistencyLevel:    tc.cl,
				IntConsistencyLevel: tc.cl.ToInt(len(tc.replicas)),
			}, nil).Once()

			var mu sync.Mutex
			attempts := map[string]int{}
			op := func(_ context.Context, host string, _ bool) (int, error) {
				mu.Lock()
				attempts[host]++
				n := attempts[host]
				mu.Unlock()
				if err := tc.answer[host](n); err != nil {
					return 0, err
				}
				return 1, nil
			}

			coord := replica.NewReadCoordinator[int](router, metrics, cls, shard, "", logger)
			replyCh, _, err := coord.Pull(context.Background(), tc.cl, op, "", time.Minute)
			require.NoError(t, err)
			for range replyCh {
			}

			// Not a package-level helper: newer branches declare gatheredMetric.
			gathered := func(t require.TestingT, name string) (counter float64, samples uint64) {
				families, err := reg.Gather()
				require.NoError(t, err)
				for _, fam := range families {
					if fam.GetName() == name {
						require.Len(t, fam.GetMetric(), 1)
						m := fam.GetMetric()[0]
						return m.GetCounter().GetValue(), m.GetHistogram().GetSampleCount()
					}
				}
				return 0, 0
			}

			// The counters are bumped after replyCh closes, just before the duration.
			require.EventuallyWithT(t, func(ct *assert.CollectT) {
				_, samples := gathered(ct, metricReadDuration)
				assert.Equal(ct, uint64(1), samples)
			}, 5*time.Second, 10*time.Millisecond)

			for _, name := range []string{metricReadsSucceedAll, metricReadsSucceedSome, metricReadsFailed} {
				want := 0.0
				if name == tc.wantCounter {
					want = 1
				}
				got, _ := gathered(t, name)
				require.Equal(t, want, got, name)
			}
		})
	}
}
