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

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/getsentry/sentry-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/types"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	entSentry "github.com/weaviate/weaviate/entities/sentry"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// QueryReadOnlyClass will verify that class is non empty and then build a Query that will be directed to the leader to
// ensure we will read the class with strong consistency
func (s *Raft) ReadOnlyClassesFromLeader(classes ...string) (map[string]versioned.Class, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.read_only_classes"),
			sentry.WithDescription("Query class schema"),
		)
		transaction.SetData("classes", classes)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	if len(classes) == 0 {
		return nil, fmt.Errorf("empty classes names: %w", schema.ErrBadRequest)
	}

	// remove dedup and empty
	slices.Sort(classes)
	classes = slices.Compact(classes)
	if len(classes) == 0 {
		return map[string]versioned.Class{}, fmt.Errorf("empty classes names: %w", schema.ErrBadRequest)
	}

	if len(classes) > 1 && classes[0] == "" {
		classes = classes[1:]
	}

	// Build the query and execute it
	req := cmd.QueryReadOnlyClassesRequest{Classes: classes}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return map[string]versioned.Class{}, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_CLASSES,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return map[string]versioned.Class{}, fmt.Errorf("failed to execute query: %w", err)
	}

	// Empty payload doesn't unmarshal to an empty struct and will instead result in an error.
	// We have an empty payload when the requested class if not present in the schema.
	// In that case return a nil pointer and no error.
	if len(queryResp.Payload) == 0 {
		return nil, nil
	}

	// Unmarshal the response
	resp := cmd.QueryReadOnlyClassResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return map[string]versioned.Class{}, fmt.Errorf("failed to unmarshal query result: %w", err)
	}
	return resp.Classes, nil
}

// SchemaFromLeader build a Query to read the schema that will be directed to the leader to ensure we will read the class
// with strong consistency
func (s *Raft) SchemaFromLeader() (models.Schema, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.schema"),
			sentry.WithDescription("Query the schema"),
		)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	command := &cmd.QueryRequest{
		Type: cmd.QueryRequest_TYPE_GET_SCHEMA,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return models.Schema{}, fmt.Errorf("failed to execute query: %w", err)
	}

	// Unmarshal the response
	resp := cmd.QuerySchemaResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return models.Schema{}, fmt.Errorf("failed to unmarshal query result: %w", err)
	}
	return resp.Schema, nil
}

// TenantsFromLeader build a Query to read the tenants of a given class that will be directed to the leader to ensure we
// will read the class with strong consistency
func (s *Raft) TenantsFromLeader(class string, tenants []string) ([]*models.Tenant, uint64, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.tenants"),
			sentry.WithDescription("Query the status of tenants in a given class"),
		)
		transaction.SetData("class", class)
		transaction.SetData("tenants", tenants)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	// Build the query and execute it
	req := cmd.QueryTenantsRequest{Class: class, Tenants: tenants}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return []*models.Tenant{}, 0, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_TENANTS,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return []*models.Tenant{}, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	// Unmarshal the response
	resp := cmd.QueryTenantsResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return []*models.Tenant{}, 0, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return resp.Tenants, resp.ShardVersion, nil
}

// ShardOwnerFromLeader build a Query to read the tenants of a given class that will be directed to the leader to ensure we
// will read the tenant with strong consistency and return the shard owner node
func (s *Raft) ShardOwnerFromLeader(class, shard string) (string, uint64, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.shard_owner"),
			sentry.WithDescription("Query the owner of a given shard in a given class"),
		)
		transaction.SetData("class", class)
		transaction.SetData("shard", shard)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	// Build the query and execute it
	req := cmd.QueryShardOwnerRequest{Class: class, Shard: shard}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return "", 0, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_SHARD_OWNER,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return "", 0, fmt.Errorf("failed to execute query: %w", err)
	}

	// Unmarshal the response
	resp := cmd.QueryShardOwnerResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return "", 0, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return resp.Owner, resp.ShardVersion, nil
}

// TenantsShardsFromLeader build a Query to read the tenants and their activity status of a given class.
// The request will be directed to the leader to ensure we  will read the tenant with strong consistency and return the
// shard owner node
func (s *Raft) TenantsShardsFromLeader(class string, tenants ...string) (map[string]string, uint64, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.tenants_shards"),
			sentry.WithDescription("Query the tenants of a given class"),
		)
		transaction.SetData("class", class)
		transaction.SetData("tenants", tenants)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	// Build the query and execute it
	req := cmd.QueryTenantsShardsRequest{Class: class, Tenants: tenants}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_TENANTS_SHARDS,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	// Unmarshal the response
	resp := cmd.QueryTenantsShardsResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return resp.TenantsActivityStatus, resp.SchemaVersion, nil
}

// ShardingStateFromLeader build a Query to read the sharding state of a given class.
// The request will be directed to the leader to ensure we  will read the shard state with strong consistency and return the
// state and it's version.
func (s *Raft) ShardingStateFromLeader(class string) (*sharding.State, uint64, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.sharding_state"),
			sentry.WithDescription("Query the sharding state of a given class"),
		)
		transaction.SetData("class", class)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	// Build the query and execute it
	req := cmd.QueryShardingStateRequest{Class: class}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_SHARDING_STATE,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	// Unmarshal the response
	resp := cmd.QueryShardingStateResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to unmarshal query result: %w", err)
	}

	return resp.State, resp.Version, nil
}

// ClassVersionsFromLeader returns the current version of the requested classes.
func (s *Raft) ClassVersionsFromLeader(classes ...string) (map[string]uint64, error) {
	ctx := context.Background()
	if entSentry.Enabled() {
		transaction := sentry.StartSpan(ctx, "grpc.client",
			sentry.WithTransactionName("raft.query.class_versions"),
			sentry.WithDescription("Query class versions"),
		)
		transaction.SetData("classes", classes)
		ctx = transaction.Context()
		defer transaction.Finish()
	}
	if len(classes) == 0 {
		return nil, fmt.Errorf("empty classes names: %w", schema.ErrBadRequest)
	}

	// remove dedup and empty
	slices.Sort(classes)
	classes = slices.Compact(classes)
	if len(classes) == 0 {
		return map[string]uint64{}, fmt.Errorf("empty classes names: %w", schema.ErrBadRequest)
	}

	if len(classes) > 1 && classes[0] == "" {
		classes = classes[1:]
	}

	// Build the query and execute it
	req := cmd.QueryClassVersionsRequest{Classes: classes}
	subCommand, err := json.Marshal(&req)
	if err != nil {
		return map[string]uint64{}, fmt.Errorf("marshal request: %w", err)
	}
	command := &cmd.QueryRequest{
		Type:       cmd.QueryRequest_TYPE_GET_CLASS_VERSIONS,
		SubCommand: subCommand,
	}
	queryResp, err := s.Query(ctx, command)
	if err != nil {
		return map[string]uint64{}, fmt.Errorf("failed to execute query: %w", err)
	}

	// Empty payload doesn't unmarshal to an empty struct and will instead result in an error.
	// We have an empty payload when the requested class if not present in the schema.
	// In that case return a nil pointer and no error.
	if len(queryResp.Payload) == 0 {
		return nil, nil
	}

	// Unmarshal the response
	resp := cmd.QueryClassVersionsResponse{}
	err = json.Unmarshal(queryResp.Payload, &resp)
	if err != nil {
		return map[string]uint64{}, fmt.Errorf("failed to unmarshal query result: %w", err)
	}
	return resp.Classes, nil
}

// Query receives a QueryRequest and ensure it is executed on the leader and returns the related QueryResponse
// If any error happens it returns it.
// A namespace read must not run inside an FSM apply, because its wait would stall the catch-up it waits for.
func (s *Raft) Query(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	t := prometheus.NewTimer(
		monitoring.GetMetrics().SchemaReadsLeader.WithLabelValues(req.Type.String()))
	defer t.ObserveDuration()

	if req.Type == cmd.QueryRequest_TYPE_GET_NAMESPACES {
		return s.queryUntilCaughtUp(ctx, req)
	}
	return s.queryOnce(ctx, req)
}

// queryUntilCaughtUp retries while a new leader refuses the query because it has not applied its inherited log. The leader
// holds forwarded queries here too, because the RPC client gives up on refusals before the deadline.
func (s *Raft) queryUntilCaughtUp(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	// The leader RPC waits for a connection that may never come up. Most callers pass no deadline.
	ctx, cancel := utils.BoundIfNoDeadline(ctx, s.store.cfg.ConsistencyWaitTimeout)
	defer cancel()

	var resp *cmd.QueryResponse
	var refusal error
	err := backoff.Retry(func() error {
		var err error
		resp, err = s.queryOnce(ctx, req)
		if errors.Is(err, types.ErrFSMNotCaughtUp) {
			refusal = err
			return err
		}
		refusal = nil
		return backoff.Permanent(err)
	}, backoff.WithContext(backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(25*time.Millisecond),
		backoff.WithMaxInterval(400*time.Millisecond),
		backoff.WithMaxElapsedTime(0),
	), ctx))
	if refusal != nil {
		// Not wrapped, so that the RPC client of a node that forwarded the query does not retry it.
		err = fmt.Errorf("%w: %s", err, refusal.Error())
		s.log.WithField("query_type", req.Type.String()).Warnf("query: gave up on a leader that is still catching up: %s", err)
	}
	return resp, err
}

func (s *Raft) queryOnce(ctx context.Context, req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
	queryType := req.Type.String()
	if s.store.IsLeader() {
		return s.store.Query(req)
	}

	// find out who the leader is
	var leader string
	if err := backoff.Retry(func() error {
		if leader = s.store.Leader(); leader == "" {
			return s.leaderErr()
		}

		return nil
		// pass in the election timeout after applying multiplier
	}, backoffConfig(ctx, s.store.raftConfig().ElectionTimeout)); err != nil {
		reason := leaderQueryFailureReason(ctx, err, false)
		monitoring.GetMetrics().SchemaLeaderQueryFailures.WithLabelValues(queryType, reason).Inc()
		s.log.WithFields(logrus.Fields{
			"query_type": queryType,
			"reason":     reason,
		}).Warnf("query: failed to find leader after retries: %s", err)
		return &cmd.QueryResponse{}, err
	}

	resp, err := s.cl.Query(ctx, leader, req)
	if err != nil {
		reason := leaderQueryFailureReason(ctx, err, true)
		monitoring.GetMetrics().SchemaLeaderQueryFailures.WithLabelValues(queryType, reason).Inc()
		s.log.WithFields(logrus.Fields{
			"leader":     leader,
			"query_type": queryType,
			"reason":     reason,
		}).Errorf("query: failed to query leader: %s", err)
		return &cmd.QueryResponse{}, err
	}
	return resp, err
}

const (
	leaderQueryNoLeader    = "no_leader"
	leaderQueryConnClosed  = "conn_closed"
	leaderQueryCtxCanceled = "ctx_canceled"
	leaderQueryLeaderError = "leader_error"
)

const grpcClientConnClosingDesc = "grpc: the client connection is closing"

func leaderQueryFailureReason(ctx context.Context, err error, leaderKnown bool) string {
	if status.Code(err) == codes.Canceled && strings.Contains(err.Error(), grpcClientConnClosingDesc) {
		return leaderQueryConnClosed
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return leaderQueryCtxCanceled
	}
	if !leaderKnown {
		return leaderQueryNoLeader
	}
	return leaderQueryLeaderError
}
