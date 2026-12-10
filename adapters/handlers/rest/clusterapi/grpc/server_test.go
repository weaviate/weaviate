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

package grpc_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc"
	pb "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	routerTypes "github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	grpcconn "github.com/weaviate/weaviate/grpc/conn"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
	"github.com/weaviate/weaviate/usecases/replica/types"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
	grpcext "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func Test_ServerReplicationService(t *testing.T) {
	port := 8000
	host := fmt.Sprintf("localhost:%d", port)
	logger, _ := test.NewNullLogger()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	state := &state.State{
		ServerConfig: &config.WeaviateConfig{
			Config: config.Config{
				Cluster: cluster.Config{
					DataBindPort: port,
				},
				GRPC: config.GRPC{
					Port:         port,
					MaxMsgSize:   1024 * 1024,
					MaxOpenConns: 10,
				},
			},
		},
		Logger: logger,
	}

	for _, tt := range []struct {
		name                string
		auth                bool
		sendOnly            bool
		switchSendOnlyOff   bool
		clientNoCreds       bool
		wantUnauthenticated bool
	}{
		{name: "no auth"},
		{name: "with auth", auth: true},
		{name: "send only, client without creds", auth: true, sendOnly: true, clientNoCreds: true},
		{name: "verify, client without creds", auth: true, clientNoCreds: true, wantUnauthenticated: true},
		{name: "send only switched off at runtime", auth: true, sendOnly: true, switchSendOnlyOff: true, clientNoCreds: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grpcDialOpts := []grpcext.DialOption{grpcext.WithTransportCredentials(insecure.NewCredentials())}

			if tt.auth {
				pass := "password"
				user := "username"

				state.ServerConfig.Config.Cluster.AuthConfig.BasicAuth.Password = pass
				state.ServerConfig.Config.Cluster.AuthConfig.BasicAuth.Username = user

				if !tt.clientNoCreds {
					authHeader := grpcconn.BasicAuthHeader(user, pass)
					grpcDialOpts = append(grpcDialOpts, grpcext.WithChainUnaryInterceptor(grpcconn.BasicAuthUnaryInterceptor(authHeader)))
				}
			} else {
				state.ServerConfig.Config.Cluster.AuthConfig.BasicAuth.Password = ""
				state.ServerConfig.Config.Cluster.AuthConfig.BasicAuth.Username = ""
			}
			sendOnly := runtime.NewDynamicValue(tt.sendOnly)
			state.ServerConfig.Config.Cluster.AuthConfig.BasicAuth.SendOnly = sendOnly

			mockReplicator := types.NewMockReplicator(t)

			s := grpc.NewServer(grpc.Config{
				State:                              state,
				Replicator:                         mockReplicator,
				FileReplicationRepo:                noIndexRepo{},
				MaintenanceModeEnabledForLocalhost: func() bool { return false },
				NodeReady:                          func() bool { return true },
			})

			manager, err := grpcconn.NewConnManager(10, time.Second, nil, logger, grpcDialOpts...)
			require.NoError(t, err)
			client := clients.NewGRPCReplicationClient(manager)

			go s.Serve()
			defer s.Close(ctx)

			if tt.switchSendOnlyOff {
				ids := []strfmt.UUID{"id1"}
				mockReplicator.EXPECT().DigestObjects(mock.Anything, "C", "S", ids, uint64(0)).Return([]routerTypes.RepairResponse{{ID: "id1"}}, nil).Once()
				_, err := client.DigestObjects(context.Background(), host, "C", "S", ids, 9, 0)
				require.NoError(t, err)

				require.NoError(t, sendOnly.SetValue(false))
				callCtx, callCancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer callCancel()
				_, err = client.DigestObjects(callCtx, host, "C", "S", ids, 9, 0)
				require.Equal(t, codes.Unauthenticated, status.Code(err))
				return
			}

			if tt.wantUnauthenticated {
				// bound the call: if the server wrongly accepts it, the test fails
				// fast instead of waiting for the client's own query timeout
				callCtx, callCancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer callCancel()
				_, err := client.DigestObjects(callCtx, host, "C", "S", []strfmt.UUID{"id1"}, 9, 0)
				require.Equal(t, codes.Unauthenticated, status.Code(err))

				conn, err := grpcext.NewClient(host, grpcext.WithTransportCredentials(insecure.NewCredentials()))
				require.NoError(t, err)
				defer conn.Close()
				stream, err := pb.NewFileReplicationServiceClient(conn).GetChangeLog(callCtx, &pb.GetChangeLogRequest{IndexName: "C", ShardName: "S"})
				require.NoError(t, err)
				// a stream reports its status on the first Recv, not when it is opened
				_, err = stream.Recv()
				require.Equal(t, codes.Unauthenticated, status.Code(err))
				return
			}

			t.Run("DigestObjects", func(t *testing.T) {
				c := "C"
				s := "S"
				ids := []strfmt.UUID{"id1", "id2"}
				mockReplicator.EXPECT().DigestObjects(mock.Anything, c, s, ids, mock.Anything).Return([]routerTypes.RepairResponse{
					{ID: "id1"},
					{ID: "id2"},
				}, nil)
				resp, err := client.DigestObjects(context.Background(), host, c, s, ids, 9, 0)
				require.NoError(t, err)
				require.Len(t, resp, 2)
				require.Equal(t, "id1", resp[0].ID)
				require.Equal(t, "id2", resp[1].ID)
			})

			t.Run("DigestObjectsInRange", func(t *testing.T) {
				c := "C"
				s := "S"
				id1 := uuid.MustParse("00000000-0000-0000-0000-000000000001")
				id2 := uuid.MustParse("00000000-0000-0000-0000-000000000002")
				initialUUID := strfmt.UUID(id1.String())
				finalUUID := strfmt.UUID(id2.String())
				limit := 10
				mockReplicator.EXPECT().DigestObjectsInRange(mock.Anything, c, s, initialUUID, finalUUID, limit, mock.Anything).Return([]routerTypes.RepairDigest{
					{ID: id1, UpdateTime: 1},
					{ID: id2, UpdateTime: 2},
				}, nil)
				resp, err := client.DigestObjectsInRange(context.Background(), host, c, s, initialUUID, finalUUID, limit, 0)
				require.NoError(t, err)
				require.Len(t, resp, 2)
				require.Equal(t, id1, resp[0].ID)
				require.Equal(t, int64(1), resp[0].UpdateTime)
				require.Equal(t, id2, resp[1].ID)
				require.Equal(t, int64(2), resp[1].UpdateTime)
			})

			t.Run("CompareDigests", func(t *testing.T) {
				c := "C"
				s := "S"
				source := []routerTypes.RepairDigest{
					{ID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), UpdateTime: 1},
					{ID: uuid.MustParse("00000000-0000-0000-0000-000000000002"), UpdateTime: 2, Deleted: true},
				}
				mockReplicator.EXPECT().CompareDigests(mock.Anything, c, s, source).Return(source[1:], nil)
				resp, err := client.CompareDigests(context.Background(), host, c, s, source)
				require.NoError(t, err)
				require.Len(t, resp, 1)
				require.Equal(t, source[1], resp[0])
			})

			t.Run("FindUUIDs", func(t *testing.T) {
				c := "C"
				s := "S"
				limit := 10
				mockReplicator.EXPECT().FindUUIDs(mock.Anything, c, s, (*filters.LocalFilter)(nil), limit).Return([]strfmt.UUID{"uuid1", "uuid2"}, nil).Once()
				resp, err := client.FindUUIDs(context.Background(), host, c, s, nil, limit)
				require.NoError(t, err)
				require.Len(t, resp, 2)
				require.Equal(t, strfmt.UUID("uuid1"), resp[0])
				require.Equal(t, strfmt.UUID("uuid2"), resp[1])
			})

			t.Run("DeleteObject", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-del"
				uuid := strfmt.UUID("delete-uuid")
				deletionTime := time.UnixMilli(1234567890000)
				var schemaVersion uint64 = 1
				mockReplicator.EXPECT().ReplicateDeletion(mock.Anything, c, s, requestID, uuid, deletionTime, schemaVersion).Return(replica.SimpleResponse{})
				resp, err := client.DeleteObject(context.Background(), host, c, s, requestID, uuid, deletionTime, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("DeleteObjects", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-del-batch"
				uuids := []strfmt.UUID{"del1", "del2"}
				deletionTime := time.UnixMilli(1234567890000)
				dryRun := true
				var schemaVersion uint64 = 1
				mockReplicator.EXPECT().ReplicateDeletions(mock.Anything, c, s, requestID, uuids, deletionTime, dryRun, schemaVersion).Return(replica.SimpleResponse{}).Once()
				resp, err := client.DeleteObjects(context.Background(), host, c, s, requestID, uuids, deletionTime, dryRun, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("FindUUIDs and DeleteObjects carry the background mark", func(t *testing.T) {
				uuids, deletionTime := []strfmt.UUID{"del1"}, time.UnixMilli(1234567890000)
				for _, background := range []bool{false, true} {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					if background {
						ctx = backgroundaccess.With(ctx)
					}
					marked := mock.MatchedBy(func(ctx context.Context) bool { return backgroundaccess.Is(ctx) == background })
					mockReplicator.EXPECT().FindUUIDs(marked, "C", "S", (*filters.LocalFilter)(nil), 10).Return(uuids, nil).Once()
					mockReplicator.EXPECT().ReplicateDeletions(marked, "C", "S", "req-ttl", uuids, deletionTime, false, uint64(1)).Return(replica.SimpleResponse{}).Once()
					found, err := client.FindUUIDs(ctx, host, "C", "S", nil, 10)
					require.NoError(t, err)
					require.Equal(t, uuids, found)
					resp, err := client.DeleteObjects(ctx, host, "C", "S", "req-ttl", uuids, deletionTime, false, 1)
					cancel()
					require.NoError(t, err)
					require.Empty(t, resp.Errors)
				}
			})

			t.Run("MergeObject", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-merge"
				var schemaVersion uint64 = 1
				doc := &objects.MergeDocument{
					Class: "TestClass",
					ID:    "merge-id",
				}
				mockReplicator.EXPECT().ReplicateUpdate(mock.Anything, c, s, requestID, mock.Anything, schemaVersion).Return(replica.SimpleResponse{})
				resp, err := client.MergeObject(context.Background(), host, c, s, requestID, doc, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("AddReferences", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-refs"
				var schemaVersion uint64 = 1
				refs := []objects.BatchReference{
					{OriginalIndex: 0, Tenant: "tenant1"},
				}
				mockReplicator.EXPECT().ReplicateReferences(mock.Anything, c, s, requestID, mock.Anything, schemaVersion).Return(replica.SimpleResponse{})
				resp, err := client.AddReferences(context.Background(), host, c, s, requestID, refs, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("Commit", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-commit"
				mockReplicator.EXPECT().CommitReplication(mock.Anything, c, s, requestID).Return(replica.SimpleResponse{})
				var resp replica.SimpleResponse
				err := client.Commit(context.Background(), host, c, s, requestID, &resp)
				require.NoError(t, err)
			})

			t.Run("Abort", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-abort"
				mockReplicator.EXPECT().AbortReplication(mock.Anything, c, s, requestID).Return(replica.SimpleResponse{})
				resp, err := client.Abort(context.Background(), host, c, s, requestID)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("PutObject", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-put"
				var schemaVersion uint64 = 1
				obj := storobj.FromObject(
					&models.Object{
						ID:                 "00000000-0000-0000-0000-000000000001",
						Class:              "TestClass",
						CreationTimeUnix:   1234567890000,
						LastUpdateTimeUnix: 1234567890000,
					},
					[]float32{1.0, 2.0, 3.0},
					nil,
					nil,
				)
				mockReplicator.EXPECT().ReplicateObject(mock.Anything, c, s, requestID, mock.Anything, schemaVersion).Return(replica.SimpleResponse{})
				resp, err := client.PutObject(context.Background(), host, c, s, requestID, obj, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("PutObjects", func(t *testing.T) {
				c := "C"
				s := "S"
				requestID := "req-put-batch"
				var schemaVersion uint64 = 1
				objs := []*storobj.Object{
					storobj.FromObject(
						&models.Object{
							ID:                 "00000000-0000-0000-0000-000000000001",
							Class:              "TestClass",
							CreationTimeUnix:   1234567890000,
							LastUpdateTimeUnix: 1234567890000,
						},
						[]float32{1.0, 2.0},
						nil,
						nil,
					),
				}
				mockReplicator.EXPECT().ReplicateObjects(mock.Anything, c, s, requestID, mock.Anything, schemaVersion).Return(replica.SimpleResponse{})
				resp, err := client.PutObjects(context.Background(), host, c, s, requestID, objs, schemaVersion)
				require.NoError(t, err)
				require.Empty(t, resp.Errors)
			})

			t.Run("FetchObject", func(t *testing.T) {
				c := "C"
				s := "S"
				uuid := strfmt.UUID("fetch-id")
				expectedReplica := replica.Replica{
					ID:                      uuid,
					Deleted:                 true,
					LastUpdateTimeUnixMilli: 1234567890000,
				}
				mockReplicator.EXPECT().FetchObject(mock.Anything, c, s, uuid, mock.Anything).Return(expectedReplica, nil)
				resp, err := client.FetchObject(context.Background(), host, c, s, uuid, nil, additional.Properties{}, 0, 0)
				require.NoError(t, err)
				require.Equal(t, uuid, resp.ID)
				require.True(t, resp.Deleted)
				require.Equal(t, int64(1234567890000), resp.LastUpdateTimeUnixMilli)
			})

			t.Run("FetchObjects", func(t *testing.T) {
				c := "C"
				s := "S"
				ids := []strfmt.UUID{"fetch-id-1", "fetch-id-2"}
				expectedReplicas := []replica.Replica{
					{ID: "fetch-id-1", Deleted: true, LastUpdateTimeUnixMilli: 100},
					{ID: "fetch-id-2", Deleted: false, LastUpdateTimeUnixMilli: 200},
				}
				mockReplicator.EXPECT().FetchObjects(mock.Anything, c, s, ids, mock.Anything).Return(expectedReplicas, nil)
				resp, err := client.FetchObjects(context.Background(), host, c, s, ids, 0)
				require.NoError(t, err)
				require.Len(t, resp, 2)
				require.Equal(t, strfmt.UUID("fetch-id-1"), resp[0].ID)
				require.True(t, resp[0].Deleted)
				require.Equal(t, strfmt.UUID("fetch-id-2"), resp[1].ID)
				require.False(t, resp[1].Deleted)
			})

			t.Run("OverwriteObjects", func(t *testing.T) {
				c := "C"
				s := "S"
				vobjects := []*objects.VObject{
					{ID: "overwrite-id-1", Deleted: true, LastUpdateTimeUnixMilli: 100, Version: 1},
				}
				mockReplicator.EXPECT().OverwriteObjects(mock.Anything, c, s, mock.Anything).Return([]routerTypes.RepairResponse{
					{ID: "overwrite-id-1"},
				}, nil)
				resp, err := client.OverwriteObjects(context.Background(), host, c, s, vobjects)
				require.NoError(t, err)
				require.Len(t, resp, 1)
				require.Equal(t, "overwrite-id-1", resp[0].ID)
			})

			t.Run("HashTreeLevel", func(t *testing.T) {
				c := "C"
				s := "S"
				level := 1
				// level-local discriminant: size must equal hashtree.LeavesCount(level).
				discriminant := hashtree.NewBitset(hashtree.LeavesCount(level))
				discriminant.Set(0).Set(1)
				expectedDigests := []hashtree.Digest{
					{1, 2},
					{3, 4},
				}
				mockReplicator.EXPECT().HashTreeLevel(mock.Anything, c, s, level, mock.Anything).Return(expectedDigests, nil)
				resp, err := client.HashTreeLevel(context.Background(), host, c, s, level, discriminant)
				require.NoError(t, err)
				require.Len(t, resp, 2)
				require.Equal(t, hashtree.Digest{1, 2}, resp[0])
				require.Equal(t, hashtree.Digest{3, 4}, resp[1])
			})

			t.Run("CreateAsyncCheckpoint", func(t *testing.T) {
				// Happy path: client → gRPC server → mockReplicator. The
				// createdAt value must arrive at the server with millisecond
				// precision preserved (the contract on the proto field is
				// created_at_unix_milli, encoded by the client and decoded
				// here by the server handler).
				createdAt := time.UnixMilli(1_700_000_000_000).UTC()
				mockReplicator.On("CreateAsyncCheckpoint",
					mock.Anything, "C", []string{"s1", "s2"}, int64(123), createdAt,
				).Return(nil).Once()
				err := client.CreateAsyncCheckpoint(context.Background(), host, "C", []string{"s1", "s2"}, 123, createdAt)
				require.NoError(t, err)
			})

			t.Run("CreateAsyncCheckpoint stale createdAt maps to AlreadyExists", func(t *testing.T) {
				// Pin the error mapping: the exported sentinel
				// replica.ErrAsyncCheckpointStale must surface as gRPC
				// AlreadyExists, mirroring the REST handler's 409 Conflict.
				// Returning the sentinel directly (rather than constructing
				// an ad-hoc error with the same wording) keeps the test
				// honest about errors.Is matching, not substring matching.
				createdAt := time.UnixMilli(1_700_000_000_000).UTC()
				mockReplicator.On("CreateAsyncCheckpoint",
					mock.Anything, "C", []string{"s1"}, int64(123), createdAt,
				).Return(replica.ErrAsyncCheckpointStale).Once()
				err := client.CreateAsyncCheckpoint(context.Background(), host, "C", []string{"s1"}, 123, createdAt)
				require.Error(t, err)
				st, ok := status.FromError(unwrapGRPCError(err))
				require.True(t, ok, "expected a grpc status; got %T: %v", err, err)
				require.Equal(t, codes.AlreadyExists, st.Code())
			})

			t.Run("CreateAsyncCheckpoint inactive maps to FailedPrecondition", func(t *testing.T) {
				createdAt := time.UnixMilli(1_700_000_000_000).UTC()
				mockReplicator.On("CreateAsyncCheckpoint",
					mock.Anything, "C", []string{"s1"}, int64(123), createdAt,
				).Return(replica.ErrAsyncReplicationNotActive).Once()
				err := client.CreateAsyncCheckpoint(context.Background(), host, "C", []string{"s1"}, 123, createdAt)
				require.Error(t, err)
				st, ok := status.FromError(unwrapGRPCError(err))
				require.True(t, ok)
				require.Equal(t, codes.FailedPrecondition, st.Code())
			})

			t.Run("CreateAsyncCheckpoint far-future createdAt maps to InvalidArgument", func(t *testing.T) {
				// Guard the clock-skew bomb: a createdAt beyond
				// replica.AsyncCheckpointCreatedAtSkewTolerance must be
				// rejected before reaching the replicator, so it can never
				// become the strict-greater-than tie-breaker that blocks
				// every later legitimate create. The mock has no expectation
				// here on purpose — the handler must not call it.
				createdAt := time.Now().Add(replica.AsyncCheckpointCreatedAtSkewTolerance + time.Hour).UTC()
				err := client.CreateAsyncCheckpoint(context.Background(), host, "C", []string{"s1"}, 123, createdAt)
				require.Error(t, err)
				st, ok := status.FromError(unwrapGRPCError(err))
				require.True(t, ok, "expected a grpc status; got %T: %v", err, err)
				require.Equal(t, codes.InvalidArgument, st.Code())
			})

			t.Run("DeleteAsyncCheckpoint", func(t *testing.T) {
				mockReplicator.On("DeleteAsyncCheckpoint",
					mock.Anything, "C", []string{"s1", "s2"},
				).Return(nil).Once()
				err := client.DeleteAsyncCheckpoint(context.Background(), host, "C", []string{"s1", "s2"})
				require.NoError(t, err)
			})

			t.Run("GetAsyncCheckpointStatus", func(t *testing.T) {
				// Active entry + inactive entry must both come back intact:
				// active carries a non-empty Root and CutoffMs > 0; inactive
				// has a zero Root and CutoffMs == 0. The wire mapping must
				// preserve this distinction so callers can distinguish
				// "loaded but inactive" from "not loaded".
				activeRoot := hashtree.Digest{0xDEADBEEF, 0xCAFEBABE}
				createdAt := time.UnixMilli(1_700_000_000_000).UTC()
				mockReplicator.On("GetAsyncCheckpointStatus",
					mock.Anything, "C", []string{"s1", "s2"},
				).Return(map[string]replica.AsyncCheckpointShardStatus{
					"s1": {Root: activeRoot, CutoffMs: 500, CreatedAt: createdAt},
					"s2": {Root: hashtree.Digest{}, CutoffMs: 0, CreatedAt: time.Time{}},
				}, nil).Once()

				out, err := client.GetAsyncCheckpointStatus(context.Background(), host, "C", []string{"s1", "s2"})
				require.NoError(t, err)
				require.Len(t, out, 2)

				require.Equal(t, int64(500), out["s1"].CutoffMs)
				require.Equal(t, activeRoot, out["s1"].Root)
				// createdAt round-trips with millisecond precision.
				require.Equal(t, createdAt.UnixMilli(), out["s1"].CreatedAt.UnixMilli())

				// Inactive shard: empty root on the wire decodes back to a
				// zero Digest, CutoffMs is 0, and CreatedAt is the zero
				// time.Time (not 1970-01-01 — see the encoder note on
				// AsyncCheckpointShardStatus in replication_service.go).
				require.Equal(t, int64(0), out["s2"].CutoffMs)
				require.Equal(t, hashtree.Digest{}, out["s2"].Root)
				require.True(t, out["s2"].CreatedAt.IsZero(),
					"inactive entry must round-trip CreatedAt as zero time.Time, got %v", out["s2"].CreatedAt)
			})
		})
	}
}

// noIndexRepo finds no index, so a FileReplicationService call that gets past
// the interceptors fails with Internal instead of panicking on a nil repo.
type noIndexRepo struct{}

func (noIndexRepo) GetIndexForIncomingSharding(context.Context, schema.ClassName) remote.IndexIncomingRepo {
	return nil
}

func (noIndexRepo) IndexForIncomingRead(context.Context, schema.ClassName, uint64) remote.IndexIncomingRepo {
	return nil
}

// unwrapGRPCError peels the "gRPC <Method>:" wrapper that grpcReplicationClient
// adds around the underlying grpc status, so status.FromError can extract the
// original code. Without this the wrapped error parses as Unknown.
func unwrapGRPCError(err error) error {
	if err == nil {
		return nil
	}
	type wrapped interface{ Unwrap() error }
	for {
		w, ok := err.(wrapped)
		if !ok {
			return err
		}
		inner := w.Unwrap()
		if inner == nil {
			return err
		}
		err = inner
	}
}

func Test_ServerNodeNotReady(t *testing.T) {
	port := 8000
	host := fmt.Sprintf("localhost:%d", port)
	logger, _ := test.NewNullLogger()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	state := &state.State{
		ServerConfig: &config.WeaviateConfig{
			Config: config.Config{
				Cluster: cluster.Config{
					DataBindPort: port,
				},
				GRPC: config.GRPC{
					Port:         port,
					MaxMsgSize:   1024 * 1024,
					MaxOpenConns: 10,
				},
			},
		},
		Logger: logger,
	}

	mockReplicator := types.NewMockReplicator(t)

	s := grpc.NewServer(grpc.Config{
		State:                              state,
		Replicator:                         mockReplicator,
		MaintenanceModeEnabledForLocalhost: func() bool { return false },
		NodeReady:                          func() bool { return false },
	})

	manager, err := grpcconn.NewConnManager(10, time.Second, nil, logger, grpcext.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	client := clients.NewGRPCReplicationClient(manager)

	go s.Serve()
	defer s.Close(ctx)

	t.Run("DigestObjects returns error when node is not ready", func(t *testing.T) {
		c := "C"
		s := "S"
		ids := []strfmt.UUID{"id1", "id2"}
		_, err := client.DigestObjects(context.Background(), host, c, s, ids, 9, 0)
		require.Error(t, err)
		require.Equal(t, codes.Unavailable, status.Code(err))
	})
}

func Test_ServerInMaintenanceMode(t *testing.T) {
	port := 8000
	host := fmt.Sprintf("localhost:%d", port)
	logger, _ := test.NewNullLogger()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	state := &state.State{
		ServerConfig: &config.WeaviateConfig{
			Config: config.Config{
				Cluster: cluster.Config{
					DataBindPort: port,
				},
				GRPC: config.GRPC{
					Port:         port,
					MaxMsgSize:   1024 * 1024,
					MaxOpenConns: 10,
				},
			},
		},
		Logger: logger,
	}

	mockReplicator := types.NewMockReplicator(t)

	s := grpc.NewServer(grpc.Config{
		State:                              state,
		Replicator:                         mockReplicator,
		MaintenanceModeEnabledForLocalhost: func() bool { return true },
		NodeReady:                          func() bool { return true },
	})

	manager, err := grpcconn.NewConnManager(10, time.Second, nil, logger, grpcext.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	client := clients.NewGRPCReplicationClient(manager)

	go s.Serve()
	defer s.Close(ctx)

	t.Run("DigestObjects returns error when node is in maintenance mode", func(t *testing.T) {
		c := "C"
		s := "S"
		ids := []strfmt.UUID{"id1", "id2"}
		_, err := client.DigestObjects(context.Background(), host, c, s, ids, 9, 0)
		require.Error(t, err)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
	})
}
