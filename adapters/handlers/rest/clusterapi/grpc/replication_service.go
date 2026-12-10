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

package grpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
	replicaTypes "github.com/weaviate/weaviate/usecases/replica/types"
)

// ReplicationService implements the gRPC ReplicationServiceServer.
type ReplicationService struct {
	pb.UnimplementedReplicationServiceServer

	server replicaTypes.Replicator
}

// NewReplicationService creates a new ReplicationService.
func NewReplicationService(server replicaTypes.Replicator) *ReplicationService {
	return &ReplicationService{server: server}
}

var _ pb.ReplicationServiceServer = (*ReplicationService)(nil)

// ── Write operations ─────────────────────────────────────────────────────────

func (s *ReplicationService) PutObject(ctx context.Context, req *pb.PutObjectRequest) (*pb.PutObjectResponse, error) {
	obj, err := storobj.FromBinaryNetwork(req.GetObjectData())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal object: %v", err)
	}

	resp := s.server.ReplicateObject(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId(), obj, req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.PutObjectResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) PutObjects(ctx context.Context, req *pb.PutObjectsRequest) (*pb.PutObjectsResponse, error) {
	objs, err := shared.IndicesPayloads.ObjectList.Unmarshal(req.GetObjectsData(), shared.MethodPut)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal objects: %v", err)
	}

	resp := s.server.ReplicateObjects(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId(), objs, req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.PutObjectsResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) MergeObject(ctx context.Context, req *pb.MergeObjectRequest) (*pb.MergeObjectResponse, error) {
	var mergeDoc objects.MergeDocument
	if err := json.Unmarshal(req.GetMergeDocument(), &mergeDoc); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal merge document: %v", err)
	}

	resp := s.server.ReplicateUpdate(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId(), &mergeDoc, req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.MergeObjectResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) DeleteObject(ctx context.Context, req *pb.DeleteObjectRequest) (*pb.DeleteObjectResponse, error) {
	deletionTime := time.UnixMilli(req.GetDeletionTimeUnixMilli())

	resp := s.server.ReplicateDeletion(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId(),
		strfmt.UUID(req.GetUuid()), deletionTime, req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.DeleteObjectResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) DeleteObjects(ctx context.Context, req *pb.DeleteObjectsRequest) (*pb.DeleteObjectsResponse, error) {
	uuids := shared.StringsToUUIDs(req.GetUuids())
	deletionTime := time.UnixMilli(req.GetDeletionTimeUnixMilli())

	resp := s.server.ReplicateDeletions(backgroundAccessFromMetadata(ctx), req.GetIndex(), req.GetShard(), req.GetRequestId(),
		uuids, deletionTime, req.GetDryRun(), req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.DeleteObjectsResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) AddReferences(ctx context.Context, req *pb.AddReferencesRequest) (*pb.AddReferencesResponse, error) {
	var refs objects.BatchReferences
	if err := json.Unmarshal(req.GetReferences(), &refs); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal references: %v", err)
	}

	resp := s.server.ReplicateReferences(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId(), refs, req.GetSchemaVersion())
	if shared.LocalIndexNotReady(resp) {
		return nil, status.Errorf(codes.Unavailable, replica.LocalIndexNotReadyMsg+": %v", resp.FirstError())
	}
	return &pb.AddReferencesResponse{Response: simpleResponseToProto(&resp)}, nil
}

func (s *ReplicationService) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	result := s.server.CommitReplication(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId())
	if result == nil {
		return nil, status.Error(codes.NotFound, "request not found")
	}

	payload, err := json.Marshal(result)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal commit result: %v", err)
	}
	return &pb.CommitResponse{Payload: payload}, nil
}

func (s *ReplicationService) Abort(ctx context.Context, req *pb.AbortRequest) (*pb.AbortResponse, error) {
	result := s.server.AbortReplication(ctx, req.GetIndex(), req.GetShard(), req.GetRequestId())
	if result == nil {
		return nil, status.Error(codes.NotFound, "request not found")
	}

	if resp, ok := result.(replica.SimpleResponse); ok {
		return &pb.AbortResponse{Response: simpleResponseToProto(&resp)}, nil
	}

	return &pb.AbortResponse{Response: &pb.SimpleReplicaResponse{}}, nil
}

// ── Read operations ──────────────────────────────────────────────────────────

func (s *ReplicationService) FetchObject(ctx context.Context, req *pb.FetchObjectRequest) (*pb.FetchObjectResponse, error) {
	resp, err := s.server.FetchObject(ctx, req.GetIndex(), req.GetShard(), strfmt.UUID(req.GetUuid()), req.GetSchemaVersion())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	data, err := resp.MarshalBinary()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal replica: %v", err)
	}
	return &pb.FetchObjectResponse{ReplicaData: data}, nil
}

func (s *ReplicationService) FetchObjects(ctx context.Context, req *pb.FetchObjectsRequest) (*pb.FetchObjectsResponse, error) {
	uuids := shared.StringsToUUIDs(req.GetUuids())

	resp, err := s.server.FetchObjects(ctx, req.GetIndex(), req.GetShard(), uuids, req.GetSchemaVersion())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	data, err := replica.Replicas(resp).MarshalBinary()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal replicas: %v", err)
	}
	return &pb.FetchObjectsResponse{ReplicasData: data}, nil
}

func (s *ReplicationService) DigestObjects(ctx context.Context, req *pb.DigestObjectsRequest) (*pb.DigestObjectsResponse, error) {
	ids := shared.StringsToUUIDs(req.GetIds())

	results, err := s.server.DigestObjects(ctx, req.GetIndex(), req.GetShard(), ids, req.GetSchemaVersion())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	return &pb.DigestObjectsResponse{Digests: repairResponsesToProto(results)}, nil
}

func (s *ReplicationService) DigestObjectsInRange(ctx context.Context, req *pb.DigestObjectsInRangeRequest) (*pb.DigestObjectsInRangeResponse, error) {
	results, err := s.server.DigestObjectsInRange(ctx, req.GetIndex(), req.GetShard(),
		strfmt.UUID(req.GetInitialUuid()), strfmt.UUID(req.GetFinalUuid()), int(req.GetLimit()), req.GetSchemaVersion())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	if req.GetAcceptEncoding() == replica.RepairDigestsEncodingPacked {
		return &pb.DigestObjectsInRangeResponse{
			DigestsPacked: replica.RepairDigestsToBinary(results),
			Encoding:      replica.RepairDigestsEncodingPacked,
		}, nil
	}

	// Proto records: older callers never set accept_encoding.
	return &pb.DigestObjectsInRangeResponse{Digests: repairDigestsToProto(results)}, nil
}

func (s *ReplicationService) CompareDigests(ctx context.Context, req *pb.CompareDigestsRequest) (*pb.CompareDigestsResponse, error) {
	var digests []types.RepairDigest
	var err error
	switch req.GetEncoding() {
	case replica.RepairDigestsEncodingPacked:
		if len(req.GetDigestsPacked()) > replica.CompareDigestsMaxBodyBytes {
			return nil, status.Errorf(codes.InvalidArgument, "packed digests payload of %d bytes exceeds %d",
				len(req.GetDigestsPacked()), replica.CompareDigestsMaxBodyBytes)
		}
		digests, err = replica.RepairDigestsFromBinary(req.GetDigestsPacked())
	case replica.RepairDigestsEncodingProto:
		digests, err = repairDigestsFromProto(req.GetDigests())
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported digests encoding %d", req.GetEncoding())
	}
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "decode digests: %v", err)
	}

	results, err := s.server.CompareDigests(ctx, req.GetIndex(), req.GetShard(), digests)
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	if req.GetAcceptEncoding() == replica.RepairDigestsEncodingPacked {
		return &pb.CompareDigestsResponse{
			DigestsPacked: replica.RepairDigestsToBinary(results),
			Encoding:      replica.RepairDigestsEncodingPacked,
		}, nil
	}

	// Proto records: older callers never set accept_encoding.
	return &pb.CompareDigestsResponse{Digests: repairDigestsToProto(results)}, nil
}

func (s *ReplicationService) OverwriteObjects(ctx context.Context, req *pb.OverwriteObjectsRequest) (*pb.OverwriteObjectsResponse, error) {
	var (
		vobjs []*objects.VObject
		err   error
	)
	switch req.GetEncoding() {
	case shared.OverwriteEncodingRaw:
		var raw []byte
		if raw, err = shared.DecompressOverwriteRaw(req.GetVobjectsData()); err == nil {
			vobjs, err = shared.IndicesPayloads.VersionedObjectList.UnmarshalRaw(raw)
		}
	default:
		vobjs, err = shared.IndicesPayloads.VersionedObjectList.Unmarshal(req.GetVobjectsData())
	}
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal vobjects: %v", err)
	}

	results, err := s.server.OverwriteObjects(ctx, req.GetIndex(), req.GetShard(), vobjs)
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	return &pb.OverwriteObjectsResponse{Results: repairResponsesToProto(results)}, nil
}

func (s *ReplicationService) FindUUIDs(ctx context.Context, req *pb.FindUUIDsRequest) (*pb.FindUUIDsResponse, error) {
	var filter *filters.LocalFilter
	if len(req.GetFilterJson()) > 0 {
		filter = &filters.LocalFilter{}
		if err := json.Unmarshal(req.GetFilterJson(), filter); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "unmarshal filter: %v", err)
		}
	}

	uuids, err := s.server.FindUUIDs(backgroundAccessFromMetadata(ctx), req.GetIndex(), req.GetShard(), filter, int(req.GetLimit()))
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	return &pb.FindUUIDsResponse{Uuids: shared.UUIDsToStrings(uuids)}, nil
}

func (s *ReplicationService) HashTreeLevel(ctx context.Context, req *pb.HashTreeLevelRequest) (*pb.HashTreeLevelResponse, error) {
	var discriminant hashtree.Bitset
	if err := discriminant.Unmarshal(req.GetDiscriminant()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "unmarshal discriminant: %v", err)
	}

	digests, err := s.server.HashTreeLevel(ctx, req.GetIndex(), req.GetShard(), int(req.GetLevel()), &discriminant)
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	if req.GetAcceptEncoding() == replica.DigestsEncodingBinary {
		return &pb.HashTreeLevelResponse{
			DigestsData: hashtree.DigestsToBinary(digests),
			Encoding:    replica.DigestsEncodingBinary,
		}, nil
	}

	// JSON default: older clients never set accept_encoding.
	data, err := json.Marshal(digests)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal digests: %v", err)
	}
	return &pb.HashTreeLevelResponse{DigestsData: data}, nil
}

func (s *ReplicationService) CompareHashTreeRoots(ctx context.Context, req *pb.CompareHashTreeRootsRequest) (*pb.CompareHashTreeRootsResponse, error) {
	shards := req.GetShardRootDigests()
	if len(shards) > replica.CompareHashTreeRootsMaxShardsPerRequest {
		return nil, status.Errorf(codes.InvalidArgument, "too many shards: %d exceeds maximum %d",
			len(shards), replica.CompareHashTreeRootsMaxShardsPerRequest)
	}
	roots := make(map[string]hashtree.Digest, len(shards))
	for _, sr := range shards {
		roots[sr.GetShard()] = hashtree.Digest{sr.GetRootHashHigh(), sr.GetRootHashLow()}
	}

	diverging, err := s.server.CompareHashTreeRoots(ctx, req.GetIndex(), roots)
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}

	return &pb.CompareHashTreeRootsResponse{DivergingShards: diverging}, nil
}

// CompareHashTreeRootsMulti classifies per class; a failed class carries its error so the rest still classify.
func (s *ReplicationService) CompareHashTreeRootsMulti(ctx context.Context, req *pb.CompareHashTreeRootsMultiRequest) (*pb.CompareHashTreeRootsMultiResponse, error) {
	total := 0
	for _, cls := range req.GetClasses() {
		total += len(cls.GetShardRootDigests())
	}
	if total > replica.CompareHashTreeRootsMaxShardsPerRequest {
		return nil, status.Errorf(codes.InvalidArgument, "too many shards: %d exceeds maximum %d",
			total, replica.CompareHashTreeRootsMaxShardsPerRequest)
	}

	resp := &pb.CompareHashTreeRootsMultiResponse{
		Classes: make([]*pb.ClassDivergingShards, 0, len(req.GetClasses())),
	}
	for _, cls := range req.GetClasses() {
		shards := cls.GetShardRootDigests()
		roots := make(map[string]hashtree.Digest, len(shards))
		for _, sr := range shards {
			roots[sr.GetShard()] = hashtree.Digest{sr.GetRootHashHigh(), sr.GetRootHashLow()}
		}
		diverging, err := s.server.CompareHashTreeRoots(ctx, cls.GetIndex(), roots)
		if err != nil {
			resp.Classes = append(resp.Classes, &pb.ClassDivergingShards{Index: cls.GetIndex(), Error: err.Error()})
			continue
		}
		resp.Classes = append(resp.Classes, &pb.ClassDivergingShards{Index: cls.GetIndex(), DivergingShards: diverging})
	}
	return resp, nil
}

func (s *ReplicationService) CountObjects(ctx context.Context, req *pb.CountObjectsRequest) (*pb.CountObjectsResponse, error) {
	count, err := s.server.CountObjects(ctx, req.GetIndex(), req.GetShard())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}
	return &pb.CountObjectsResponse{Count: int32(count)}, nil
}

func (s *ReplicationService) LocalCollectionObjectCount(ctx context.Context, req *pb.LocalCollectionObjectCountRequest) (*pb.LocalCollectionObjectCountResponse, error) {
	count, err := s.server.LocalCollectionObjectCount(ctx, req.GetIndex(), req.GetAnsweringNodes(), req.GetSchemaVersion())
	if err != nil {
		return nil, replicationErrorToGRPC(err)
	}
	return &pb.LocalCollectionObjectCountResponse{Count: count}, nil
}

// ── Async-checkpoint operations ──────────────────────────────────────────────

// asyncCheckpointErrorToGRPC keeps gRPC status codes in sync with asyncCheckpointHTTPStatus.
func asyncCheckpointErrorToGRPC(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, replica.ErrAsyncCheckpointStale):
		return status.Errorf(codes.AlreadyExists, "%v", err)
	case errors.Is(err, replica.ErrAsyncReplicationNotActive):
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	case errors.Is(err, replica.ErrAsyncCheckpointCutoffInPast):
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	return status.Errorf(codes.Internal, "%v", err)
}

// CreateAsyncCheckpoint expects created_at_unix_milli from the initiator (convergence tie-breaker).
func (s *ReplicationService) CreateAsyncCheckpoint(ctx context.Context, req *pb.CreateAsyncCheckpointRequest) (*pb.CreateAsyncCheckpointResponse, error) {
	if len(req.GetShards()) > replica.AsyncCheckpointMaxShardsPerRequest {
		return nil, status.Errorf(codes.InvalidArgument,
			"too many shards in request (%d > %d)",
			len(req.GetShards()), replica.AsyncCheckpointMaxShardsPerRequest)
	}
	if req.GetCutoffMs() <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "cutoff_ms must be > 0")
	}
	if req.GetCreatedAtUnixMilli() <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "created_at_unix_milli must be > 0")
	}
	createdAt := time.UnixMilli(req.GetCreatedAtUnixMilli()).UTC()
	// Past values are fine (tie-breaker handles them); reject only far-future skew.
	if skew := time.Until(createdAt); skew > replica.AsyncCheckpointCreatedAtSkewTolerance {
		return nil, status.Errorf(codes.InvalidArgument,
			"created_at_unix_milli is too far in the future (%s ahead of this node's clock; tolerance %s)",
			skew.Truncate(time.Second), replica.AsyncCheckpointCreatedAtSkewTolerance)
	}
	if err := s.server.CreateAsyncCheckpoint(ctx, req.GetIndex(), req.GetShards(), req.GetCutoffMs(), createdAt); err != nil {
		return nil, asyncCheckpointErrorToGRPC(err)
	}
	return &pb.CreateAsyncCheckpointResponse{}, nil
}

func (s *ReplicationService) DeleteAsyncCheckpoint(ctx context.Context, req *pb.DeleteAsyncCheckpointRequest) (*pb.DeleteAsyncCheckpointResponse, error) {
	if len(req.GetShards()) > replica.AsyncCheckpointMaxShardsPerRequest {
		return nil, status.Errorf(codes.InvalidArgument,
			"too many shards in request (%d > %d)",
			len(req.GetShards()), replica.AsyncCheckpointMaxShardsPerRequest)
	}
	if err := s.server.DeleteAsyncCheckpoint(ctx, req.GetIndex(), req.GetShards()); err != nil {
		return nil, asyncCheckpointErrorToGRPC(err)
	}
	return &pb.DeleteAsyncCheckpointResponse{}, nil
}

// GetAsyncCheckpointStatus omits shards not hosted on this node so entry
// presence distinguishes "loaded but inactive" from "not on this node".
func (s *ReplicationService) GetAsyncCheckpointStatus(ctx context.Context, req *pb.GetAsyncCheckpointStatusRequest) (*pb.GetAsyncCheckpointStatusResponse, error) {
	if len(req.GetShards()) > replica.AsyncCheckpointMaxShardsPerRequest {
		return nil, status.Errorf(codes.InvalidArgument,
			"too many shards in request (%d > %d)",
			len(req.GetShards()), replica.AsyncCheckpointMaxShardsPerRequest)
	}
	statuses, err := s.server.GetAsyncCheckpointStatus(ctx, req.GetIndex(), req.GetShards())
	if err != nil {
		return nil, asyncCheckpointErrorToGRPC(err)
	}
	out := make(map[string]*pb.AsyncCheckpointShardStatus, len(statuses))
	for shard, st := range statuses {
		rootBytes, _ := st.Root.MarshalBinary()
		// Inactive shards: Root=nil + CreatedAtUnixMilli=0, to avoid the negative time.Time{}.UnixMilli() value.
		createdAtMs := st.CreatedAt.UnixMilli()
		if st.CutoffMs == 0 {
			rootBytes = nil
			createdAtMs = 0
		}
		out[shard] = &pb.AsyncCheckpointShardStatus{
			Root:               rootBytes,
			CutoffMs:           st.CutoffMs,
			CreatedAtUnixMilli: createdAtMs,
		}
	}
	return &pb.GetAsyncCheckpointStatusResponse{Statuses: out}, nil
}

func simpleResponseToProto(r *replica.SimpleResponse) *pb.SimpleReplicaResponse {
	if r == nil {
		return &pb.SimpleReplicaResponse{}
	}
	errs := make([]*pb.ReplicaError, len(r.Errors))
	for i, e := range r.Errors {
		errs[i] = &pb.ReplicaError{
			Code: int32(e.Code),
			Msg:  e.Msg,
		}
	}
	return &pb.SimpleReplicaResponse{Errors: errs}
}

func repairResponsesToProto(results []types.RepairResponse) []*pb.RepairResponse {
	out := make([]*pb.RepairResponse, len(results))
	for i, r := range results {
		out[i] = &pb.RepairResponse{
			Id:         r.ID,
			Version:    r.Version,
			UpdateTime: r.UpdateTime,
			Err:        r.Err,
			Deleted:    r.Deleted,
		}
	}
	return out
}

// String IDs exist only at the proto boundary; the digest pipeline is byte-ID.
func repairDigestsFromProto(in []*pb.RepairResponse) ([]types.RepairDigest, error) {
	out := make([]types.RepairDigest, len(in))
	for i, r := range in {
		id, err := uuid.Parse(r.GetId())
		if err != nil {
			return nil, fmt.Errorf("parse digest uuid %q: %w", r.GetId(), err)
		}
		out[i] = types.RepairDigest{
			ID:         id,
			UpdateTime: r.GetUpdateTime(),
			Deleted:    r.GetDeleted(),
		}
	}
	return out, nil
}

func repairDigestsToProto(results []types.RepairDigest) []*pb.RepairResponse {
	out := make([]*pb.RepairResponse, len(results))
	for i, r := range results {
		out[i] = &pb.RepairResponse{
			Id:         r.ID.String(),
			UpdateTime: r.UpdateTime,
			Deleted:    r.Deleted,
		}
	}
	return out
}

// replicationErrorToGRPC maps typed replication errors to gRPC codes.
// FailedPrecondition = retry-later only (not-ready sentinel, ErrUnprocessable/LOADING, maintenance interceptor); clients map it to the sentinel.
func replicationErrorToGRPC(err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, &enterrors.ErrUnprocessable{}) {
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	if errors.Is(err, replica.ErrAsyncReplicationNotActive) {
		return status.Errorf(codes.FailedPrecondition, "%v", err)
	}
	return status.Errorf(codes.Internal, "%v", err)
}

// backgroundAccessFromMetadata restores a sender's background-access mark from the incoming gRPC metadata.
func backgroundAccessFromMetadata(ctx context.Context) context.Context {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(backgroundaccess.MetadataKey); len(v) > 0 {
			return backgroundaccess.FromValue(ctx, v[0])
		}
	}
	return ctx
}
