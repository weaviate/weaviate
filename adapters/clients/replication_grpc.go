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

package clients

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	grpc_retry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	clusterapi "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/storobj"
	grpcconn "github.com/weaviate/weaviate/grpc/conn"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

// grpcReplicationClient implements replica.Client using gRPC.
type grpcReplicationClient struct {
	connManager *grpcconn.ConnManager
}

var _ replica.Client = (*grpcReplicationClient)(nil)

// NewGRPCReplicationClient creates a new gRPC-based replication client.
func NewGRPCReplicationClient(connManager *grpcconn.ConnManager) *grpcReplicationClient {
	return &grpcReplicationClient{connManager: connManager}
}

func (c *grpcReplicationClient) getClient(host string) (protocol.ReplicationServiceClient, error) {
	conn, err := c.connManager.GetConn(host)
	if err != nil {
		return nil, fmt.Errorf("get gRPC connection to %s: %w", host, err)
	}
	return protocol.NewReplicationServiceClient(conn), nil
}

// ── Write operations (WClient) ───────────────────────────────────────────────

func (c *grpcReplicationClient) PutObject(ctx context.Context, host, index, shard, requestID string,
	obj *storobj.Object, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	objData, err := obj.MarshalBinary()
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("marshal object: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.PutObject(ctx, &protocol.PutObjectRequest{
		Index:         index,
		Shard:         shard,
		RequestId:     requestID,
		SchemaVersion: schemaVersion,
		ObjectData:    objData,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC PutObject: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) PutObjects(ctx context.Context, host, index, shard, requestID string,
	objs []*storobj.Object, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	objsData, err := clusterapi.IndicesPayloads.ObjectList.Marshal(objs, clusterapi.MethodPut)
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("marshal objects: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.PutObjects(ctx, &protocol.PutObjectsRequest{
		Index:         index,
		Shard:         shard,
		RequestId:     requestID,
		SchemaVersion: schemaVersion,
		ObjectsData:   objsData,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC PutObjects: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) MergeObject(ctx context.Context, host, index, shard, requestID string,
	doc *objects.MergeDocument, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	mergeData, err := json.Marshal(doc)
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("marshal merge document: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.MergeObject(ctx, &protocol.MergeObjectRequest{
		Index:         index,
		Shard:         shard,
		RequestId:     requestID,
		SchemaVersion: schemaVersion,
		MergeDocument: mergeData,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC MergeObject: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) DeleteObject(ctx context.Context, host, index, shard, requestID string,
	id strfmt.UUID, deletionTime time.Time, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.DeleteObject(ctx, &protocol.DeleteObjectRequest{
		Index:                 index,
		Shard:                 shard,
		RequestId:             requestID,
		SchemaVersion:         schemaVersion,
		Uuid:                  id.String(),
		DeletionTimeUnixMilli: deletionTime.UnixMilli(),
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC DeleteObject: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) DeleteObjects(ctx context.Context, host, index, shard, requestID string,
	uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	ctx, cancel := context.WithTimeout(withBackgroundAccessMetadata(ctx), COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.DeleteObjects(ctx, &protocol.DeleteObjectsRequest{
		Index:                 index,
		Shard:                 shard,
		RequestId:             requestID,
		SchemaVersion:         schemaVersion,
		Uuids:                 clusterapi.UUIDsToStrings(uuids),
		DeletionTimeUnixMilli: deletionTime.UnixMilli(),
		DryRun:                dryRun,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC DeleteObjects: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) AddReferences(ctx context.Context, host, index, shard, requestID string,
	refs []objects.BatchReference, schemaVersion uint64,
) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	refsData, err := json.Marshal(refs)
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("marshal references: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.AddReferences(ctx, &protocol.AddReferencesRequest{
		Index:         index,
		Shard:         shard,
		RequestId:     requestID,
		SchemaVersion: schemaVersion,
		References:    refsData,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC AddReferences: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

func (c *grpcReplicationClient) Commit(ctx context.Context, host, index, shard, requestID string, resp interface{}) error {
	client, err := c.getClient(host)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	commitResp, err := client.Commit(ctx, &protocol.CommitRequest{
		Index:     index,
		Shard:     shard,
		RequestId: requestID,
	})
	if err != nil {
		return fmt.Errorf("gRPC Commit: %w", err)
	}

	if len(commitResp.GetPayload()) > 0 {
		if err := json.Unmarshal(commitResp.GetPayload(), resp); err != nil {
			return fmt.Errorf("unmarshal commit response: %w", err)
		}
	}
	return nil
}

func (c *grpcReplicationClient) Abort(ctx context.Context, host, index, shard, requestID string) (replica.SimpleResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.SimpleResponse{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, ABORT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.Abort(ctx, &protocol.AbortRequest{
		Index:     index,
		Shard:     shard,
		RequestId: requestID,
	})
	if err != nil {
		return replica.SimpleResponse{}, fmt.Errorf("gRPC Abort: %w", err)
	}

	return protoToSimpleResponse(resp.GetResponse()), nil
}

// ── Read operations (RClient) ────────────────────────────────────────────────

func (c *grpcReplicationClient) FetchObject(ctx context.Context, host, index, shard string,
	id strfmt.UUID, _ search.SelectProperties, _ additional.Properties, numRetries int, schemaVersion uint64,
) (replica.Replica, error) {
	client, err := c.getClient(host)
	if err != nil {
		return replica.Replica{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.FetchObject(ctx, &protocol.FetchObjectRequest{
		Index:         index,
		Shard:         shard,
		Uuid:          id.String(),
		SchemaVersion: schemaVersion,
	}, grpc_retry.WithMax(uint(numRetries)))
	if err != nil {
		return replica.Replica{}, fmt.Errorf("gRPC FetchObject: %w", err)
	}

	var r replica.Replica
	if err := r.UnmarshalBinary(resp.GetReplicaData()); err != nil {
		return replica.Replica{}, fmt.Errorf("unmarshal replica: %w", err)
	}
	return r, nil
}

func (c *grpcReplicationClient) FetchObjects(ctx context.Context, host, index, shard string,
	ids []strfmt.UUID, schemaVersion uint64,
) ([]replica.Replica, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	// Use COMMIT_TIMEOUT_VALUE (90s) to match the REST transport, since FetchObjects
	// is used for consistency repair and may need more time under load.
	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.FetchObjects(ctx, &protocol.FetchObjectsRequest{
		Index:         index,
		Shard:         shard,
		Uuids:         clusterapi.UUIDsToStrings(ids),
		SchemaVersion: schemaVersion,
	})
	if err != nil {
		return nil, fmt.Errorf("gRPC FetchObjects: %w", err)
	}

	var replicas replica.Replicas
	if err := replicas.UnmarshalBinary(resp.GetReplicasData()); err != nil {
		return nil, fmt.Errorf("unmarshal replicas: %w", err)
	}
	return replicas, nil
}

func (c *grpcReplicationClient) DigestObjects(ctx context.Context, host, index, shard string,
	ids []strfmt.UUID, numRetries int, schemaVersion uint64,
) ([]types.RepairResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.DigestObjects(ctx, &protocol.DigestObjectsRequest{
		Index:         index,
		Shard:         shard,
		Ids:           clusterapi.UUIDsToStrings(ids),
		SchemaVersion: schemaVersion,
	}, grpc_retry.WithMax(uint(numRetries)))
	if err != nil {
		return nil, fmt.Errorf("gRPC DigestObjects: %w", err)
	}

	return protoToRepairResponses(resp.GetDigests()), nil
}

func (c *grpcReplicationClient) DigestObjectsInRange(ctx context.Context, host, index, shard string,
	initialUUID, finalUUID strfmt.UUID, limit int, schemaVersion uint64,
) ([]types.RepairDigest, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.DigestObjectsInRange(ctx, &protocol.DigestObjectsInRangeRequest{
		Index:          index,
		Shard:          shard,
		InitialUuid:    initialUUID.String(),
		FinalUuid:      finalUUID.String(),
		Limit:          int32(limit),
		AcceptEncoding: replica.RepairDigestsEncodingPacked,
		SchemaVersion:  schemaVersion,
	})
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return nil, nrErr
		}
		return nil, fmt.Errorf("gRPC DigestObjectsInRange: %w", err)
	}

	// Proto-records replies come from older servers that ignore accept_encoding.
	return decodeDigestsReply(resp, limit)
}

func (c *grpcReplicationClient) CompareDigests(ctx context.Context, host, index, shard string,
	digests []types.RepairDigest,
) ([]types.RepairDigest, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	// No internal timeout: the async-replication scheduler manages the
	// per-cycle deadline on the incoming context.
	req := &protocol.CompareDigestsRequest{
		Index:          index,
		Shard:          shard,
		DigestsPacked:  replica.RepairDigestsToBinary(digests),
		Encoding:       replica.RepairDigestsEncodingPacked,
		AcceptEncoding: replica.RepairDigestsEncodingPacked,
	}
	resp, err := client.CompareDigests(ctx, req)
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return nil, nrErr
		}
		return nil, fmt.Errorf("gRPC CompareDigests: %w", err)
	}

	// A proto reply means an old peer that ignored digests_packed and compared nothing — resend in the proto dialect it understands.
	if resp.GetEncoding() == replica.RepairDigestsEncodingProto {
		resp, err = client.CompareDigests(ctx, &protocol.CompareDigestsRequest{
			Index:          index,
			Shard:          shard,
			Digests:        repairDigestsToProto(digests),
			AcceptEncoding: replica.RepairDigestsEncodingPacked,
		})
		if err != nil {
			if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
				return nil, nrErr
			}
			return nil, fmt.Errorf("gRPC CompareDigests (proto dialect): %w", err)
		}
	}

	// The result is a subset of the sent digests, so their count bounds the decode.
	return decodeDigestsReply(resp, len(digests))
}

// decodePackedDigests decodes a packed digests payload, rejecting payloads
// larger than maxRecords records before allocating.
func decodePackedDigests(payload []byte, maxRecords int) ([]types.RepairDigest, error) {
	if maxLen := maxRecords * replica.CompareDigestsRecordLength; maxRecords > 0 && len(payload) > maxLen {
		return nil, fmt.Errorf("packed digests payload of %d bytes exceeds the %d bytes for %d records",
			len(payload), maxLen, maxRecords)
	}
	return replica.RepairDigestsFromBinary(payload)
}

// digestsReply is the reply surface shared by the two digest RPCs.
type digestsReply interface {
	GetEncoding() uint32
	GetDigestsPacked() []byte
	GetDigests() []*protocol.RepairResponse
}

// decodeDigestsReply decodes a digest RPC reply by its declared encoding,
// failing closed on encodings this client does not know.
func decodeDigestsReply(resp digestsReply, maxRecords int) ([]types.RepairDigest, error) {
	switch resp.GetEncoding() {
	case replica.RepairDigestsEncodingPacked:
		return decodePackedDigests(resp.GetDigestsPacked(), maxRecords)
	case replica.RepairDigestsEncodingProto:
		return protoToRepairDigests(resp.GetDigests())
	default:
		return nil, fmt.Errorf("unsupported digests encoding %d", resp.GetEncoding())
	}
}

func (c *grpcReplicationClient) CompareHashTreeRoots(ctx context.Context, host, index string,
	roots map[string]hashtree.Digest,
) ([]string, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	shards := make([]*protocol.ShardRootDigest, 0, len(roots))
	for shard, root := range roots {
		shards = append(shards, &protocol.ShardRootDigest{
			Shard:        shard,
			RootHashHigh: root[0],
			RootHashLow:  root[1],
		})
	}

	resp, err := client.CompareHashTreeRoots(ctx, &protocol.CompareHashTreeRootsRequest{
		Index:            index,
		ShardRootDigests: shards,
	})
	if err != nil {
		// Older peers don't serve this RPC; sentinel lets the caller fall back.
		if status.Code(err) == codes.Unimplemented {
			return nil, replica.ErrCompareHashTreeRootsUnsupported
		}
		return nil, fmt.Errorf("gRPC CompareHashTreeRoots: %w", err)
	}
	return resp.GetDivergingShards(), nil
}

var _ replica.CompareRootsSessionFactory = (*grpcReplicationClient)(nil)

func (c *grpcReplicationClient) NewCompareRootsSession() replica.CompareRootsSession {
	return &grpcCompareRootsSession{c: c}
}

// grpcCompareRootsSession reuses one request graph across calls; single-goroutine use only.
type grpcCompareRootsSession struct {
	c       *grpcReplicationClient
	req     protocol.CompareHashTreeRootsMultiRequest
	classes []*protocol.ClassShardRootDigests
	digests []*protocol.ShardRootDigest
}

// fill overwrites the graph with exactly the given classes; structs are reused via
// pointer only (they embed protoimpl.MessageState, which must never be copied).
func (s *grpcCompareRootsSession) fill(classes map[string]map[string]hashtree.Digest) *protocol.CompareHashTreeRootsMultiRequest {
	total := 0
	for _, roots := range classes {
		total += len(roots)
	}
	for len(s.digests) < total {
		s.digests = append(s.digests, &protocol.ShardRootDigest{})
	}
	for len(s.classes) < len(classes) {
		s.classes = append(s.classes, &protocol.ClassShardRootDigests{})
	}
	di, ci := 0, 0
	for class, roots := range classes {
		start := di
		for shard, root := range roots {
			d := s.digests[di]
			d.Shard, d.RootHashHigh, d.RootHashLow = shard, root[0], root[1]
			di++
		}
		cls := s.classes[ci]
		cls.Index = class
		cls.ShardRootDigests = s.digests[start:di:di]
		ci++
	}
	s.req.Classes = s.classes[:ci]
	return &s.req
}

func (s *grpcCompareRootsSession) CompareHashTreeRootsMulti(ctx context.Context, host string,
	classes map[string]map[string]hashtree.Digest,
) (*replica.CompareHashTreeRootsMultiResp, error) {
	client, err := s.c.getClient(host)
	if err != nil {
		return nil, err
	}

	// Graph reuse is safe on the next call: retries re-marshal inside this stub call and nothing retains it after return.
	grpcResp, err := client.CompareHashTreeRootsMulti(ctx, s.fill(classes))
	if err != nil {
		// Older peers don't serve this RPC; sentinel lets the caller fall back.
		if status.Code(err) == codes.Unimplemented {
			return nil, replica.ErrCompareHashTreeRootsUnsupported
		}
		return nil, fmt.Errorf("gRPC CompareHashTreeRootsMulti: %w", err)
	}

	resp := &replica.CompareHashTreeRootsMultiResp{
		Classes: make(map[string]replica.CompareHashTreeRootsMultiClassResp, len(grpcResp.GetClasses())),
	}
	for _, cls := range grpcResp.GetClasses() {
		resp.Classes[cls.GetIndex()] = replica.CompareHashTreeRootsMultiClassResp{
			DivergingShards: cls.GetDivergingShards(),
			Error:           cls.GetError(),
		}
	}
	return resp, nil
}

func (c *grpcReplicationClient) OverwriteObjects(ctx context.Context, host, index, shard string,
	vobjects []*objects.VObject,
) ([]types.RepairResponse, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	encoding := clusterapi.OverwriteEncodingJSON
	var vData []byte
	if isRawVObjectBatch(vobjects) {
		vData, err = clusterapi.IndicesPayloads.VersionedObjectList.MarshalRaw(vobjects)
		if err == nil {
			// gRPC does not compress the body itself; zstd the raw payload.
			vData = clusterapi.CompressOverwriteRaw(vData)
			encoding = clusterapi.OverwriteEncodingRaw
		}
	} else {
		vData, err = clusterapi.IndicesPayloads.VersionedObjectList.Marshal(vobjects)
	}
	if err != nil {
		return nil, fmt.Errorf("marshal vobjects: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, COMMIT_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.OverwriteObjects(ctx, &protocol.OverwriteObjectsRequest{
		Index:        index,
		Shard:        shard,
		VobjectsData: vData,
		Encoding:     encoding,
	})
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return nil, nrErr
		}
		return nil, fmt.Errorf("gRPC OverwriteObjects: %w", err)
	}

	return protoToRepairResponses(resp.GetResults()), nil
}

func (c *grpcReplicationClient) FindUUIDs(ctx context.Context, host, index, shard string,
	filter *filters.LocalFilter, limit int,
) ([]strfmt.UUID, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	var filterJSON []byte
	if filter != nil {
		filterJSON, err = json.Marshal(filter)
		if err != nil {
			return nil, fmt.Errorf("marshal filter: %w", err)
		}
	}

	ctx = withBackgroundAccessMetadata(ctx)

	// No explicit timeout — relies on caller's context deadline, matching REST behavior.
	// Disable retries to match REST behavior, which had no retries for FindUUIDs.
	resp, err := client.FindUUIDs(ctx, &protocol.FindUUIDsRequest{
		Index:      index,
		Shard:      shard,
		FilterJson: filterJSON,
		Limit:      int32(limit),
	}, grpc_retry.Disable())
	if err != nil {
		return nil, fmt.Errorf("gRPC FindUUIDs: %w", err)
	}

	return clusterapi.StringsToUUIDs(resp.GetUuids()), nil
}

// HashTreeLevel fetches hash tree level digests via gRPC. discriminant must
// be a level-local bitset of size hashtree.LeavesCount(level).

// asyncNotReadyGRPCError maps FailedPrecondition to the retry-later sentinel family;
// Unavailable only on readiness-gate messages — transport Unavailable (dead peer) must stay loud.
func asyncNotReadyGRPCError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return nil
	}
	switch st.Code() {
	case codes.FailedPrecondition:
		if strings.Contains(st.Message(), "maintenance mode") {
			return fmt.Errorf("%w: %w", replica.ErrReplicaMaintenance, err)
		}
		return fmt.Errorf("%w: %w", replica.ErrAsyncReplicationNotActive, err)
	case codes.Unavailable:
		if strings.Contains(st.Message(), replica.NodeNotReadyMsg) ||
			strings.Contains(st.Message(), replica.LocalIndexNotReadyMsg) {
			return fmt.Errorf("%w: %w", replica.ErrReplicaBooting, err)
		}
		return nil
	default:
		return nil
	}
}

func (c *grpcReplicationClient) HashTreeLevel(ctx context.Context, host, index, shard string,
	level int, discriminant *hashtree.Bitset,
) ([]hashtree.Digest, error) {
	if level < 0 {
		return nil, fmt.Errorf("invalid hashtree level: %d", level)
	}
	if discriminant == nil {
		return nil, fmt.Errorf("nil discriminant")
	}
	expected := hashtree.LeavesCount(level)
	if discriminant.Size() != expected {
		return nil, fmt.Errorf("discriminant size %d, expected %d (level-local) for level %d",
			discriminant.Size(), expected, level)
	}

	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}

	discData, err := discriminant.Marshal()
	if err != nil {
		return nil, fmt.Errorf("marshal discriminant: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.HashTreeLevel(ctx, &protocol.HashTreeLevelRequest{
		Index:          index,
		Shard:          shard,
		Level:          int32(level),
		Discriminant:   discData,
		AcceptEncoding: replica.DigestsEncodingBinary,
	})
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return nil, nrErr
		}
		return nil, fmt.Errorf("gRPC HashTreeLevel: %w", err)
	}

	if resp.GetEncoding() == replica.DigestsEncodingBinary {
		// A compliant server returns at most one digest per set discriminant bit;
		// reject larger payloads before decoding, like the REST reader's pre-size clamp.
		if maxLen := discriminant.SetCount() * hashtree.DigestLength; len(resp.GetDigestsData()) > maxLen {
			return nil, fmt.Errorf("binary digests payload of %d bytes exceeds the %d bytes for the %d requested digests",
				len(resp.GetDigestsData()), maxLen, discriminant.SetCount())
		}
		digests, err := hashtree.DigestsFromBinary(resp.GetDigestsData())
		if err != nil {
			return nil, fmt.Errorf("decode binary digests: %w", err)
		}
		return digests, nil
	}

	// JSON fallback: older servers ignore accept_encoding and reply encoding=0.
	var digests []hashtree.Digest
	if err := json.Unmarshal(resp.GetDigestsData(), &digests); err != nil {
		return nil, fmt.Errorf("unmarshal digests: %w", err)
	}
	return digests, nil
}

func (c *grpcReplicationClient) CountObjects(ctx context.Context, host, index, shard string) (int, error) {
	client, err := c.getClient(host)
	if err != nil {
		return 0, err
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.CountObjects(ctx, &protocol.CountObjectsRequest{
		Index: index,
		Shard: shard,
	})
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return 0, nrErr
		}
		return 0, fmt.Errorf("gRPC CountObjects: %w", err)
	}

	return int(resp.Count), nil
}

func (c *grpcReplicationClient) LocalCollectionObjectCount(ctx context.Context,
	host, index string, answering []string, schemaVersion uint64,
) (int64, error) {
	client, err := c.getClient(host)
	if err != nil {
		return 0, err
	}

	ctx, cancel := context.WithTimeout(ctx, QUERY_TIMEOUT_VALUE*time.Second)
	defer cancel()

	resp, err := client.LocalCollectionObjectCount(ctx, &protocol.LocalCollectionObjectCountRequest{
		Index:          index,
		AnsweringNodes: answering,
		SchemaVersion:  schemaVersion,
	})
	if err != nil {
		if nrErr := asyncNotReadyGRPCError(err); nrErr != nil {
			return 0, nrErr
		}
		return 0, fmt.Errorf("gRPC LocalCollectionObjectCount: %w", err)
	}

	return resp.GetCount(), nil
}

func (c *grpcReplicationClient) CreateAsyncCheckpoint(ctx context.Context,
	host, index string, shardNames []string, cutoffMs int64, createdAt time.Time,
) error {
	client, err := c.getClient(host)
	if err != nil {
		return err
	}
	_, err = client.CreateAsyncCheckpoint(ctx, &protocol.CreateAsyncCheckpointRequest{
		Index:              index,
		Shards:             shardNames,
		CutoffMs:           cutoffMs,
		CreatedAtUnixMilli: createdAt.UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("gRPC CreateAsyncCheckpoint: %w", err)
	}
	return nil
}

func (c *grpcReplicationClient) DeleteAsyncCheckpoint(ctx context.Context,
	host, index string, shardNames []string,
) error {
	client, err := c.getClient(host)
	if err != nil {
		return err
	}
	_, err = client.DeleteAsyncCheckpoint(ctx, &protocol.DeleteAsyncCheckpointRequest{
		Index:  index,
		Shards: shardNames,
	})
	if err != nil {
		return fmt.Errorf("gRPC DeleteAsyncCheckpoint: %w", err)
	}
	return nil
}

func (c *grpcReplicationClient) GetAsyncCheckpointStatus(ctx context.Context,
	host, index string, shardNames []string,
) (map[string]replica.AsyncCheckpointShardStatus, error) {
	client, err := c.getClient(host)
	if err != nil {
		return nil, err
	}
	resp, err := client.GetAsyncCheckpointStatus(ctx, &protocol.GetAsyncCheckpointStatusRequest{
		Index:  index,
		Shards: shardNames,
	})
	if err != nil {
		return nil, fmt.Errorf("gRPC GetAsyncCheckpointStatus: %w", err)
	}
	out := make(map[string]replica.AsyncCheckpointShardStatus, len(resp.GetStatuses()))
	for shard, s := range resp.GetStatuses() {
		var root hashtree.Digest
		if len(s.GetRoot()) > 0 {
			if err := root.UnmarshalBinary(s.GetRoot()); err != nil {
				return nil, fmt.Errorf("decode async-checkpoint root for shard %q: %w", shard, err)
			}
		}
		// Decode 0 back to time.Time{}, not 1970-01-01, so IsZero() is the consumer-side "inactive" check.
		var createdAt time.Time
		if ms := s.GetCreatedAtUnixMilli(); ms != 0 {
			createdAt = time.UnixMilli(ms)
		}
		out[shard] = replica.AsyncCheckpointShardStatus{
			Root:      root,
			CutoffMs:  s.GetCutoffMs(),
			CreatedAt: createdAt,
		}
	}
	return out, nil
}

// ── Helpers ──────────────────────────────────────────────────────────────────

func protoToSimpleResponse(r *protocol.SimpleReplicaResponse) replica.SimpleResponse {
	if r == nil {
		return replica.SimpleResponse{}
	}
	errs := make([]replicaerrors.Error, len(r.GetErrors()))
	for i, e := range r.GetErrors() {
		errs[i] = replicaerrors.Error{
			Code: replicaerrors.StatusCode(e.GetCode()),
			Msg:  e.GetMsg(),
		}
	}
	return replica.SimpleResponse{Errors: errs}
}

func protoToRepairResponses(results []*protocol.RepairResponse) []types.RepairResponse {
	out := make([]types.RepairResponse, len(results))
	for i, r := range results {
		out[i] = types.RepairResponse{
			ID:         r.GetId(),
			Version:    r.GetVersion(),
			UpdateTime: r.GetUpdateTime(),
			Err:        r.GetErr(),
			Deleted:    r.GetDeleted(),
		}
	}
	return out
}

// repairDigestsToProto encodes digests in the proto-records dialect for peers
// that predate the packed encoding.
func repairDigestsToProto(digests []types.RepairDigest) []*protocol.RepairResponse {
	out := make([]*protocol.RepairResponse, len(digests))
	for i, d := range digests {
		out[i] = &protocol.RepairResponse{
			Id:         d.ID.String(),
			UpdateTime: d.UpdateTime,
			Deleted:    d.Deleted,
		}
	}
	return out
}

// String IDs exist only at the proto boundary; the digest pipeline is byte-ID.
func protoToRepairDigests(results []*protocol.RepairResponse) ([]types.RepairDigest, error) {
	out := make([]types.RepairDigest, len(results))
	for i, r := range results {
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

// withBackgroundAccessMetadata copies ctx's background-access mark onto the outgoing gRPC metadata.
func withBackgroundAccessMetadata(ctx context.Context) context.Context {
	if v := backgroundaccess.Value(ctx); v != "" {
		return metadata.AppendToOutgoingContext(ctx, backgroundaccess.MetadataKey, v)
	}
	return ctx
}
