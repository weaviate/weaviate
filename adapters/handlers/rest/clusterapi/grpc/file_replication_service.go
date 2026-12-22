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
	"fmt"
	"io"
	"strings"

	"github.com/pkg/errors"
	pb "github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/cluster/replication"
	"github.com/weaviate/weaviate/cluster/schema/local"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/sharding/remote"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type FileReplicationService struct {
	pb.UnimplementedFileReplicationServiceServer

	repo   remote.IncomingRepo
	schema local.VersionedReader

	fileChunkSize int
	// Bounds concurrent whole-file work (CRC reads + streams) this donor serves; nil = unbounded.
	transferSem chan struct{}
}

func NewFileReplicationService(repo remote.IncomingRepo, schema local.VersionedReader, fileChunkSize, transferConcurrency int) *FileReplicationService {
	var sem chan struct{}
	if transferConcurrency > 0 {
		sem = make(chan struct{}, transferConcurrency)
	}
	return &FileReplicationService{
		repo:          repo,
		schema:        schema,
		fileChunkSize: fileChunkSize,
		transferSem:   sem,
	}
}

// acquireTransferSlot blocks until a transfer slot frees or ctx ends.
func (fps *FileReplicationService) acquireTransferSlot(ctx context.Context) (release func(), err error) {
	if fps.transferSem == nil {
		return func() {}, nil
	}
	select {
	case fps.transferSem <- struct{}{}:
		return func() { <-fps.transferSem }, nil
	case <-ctx.Done():
		return func() {}, status.FromContextError(ctx.Err()).Err()
	}
}

// codeForShardCallError returns the gRPC code a failed shard call answers with.
// FailedPrecondition tells a replica movement to wait for the refusal to be
// undone rather than count it against its error budget, so the two sides read
// the same list.
func codeForShardCallError(err error) codes.Code {
	if replication.IsReversibleRefusal(err) {
		return codes.FailedPrecondition
	}
	return codes.Internal
}

func (fps *FileReplicationService) CreateReplicaSnapshot(ctx context.Context, req *pb.CreateReplicaSnapshotRequest) (*pb.CreateReplicaSnapshotResponse, error) {
	indexName := req.GetIndexName()
	shardName := req.GetShardName()
	opID := req.GetOpId()
	schemaVersion := req.GetSchemaVersion()

	index, err := fps.indexForIncomingWrite(ctx, indexName, schemaVersion)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found: %v", indexName, err)
	}

	files, err := index.IncomingCreateReplicaSnapshot(ctx, shardName, opID)
	if err != nil {
		// A recovering source has no data to serve; Unavailable so the copier treats it as transient.
		if errors.Is(err, enterrors.ErrShardRecovering) {
			return nil, status.Errorf(codes.Unavailable, "shard %q on index %q is recovering: %v", shardName, indexName, err)
		}
		return nil, status.Errorf(codeForShardCallError(err),
			"failed to create replica snapshot for index %q, shard %q, op %q: %v", indexName, shardName, opID, err)
	}

	return &pb.CreateReplicaSnapshotResponse{
		IndexName: indexName,
		ShardName: shardName,
		FileNames: files,
	}, nil
}

// ProbeShardData reports whether this node holds shard data without creating a snapshot; Unavailable = retry, NotFound = definitively no data here.
func (fps *FileReplicationService) ProbeShardData(ctx context.Context, req *pb.ProbeShardDataRequest) (*pb.ProbeShardDataResponse, error) {
	indexName := req.GetIndexName()
	shardName := req.GetShardName()

	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(indexName))
	if index == nil {
		// Unavailable, not NotFound: a nil index may just be schema-replay lag, and NotFound reads as "definitively empty" to a probe.
		return nil, status.Errorf(codes.Unavailable, "local index %q not loaded yet", indexName)
	}

	hasData, hosted, err := index.IncomingProbeShardData(ctx, shardName)
	if err != nil {
		switch {
		case errors.Is(err, enterrors.ErrShardRecovering):
			return nil, status.Errorf(codes.Unavailable, "shard %q on index %q is recovering: %v", shardName, indexName, err)
		case isShardAbsent(err):
			return nil, status.Errorf(codes.NotFound, "shard %q not present on index %q: %v", shardName, indexName, err)
		}
		return nil, status.Errorf(codes.Internal, "failed to probe shard data for index %q, shard %q: %v", indexName, shardName, err)
	}

	return &pb.ProbeShardDataResponse{HasData: hasData, Hosted: hosted}, nil
}

// isShardAbsent matches IncomingProbeShardData's shard-not-present phrasing for the NotFound mapping.
// Only that one: NotFound reads as "no data here", so any other error naming something not found,
// such as a count that failed, must not map to it.
func isShardAbsent(err error) bool {
	return err != nil && strings.Contains(err.Error(), "shard is nil")
}

func (fps *FileReplicationService) ReleaseReplicaSnapshot(ctx context.Context, req *pb.ReleaseReplicaSnapshotRequest) (*pb.ReleaseReplicaSnapshotResponse, error) {
	indexName := req.GetIndexName()
	opID := req.GetOpId()

	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(indexName))
	if index == nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found", indexName)
	}

	if err := index.IncomingReleaseReplicaSnapshot(ctx, opID); err != nil {
		return nil, status.Errorf(codeForShardCallError(err),
			"failed to release replica snapshot for index %q, op %q: %v", indexName, opID, err)
	}

	return &pb.ReleaseReplicaSnapshotResponse{
		IndexName: indexName,
	}, nil
}

func (fps *FileReplicationService) GetReplicaSnapshotFileMetadata(ctx context.Context, req *pb.GetReplicaSnapshotFileMetadataRequest) (*pb.FileMetadata, error) {
	indexName := req.GetIndexName()
	opID := req.GetOpId()
	fileName := req.GetFileName()

	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(indexName))
	if index == nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found", indexName)
	}

	// CRC reads the whole file; bound it like a stream.
	release, err := fps.acquireTransferSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	md, err := index.IncomingGetReplicaSnapshotFileMetadata(ctx, opID, fileName)
	if err != nil {
		return nil, status.Errorf(codeForShardCallError(err),
			"failed to get file metadata for %q in op %q: %v", fileName, opID, err)
	}

	return &pb.FileMetadata{
		IndexName: indexName,
		FileName:  fileName,
		Size:      md.Size,
		Crc32:     md.CRC32,
	}, nil
}

func (fps *FileReplicationService) GetReplicaSnapshotFile(req *pb.GetReplicaSnapshotFileRequest, stream pb.FileReplicationService_GetReplicaSnapshotFileServer) error {
	if req.GetCompression() != pb.CompressionType_COMPRESSION_TYPE_UNSPECIFIED {
		return status.Errorf(codes.Unimplemented, "compression type %q is not supported", req.GetCompression())
	}

	indexName := req.GetIndexName()
	opID := req.GetOpId()
	fileName := req.GetFileName()

	index := fps.repo.GetIndexForIncomingSharding(stream.Context(), schema.ClassName(indexName))
	if index == nil {
		return status.Errorf(codes.Internal, "local index %q not found", indexName)
	}

	release, err := fps.acquireTransferSlot(stream.Context())
	if err != nil {
		return err
	}
	defer release()

	reader, err := index.IncomingGetReplicaSnapshotFile(stream.Context(), opID, fileName)
	if err != nil {
		return status.Errorf(codeForShardCallError(err), "failed to get file %q: %v", fileName, err)
	}
	defer reader.Close()

	buf := make([]byte, fps.fileChunkSize)
	offset := 0

	for {
		n, err := reader.Read(buf)
		eof := errors.Is(err, io.EOF)

		if err != nil && !eof {
			return status.Errorf(codes.Internal, "failed to read file %q: %v", fileName, err)
		}

		if n == 0 && !eof {
			return status.Errorf(codes.Internal,
				"unexpected zero-byte read without EOF for file %q in op %q", fileName, opID)
		}

		if err := stream.Send(&pb.FileChunk{
			Offset: int64(offset),
			Data:   buf[:n],
			Eof:    eof,
		}); err != nil {
			return err
		}
		offset += n

		if eof {
			return nil
		}
	}
}

func (fps *FileReplicationService) StartChangeCapture(ctx context.Context, req *pb.StartChangeCaptureRequest) (*pb.StartChangeCaptureResponse, error) {
	index, err := fps.indexForIncomingWrite(ctx, req.GetIndexName(), req.GetSchemaVersion())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "cannot start change capture for index %q: %v", req.GetIndexName(), err)
	}

	if err := index.IncomingStartChangeCapture(ctx, req.ShardName, req.OpId); err != nil {
		return nil, status.Errorf(codeForShardCallError(err), "start change capture for index %q, shard %q, op %q: %v",
			req.IndexName, req.ShardName, req.OpId, err)
	}

	return &pb.StartChangeCaptureResponse{
		IndexName: req.IndexName,
		ShardName: req.ShardName,
		OpId:      req.OpId,
	}, nil
}

func (fps *FileReplicationService) GetChangeLog(req *pb.GetChangeLogRequest, stream pb.FileReplicationService_GetChangeLogServer) error {
	index := fps.repo.GetIndexForIncomingSharding(stream.Context(), schema.ClassName(req.IndexName))
	if index == nil {
		return status.Errorf(codes.Internal, "local index %q not found", req.IndexName)
	}

	tailer, err := index.IncomingGetChangeLog(stream.Context(), req.ShardName, req.OpId, req.UntilLsn)
	if err != nil {
		return status.Errorf(codeForShardCallError(err), "open change-log tailer for index %q, shard %q, op %q: %v",
			req.IndexName, req.ShardName, req.OpId, err)
	}
	defer tailer.Close()

	for {
		entry, err := tailer.Next(stream.Context())
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return status.Errorf(codes.Canceled, "change-log stream cancelled for index %q, shard %q, op %q: %v", req.IndexName, req.ShardName, req.OpId, err)
			}
			return status.Errorf(codes.Internal, "next change-log entry for op %q: %v", req.OpId, err)
		}

		if err := stream.Send(&pb.ChangeLogStreamEntry{
			Lsn:              entry.LSN,
			IsDelete:         entry.IsDelete,
			UpdateTimeMillis: entry.UpdateTimeMillis,
			Uuid:             entry.UUID[:],
			Payload:          entry.Payload,
		}); err != nil {
			return err
		}
	}
}

func (fps *FileReplicationService) SnapshotChangeLogLSN(ctx context.Context, req *pb.SnapshotChangeLogLSNRequest) (*pb.SnapshotChangeLogLSNResponse, error) {
	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(req.IndexName))
	if index == nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found", req.IndexName)
	}

	lsn, err := index.IncomingSnapshotChangeLogLSN(ctx, req.ShardName, req.OpId)
	if err != nil {
		return nil, status.Errorf(codeForShardCallError(err), "snapshot change-log LSN for index %q, shard %q, op %q: %v",
			req.IndexName, req.ShardName, req.OpId, err)
	}

	return &pb.SnapshotChangeLogLSNResponse{
		IndexName: req.IndexName,
		ShardName: req.ShardName,
		OpId:      req.OpId,
		Lsn:       lsn,
	}, nil
}

func (fps *FileReplicationService) FinalizeChangeLog(ctx context.Context, req *pb.FinalizeChangeLogRequest) (*pb.FinalizeChangeLogResponse, error) {
	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(req.IndexName))
	if index == nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found", req.IndexName)
	}

	finalLSN, err := index.IncomingFinalizeChangeLog(ctx, req.ShardName, req.OpId)
	if err != nil {
		return nil, status.Errorf(codeForShardCallError(err), "finalize change log for index %q, shard %q, op %q: %v",
			req.IndexName, req.ShardName, req.OpId, err)
	}

	return &pb.FinalizeChangeLogResponse{
		IndexName: req.IndexName,
		ShardName: req.ShardName,
		OpId:      req.OpId,
		FinalLsn:  finalLSN,
	}, nil
}

func (fps *FileReplicationService) StopChangeCapture(ctx context.Context, req *pb.StopChangeCaptureRequest) (*pb.StopChangeCaptureResponse, error) {
	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(req.IndexName))
	if index == nil {
		return nil, status.Errorf(codes.Internal, "local index %q not found", req.IndexName)
	}

	if err := index.IncomingStopChangeCapture(ctx, req.ShardName, req.OpId); err != nil {
		return nil, status.Errorf(codeForShardCallError(err), "stop change capture for index %q, shard %q, op %q: %v",
			req.IndexName, req.ShardName, req.OpId, err)
	}

	return &pb.StopChangeCaptureResponse{
		IndexName: req.IndexName,
		ShardName: req.ShardName,
		OpId:      req.OpId,
	}, nil
}

func (fps *FileReplicationService) indexForIncomingWrite(ctx context.Context, indexName string,
	schemaVersion uint64,
) (remote.IndexIncomingRepo, error) {
	// wait for schema and store to reach version >= schemaVersion
	if _, err := fps.schema.ReadOnlyClassWithVersion(ctx, indexName, schemaVersion); err != nil {
		return nil, fmt.Errorf("local index %q not found: %w", indexName, err)
	}
	index := fps.repo.GetIndexForIncomingSharding(ctx, schema.ClassName(indexName))
	if index == nil {
		return nil, fmt.Errorf("local index %q not found", indexName)
	}

	return index, nil
}
