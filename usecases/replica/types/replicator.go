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

package types

import (
	"context"
	"time"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/replica"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

type Replicator interface {
	// Write endpoints
	ReplicateObject(ctx context.Context, className, shardName, requestID string, object *storobj.Object, schemaVersion uint64) replica.SimpleResponse
	ReplicateObjects(ctx context.Context, className, shardName, requestID string, objects []*storobj.Object, schemaVersion uint64) replica.SimpleResponse
	ReplicateUpdate(ctx context.Context, className, shardName, requestID string, mergeDoc *objects.MergeDocument, schemaVersion uint64) replica.SimpleResponse
	ReplicateDeletion(ctx context.Context, className, shardName, requestID string, uuid strfmt.UUID, deletionTime time.Time, schemaVersion uint64) replica.SimpleResponse
	ReplicateDeletions(ctx context.Context, className, shardName, requestID string, uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64) replica.SimpleResponse
	ReplicateReferences(ctx context.Context, className, shardName, requestID string, refs []objects.BatchReference, schemaVersion uint64) replica.SimpleResponse
	CommitReplication(ctx context.Context, className, shardName, requestID string) any
	AbortReplication(ctx context.Context, className, shardName, requestID string) any
	OverwriteObjects(ctx context.Context, className, shard string, vobjects []*objects.VObject) ([]types.RepairResponse, error)
	// Read endpoints; schemaVersion is the asking node's class version, 0 from older nodes.
	FetchObject(ctx context.Context, className, shardName string, id strfmt.UUID, schemaVersion uint64) (replica.Replica, error)
	FetchObjects(ctx context.Context, className, shardName string, ids []strfmt.UUID, schemaVersion uint64) ([]replica.Replica, error)
	DigestObjects(ctx context.Context, className, shardName string, ids []strfmt.UUID, schemaVersion uint64) (result []types.RepairResponse, err error)
	DigestObjectsInRange(ctx context.Context, className, shardName string,
		initialUUID, finalUUID strfmt.UUID, limit int, schemaVersion uint64) (result []types.RepairDigest, err error)
	// CompareDigests accepts a batch of source digests and returns only those that require repair
	// (missing, stale, or tombstoned on this node). Eliminates the two-round-trip pattern.
	CompareDigests(ctx context.Context, className, shardName string, digests []types.RepairDigest) ([]types.RepairDigest, error)
	HashTreeLevel(ctx context.Context, className, shardName string,
		level int, discriminant *hashtree.Bitset) (digests []hashtree.Digest, err error)
	// CompareHashTreeRoots returns shards whose local root was read and differs;
	// not-ready shards (missing/uninitialised) are omitted.
	CompareHashTreeRoots(ctx context.Context, className string,
		roots map[string]hashtree.Digest) (divergingShards []string, err error)
	FindUUIDs(ctx context.Context, indexName, shardName string, filters *filters.LocalFilter, limit int) ([]strfmt.UUID, error)
	CountObjects(ctx context.Context, indexName, shardName string) (int, error)
	// LocalCollectionObjectCount sums the object counts of the shards of index
	// that this node owns. This node owns a shard when it is the shard's first
	// replica that appears in answering.
	LocalCollectionObjectCount(ctx context.Context, index string, answering []string, schemaVersion uint64) (int64, error)

	// CreateAsyncCheckpoint: createdAt is the initiator's value, propagated unchanged.
	CreateAsyncCheckpoint(ctx context.Context, className string, shardNames []string, cutoffMs int64, createdAt time.Time) error
	DeleteAsyncCheckpoint(ctx context.Context, className string, shardNames []string) error
	// GetAsyncCheckpointStatus omits shards not loaded on this node from the map.
	GetAsyncCheckpointStatus(ctx context.Context, className string, shardNames []string) (map[string]replica.AsyncCheckpointShardStatus, error)
}
