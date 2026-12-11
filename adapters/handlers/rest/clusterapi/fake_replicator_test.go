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

package clusterapi_test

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

// fakeReplicator is a mock implementation of the replicator interface for testing
type fakeReplicator struct {
	useCommitBlock bool          // Enables/disables if commit will block or not
	commitBlock    chan struct{} // Used to allow the tester to block/unblock the commit operation
	startedChan    chan struct{} // Signal to the tester when operations have started
}

// newFakeReplicator creates a new controllable fake replicator
func newFakeReplicator(useCommitBlock bool) *fakeReplicator {
	return &fakeReplicator{
		commitBlock:    make(chan struct{}),
		startedChan:    make(chan struct{}, 1),
		useCommitBlock: useCommitBlock,
	}
}

func (f *fakeReplicator) ReplicateObject(ctx context.Context, indexName, shardName, requestID string, object *storobj.Object, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) ReplicateObjects(ctx context.Context, indexName, shardName, requestID string, objects []*storobj.Object, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) ReplicateUpdate(ctx context.Context, indexName, shardName, requestID string, mergeDoc *objects.MergeDocument, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) ReplicateDeletion(ctx context.Context, indexName, shardName, requestID string, uuid strfmt.UUID, deletionTime time.Time, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) ReplicateDeletions(ctx context.Context, indexName, shardName, requestID string, uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) ReplicateReferences(ctx context.Context, indexName, shardName, requestID string, refs []objects.BatchReference, schemaVersion uint64) replica.SimpleResponse {
	return replica.SimpleResponse{}
}

func (f *fakeReplicator) FindUUIDs(ctx context.Context, indexName, shardName string, filters *filters.LocalFilter, limit int) ([]strfmt.UUID, error) {
	return []strfmt.UUID{}, nil
}

// CommitReplication waits to return until a message is received on the commitBlock channel
func (f *fakeReplicator) CommitReplication(_ context.Context, indexName, shardName, requestID string) any {
	// Signal that the operation has started
	select {
	case f.startedChan <- struct{}{}:
	default:
	}

	if f.useCommitBlock {
		<-f.commitBlock
	}
	return map[string]string{"status": "committed"}
}

func (f *fakeReplicator) AbortReplication(_ context.Context, indexName, shardName, requestID string) any {
	return map[string]string{"status": "aborted"}
}

func (f *fakeReplicator) OverwriteObjects(ctx context.Context, index, shard string, vobjects []*objects.VObject) ([]types.RepairResponse, error) {
	return []types.RepairResponse{}, nil
}

func (f *fakeReplicator) FetchObject(ctx context.Context, indexName, shardName string, id strfmt.UUID, _ uint64) (replica.Replica, error) {
	return replica.Replica{}, nil
}

func (f *fakeReplicator) FetchObjects(ctx context.Context, class, shardName string, ids []strfmt.UUID, _ uint64) ([]replica.Replica, error) {
	return []replica.Replica{}, nil
}

func (f *fakeReplicator) DigestObjects(ctx context.Context, class, shardName string, ids []strfmt.UUID, _ uint64) (result []types.RepairResponse, err error) {
	return []types.RepairResponse{}, nil
}

func (f *fakeReplicator) DigestObjectsInRange(ctx context.Context, class, shardName string, initialUUID, finalUUID strfmt.UUID, limit int, _ uint64) (result []types.RepairDigest, err error) {
	return []types.RepairDigest{}, nil
}

func (f *fakeReplicator) HashTreeLevel(ctx context.Context, index, shard string, level int, discriminant *hashtree.Bitset) (digests []hashtree.Digest, err error) {
	return []hashtree.Digest{}, nil
}

func (f *fakeReplicator) CountObjects(ctx context.Context, index, shard string) (int, error) {
	return 0, nil
}

func (f *fakeReplicator) LocalCollectionObjectCount(ctx context.Context, index string, answering []string, schemaVersion uint64) (int64, error) {
	return 0, nil
}

func (f *fakeReplicator) CompareDigests(ctx context.Context, className, shardName string, digests []types.RepairDigest) ([]types.RepairDigest, error) {
	return nil, nil
}

func (f *fakeReplicator) CreateAsyncCheckpoint(_ context.Context, _ string, _ []string, _ int64, _ time.Time) error {
	return nil
}

func (f *fakeReplicator) DeleteAsyncCheckpoint(_ context.Context, _ string, _ []string) error {
	return nil
}

func (f *fakeReplicator) GetAsyncCheckpointStatus(_ context.Context, _ string, _ []string) (map[string]replica.AsyncCheckpointShardStatus, error) {
	return map[string]replica.AsyncCheckpointShardStatus{}, nil
}

func (f *fakeReplicator) CompareHashTreeRoots(ctx context.Context, className string, roots map[string]hashtree.Digest) ([]string, error) {
	return nil, nil
}

func (f *fakeReplicator) Done() {
	close(f.commitBlock)
}

// WaitForStart waits for the operation to start (non-blocking)
func (f *fakeReplicator) WaitForStart() <-chan struct{} {
	return f.startedChan
}
