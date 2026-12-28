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

package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/weaviate/weaviate/cluster/schema/leader"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/queryadmission"
)

type Index struct {
	class string
	// leader resolves the owner of the shard a single-shard request is routed to.
	leader leader.ShardReader
	// local resolves the replicas a search fans out to.
	local        local.ShardReader
	classVersion func() uint64
	client       IndexClient
	nodeResolver cluster.HostnameResolver
}

func NewIndex(className string,
	leaderReader leader.ShardReader, localReader local.ShardReader, classVersion func() uint64,
	nodeResolver cluster.HostnameResolver, client IndexClient,
) *Index {
	return &Index{
		class:        className,
		leader:       leaderReader,
		local:        localReader,
		classVersion: classVersion,
		client:       client,
		nodeResolver: nodeResolver,
	}
}

// schemaVersion is the local class version a read sends, so the receiving node
// waits until it has applied the class. 0 when unknown.
func (ri *Index) schemaVersion() uint64 {
	if ri.classVersion == nil {
		return 0
	}
	return ri.classVersion()
}

type IndexClient interface {
	PutObject(ctx context.Context, hostName, indexName, shardName string,
		obj *storobj.Object, schemaVersion uint64) error
	BatchPutObjects(ctx context.Context, hostName, indexName, shardName string,
		objs []*storobj.Object, repl *additional.ReplicationProperties, schemaVersion uint64) []error
	BatchAddReferences(ctx context.Context, hostName, indexName, shardName string,
		refs objects.BatchReferences, schemaVersion uint64) []error
	GetObject(ctx context.Context, hostname, indexName, shardName string,
		id strfmt.UUID, props search.SelectProperties,
		additional additional.Properties, schemaVersion uint64) (*storobj.Object, error)
	Exists(ctx context.Context, hostname, indexName, shardName string,
		id strfmt.UUID, schemaVersion uint64) (bool, error)
	DeleteObject(ctx context.Context, hostname, indexName, shardName string,
		id strfmt.UUID, deletionTime time.Time, schemaVersion uint64) error
	MergeObject(ctx context.Context, hostname, indexName, shardName string,
		mergeDoc objects.MergeDocument, schemaVersion uint64) error
	MultiGetObjects(ctx context.Context, hostname, indexName, shardName string,
		ids []strfmt.UUID, schemaVersion uint64) ([]*storobj.Object, error)
	SearchShard(ctx context.Context, hostname, indexName, shardName string,
		searchVector []models.Vector, targetVector []string, distance float32, limit int, filters *filters.LocalFilter,
		keywordRanking *searchparams.KeywordRanking, sort []filters.Sort,
		cursor *filters.Cursor, groupBy *searchparams.GroupBy,
		additional additional.Properties, targetCombination *dto.TargetCombination, properties []string,
		vectorIndexParams *searchparams.VectorIndexParams,
		schemaVersion uint64,
		retry bool, // retry this host on a retryable failure; false when the caller asks other replicas first
	) ([]*storobj.Object, []float32, []helpers.ShardQueryProfile, error)

	Aggregate(ctx context.Context, hostname, indexName, shardName string,
		params aggregation.Params, schemaVersion uint64) (*aggregation.Result, error)
	FindUUIDs(ctx context.Context, hostName, indexName, shardName string,
		filters *filters.LocalFilter, limit int, schemaVersion uint64) ([]strfmt.UUID, error)
	DeleteObjectBatch(ctx context.Context, hostName, indexName, shardName string,
		uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64) objects.BatchSimpleObjects
	GetShardQueueSize(ctx context.Context, hostName, indexName, shardName string) (int64, error)
	GetShardStatus(ctx context.Context, hostName, indexName, shardName string) (string, error)

	PutFile(ctx context.Context, hostName, indexName, shardName, fileName string,
		payload io.ReadSeekCloser) error

	// AddAsyncReplicationTargetNode adds the async replication target node for a shard.
	AddAsyncReplicationTargetNode(ctx context.Context, hostName, indexName, shardName string, targetNodeOverride additional.AsyncReplicationTargetNodeOverride, schemaVersion uint64) error
	// RemoveAsyncReplicationTargetNode removes the async replication target node for a shard.
	RemoveAsyncReplicationTargetNode(ctx context.Context, hostName, indexName, shardName string, targetNodeOverride additional.AsyncReplicationTargetNodeOverride) error
}

func (ri *Index) PutObject(ctx context.Context, shardName string,
	obj *storobj.Object, schemaVersion uint64,
) error {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.PutObject(ctx, host, ri.class, shardName, obj, schemaVersion)
}

// helper for single errors that affect the entire batch, assign the error to
// every single item in the batch
func duplicateErr(in error, count int) []error {
	out := make([]error, count)
	for i := range out {
		out[i] = in
	}
	return out
}

func (ri *Index) BatchPutObjects(ctx context.Context, shardName string,
	objs []*storobj.Object, schemaVersion uint64,
) []error {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return duplicateErr(fmt.Errorf("class %s has no physical shard %q: %w",
			ri.class, shardName, err), len(objs))
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return duplicateErr(fmt.Errorf("resolve node name %q to host",
			owner), len(objs))
	}

	return ri.client.BatchPutObjects(ctx, host, ri.class, shardName, objs, nil, schemaVersion)
}

func (ri *Index) BatchAddReferences(ctx context.Context, shardName string,
	refs objects.BatchReferences, schemaVersion uint64,
) []error {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return duplicateErr(fmt.Errorf("class %s has no physical shard %q: %w",
			ri.class, shardName, err), len(refs))
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return duplicateErr(fmt.Errorf("resolve node name %q to host",
			owner), len(refs))
	}

	return ri.client.BatchAddReferences(ctx, host, ri.class, shardName, refs, schemaVersion)
}

func (ri *Index) Exists(ctx context.Context, shardName string,
	id strfmt.UUID,
) (bool, error) {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return false, fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return false, fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.Exists(ctx, host, ri.class, shardName, id, ri.schemaVersion())
}

func (ri *Index) DeleteObject(ctx context.Context, shardName string,
	id strfmt.UUID, deletionTime time.Time, schemaVersion uint64,
) error {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.DeleteObject(ctx, host, ri.class, shardName, id, deletionTime, schemaVersion)
}

func (ri *Index) MergeObject(ctx context.Context, shardName string,
	mergeDoc objects.MergeDocument, schemaVersion uint64,
) error {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.MergeObject(ctx, host, ri.class, shardName, mergeDoc, schemaVersion)
}

func (ri *Index) GetObject(ctx context.Context, shardName string,
	id strfmt.UUID, props search.SelectProperties,
	additional additional.Properties,
) (*storobj.Object, error) {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return nil, fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.GetObject(ctx, host, ri.class, shardName, id, props, additional, ri.schemaVersion())
}

func (ri *Index) MultiGetObjects(ctx context.Context, shardName string,
	ids []strfmt.UUID,
) ([]*storobj.Object, error) {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return nil, fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.MultiGetObjects(ctx, host, ri.class, shardName, ids, ri.schemaVersion())
}

type ReplicasSearchResult struct {
	Objects []*storobj.Object
	Scores  []float32
	Node    string
	// QueryProfiles contains per-shard profiling data returned from the remote node.
	// Only populated when additional.QueryProfile is true.
	QueryProfiles []helpers.ShardQueryProfile
}

func (ri *Index) SearchAllReplicas(ctx context.Context,
	log logrus.FieldLogger,
	shard string,
	queryVec []models.Vector,
	targetVector []string,
	distance float32,
	limit int,
	filters *filters.LocalFilter,
	keywordRanking *searchparams.KeywordRanking,
	sort []filters.Sort,
	cursor *filters.Cursor,
	groupBy *searchparams.GroupBy,
	adds additional.Properties,
	localNode string,
	targetCombination *dto.TargetCombination,
	properties []string,
	vectorIndexParams *searchparams.VectorIndexParams,
) ([]ReplicasSearchResult, error) {
	schemaVersion := ri.schemaVersion()
	remoteShardQuery := func(node, host string) (ReplicasSearchResult, error) {
		objs, scores, queryProfiles, err := ri.client.SearchShard(ctx, host, ri.class, shard,
			queryVec, targetVector, distance, limit, filters, keywordRanking, sort, cursor, groupBy, adds, targetCombination, properties, vectorIndexParams, schemaVersion, true)
		if err != nil {
			return ReplicasSearchResult{}, err
		}
		return ReplicasSearchResult{Objects: objs, Scores: scores, Node: node, QueryProfiles: queryProfiles}, nil
	}
	return ri.queryAllReplicas(ctx, log, shard, remoteShardQuery, localNode)
}

func (ri *Index) SearchShard(ctx context.Context, shard string,
	queryVec []models.Vector,
	targetVector []string,
	distance float32,
	limit int,
	filters *filters.LocalFilter,
	keywordRanking *searchparams.KeywordRanking,
	sort []filters.Sort,
	cursor *filters.Cursor,
	groupBy *searchparams.GroupBy,
	adds additional.Properties,
	targetCombination *dto.TargetCombination,
	properties []string,
	vectorIndexParams *searchparams.VectorIndexParams,
	localNode string,
) ([]*storobj.Object, []float32, []helpers.ShardQueryProfile, string, error) {
	type result struct {
		objects       []*storobj.Object
		scores        []float32
		queryProfiles []helpers.ShardQueryProfile
	}
	schemaVersion := ri.schemaVersion()
	f := func(ctx context.Context, node, host string) (interface{}, error) {
		objs, scores, queryProfiles, err := ri.client.SearchShard(ctx, host, ri.class, shard,
			queryVec, targetVector, distance, limit, filters, keywordRanking, sort, cursor, groupBy, adds, targetCombination, properties, vectorIndexParams, schemaVersion, false)
		if err != nil {
			return nil, err
		}
		return result{objs, scores, queryProfiles}, err
	}
	rr, node, err := ri.queryReplicas(ctx, shard, f, localNode)
	if err != nil {
		return nil, nil, nil, node, err
	}
	r := rr.(result)
	return r.objects, r.scores, r.queryProfiles, node, err
}

// Aggregate aggregates the shard on the given node, without trying any other.
func (ri *Index) Aggregate(
	ctx context.Context,
	node, shard string,
	params aggregation.Params,
) (*aggregation.Result, error) {
	host, ok := ri.nodeResolver.NodeHostname(node)
	if !ok || host == "" {
		return nil, fmt.Errorf("resolve node name %q to host", node)
	}
	return ri.client.Aggregate(ctx, host, ri.class, shard, params, ri.schemaVersion())
}

func (ri *Index) FindUUIDs(ctx context.Context, shardName string,
	filters *filters.LocalFilter, limit int,
) ([]strfmt.UUID, error) {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		return nil, fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", owner)
	}

	return ri.client.FindUUIDs(ctx, host, ri.class, shardName, filters, limit, ri.schemaVersion())
}

func (ri *Index) DeleteObjectBatch(ctx context.Context, shardName string,
	uuids []strfmt.UUID, deletionTime time.Time, dryRun bool, schemaVersion uint64,
) objects.BatchSimpleObjects {
	owner, _, err := ri.leader.ShardOwnerFromLeader(ri.class, shardName)
	if err != nil {
		err := fmt.Errorf("class %s has no physical shard %q: %w", ri.class, shardName, err)
		return objects.BatchSimpleObjects{objects.BatchSimpleObject{Err: err}}
	}

	host, ok := ri.nodeResolver.NodeHostname(owner)
	if !ok {
		err := fmt.Errorf("resolve node name %q to host", owner)
		return objects.BatchSimpleObjects{objects.BatchSimpleObject{Err: err}}
	}

	return ri.client.DeleteObjectBatch(ctx, host, ri.class, shardName, uuids, deletionTime, dryRun, schemaVersion)
}

func (ri *Index) GetShardQueueSize(ctx context.Context, shardName, nodeName string) (int64, error) {
	host, ok := ri.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return 0, fmt.Errorf("resolve node name %q to host", nodeName)
	}

	return ri.client.GetShardQueueSize(ctx, host, ri.class, shardName)
}

func (ri *Index) GetShardStatus(ctx context.Context, shardName, nodeName string) (string, error) {
	host, ok := ri.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return "", fmt.Errorf("resolve node name %q to host", nodeName)
	}

	return ri.client.GetShardStatus(ctx, host, ri.class, shardName)
}

func (ri *Index) queryAllReplicas(
	ctx context.Context,
	log logrus.FieldLogger,
	shard string,
	do func(nodeName, host string) (ReplicasSearchResult, error),
	localNode string,
) (resp []ReplicasSearchResult, err error) {
	replicas, err := ri.local.ShardReplicas(ri.class, shard)
	if err != nil || len(replicas) == 0 {
		return nil, fmt.Errorf("class %q has no physical shard %q: %w", ri.class, shard, err)
	}

	queryOne := func(replica string) (ReplicasSearchResult, error) {
		host, ok := ri.nodeResolver.NodeHostname(replica)
		if !ok || host == "" {
			return ReplicasSearchResult{}, fmt.Errorf("unable to resolve node name %q to host", replica)
		}
		return do(replica, host)
	}

	var queriesSent atomic.Int64

	queryAll := func(replicas []string) (resp []ReplicasSearchResult, err error) {
		var mu sync.Mutex // protect resp + errlist
		var errList error

		wg := sync.WaitGroup{}
		for _, node := range replicas {
			node := node // prevent loop variable capture
			if node == localNode {
				// Skip local node to ensure we don't query again our local shard -> it is handled separately in the search
				continue
			}

			wg.Add(1)
			enterrors.GoWrapper(func() {
				defer wg.Done()

				if errC := ctx.Err(); errC != nil {
					mu.Lock()
					errList = errors.Join(errList, fmt.Errorf("error while searching shard=%s replica node=%s: %w", shard, node, errC))
					mu.Unlock()
					return
				}

				queriesSent.Add(1)
				// local: every replica's goroutine runs at once, so it must not
				// write the enclosing function's err
				searchResult, err := queryOne(node)
				if err != nil {
					mu.Lock()
					errList = errors.Join(errList, fmt.Errorf("error while searching shard=%s replica node=%s: %w", shard, node, err))
					mu.Unlock()
					return
				}

				mu.Lock()
				resp = append(resp, searchResult)
				mu.Unlock()
			}, log)
		}
		wg.Wait()

		if errList != nil {
			// Simply log the errors but don't return them unless we have no valid result
			log.Warnf("errors happened during full replicas search for shard '%s' errors: %s", shard, errList)
		}

		if len(resp) == 0 {
			if errList == nil {
				errList = fmt.Errorf("shard %q has no replica to search besides the local one", shard)
			}
			return nil, errList
		}
		if len(resp) != int(queriesSent.Load()) {
			log.Warnf("full replicas search response does not match amount of queries sent: response=%d replicas=%d", len(resp), queriesSent.Load())
		}
		return resp, nil
	}
	return queryAll(replicas)
}

const (
	maxRetries   = 9                // the client's MAX_RETRIES
	queryTimeout = 20 * time.Second // the client's QUERY_TIMEOUT_VALUE
)

func (ri *Index) queryReplicas(
	ctx context.Context,
	shard string,
	do func(ctx context.Context, nodeName, host string) (interface{}, error),
	localNode string,
) (resp interface{}, node string, err error) {
	replicas, err := ri.local.ShardReplicas(ri.class, shard)
	if err != nil || len(replicas) == 0 {
		return nil,
			"",
			fmt.Errorf("class %q has no physical shard %q: %w", ri.class, shard, err)
	}

	spent := make(map[string]time.Duration, len(replicas)) // per replica, of its queryTimeout
	queryOne := func(replica string) (interface{}, error) {
		host, ok := ri.nodeResolver.NodeHostname(replica)
		if !ok || host == "" {
			return nil, fmt.Errorf("resolve node name %q to host", replica)
		}
		ctx, cancel := context.WithTimeout(ctx, queryTimeout-spent[replica])
		defer cancel()
		start := time.Now()
		defer func() { spent[replica] += time.Since(start) }()
		return do(ctx, replica, host)
	}

	// the search is remote because the local replica could not serve it: ask it last
	pending := slices.Clone(replicas)
	rand.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })
	if i := slices.Index(pending, localNode); i >= 0 {
		pending = append(slices.Delete(pending, i, i+1), localNode)
	}

	// A failed search returns a shed, which tells the client to back off, over a
	// peer's error, and that over the local replica's, which is why it went remote.
	rank := func(replica string, err error) int {
		switch {
		case errors.Is(err, queryadmission.ErrOverloaded):
			return 2
		case replica != localNode:
			return 1
		default:
			return 0
		}
	}
	last := make(map[string]error, len(replicas)) // each replica's latest error

	// Each round asks every pending replica once and keeps those whose failure a
	// retry can clear. Each replica gets the retries and time the client gave it.
	ctx, cancel := context.WithTimeout(ctx, time.Duration(len(replicas))*queryTimeout)
	defer cancel()
	queryRound := func() error {
		var again []string
		for _, replica := range pending {
			if errC := ctx.Err(); errC != nil {
				return backoff.Permanent(errC)
			}
			res, errQ := queryOne(replica)
			if errQ == nil {
				resp, node = res, replica
				return nil
			}
			last[replica] = errQ
			var r interface{ Retryable() bool }
			if errors.As(errQ, &r) && r.Retryable() {
				again = append(again, replica)
			}
		}
		best := -1
		for _, replica := range replicas {
			if errR, ok := last[replica]; ok {
				if k := rank(replica, errR); k > best {
					best, node, err = k, replica, errR
				}
			}
		}
		if pending = again; len(pending) == 0 {
			return backoff.Permanent(err)
		}
		return err
	}
	err = backoff.Retry(queryRound, backoff.WithContext(
		backoff.WithMaxRetries(utils.NewExponentialBackoff(100*time.Millisecond, 0), maxRetries), ctx))
	return resp, node, err
}

// TimedOutPeers holds the peers whose status or queue-size read timed out during one listing, so later reads skip them.
type TimedOutPeers struct{ nodes sync.Map }

func (p *TimedOutPeers) Has(node string) bool {
	_, ok := p.nodes.Load(node)
	return ok
}

// Record keeps node only when its own call timed out while the listing's context is still live.
func (p *TimedOutPeers) Record(ctx context.Context, node string, err error) {
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		p.nodes.Store(node, struct{}{})
	}
}

type timedOutPeersKey struct{}

// WithTimedOutPeers shares one TimedOutPeers between the lookups of a listing.
func WithTimedOutPeers(ctx context.Context) context.Context {
	return context.WithValue(ctx, timedOutPeersKey{}, &TimedOutPeers{})
}

// TimedOutPeersFrom returns ctx's TimedOutPeers, or a new one when ctx has none.
func TimedOutPeersFrom(ctx context.Context) *TimedOutPeers {
	if p, ok := ctx.Value(timedOutPeersKey{}).(*TimedOutPeers); ok {
		return p
	}
	return &TimedOutPeers{}
}
