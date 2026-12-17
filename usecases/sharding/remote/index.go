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
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/objects"
)

type Index struct {
	class        string
	stateGetter  shardingStateGetter
	classVersion func() uint64
	client       IndexClient
	nodeResolver cluster.HostnameResolver
}

type shardingStateGetter interface {
	// ShardOwner returns id of owner node
	ShardOwner(class, shard string) (string, error)
	ShardReplicas(class, shard string) ([]string, error)
}

func NewIndex(className string,
	stateGetter shardingStateGetter, classVersion func() uint64, nodeResolver cluster.HostnameResolver,
	client IndexClient,
) *Index {
	return &Index{
		class:        className,
		stateGetter:  stateGetter,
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
		retry bool, // retry this host on a retryable failure; false when the caller has another replica to try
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	// every replica is asked at once and each one's results count, so a retry
	// costs no other replica time and keeps a briefly shedding one in the merge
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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
	owner, err := ri.stateGetter.ShardOwner(ri.class, shardName)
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

// replicaHost is a shard replica and the host it resolves to.
type replicaHost struct{ node, host string }

// resolveReplicas returns the shard's replicas that resolve to a host, in
// random order, with the local replica apart. A replica that does not resolve
// adds an error to unresolved.
func (ri *Index) resolveReplicas(shard, localNode string) (remotes []replicaHost, local replicaHost, unresolved, err error) {
	replicas, err := ri.stateGetter.ShardReplicas(ri.class, shard)
	if err != nil || len(replicas) == 0 {
		return nil, local, nil, fmt.Errorf("class %q has no physical shard %q: %w", ri.class, shard, err)
	}
	remotes = make([]replicaHost, 0, len(replicas))
	for _, node := range replicas {
		host, ok := ri.nodeResolver.NodeHostname(node)
		switch {
		case !ok || host == "":
			unresolved = errors.Join(unresolved, fmt.Errorf("resolve node name %q to host", node))
		case node == localNode:
			local = replicaHost{node, host}
		default:
			remotes = append(remotes, replicaHost{node, host})
		}
	}
	rand.Shuffle(len(remotes), func(i, j int) { remotes[i], remotes[j] = remotes[j], remotes[i] })
	return remotes, local, unresolved, nil
}

func (ri *Index) queryAllReplicas(
	ctx context.Context,
	log logrus.FieldLogger,
	shard string,
	do func(nodeName, host string) (ReplicasSearchResult, error),
	localNode string,
) (resp []ReplicasSearchResult, err error) {
	// the caller searches the local replica itself
	remotes, _, errList, err := ri.resolveReplicas(shard, localNode)
	if err != nil {
		return nil, err
	}
	// the caller comes here when the local replica cannot serve: with no other, fail loudly
	if len(remotes) == 0 && errList == nil {
		return nil, fmt.Errorf("shard %q has no replica to search besides the local one", shard)
	}
	var (
		mu          sync.Mutex // protects resp and errList
		wg          sync.WaitGroup
		queriesSent atomic.Int64
	)
	for _, r := range remotes {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()

			if errC := ctx.Err(); errC != nil {
				mu.Lock()
				errList = errors.Join(errList, fmt.Errorf("error while searching shard=%s replica node=%s: %w", shard, r.node, errC))
				mu.Unlock()
				return
			}

			queriesSent.Add(1)
			// local: every replica's goroutine runs at once, so it must not
			// write the enclosing function's err
			searchResult, err := do(r.node, r.host)
			if err != nil {
				mu.Lock()
				errList = errors.Join(errList, fmt.Errorf("error while searching shard=%s replica node=%s: %w", shard, r.node, err))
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
		return nil, errList
	}
	if len(resp) != int(queriesSent.Load()) {
		log.Warnf("full replicas search response does not match amount of queries sent: response=%d replicas=%d", len(resp), queriesSent.Load())
	}
	return resp, nil
}

func (ri *Index) queryReplicas(
	ctx context.Context,
	shard string,
	do func(ctx context.Context, nodeName, host string) (interface{}, error),
	localNode string,
) (resp interface{}, node string, err error) {
	replicas, local, unresolved, err := ri.resolveReplicas(shard, localNode)
	if err != nil {
		return nil, "", err
	}
	// a search comes here when the local replica cannot serve it: ask it only if no other replica can
	if len(replicas) == 0 && local.host != "" {
		replicas = append(replicas, local)
	}
	if len(replicas) == 0 {
		return nil, "", unresolved
	}

	// Each replica is asked once, then each retry goes to the next replica that
	// failed in a way a retry can clear, after a backoff, like Envoy's
	// previous_hosts retry predicate. The replicas share one replica's budget:
	// maxRetries retries, ending retryTime after the first ask even mid-retry.
	// The first round is never cut short: it is the failover.
	retryCtx, cancel := context.WithTimeout(ctx, retryTime)
	defer cancel()
	queue := replicas
	var bo backoff.BackOff
	for attempt := 0; len(queue) > 0 && attempt < len(replicas)+maxRetries; attempt++ {
		r := queue[0]
		queue = queue[1:]
		askCtx := ctx
		if attempt >= len(replicas) {
			if bo == nil {
				bo = newRetryBackOff()
			}
			if errC := sleep(retryCtx, bo.NextBackOff()); errC != nil {
				if ctx.Err() != nil {
					return nil, node, ctx.Err()
				}
				break // the retry time is spent
			}
			askCtx = retryCtx
		}
		node = r.node
		if errC := ctx.Err(); errC != nil {
			return nil, node, errC
		}
		if resp, err = do(askCtx, r.node, r.host); err == nil {
			return resp, node, nil
		}
		if retryable(err) {
			queue = append(queue, r)
		}
	}
	return resp, node, err
}

// maxRetries is the client's MAX_RETRIES: the retries one replica used to get.
const maxRetries = 9

// retryTime is the client's QUERY_TIMEOUT_VALUE, which bounded one replica's
// retries; tests shorten it.
var retryTime = 20 * time.Second

// newRetryBackOff matches the client's retry backoff; tests shorten it.
var newRetryBackOff = func() backoff.BackOff {
	return backoff.NewExponentialBackOff(backoff.WithInitialInterval(100*time.Millisecond),
		backoff.WithMaxInterval(10*time.Second), backoff.WithMaxElapsedTime(0))
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return ctx.Err() // both may be ready: an ended context wins
	}
}

// retryable reports whether err may clear on the same replica (500, 429, 503),
// unlike a refused connection or a 422 from a replica still catching up.
func retryable(err error) bool {
	var r interface{ Retryable() bool }
	return errors.As(err, &r) && r.Retryable()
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
