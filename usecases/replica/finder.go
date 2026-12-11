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

package replica

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/cluster"
	"github.com/weaviate/weaviate/usecases/objects"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/replica/hashtree"
)

var (
	// ErrAsyncCheckpointStale maps to HTTP 409 / AlreadyExists.
	ErrAsyncCheckpointStale = errors.New("checkpoint createdAt is not newer than the active one")
	// ErrAsyncReplicationNotActive maps to HTTP 412 / FailedPrecondition.
	ErrAsyncReplicationNotActive = errors.New("async replication is not active on this shard")
	// Skip-reason refinements; both wrap ErrAsyncReplicationNotActive so existing errors.Is checks keep matching.
	ErrReplicaMaintenance = fmt.Errorf("%w: peer in maintenance mode", ErrAsyncReplicationNotActive)
	ErrReplicaBooting     = fmt.Errorf("%w: peer not ready", ErrAsyncReplicationNotActive)
	// ErrAsyncCheckpointCutoffInPast maps to HTTP 412 / FailedPrecondition.
	ErrAsyncCheckpointCutoffInPast = errors.New("checkpoint cutoff is not in this node's future")
	// MsgCLevel consistency level cannot be achieved
	MsgCLevel = "cannot achieve consistency level"

	ErrReplicas = errors.New("cannot reach enough replicas")
	ErrRepair   = errors.New("read repair error")
	ErrRead     = errors.New("read error")

	ErrNoDiffFound = errors.New("no diff found")

	// ErrCompareHashTreeRootsUnsupported: target node too old to serve the RPC
	// (gRPC Unimplemented or REST 404). Callers fall back to per-shard descent.
	ErrCompareHashTreeRootsUnsupported = errors.New("CompareHashTreeRoots not supported by target node")
)

const AsyncCheckpointMaxShardsPerRequest = 10_000

// Readiness-gate messages; clients map gRPC Unavailable to retry-later only on these (transport Unavailable stays loud).
const (
	NodeNotReadyMsg       = "node not ready"
	LocalIndexNotReadyMsg = "local index not ready"
)

// AsyncReplicationSkipReason returns the skip-metric label for a retry-later error.
func AsyncReplicationSkipReason(err error) string {
	switch {
	case errors.Is(err, ErrReplicaMaintenance):
		return "maintenance"
	case errors.Is(err, ErrReplicaBooting):
		return "node_boot"
	default:
		return "not_active"
	}
}

// AsyncCheckpointCreatedAtSkewTolerance prevents a single far-future createdAt
// from blocking every later legitimate create via the strict-greater-than
// tie-breaker. 5 minutes covers plausible NTP drift.
const AsyncCheckpointCreatedAtSkewTolerance = 5 * time.Minute

type (
	// senderReply is a container for the data received from a replica
	senderReply[T any] struct {
		sender     string // hostname of the sender
		Version    int64  // sender's current version of the object
		Data       T      // the data sent by the sender
		UpdateTime int64  // sender's current update time
		DigestRead bool
	}
	findOneReply senderReply[Replica]
	existReply   struct {
		Sender string
		types.RepairResponse
	}
)

// Finder finds replicated objects
type Finder struct {
	router       types.Router
	nodeResolver cluster.NodeResolver
	nodeName     string
	finderStream // stream of objects
}

// NewFinder constructs a new finder instance
func NewFinder(className string,
	router types.Router,
	nodeResolver cluster.NodeResolver,
	nodeName string,
	client RClient,
	classVersion func() uint64,
	metrics *Metrics,
	l logrus.FieldLogger,
	getDeletionStrategy func() string,
) *Finder {
	cl := NewFinderClient(client, classVersion, l)
	return &Finder{
		router:       router,
		nodeResolver: nodeResolver,
		nodeName:     nodeName,
		finderStream: finderStream{
			repairer: repairer{
				class:               className,
				getDeletionStrategy: getDeletionStrategy,
				client:              cl,
				metrics:             metrics,
				logger:              l,
			},
			log: l,
		},
	}
}

// GetOne gets object which satisfies the given consistency
func (f *Finder) GetOne(ctx context.Context,
	l types.ConsistencyLevel, shard string,
	id strfmt.UUID,
	props search.SelectProperties,
	adds additional.Properties,
) (*storobj.Object, error) {
	c := NewReadCoordinator[findOneReply](f.router, f.metrics, f.class, shard, f.getDeletionStrategy(), f.log)
	op := func(ctx context.Context, host string, fullRead bool) (findOneReply, error) {
		if fullRead {
			r, err := f.client.FullRead(ctx, host, f.class, shard, id, props, adds, 0)

			return findOneReply{host, 0, r, r.UpdateTime(), false}, err
		} else {
			xs, err := f.client.DigestReads(ctx, host, f.class, shard, []strfmt.UUID{id}, 0)

			var x types.RepairResponse

			if len(xs) == 1 {
				x = xs[0]
			}

			r := Replica{
				ID:                      id,
				Deleted:                 x.Deleted,
				LastUpdateTimeUnixMilli: x.UpdateTime,
			}

			return findOneReply{host, x.Version, r, x.UpdateTime, true}, err
		}
	}
	replyCh, level, err := c.Pull(ctx, l, op, "", 20*time.Second)
	if err != nil {
		f.log.WithField("op", "pull.one").Error(err)
		return nil, fmt.Errorf("%s %q: %w", replicaerrors.MsgCLevel, l, replicaerrors.NewNotEnoughReplicasError(err))
	}
	result := <-f.readOne(ctx, shard, id, replyCh, level)
	if err = result.Err; err != nil {
		err = fmt.Errorf("%s %q: %w", replicaerrors.MsgCLevel, l, err)
		if errors.Is(err, replicaerrors.ErrConflictExistOrDeleted) {
			err = objects.NewErrDirtyReadOfDeletedObject(err)
		}
	}
	return result.Value, err
}

func (f *Finder) FindUUIDs(ctx context.Context, className, shard string,
	filters *filters.LocalFilter, l types.ConsistencyLevel, limit int,
) (uuids []strfmt.UUID, err error) {
	c := NewReadCoordinator[[]strfmt.UUID](f.router, f.metrics, f.class, shard, f.getDeletionStrategy(), f.log)

	op := func(ctx context.Context, host string, _ bool) ([]strfmt.UUID, error) {
		return f.client.FindUUIDs(ctx, host, f.class, shard, filters, limit)
	}

	replyCh, _, err := c.Pull(ctx, l, op, "", 30*time.Second)
	if err != nil {
		f.log.WithField("op", "pull.one").Error(err)
		return nil, fmt.Errorf("%s %q: %w", replicaerrors.MsgCLevel, l, replicaerrors.NewNotEnoughReplicasError(err))
	}

	res := make(map[strfmt.UUID]struct{})
	anyOk := false
	ec := errorcompounder.New()

	for r := range replyCh {
		if r.Err != nil {
			ec.Add(r.Err)
			f.logger.WithField("op", "finder.find_uuids").WithError(r.Err).Debug("error in reply channel")
			continue
		}

		anyOk = true
		for _, uuid := range r.Value {
			res[uuid] = struct{}{}
		}
	}

	if !anyOk {
		return nil, ec.ToError()
	}

	count := len(res)
	if limit > 0 {
		count = min(limit, len(res))
	}
	uuids = make([]strfmt.UUID, count)
	i := 0
	for uuid := range res {
		uuids[i] = uuid
		i++
		if i == count {
			break
		}
	}
	return uuids, nil
}

type ShardDesc struct {
	Name string
	Node string
}

// CheckConsistency for objects belonging to different physical shards.
//
// For each x in xs the fields BelongsToNode and BelongsToShard must be set non empty
func (f *Finder) CheckConsistency(ctx context.Context,
	l types.ConsistencyLevel, xs []*storobj.Object,
) error {
	if len(xs) == 0 {
		return nil
	}
	for i, x := range xs { // check shard and node name are set
		if x == nil {
			return fmt.Errorf("contains nil at object at index %d", i)
		}
		if x.BelongsToNode == "" || x.BelongsToShard == "" {
			return fmt.Errorf("missing node or shard at index %d", i)
		}
	}

	if l == types.ConsistencyLevelOne { // already consistent
		for i := range xs {
			xs[i].IsConsistent = true
		}
		return nil
	}
	// check shard consistency concurrently
	gr, ctx := enterrors.NewErrorGroupWithContextWrapper(f.logger, ctx)
	for _, part := range clusterObjectByShard(createBatch(xs)) {
		part := part
		gr.Go(func() error {
			err := f.checkShardConsistency(ctx, l, part)
			if err != nil {
				f.log.WithField("op", "check_shard_consistency").
					WithField("shard", part.Shard).Error(err)
			}
			return err
		}, part)
	}
	return gr.Wait()
}

// Exists checks if an object exists which satisfies the given consistency
func (f *Finder) Exists(ctx context.Context,
	l types.ConsistencyLevel,
	shard string,
	id strfmt.UUID,
) (bool, error) {
	c := NewReadCoordinator[existReply](f.router, f.metrics, f.class, shard, f.getDeletionStrategy(), f.log)
	op := func(ctx context.Context, host string, _ bool) (existReply, error) {
		xs, err := f.client.DigestReads(ctx, host, f.class, shard, []strfmt.UUID{id}, 0)
		var x types.RepairResponse
		if len(xs) == 1 {
			x = xs[0]
		}
		return existReply{host, x}, err
	}
	replyCh, state, err := c.Pull(ctx, l, op, "", 20*time.Second)
	if err != nil {
		f.log.WithField("op", "pull.exist").Error(err)
		return false, fmt.Errorf("%s %q: %w", replicaerrors.MsgCLevel, l, replicaerrors.NewNotEnoughReplicasError(err))
	}
	result := <-f.readExistence(ctx, shard, id, replyCh, state)
	if err = result.Err; err != nil {
		err = fmt.Errorf("%s %q: %w", replicaerrors.MsgCLevel, l, err)
		if errors.Is(err, replicaerrors.ErrConflictExistOrDeleted) {
			err = objects.NewErrDirtyReadOfDeletedObject(err)
		}
	}
	return result.Value, err
}

// NodeObject gets object from a specific node.
// it is used mainly for debugging purposes
func (f *Finder) NodeObject(ctx context.Context,
	nodeName,
	shard string,
	id strfmt.UUID,
	props search.SelectProperties, adds additional.Properties,
) (*storobj.Object, error) {
	host, ok := f.nodeResolver.NodeHostname(nodeName)
	if !ok || host == "" {
		return nil, fmt.Errorf("cannot resolve node name: %s", nodeName)
	}
	r, err := f.client.FullRead(ctx, host, f.class, shard, id, props, adds, 9)
	return r.Object, err
}

// checkShardConsistency checks consistency for a set of objects belonging to a shard
func (f *Finder) checkShardConsistency(ctx context.Context,
	l types.ConsistencyLevel,
	batch ShardPart,
) error {
	var (
		c            = NewReadCoordinator[BatchReply](f.router, f.metrics, f.class, batch.Shard, f.getDeletionStrategy(), f.log)
		shard        = batch.Shard
		digests, ids = batch.Digests()
	)
	op := func(ctx context.Context, host string, isCallerCopy bool) (BatchReply, error) {
		if isCallerCopy { // we already know the update times of this copy
			return BatchReply{Sender: host, IsLocal: true, DigestData: digests}, nil
		}
		xs, err := f.client.DigestReads(ctx, host, f.class, shard, ids, 0)
		return BatchReply{Sender: host, DigestData: xs}, err
	}

	replyCh, state, err := c.Pull(ctx, l, op, batch.Node, 20*time.Second)
	if err != nil {
		return fmt.Errorf("pull shard: %w", replicaerrors.NewNotEnoughReplicasError(err))
	}
	return <-f.readBatchPart(ctx, batch, ids, replyCh, state)
}

type ShardDifferenceReader struct {
	TargetNodeName    string
	TargetNodeAddress string
	RangeReader       hashtree.AggregatedHashTreeRangeReader
}

// localReadRoutingPlan resolves shardName's replicas from local schema only: no leader query, no implicit tenant activation. All async-replication resolution must use this.
func (f *Finder) localReadRoutingPlan(shardName string) (types.ReadRoutingPlan, error) {
	options := f.router.BuildRoutingPlanOptions(shardName, shardName, types.ConsistencyLevelOne, "")
	options.LocalOnly = true
	return f.router.BuildReadRoutingPlan(options)
}

// CollectShardDifferences collects the differences between the local node and the target nodes.
// It returns a ShardDifferenceReader that contains the differences and the target node name/address.
// If no differences are found, it returns ErrNoDiffFound.
// When ErrNoDiffFound is returned as the error, the returned *ShardDifferenceReader may exist
// and have some (but not all) of its fields set.
func (f *Finder) CollectShardDifferences(ctx context.Context,
	shardName string, ht hashtree.AggregatedHashTree, diffTimeoutPerNode time.Duration,
	targetNodeOverrides []additional.AsyncReplicationTargetNodeOverride,
) (diffReader *ShardDifferenceReader, err error) {
	routingPlan, err := f.localReadRoutingPlan(shardName)
	if err != nil {
		return nil, fmt.Errorf("%w : class %q shard %q", err, f.class, shardName)
	}

	// reused across levels and targets; only safe while targets are probed sequentially
	var digests []hashtree.Digest

	collectDiffForTargetNode := func(targetNodeAddress, targetNodeName string) (*ShardDifferenceReader, error) {
		ctx, cancel := context.WithTimeout(ctx, diffTimeoutPerNode)
		defer cancel()

		height := ht.Height()

		discriminant := hashtree.NewBitset(1) // nodesAtLevel(0) = 1
		discriminant.Set(0)                   // seed at root

		var leaf *hashtree.Bitset

		for l := 0; l <= height; l++ {
			need := discriminant.SetCount()
			digests = hashtree.SizeDigests(digests, need)

			n, err := ht.Level(l, discriminant, digests)
			if err != nil {
				return nil, fmt.Errorf("%q: %w", targetNodeAddress, err)
			}
			// a short local write would leave stale digests from a previous level or target
			if n != need {
				return nil, fmt.Errorf("%q: local hashtree level %d wrote %d digests, expected %d",
					targetNodeAddress, l, n, need)
			}

			levelDigests, err := f.client.HashTreeLevel(ctx, targetNodeAddress, f.class, shardName, l, discriminant)
			if err != nil {
				return nil, fmt.Errorf("%q: %w", targetNodeAddress, err)
			}
			// anything but one digest per set bit reads as a failed target, never as convergence
			if len(levelDigests) != need {
				return nil, fmt.Errorf("%q: hashtree level %d returned %d digests, expected %d",
					targetNodeAddress, l, len(levelDigests), need)
			}

			nextDiscriminant, levelDiffCount, err := hashtree.LevelDiff(l, height, discriminant, digests, levelDigests)
			if err != nil {
				return nil, fmt.Errorf("%q: %w", targetNodeAddress, err)
			}

			if l == height {
				leaf = discriminant
				break
			}
			if levelDiffCount == 0 {
				break
			}
			discriminant = nextDiscriminant
		}

		if leaf == nil || leaf.SetCount() == 0 {
			return &ShardDifferenceReader{
				TargetNodeName:    targetNodeName,
				TargetNodeAddress: targetNodeAddress,
			}, replicaerrors.ErrNoDiffFound
		}

		rangeReader, err := ht.NewRangeReader(leaf)
		if err != nil {
			return nil, fmt.Errorf("%q: %w", targetNodeAddress, err)
		}

		return &ShardDifferenceReader{
			TargetNodeName:    targetNodeName,
			TargetNodeAddress: targetNodeAddress,
			RangeReader:       rangeReader,
		}, nil
	}

	ec := errorcompounder.New()

	// If the caller provided a list of target node overrides, filter the replicas to only include
	// the relevant overrides so that we only "push" updates to the specified nodes.
	localNodeName := f.LocalNodeName()
	var targetNodesToUse []string
	if len(targetNodeOverrides) > 0 {
		targetNodesToUse = make([]string, 0, len(targetNodeOverrides))
		for _, override := range targetNodeOverrides {
			if override.SourceNode == localNodeName && override.CollectionID == f.class && override.ShardID == shardName {
				targetNodesToUse = append(targetNodesToUse, override.TargetNode)
			}
		}
	} else {
		targetNodesToUse = routingPlan.NodeNames()
	}

	replicaNodeNames := make([]string, 0, len(targetNodesToUse))
	replicasHostAddrs := make([]string, 0, len(targetNodesToUse))
	for _, replica := range targetNodesToUse {
		replicaHostAddr, ok := f.nodeResolver.NodeHostname(replica)
		if ok {
			replicaNodeNames = append(replicaNodeNames, replica)
			replicasHostAddrs = append(replicasHostAddrs, replicaHostAddr)
		}
	}

	// shuffle the replicas to randomize the order in which we look for differences
	if len(replicasHostAddrs) > 1 {
		// Use the global rand package which is thread-safe
		rand.Shuffle(len(replicasHostAddrs), func(i, j int) {
			replicaNodeNames[i], replicaNodeNames[j] = replicaNodeNames[j], replicaNodeNames[i]
			replicasHostAddrs[i], replicasHostAddrs[j] = replicasHostAddrs[j], replicasHostAddrs[i]
		})
	}

	localHostAddr, ok := f.nodeResolver.NodeHostname(localNodeName)
	if !ok {
		return nil, fmt.Errorf("could not resolve hostname for local node %q: class %q shard %q", localNodeName, f.class, shardName)
	}

	notReadyTargets := 0
	sawConverged := false
	for i, targetNodeAddress := range replicasHostAddrs {
		targetNodeName := replicaNodeNames[i]
		if targetNodeAddress == localHostAddr {
			continue
		}

		diffReader, err := collectDiffForTargetNode(targetNodeAddress, targetNodeName)
		if err != nil {
			switch {
			case errors.Is(err, replicaerrors.ErrNoDiffFound):
				sawConverged = true
			case errors.Is(err, ErrAsyncReplicationNotActive):
				// Not-ready peer (unloaded or hashtree initializing): retry-later,
				// not a fault — kept out of the error compounder so callers can
				// classify the aggregate by errors.Is.
				f.metrics.IncAsyncReplicationTargetSkip(err)
				notReadyTargets++
			default:
				ec.Add(err)
			}
			continue
		}

		return diffReader, nil
	}

	err = ec.ToError()
	if err != nil {
		return nil, err
	}

	if notReadyTargets > 0 && !sawConverged {
		// Nothing was verified this cycle — it must not read as convergence.
		return nil, fmt.Errorf("%w: %d target replica(s) not ready", ErrAsyncReplicationNotActive, notReadyTargets)
	}

	return &ShardDifferenceReader{}, replicaerrors.ErrNoDiffFound
}

func (f *Finder) DigestObjectsInRange(ctx context.Context,
	shardName string, host string, initialUUID, finalUUID strfmt.UUID, limit int,
) (ds []types.RepairDigest, err error) {
	return f.client.DigestObjectsInRange(ctx, host, f.class, shardName, initialUUID, finalUUID, limit)
}

// CompareDigests is a thin transport wrapper around the remote shard's
// comparator; see RClient.CompareDigests for the contract.
func (f *Finder) CompareDigests(ctx context.Context,
	shardName string, host string, digests []types.RepairDigest,
) ([]types.RepairDigest, error) {
	return f.client.CompareDigests(ctx, host, f.class, shardName, digests)
}

// targetHostAddrsForShard resolves a shard's remote replica host addresses
// (excluding the local node) into buf, mirroring CollectShardDifferences.
// Host addrs come from the plan's replicas, resolved at plan-build time.
func (f *Finder) targetHostAddrsForShard(shardName string, buf []string) ([]string, error) {
	routingPlan, err := f.localReadRoutingPlan(shardName)
	if err != nil {
		return nil, fmt.Errorf("%w : class %q shard %q", err, f.class, shardName)
	}

	localNodeName := f.LocalNodeName()
	localHostAddr, ok := f.nodeResolver.NodeHostname(localNodeName)
	if !ok {
		return nil, fmt.Errorf("could not resolve hostname for local node %q: class %q shard %q", localNodeName, f.class, shardName)
	}

	hosts := buf[:0]
	for _, replica := range routingPlan.Replicas() {
		if replica.NodeName == localNodeName || replica.HostAddr == localHostAddr {
			continue
		}
		hosts = append(hosts, replica.HostAddr)
	}
	return hosts, nil
}

// TargetHostAddrsForShard exposes per-shard replica host resolution for the scheduler's cross-class pre-filter.
func (f *Finder) TargetHostAddrsForShard(shardName string) ([]string, error) {
	return f.targetHostAddrsForShard(shardName, nil)
}

// prefilterMaxShardsPerRPC caps shards per CompareHashTreeRoots request to bound
// gRPC/REST message size.
const prefilterMaxShardsPerRPC = 1000

// CompareHashTreeRootsMaxShardsPerRequest bounds the shard map a receiver accepts, above the sender's prefilterMaxShardsPerRPC.
const CompareHashTreeRootsMaxShardsPerRequest = 10_000

// PrefilterStats reports the per-host root-compare RPC outcomes for observability.
type PrefilterStats struct {
	OK          int
	Errored     int
	Unsupported int
}

// PrefilterShardRoots batches the level-0 root compare against replicas, returning
// the subset needing a full descent (absent ⇒ in-sync). Chunked serially per host.
func (f *Finder) PrefilterShardRoots(ctx context.Context,
	roots map[string]hashtree.Digest,
) (map[string]struct{}, PrefilterStats) {
	needFull := make(map[string]struct{})
	byHost := make(map[string]map[string]hashtree.Digest)

	var hostsBuf []string
	for shard, root := range roots {
		hosts, err := f.targetHostAddrsForShard(shard, hostsBuf)
		if err != nil {
			needFull[shard] = struct{}{}
			continue
		}
		hostsBuf = hosts
		for _, h := range hosts {
			sub := byHost[h]
			if sub == nil {
				sub = make(map[string]hashtree.Digest)
				byHost[h] = sub
			}
			sub[shard] = root
		}
	}

	var stats PrefilterStats
	chunk := make(map[string]hashtree.Digest, min(len(roots), prefilterMaxShardsPerRPC))
	flush := func(host string) {
		if len(chunk) == 0 {
			return
		}
		diverging, err := f.client.CompareHashTreeRoots(ctx, host, f.class, chunk)
		if err != nil {
			// Unsupported peer or transport error: full descent for this chunk;
			// a later cycle retries the batched path.
			if errors.Is(err, ErrCompareHashTreeRootsUnsupported) {
				stats.Unsupported++
			} else {
				stats.Errored++
			}
			for s := range chunk {
				needFull[s] = struct{}{}
			}
		} else {
			stats.OK++
			for _, s := range diverging {
				needFull[s] = struct{}{}
			}
		}
		clear(chunk)
	}

	for host, sub := range byHost {
		for s, r := range sub {
			chunk[s] = r
			if len(chunk) >= prefilterMaxShardsPerRPC {
				flush(host)
			}
		}
		flush(host)
	}
	return needFull, stats
}

// Overwrite specified object with most recent contents
func (f *Finder) Overwrite(ctx context.Context,
	host, index, shard string, xs []*objects.VObject,
) ([]types.RepairResponse, error) {
	return f.client.Overwrite(ctx, host, index, shard, xs)
}

func (f *Finder) LocalNodeName() string {
	return f.nodeName
}

// CountObjects returns a shard's object count, reconciled over the replicas in
// plan that its consistency level reaches. At ONE that is one replica's answer
// verbatim. plan must come from the router, which validates the tenant.
func (f *Finder) CountObjects(ctx context.Context, plan types.ReadRoutingPlan) (int, error) {
	shard := plan.Shard
	c := NewReadCoordinator[int](f.router, f.metrics, f.class, shard, f.getDeletionStrategy(), f.log)
	c.skipReachabilityCheck = true

	// NOTE(dyma): Why do we need to pass both the context and the timeout?
	results, _ := c.pull(ctx, plan, func(ctx context.Context, host string, _ bool) (int, error) {
		count, err := f.client.cl.CountObjects(ctx, host, f.class, shard)
		if err != nil {
			f.logger.WithFields(logrus.Fields{
				"shard": shard,
				"host":  host,
			}).Infof("poll object count for count(*) aggregation: %v", err)
			return 0, err
		}
		return count, nil
	}, time.Minute)

	// Fan in results from all concurrent Pull requests. Results with
	// errors (e.g. shard not yet loaded on a follower) are excluded
	// from reconciliation so they don't poison the count with 0.
	var counts []int
	for r := range results {
		if r.Err != nil {
			continue
		}
		counts = append(counts, r.Value)
	}

	if len(counts) == 0 {
		return 0, fmt.Errorf("no nodes reported object count for shard %q", shard)
	}

	return reconcile(counts), nil
}

// reconcile aggregates counts with the appropriate statistic, such that
// the returned values is always contained within the input set. If possible,
// we try to calculate the mode.
//
// If we can't calculate the mode, we fallback to median. We can only calculate
// the true median for an odd-numbered set. If a set has even number of elemets
// of which none is a mode, then the median would be calculated as an average,
// which is not contained in the set. In that case we pick the higher value of
// the two "candidate" values.
func reconcile(counts []int) int {
	var mode int
	var modeHits int
	hits := make(map[int]int)

	var median int
	medianIdx := len(counts) / 2

	slices.Sort(counts)
	for i, count := range counts {
		hits[count]++
		if h := hits[count]; h > modeHits {
			mode = count
			modeHits = h
		}

		if i == medianIdx {
			median = count
		}
	}

	if modeHits > 1 {
		return mode
	}
	return median
}

// CollectionObjectCount returns the number of objects in the collection held
// on nodes. Each node is sent the list of answering nodes and counts only the
// shards it owns within that list, so each shard is counted by one node. A node
// that fails or cannot be resolved is dropped from the list, and the rest are
// asked again. A node's count depends on the list it was sent, so the total
// always comes from one round. It returns an error when no node is left or ctx
// is done.
func (f *Finder) CollectionObjectCount(ctx context.Context, nodes []string) (int64, error) {
	answering := nodes
	for {
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("object count of collection %q: %w", f.class, err)
		}
		resolved := make([]string, 0, len(answering))
		hosts := make([]string, 0, len(answering))
		for _, node := range answering {
			host, ok := f.nodeResolver.NodeHostname(node)
			if !ok {
				f.logger.WithField("node", node).Infof("collection object count: cannot resolve node %q", node)
				continue
			}
			resolved = append(resolved, node)
			hosts = append(hosts, host)
		}
		answering = resolved
		if len(answering) == 0 {
			return 0, fmt.Errorf("no node answered the object count of collection %q", f.class)
		}

		counts := make([]int64, len(hosts))
		answered := make([]bool, len(hosts))
		// Calls use ctx, not a group context. errgroup cancels its context on a
		// recovered panic, which would fail the healthy calls running alongside
		// the panicking one.
		eg := enterrors.NewErrorGroupWrapper(f.logger)
		eg.SetLimit(runtime.GOMAXPROCS(0))
		for i, host := range hosts {
			eg.Go(func() error {
				count, err := f.client.LocalCollectionObjectCount(ctx, host, f.class, resolved)
				if err != nil {
					f.logger.WithFields(logrus.Fields{
						"node": resolved[i],
						"host": host,
					}).Infof("collection object count: %v", err)
					return nil
				}
				counts[i], answered[i] = count, true
				return nil
			})
		}
		if err := eg.Wait(); err != nil {
			f.logger.WithField("class", f.class).Warnf("collection object count fan-out panicked: %v", err)
		}

		var sum int64
		next := make([]string, 0, len(answering))
		for i, node := range answering {
			if answered[i] {
				sum += counts[i]
				next = append(next, node)
			}
		}
		if len(next) == len(answering) {
			return sum, nil
		}
		answering = next
	}
}

// AsyncCheckpointNodeStatus is the checkpoint state of one replica for one shard.
// CutoffMs == 0 + zero Root means no active checkpoint on that replica.
type AsyncCheckpointNodeStatus struct {
	Node      string
	CutoffMs  int64
	CreatedAt time.Time
	Root      hashtree.Digest
}

type AsyncCheckpointShardStatus struct {
	Root      hashtree.Digest
	CutoffMs  int64
	CreatedAt time.Time
}

func (f *Finder) remoteReplicaHosts(shardName string) (names []string, addrs []string) {
	routingPlan, err := f.localReadRoutingPlan(shardName)
	if err != nil {
		return nil, nil
	}
	localAddr, localResolved := f.nodeResolver.NodeHostname(f.nodeName)
	for _, nodeName := range routingPlan.NodeNames() {
		if nodeName == f.nodeName {
			continue
		}
		addr, ok := f.nodeResolver.NodeHostname(nodeName)
		// NodeHostname can return "" for the local node, so only addr-compare when localResolved.
		if !ok || (localResolved && addr == localAddr) {
			continue
		}
		names = append(names, nodeName)
		addrs = append(addrs, addr)
	}
	return names, addrs
}

func (f *Finder) groupShardsByAddr(shardNames []string) (map[string][]string, map[string]string) {
	addrShards := make(map[string][]string)
	addrToName := make(map[string]string)
	for _, shardName := range shardNames {
		names, addrs := f.remoteReplicaHosts(shardName)
		for i, addr := range addrs {
			addrShards[addr] = append(addrShards[addr], shardName)
			addrToName[addr] = names[i]
		}
	}
	return addrShards, addrToName
}

// BroadcastCreateAsyncCheckpoint is best-effort: failures are counted and logged
// but never abort the fan-out — convergence retries on the next create cycle.
func (f *Finder) BroadcastCreateAsyncCheckpoint(ctx context.Context, shardNames []string, cutoffMs int64, createdAt time.Time) (successes, failures int) {
	addrShards, _ := f.groupShardsByAddr(shardNames)
	var success, failure atomic.Int64
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(f.logger, ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0))
	for addr, shards := range addrShards {
		addr, shards := addr, shards
		eg.Go(func() error {
			if err := f.client.CreateAsyncCheckpoint(egCtx, addr, f.class, shards, cutoffMs, createdAt); err != nil {
				failure.Add(1)
				f.logRejectedCheckpointRPC("create", addr, len(shards), err)
				return nil
			}
			success.Add(1)
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		f.logger.WithFields(logrus.Fields{
			"action": "async_checkpoint_broadcast",
			"op":     "create",
			"class":  f.class,
		}).Warnf("async-checkpoint create fan-out panicked: %v", err)
	}
	return int(success.Load()), int(failure.Load())
}

// logRejectedCheckpointRPC warns once per op and host per throttle window; the rest, one per class, go to Debug.
func (f *Finder) logRejectedCheckpointRPC(op, addr string, shards int, err error) {
	log := f.logger.WithFields(logrus.Fields{
		"action":      "async_checkpoint_broadcast",
		"op":          op,
		"class":       f.class,
		"addr":        addr,
		"shard_count": shards,
	})
	ok, suppressed := checkpointLogThrottle.Allow(op + "\x00" + addr)
	if !ok {
		log.Debugf("async-checkpoint %s rejected by remote replica: %s", op, TruncatedError(err))
		return
	}
	if suppressed > 0 {
		log = log.WithField("suppressed", suppressed)
	}
	log.Warnf("async-checkpoint %s rejected by remote replica: %s", op, TruncatedError(err))
}

func (f *Finder) BroadcastDeleteAsyncCheckpoint(ctx context.Context, shardNames []string) (successes, failures int) {
	addrShards, _ := f.groupShardsByAddr(shardNames)
	var success, failure atomic.Int64
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(f.logger, ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0))
	for addr, shards := range addrShards {
		addr, shards := addr, shards
		eg.Go(func() error {
			if err := f.client.DeleteAsyncCheckpoint(egCtx, addr, f.class, shards); err != nil {
				failure.Add(1)
				f.logRejectedCheckpointRPC("delete", addr, len(shards), err)
				return nil
			}
			success.Add(1)
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		f.logger.WithFields(logrus.Fields{
			"action": "async_checkpoint_broadcast",
			"op":     "delete",
			"class":  f.class,
		}).Warnf("async-checkpoint delete fan-out panicked: %v", err)
	}
	return int(success.Load()), int(failure.Load())
}

// BroadcastGetAsyncCheckpointStatus omits unreachable nodes from the aggregate; status is routinely retried.
func (f *Finder) BroadcastGetAsyncCheckpointStatus(ctx context.Context, shardNames []string) (statuses map[string][]AsyncCheckpointNodeStatus, successes, failures int) {
	addrShards, addrToName := f.groupShardsByAddr(shardNames)

	statuses = make(map[string][]AsyncCheckpointNodeStatus)
	var success, failure atomic.Int64
	var mu sync.Mutex
	eg, egCtx := enterrors.NewErrorGroupWithContextWrapper(f.logger, ctx)
	eg.SetLimit(runtime.GOMAXPROCS(0))
	for addr, shards := range addrShards {
		addr, shards := addr, shards
		nodeName := addrToName[addr]
		eg.Go(func() error {
			remoteStatuses, err := f.client.GetAsyncCheckpointStatus(egCtx, addr, f.class, shards)
			if err != nil {
				failure.Add(1)
				f.logger.WithFields(logrus.Fields{
					"action": "async_checkpoint_broadcast",
					"op":     "status",
					"class":  f.class,
					"addr":   addr,
					"node":   nodeName,
					"shards": shards,
				}).Debugf("async-checkpoint status: remote replica unavailable: %v", err)
				return nil
			}
			success.Add(1)
			mu.Lock()
			for shardName, s := range remoteStatuses {
				statuses[shardName] = append(statuses[shardName], AsyncCheckpointNodeStatus{
					Node:      nodeName,
					CutoffMs:  s.CutoffMs,
					CreatedAt: s.CreatedAt,
					Root:      s.Root,
				})
			}
			mu.Unlock()
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		f.logger.WithFields(logrus.Fields{
			"action": "async_checkpoint_broadcast",
			"op":     "status",
			"class":  f.class,
		}).Warnf("async-checkpoint status fan-out panicked: %v", err)
	}
	return statuses, int(success.Load()), int(failure.Load())
}
