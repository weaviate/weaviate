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

package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
	"github.com/weaviate/weaviate/entities/schema"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// LocalObjectCounts is this node's count of a collection's local HOT or COLD
// shards as of the object counter's last pass, by each shard's owner, as
// objectcount.Owner picks it. Readers must not change it.
type LocalObjectCounts map[string]*OwnedObjectCounts

// OwnedObjectCounts is this node's count of the local shards one node owns.
type OwnedObjectCounts struct {
	// Buckets hold the exact object count of each counted shard.
	Buckets objectcount.Buckets
	// Uncounted are the shards without a count yet, such as a cold one
	// waiting for a backfill.
	Uncounted []string
}

// PeerObjectCounts answers a shard owner's pull: by collection, the buckets
// of this node's counts of the shards req.Owner owns that changed since the
// ones the owner has, as of the last pass.
func (db *DB) PeerObjectCounts(req objectcount.Request) objectcount.Response {
	resp := objectcount.Response{}
	if db.objectCounter == nil {
		return resp
	}
	all := db.objectCounter.counts.Load()
	if all == nil {
		return resp
	}
	for class, local := range *all {
		if req.Collection != "" && class != req.Collection {
			continue
		}
		if owned := local[req.Owner]; owned != nil {
			resp[class] = objectcount.Counts{
				Buckets: len(owned.Buckets),
				Changed: owned.Buckets.Changed(req.ETags[class]),
			}
		}
	}
	return resp
}

// peerCounts are a peer's counts of the shards this node owns, by collection.
type peerCounts map[string]objectcount.Buckets

// peerObjectCounts are, by peer, its counts of the shards this node owns, as
// of the last pull; a peer that failed it is left out.
func (db *DB) peerObjectCounts() map[string]peerCounts {
	if db.objectCounter == nil {
		return nil
	}
	if peers := db.objectCounter.peers.Load(); peers != nil {
		return *peers
	}
	return nil
}

// ObjectCountTotal is this node's total of the shards of collection it owns,
// as of its last pull; ok is false while it has not counted the collection.
func (db *DB) ObjectCountTotal(collection string) (total objectcount.Total, ok bool) {
	if db.objectCounter == nil {
		return objectcount.Total{}, false
	}
	if totals := db.objectCounter.totals.Load(); totals != nil {
		total, ok = (*totals)[collection]
	}
	return total, ok
}

// LocalObjectCounts is this node's count of class's local shards as of the
// object counter's last pass, so reading it never counts. ok is false while
// the class has not been counted.
func (db *DB) LocalObjectCounts(class string) (counts LocalObjectCounts, ok bool) {
	if db.objectCounter == nil {
		return LocalObjectCounts{}, false
	}
	all := db.objectCounter.counts.Load()
	if all == nil {
		return LocalObjectCounts{}, false
	}
	counts, ok = (*all)[class]
	return counts, ok
}

// objectCounter counts every collection's local shards each interval. A
// shard with an instance reports its live count, a cold one the count its
// last teardown saved. Cold shards without one are backfilled one at a time
// while time is left before the next pass.
type objectCounter struct {
	db       *DB
	interval *configRuntime.DynamicValue[time.Duration]
	counts   atomic.Pointer[map[string]LocalObjectCounts]
	peers    atomic.Pointer[map[string]peerCounts]
	totals   atomic.Pointer[map[string]objectcount.Total]
	// views are what the last pass saw of each collection's shards.
	views atomic.Pointer[map[string]collectionView]
	// held is each peer's last applied counts, the base of its next pull,
	// kept while it fails; failing are the peers whose last pull failed.
	// Only pull touches them.
	held    map[string]peerCounts
	failing map[string]bool

	// saved is each index's checked count files, and retries the cold shards
	// whose backfill failed; only the loop touches them.
	saved   map[*Index]map[string]savedCount
	retries map[coldShard]retry
	passes  uint64

	ctx     context.Context
	cancel  context.CancelFunc
	started atomic.Bool
	done    chan struct{}
}

// savedCount is a count file as last checked against its shard's files. This
// process rewrites or removes the count file whenever it changes those files,
// so the check holds as long as the file's content does.
type savedCount struct {
	raw   [objectCountSize]byte
	count int64
	ok    bool
	pass  uint64
}

type coldShard struct {
	index *Index
	name  string
}

// retry is when a cold shard whose backfill failed is tried again.
type retry struct {
	fails int
	pass  uint64
}

func newObjectCounter(db *DB, interval *configRuntime.DynamicValue[time.Duration]) *objectCounter {
	ctx, cancel := context.WithCancel(context.Background())
	return &objectCounter{
		db:       db,
		interval: interval,
		saved:    map[*Index]map[string]savedCount{},
		failing:  map[string]bool{},
		ctx:      ctx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
}

func (c *objectCounter) start() {
	c.started.Store(true)
	enterrors.GoWrapper(func() {
		defer close(c.done)
		c.run()
	}, c.db.logger)
}

// close stops the counter and waits for a running backfill.
func (c *objectCounter) close(ctx context.Context) error {
	c.cancel()
	if !c.started.Load() {
		return nil
	}
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *objectCounter) run() {
	for {
		next := time.Now().Add(max(c.interval.Get(), time.Second))
		c.recoveredPass(next)
		timer := time.NewTimer(time.Until(next))
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// recoveredPass is pass that a panic does not stop counting for good.
func (c *objectCounter) recoveredPass(next time.Time) {
	defer func() {
		if entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
			return
		}
		if p := recover(); p != nil {
			c.db.logger.WithField("action", "object_count").Errorf("count pass panicked, the next pass counts anew: %v", p)
			enterrors.PrintStack(c.db.logger)
		}
	}()
	c.pass(next)
}

// pass publishes a new count of every collection and its totals of the
// shards it owns, pulls the peers' counts of those and publishes the totals
// anew, then backfills the cold shards it could not count until next.
func (c *objectCounter) pass(next time.Time) {
	c.passes++
	indices := c.db.copyIndices()
	counts := make(map[string]LocalObjectCounts, len(indices))
	views := make(map[string]collectionView, len(indices))
	saved := make(map[*Index]map[string]savedCount, len(indices))
	peers := map[string]struct{}{}
	var cold []coldShard
	for _, idx := range indices {
		shards, view, err := idx.countedShards(c.db.localNodeName, peers)
		if err != nil {
			// the collection reads as not counted
			continue
		}
		views[idx.Config.ClassName.String()] = view
		files := c.saved[idx]
		if files == nil {
			files = map[string]savedCount{}
		}
		local := LocalObjectCounts{}
		counted := map[string][]objectcount.Entry{}
		for _, shard := range shards {
			if c.ctx.Err() != nil {
				return
			}
			owned := local[shard.owner]
			if owned == nil {
				owned = &OwnedObjectCounts{}
				local[shard.owner] = owned
			}
			count, ok, isCold := c.countShard(idx, shard.name, files)
			if ok {
				counted[shard.owner] = append(counted[shard.owner], objectcount.Entry{Shard: shard.name, Count: count})
				continue
			}
			owned.Uncounted = append(owned.Uncounted, shard.name)
			if isCold {
				cold = append(cold, coldShard{index: idx, name: shard.name})
			}
		}
		for owner, owned := range local {
			owned.Buckets = objectcount.NewBuckets(counted[owner])
		}
		// also drops a shard that loaded since, as its next teardown saves anew
		for name, file := range files {
			if file.pass != c.passes {
				delete(files, name)
			}
		}
		saved[idx] = files
		counts[idx.Config.ClassName.String()] = local
	}
	c.saved = saved
	c.counts.Store(&counts)
	c.views.Store(&views)
	// with the last pull's counts: a node just started answers before its first pull ends
	before := ownedTotals(c.db.localNodeName, counts, c.db.peerObjectCounts())
	c.totals.Store(&before)
	c.pull(peers, next)
	after := ownedTotals(c.db.localNodeName, counts, c.db.peerObjectCounts())
	c.totals.Store(&after)
	c.backfill(cold, next)
}

// ownedTotals are, by collection, node's total of the shards it owns: of
// each, the max of its own and its peers' counts.
func ownedTotals(node string, counts map[string]LocalObjectCounts, peers map[string]peerCounts) map[string]objectcount.Total {
	totals := make(map[string]objectcount.Total, len(counts))
	for class, local := range counts {
		var total objectcount.Total
		if owned := local[node]; owned != nil {
			for _, bucket := range owned.Buckets {
				for shard, count := range bucket.Shards {
					peerCount, _ := maxPeerCount(peers, class, shard)
					total.Count += max(count, peerCount)
					total.Counted++
				}
			}
			for _, shard := range owned.Uncounted {
				if count, ok := maxPeerCount(peers, class, shard); ok {
					total.Count += count
					total.Counted++
				} else {
					total.Uncounted++
				}
			}
		}
		totals[class] = total
	}
	return totals
}

func maxPeerCount(peers map[string]peerCounts, class, shard string) (count int64, ok bool) {
	for _, counts := range peers {
		if c, has := counts[class].Count(shard); has && (!ok || c > count) {
			count, ok = c, true
		}
	}
	return count, ok
}

// ErrCollectionNotFound is a collection this node does not know.
var ErrCollectionNotFound = errors.New("collection not found")

// TotalObjectCount is a collection's count of distinct objects: over its HOT
// and COLD shards, the sum of each one's max count over its replicas, as of
// the nodes' last passes.
type TotalObjectCount struct {
	Count int64
	// UncountedShards are shards a replica holds without a count yet, such as
	// a cold one waiting for its backfill; Count leaves them out.
	UncountedShards int
	// MissingShards are shards no replica answered for, such as ones whose
	// replicas are all down; Count leaves them out.
	MissingShards int
}

const (
	// maxTotalTime bounds asking the nodes for their totals, each one a lookup.
	maxTotalTime = 3 * time.Second
	// maxReplicaCountsTime bounds asking them for a failed node's shards' counts.
	maxReplicaCountsTime = 10 * time.Second
)

// TotalDistinctObjectCount is collection's count of distinct objects, from
// counts the nodes prepared: it never counts. Each node holding the
// collection's shards answers for the shards it owns. For a node that does
// not answer, the others send their counts of the shards it owns, and of
// each the max counts; a shard none of them counted is missing. Concurrent
// requests for a collection share one answer, which a caller that gives up
// leaves to the others.
func (db *DB) TotalDistinctObjectCount(ctx context.Context, collection string) (TotalObjectCount, error) {
	idx, err := db.indexForRead(ctx, schema.ClassName(collection))
	if err != nil {
		return TotalObjectCount{}, err
	}
	// The index is found whatever the case of the name, but callers authorize
	// only the name they pass, which must not read another collection.
	if idx == nil || idx.Config.ClassName.String() != collection {
		return TotalObjectCount{}, fmt.Errorf("%w: %q", ErrCollectionNotFound, collection)
	}
	shared := db.totalObjectCounts.DoChan(collection, func() (any, error) {
		var total TotalObjectCount
		var err error
		// DoChan would raise a panic where nothing recovers it
		if panicked := enterrors.GoWrapperWithBlock(func() {
			total, err = db.totalDistinctObjectCount(context.WithoutCancel(ctx), idx)
		}, db.logger); panicked != nil {
			return nil, panicked
		}
		return total, err
	})
	select {
	case res := <-shared:
		if res.Err != nil {
			return TotalObjectCount{}, res.Err
		}
		return res.Val.(TotalObjectCount), nil
	case <-ctx.Done():
		return TotalObjectCount{}, ctx.Err()
	}
}

func (db *DB) totalDistinctObjectCount(ctx context.Context, idx *Index) (TotalObjectCount, error) {
	collection := idx.Config.ClassName.String()
	view, ok := db.collectionView(collection)
	if !ok { // not counted here yet
		var err error
		if _, view, err = idx.countedShards("", map[string]struct{}{}); err != nil {
			return TotalObjectCount{}, fmt.Errorf("read the shards of collection %q: %w", collection, err)
		}
	}
	var result TotalObjectCount
	counted := 0
	var answered, failed []string
	totals := db.objectCountTotals(ctx, collection, view.nodes)
	for _, node := range view.nodes {
		total, ok := totals[node]
		if !ok {
			failed = append(failed, node)
			continue
		}
		answered = append(answered, node)
		result.Count += total.Count
		counted += total.Counted
		result.UncountedShards += total.Uncounted
	}
	if len(failed) > 0 {
		counts := db.replicaObjectCounts(ctx, collection, answered, failed)
		for _, count := range counts {
			result.Count += count
		}
		counted += len(counts)
	}
	result.MissingShards = max(0, view.shards-counted-result.UncountedShards)
	return result, nil
}

// collectionView is what the last pass saw of collection's shards.
func (db *DB) collectionView(collection string) (view collectionView, ok bool) {
	if db.objectCounter == nil {
		return collectionView{}, false
	}
	if views := db.objectCounter.views.Load(); views != nil {
		view, ok = (*views)[collection]
	}
	return view, ok
}

// objectCountTotals are, by node, the totals of the nodes that answered.
func (db *DB) objectCountTotals(ctx context.Context, collection string, nodes []string) map[string]objectcount.Total {
	ctx, cancel := context.WithTimeout(ctx, maxTotalTime)
	defer cancel()
	totals := make(map[string]objectcount.Total, len(nodes))
	var mu sync.Mutex
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	for _, node := range nodes {
		eg.Go(func() error {
			var total objectcount.Total
			var ok bool
			if node == db.localNodeName {
				total, ok = db.ObjectCountTotal(collection)
			} else {
				var err error
				total, err = db.remoteNode.GetObjectCountTotal(ctx, node, objectcount.TotalRequest{Collection: collection})
				ok = err == nil
			}
			if ok {
				mu.Lock()
				totals[node] = total
				mu.Unlock()
			}
			return nil
		})
	}
	_ = eg.Wait()
	return totals
}

// replicaObjectCounts are, of each shard an owner in owners owns, the max of
// the counts the nodes in replicas have.
func (db *DB) replicaObjectCounts(ctx context.Context, collection string, replicas, owners []string) map[string]int64 {
	ctx, cancel := context.WithTimeout(ctx, maxReplicaCountsTime)
	defer cancel()
	counts := map[string]int64{}
	var mu sync.Mutex
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	for _, node := range replicas {
		eg.Go(func() error {
			for _, owner := range owners {
				req := objectcount.Request{Owner: owner, Collection: collection}
				var resp objectcount.Response
				if node == db.localNodeName {
					resp = db.PeerObjectCounts(req)
				} else {
					var err error
					if resp, err = db.remoteNode.GetObjectCounts(ctx, node, req); err != nil {
						continue
					}
				}
				held, ok := resp[collection]
				if !ok {
					continue // it holds none of the shards owner owns
				}
				buckets, err := objectcount.Buckets(nil).Apply(held)
				if err != nil {
					continue
				}
				mu.Lock()
				for _, bucket := range buckets {
					for shard, count := range bucket.Shards {
						if had, ok := counts[shard]; !ok || count > had {
							counts[shard] = count
						}
					}
				}
				mu.Unlock()
			}
			return nil
		})
	}
	_ = eg.Wait()
	return counts
}

// maxPullTime bounds a pull, which also ends at the next pass.
const maxPullTime = 30 * time.Second

// pull asks each peer at once for its counts of the shards this node owns,
// sending the ETags of what it has, and publishes what they hold. A peer that
// fails, such as one too old to answer, is left out until it answers again,
// then sends only what changed since the counts this node had.
func (c *objectCounter) pull(peers map[string]struct{}, next time.Time) {
	ctx, cancel := context.WithTimeout(c.ctx, min(maxPullTime, max(time.Until(next), time.Second)))
	defer cancel()
	held := make(map[string]peerCounts, len(peers))
	for peer := range peers {
		if had, ok := c.held[peer]; ok {
			held[peer] = had
		}
	}
	pulled := make(map[string]peerCounts, len(peers))
	var mu sync.Mutex
	eg := enterrors.NewErrorGroupWrapper(c.db.logger)
	for peer := range peers {
		had := c.held[peer]
		eg.Go(func() error {
			got, err := c.pullFrom(ctx, peer, had)
			if c.ctx.Err() != nil {
				return nil // shutting down, the peer did not fail
			}
			mu.Lock()
			defer mu.Unlock()
			c.noteFailing(peer, err)
			if err == nil {
				held[peer], pulled[peer] = got, got
			}
			return nil
		})
	}
	_ = eg.Wait()
	for peer := range c.failing {
		if _, ok := peers[peer]; !ok {
			delete(c.failing, peer)
		}
	}
	c.held = held
	c.peers.Store(&pulled)
}

func (c *objectCounter) pullFrom(ctx context.Context, peer string, had peerCounts) (peerCounts, error) {
	etags := make(map[string][]uint64, len(had))
	for class, buckets := range had {
		etags[class] = buckets.ETags()
	}
	resp, err := c.db.remoteNode.GetObjectCounts(ctx, peer,
		objectcount.Request{Owner: c.db.localNodeName, ETags: etags})
	if err != nil {
		return nil, err
	}
	got := make(peerCounts, len(resp))
	for class, counts := range resp {
		buckets, err := had[class].Apply(counts)
		if err != nil {
			return nil, fmt.Errorf("counts of collection %q: %w", class, err)
		}
		got[class] = buckets
	}
	return got, nil
}

// noteFailing logs a peer's pulls when they start failing and when they recover.
func (c *objectCounter) noteFailing(peer string, err error) {
	logger := c.db.logger.WithField("action", "object_count_pull").WithField("peer", peer)
	switch {
	case err != nil && !c.failing[peer]:
		c.failing[peer] = true
		logger.Warnf("pull the peer's object counts, its replicas count as missing until it answers: %v", err)
	case err == nil && c.failing[peer]:
		delete(c.failing, peer)
		logger.Info("pulled the peer's object counts again")
	}
}

// countShard is the exact object count of shard name. cold is true for a
// shard without an instance, which a backfill can count when ok is false.
func (c *objectCounter) countShard(idx *Index, name string, files map[string]savedCount) (count int64, ok, cold bool) {
	var live *Shard
	switch shard := idx.shards.Load(name).(type) {
	case *Shard:
		live = shard
	case *LazyLoadShard:
		live = shard.currentShard()
	case nil: // a COLD tenant
	default:
		return 0, false, false
	}
	if live != nil {
		count, ok = live.liveObjects.get()
		return count, ok, false
	}
	count, ok = c.savedCount(idx, name, files)
	return count, ok, true
}

// savedCount is the count shard name's last teardown saved. Its count file is
// read on every pass but checked against the shard's files only once it
// changed: a load removes it and only a completed teardown writes it.
func (c *objectCounter) savedCount(idx *Index, name string, files map[string]savedCount) (int64, bool) {
	if count, ok := c.checkedCount(idx, name, files); ok {
		return count, true
	}
	// with no usable count file: a shard that never held an object has none to
	// count, and a backfill leaves it unopened
	return 0, idx.unloadedShardIsEmpty(name)
}

// checkedCount is the count in shard name's count file, if it still matches
// the shard's files.
func (c *objectCounter) checkedCount(idx *Index, name string, files map[string]savedCount) (int64, bool) {
	var buf [objectCountSize + 1]byte // one more, to tell a longer file
	n, err := readSmallFile(objectCountPath(idx.path(), name), buf[:])
	if err != nil || n != objectCountSize {
		return 0, false
	}
	raw := [objectCountSize]byte(buf[:objectCountSize])
	file, checked := files[name]
	if !checked || file.raw != raw {
		count, ok, err := parseObjectCount(idx.path(), name, raw[:])
		if err != nil {
			return 0, false
		}
		file = savedCount{raw: raw, count: count, ok: ok}
	}
	file.pass = c.passes
	files[name] = file
	return file.count, file.ok
}

// backfill counts shards one at a time until next, and at least one. A shard
// whose backfill failed waits 2, 4, ... up to 64 passes before its next try.
func (c *objectCounter) backfill(shards []coldShard, next time.Time) {
	// a shard counted since, or gone, drops its retry
	retries := make(map[coldShard]retry, len(c.retries))
	for _, shard := range shards {
		if r, ok := c.retries[shard]; ok {
			retries[shard] = r
		}
	}
	c.retries = retries

	tried, failed := 0, 0
	var firstErr error
	for _, shard := range shards {
		if c.ctx.Err() != nil || (tried > 0 && time.Now().After(next)) {
			break
		}
		r, failedBefore := retries[shard]
		if failedBefore && c.passes < r.pass {
			continue
		}
		tried++
		// a load storm holds the permits: wait for one until the next pass only
		waitUntil := next
		if earliest := time.Now().Add(time.Second); waitUntil.Before(earliest) {
			waitUntil = earliest
		}
		_, ok, err := shard.index.backfillObjectCount(c.ctx, shard.name, waitUntil)
		switch {
		case ok:
			delete(retries, shard)
		case err != nil && c.ctx.Err() == nil:
			failed++
			if firstErr == nil {
				firstErr = err
			}
			r.fails++
			r.pass = c.passes + 1<<min(r.fails, 6)
			retries[shard] = r
		}
	}
	if failed > 0 {
		c.db.logger.WithField("action", "object_count_backfill").
			Warnf("%d shards could not be counted, each is retried after 2 to 64 passes; the first error: %v", failed, firstErr)
	}
}

type countedShard struct {
	name  string
	owner string
}

// collectionView is what a pass saw of a collection's shards that hold
// objects: how many there are, and the nodes holding them, sorted.
type collectionView struct {
	shards int
	nodes  []string
}

// countedShards reads the collection's shards that hold objects: every shard
// of a single-tenant collection, and its HOT or COLD tenants. It returns
// node's replicas of them with each one's owner, and the view of them all.
// The other replicas of the shards node owns are added to peers.
func (i *Index) countedShards(node string, peers map[string]struct{}) ([]countedShard, collectionView, error) {
	var shards []countedShard
	var view collectionView
	holding := map[string]struct{}{}
	err := i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, state *sharding.State) error {
		for name, physical := range state.Physical {
			if !tenantHasLocalData(physical.ActivityStatus()) {
				continue
			}
			view.shards++
			for _, replica := range physical.BelongsToNodes {
				if replica != "" {
					holding[replica] = struct{}{}
				}
			}
			if !physical.IsLocalShard(node) {
				continue
			}
			owner := objectcount.Owner(name, physical.BelongsToNodes)
			shards = append(shards, countedShard{name: name, owner: owner})
			if owner != node {
				continue
			}
			for _, replica := range physical.BelongsToNodes {
				if replica != "" && replica != node {
					peers[replica] = struct{}{}
				}
			}
		}
		return nil
	})
	view.nodes = slices.Sorted(maps.Keys(holding))
	return shards, view, err
}

// readSmallFile reads up to len(buf) bytes of the file at path, without the
// allocations of os.ReadFile, which the pass would make for every cold shard.
func readSmallFile(path string, buf []byte) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	n, err := io.ReadFull(f, buf)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		err = nil
	}
	return n, err
}
