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
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"time"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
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
	// held is each peer's last applied counts, the base of its next pull,
	// kept while it fails; failing are the peers whose last pull failed.
	// Only pull touches them.
	held    map[string]peerCounts
	failing map[string]bool

	// saved is each index's checked count files; only the loop touches it.
	saved  map[*Index]map[string]savedCount
	passes uint64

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

// pass publishes a new count of every collection, pulls the peers' counts of
// the shards this node owns, then backfills the cold shards it could not
// count until next.
func (c *objectCounter) pass(next time.Time) {
	c.passes++
	indices := c.db.copyIndices()
	counts := make(map[string]LocalObjectCounts, len(indices))
	saved := make(map[*Index]map[string]savedCount, len(indices))
	peers := map[string]struct{}{}
	var cold []coldShard
	for _, idx := range indices {
		shards, err := idx.countedLocalShards(c.db.localNodeName, peers)
		if err != nil {
			// the collection reads as not counted
			continue
		}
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
	c.pull(peers, next)
	c.backfill(cold, next)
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
// changed.
func (c *objectCounter) savedCount(idx *Index, name string, files map[string]savedCount) (int64, bool) {
	var buf [objectCountSize + 1]byte // one more, to tell a longer file
	n, err := readSmallFile(objectCountPath(idx.path(), name), buf[:])
	if errors.Is(err, fs.ErrNotExist) {
		// a shard that never held an object has none to count
		return 0, idx.unloadedShardIsEmpty(name)
	}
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

// backfill counts shards one at a time until next, and at least one.
func (c *objectCounter) backfill(shards []coldShard, next time.Time) {
	failed := 0
	var firstErr error
	for j, shard := range shards {
		if c.ctx.Err() != nil || (j > 0 && time.Now().After(next)) {
			break
		}
		// a load storm holds the permits: wait for one until the next pass only
		waitUntil := next
		if earliest := time.Now().Add(time.Second); waitUntil.Before(earliest) {
			waitUntil = earliest
		}
		if _, _, err := shard.index.backfillObjectCount(c.ctx, shard.name, waitUntil); err != nil && c.ctx.Err() == nil {
			failed++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if failed > 0 {
		c.db.logger.WithField("action", "object_count_backfill").
			Warnf("%d shards could not be counted, they are retried on the next pass; the first error: %v", failed, firstErr)
	}
}

type countedShard struct {
	name  string
	owner string
}

// countedLocalShards are node's replicas of the collection's shards that hold
// objects here, with each one's owner: every shard of a single-tenant
// collection, and its HOT or COLD tenants. The other replicas of the shards
// node owns are added to peers.
func (i *Index) countedLocalShards(node string, peers map[string]struct{}) ([]countedShard, error) {
	var shards []countedShard
	err := i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, state *sharding.State) error {
		for name, physical := range state.Physical {
			if !physical.IsLocalShard(node) || !tenantHasLocalData(physical.ActivityStatus()) {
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
	return shards, err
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
