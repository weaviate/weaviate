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
	"io"
	"os"
	"sync/atomic"
	"time"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/sharding"
)

// LocalObjectCounts is this node's count of a collection's local HOT or COLD
// shards as of the object counter's last pass. Readers must not change it.
type LocalObjectCounts struct {
	// Shards is the exact object count of each counted shard.
	Shards map[string]int64
	// Uncounted are the shards without a count yet, such as a cold one
	// waiting for a backfill.
	Uncounted []string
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

// pass publishes a new count of every collection, then backfills the cold
// shards it could not count until next.
func (c *objectCounter) pass(next time.Time) {
	c.passes++
	indices := c.db.copyIndices()
	counts := make(map[string]LocalObjectCounts, len(indices))
	saved := make(map[*Index]map[string]savedCount, len(indices))
	var cold []coldShard
	for _, idx := range indices {
		names, err := idx.countedLocalShards()
		if err != nil {
			// the collection reads as not counted
			continue
		}
		files := c.saved[idx]
		if files == nil {
			files = map[string]savedCount{}
		}
		local := LocalObjectCounts{Shards: make(map[string]int64, len(names))}
		for _, name := range names {
			if c.ctx.Err() != nil {
				return
			}
			count, ok, isCold := c.countShard(idx, name, files)
			if ok {
				local.Shards[name] = count
				continue
			}
			local.Uncounted = append(local.Uncounted, name)
			if isCold {
				cold = append(cold, coldShard{index: idx, name: name})
			}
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
	c.backfill(cold, next)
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

// countedLocalShards are this node's replicas of the collection's shards that
// hold objects here: every shard of a single-tenant collection, and its HOT
// or COLD tenants.
func (i *Index) countedLocalShards() ([]string, error) {
	var names []string
	err := i.schemaReader.Read(i.Config.ClassName.String(), false, func(_ *models.Class, state *sharding.State) error {
		for name, physical := range state.Physical {
			if state.IsLocalPhysical(physical) && tenantHasLocalData(physical.ActivityStatus()) {
				names = append(names, name)
			}
		}
		return nil
	})
	return names, err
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
