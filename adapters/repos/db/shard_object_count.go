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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

// objectCountFile holds the count saved at a clean teardown and a fingerprint
// of the objects bucket it counted. A new meaning of the count needs a new
// version, so that a downgrade does not trust it.
const (
	objectCountFile    = helpers.ObjectCountFile
	objectCountVersion = 1
	// objectCountSize is the version byte, the count, the fingerprint and a
	// checksum of the three.
	objectCountSize = 21
)

// liveObjects is a shard's exact object count: seeded from Bucket.Count at
// load, then moved by each create or delete under the object's docIdLock.
// The zero value is unknown, as is a count that went negative: it drifted, and
// stays unknown until the next seed.
type liveObjects struct {
	known atomic.Bool
	n     atomic.Int64
}

func (l *liveObjects) seed(n int64) {
	l.n.Store(n)
	l.known.Store(true)
}

func (l *liveObjects) add(delta int64) {
	if l.n.Add(delta) < 0 {
		l.known.Store(false)
	}
}

func (l *liveObjects) get() (int64, bool) {
	n := l.n.Load()
	return n, l.known.Load() && n >= 0
}

// seedLiveObjects runs once the objects bucket has loaded, before any write
// can reach it. It removes the saved count first, so that a copy of a loaded
// shard's files, as a freeze uploads, carries none, and fails the load where
// it cannot: kept, the count would outlive the writes. A lazy load's client
// can disconnect mid-load, and a cancelled seed would leave the count unknown
// for as long as the shard stays loaded.
func (s *Shard) seedLiveObjects(ctx context.Context) error {
	if err := os.Remove(objectCountPath(s.index.path(), s.name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the saved object count: %w", err)
	}
	count, err := recoverPanic(func() (int, error) {
		return s.store.Bucket(helpers.ObjectsBucketLSM).Count(context.WithoutCancel(ctx))
	})
	if err != nil {
		s.index.logger.WithField("shard", s.name).
			Warnf("count objects at load, the shard's object count is unknown until it loads again: %v", err)
		return nil
	}
	s.liveObjects.seed(int64(count))
	return nil
}

// recoverPanic is count's result, with a panic as its error: a corrupt
// segment makes a lookup panic, which must not fail a load that only counts.
func recoverPanic(count func() (int, error)) (n int, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	return count()
}

// saveObjectCount is the objects bucket's shutdown hook: it runs once the
// bucket is final and before another instance of the shard can write to it.
func (s *Shard) saveObjectCount() {
	count, ok := s.liveObjects.get()
	if !ok {
		return
	}
	if err := writeObjectCount(s.index.path(), s.name, count); err != nil {
		s.index.logger.WithField("shard", s.name).
			Warnf("save the object count, the shard is recounted instead: %v", err)
	}
}

func objectCountPath(indexPath, shardName string) string {
	return filepath.Join(shardPath(indexPath, shardName), objectCountFile)
}

func writeObjectCount(indexPath, shardName string, count int64) error {
	fingerprint, err := objectsFingerprint(indexPath, shardName)
	if err != nil {
		return err
	}
	buf := []byte{objectCountVersion}
	buf = binary.LittleEndian.AppendUint64(buf, uint64(count))
	buf = binary.LittleEndian.AppendUint64(buf, fingerprint)
	buf = binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
	path := objectCountPath(indexPath, shardName)
	if err := os.WriteFile(path+".tmp", buf, 0o644); err != nil {
		return fmt.Errorf("write object count: %w", err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return fmt.Errorf("publish object count: %w", err)
	}
	return nil
}

// readObjectCount returns the count saved at the shard's last clean teardown.
// ok is false when there is none, or when any write since, by this binary or
// another, changed the objects bucket. Only for a shard with no instance: a
// loaded one can hold writes that have not reached its files yet.
func readObjectCount(indexPath, shardName string) (count int64, ok bool, err error) {
	buf, err := os.ReadFile(objectCountPath(indexPath, shardName))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read object count: %w", err)
	}
	return parseObjectCount(indexPath, shardName, buf)
}

// parseObjectCount is readObjectCount of the count file's content buf.
func parseObjectCount(indexPath, shardName string, buf []byte) (count int64, ok bool, err error) {
	if len(buf) != objectCountSize || buf[0] != objectCountVersion ||
		binary.LittleEndian.Uint32(buf[17:]) != crc32.ChecksumIEEE(buf[:17]) {
		return 0, false, nil
	}
	fingerprint, err := objectsFingerprint(indexPath, shardName)
	if err != nil {
		return 0, false, err
	}
	if binary.LittleEndian.Uint64(buf[9:]) != fingerprint {
		return 0, false, nil
	}
	return int64(binary.LittleEndian.Uint64(buf[1:])), true, nil
}

// objectsFingerprint hashes the names and sizes of the objects bucket's
// segments, WALs and temp files, which every write changes.
func objectsFingerprint(indexPath, shardName string) (uint64, error) {
	entries, err := os.ReadDir(filepath.Join(shardPathLSM(indexPath, shardName), helpers.ObjectsBucketLSM))
	if err != nil {
		return 0, fmt.Errorf("list objects bucket: %w", err)
	}
	h := fnv.New64a()
	for _, entry := range entries {
		if ext := filepath.Ext(entry.Name()); entry.IsDir() || (ext != ".db" && ext != ".wal" && ext != ".tmp") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, fmt.Errorf("stat %s: %w", entry.Name(), err)
		}
		fmt.Fprintf(h, "%s:%d;", entry.Name(), info.Size())
	}
	return h.Sum64(), nil
}

// backfillObjectCount counts a shard that has no instance and no trusted saved
// count by opening only its objects bucket, and closing it saves the count.
// ok is false, with a nil error, when the shard is loaded, busy or must stay
// closed, or no bucket permit frees up by waitUntil, so the caller tries again
// later. Like an idle unload it never waits on a shard lock, and readers take
// a lazy shard it holds as cold.
func (i *Index) backfillObjectCount(ctx context.Context, name string, waitUntil time.Time) (count int64, ok bool, err error) {
	// before any lock, so none is held while queued for it
	if i.bucketLoadLimiter != nil {
		waitCtx, cancel := context.WithDeadline(ctx, waitUntil)
		err := i.bucketLoadLimiter.Acquire(waitCtx)
		cancel()
		if err != nil {
			return 0, false, ctx.Err()
		}
		defer i.bucketLoadLimiter.Release()
	}
	if !i.tryEnterRead() {
		return 0, false, nil
	}
	defer i.exitRead()
	if i.closeRequestedCause() != nil {
		return 0, false, nil
	}
	if !i.shardCreateLocks.TryLock(name) {
		return 0, false, nil
	}
	defer i.shardCreateLocks.Unlock(name)

	var lazy *LazyLoadShard
	switch shard := i.shards.Load(name).(type) {
	case nil: // a COLD tenant
	case *LazyLoadShard:
		if !shard.mutex.TryLock() {
			return 0, false, nil
		}
		defer shard.mutex.Unlock()
		// Deciding, as in TryUnload: readers wait out the check, and a load that
		// announced its wait before is seen here
		shard.unloadPhase.Store(unloadPhaseDeciding)
		defer shard.unloadPhase.Store(unloadPhaseNone)
		if shard.currentShard() != nil || shard.loadBlocked || shard.loadWaiters.Load() > 0 {
			return 0, false, nil
		}
		// cold now, and no load can start while the mutex is held
		shard.unloadPhase.Store(unloadPhaseTearing)
		lazy = shard
	default:
		return 0, false, nil
	}
	if !i.mayOpenUnloadedShard(name) {
		return 0, false, nil
	}
	// also a shard with no folder, which opening would create
	if i.unloadedShardIsEmpty(name) {
		return 0, true, nil
	}
	// only a check: the backfill unmaps before it returns, and a reservation
	// for each of many in a row would refuse loads
	if m := i.db.memMonitor; m != nil {
		if err := m.CheckMappingAndReserve(3, 0); err != nil {
			return 0, false, nil
		}
	}

	s, closeShard, err := i.openUnloadedShard(ctx, i.getClass(), name, nil)
	if err != nil {
		return 0, false, fmt.Errorf("open shard %q: %w", name, err)
	}
	count, ok = s.liveObjects.get()
	if err := closeShard(); err != nil {
		return 0, false, fmt.Errorf("close shard %q: %w", name, err)
	}
	if !ok {
		return 0, false, fmt.Errorf("count objects of shard %q failed", name)
	}
	if lazy != nil {
		// the open recovered its WAL, so a cached disk count is stale
		lazy.unloadedCount = &count
		lazy.coldCount.Store(count)
	}
	// a count its teardown could not save would have every pass open it again
	_, saved, err := readObjectCount(i.path(), name)
	if err != nil {
		return 0, false, fmt.Errorf("read the saved object count of shard %q: %w", name, err)
	}
	if !saved {
		return 0, false, fmt.Errorf("the object count of shard %q was not saved", name)
	}
	return count, true, nil
}

// mayOpenUnloadedShard is read under the shard's locks, after any wait.
func (i *Index) mayOpenUnloadedShard(name string) bool {
	if i.db.resourcePressureReadOnly() {
		return false
	}
	if state, err := i.namespaceState(); err != nil || !namespaces.ShardsShouldBeOpen(state) {
		return false
	}
	_, held := i.heldForMovement(name)
	return !held
}
