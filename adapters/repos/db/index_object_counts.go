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
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	bolt "go.etcd.io/bbolt"

	entlsmkv "github.com/weaviate/weaviate/entities/lsmkv"
)

// objectCountsFileName names the count store's file in the index directory.
// Every listing of an index directory skips entries that are not shard
// directories, so this file is never taken for a shard.
const objectCountsFileName = "object_counts.db"

var (
	objectCountsBucket    = []byte("object_counts")
	errObjectCountsClosed = errors.New("object count store is closed")
)

// objectCountStore holds object counts for the shards of one index, keyed by
// shard name. A teardown writes a shard's exact count and a load deletes it. A
// shutdown path also stores a loaded shard's approximate count just before the
// shard leaves the shard map. The teardown then replaces it with the exact
// count. If the exact count fails or the shutdown is refused, the approximate
// count stays. NewIndex opens the file before it loads any shard, and the file
// never reopens. After a failed open, calls return the open error until close
// runs. After close, every call other than close returns errObjectCountsClosed.
//
// A nil store (an Index not built by NewIndex) keeps nothing: put and delete do
// nothing, and view returns errObjectCountsClosed.
type objectCountStore struct {
	path string

	once    sync.Once
	db      *bolt.DB
	openErr error

	mu     sync.RWMutex
	closed bool
}

func newObjectCountStore(indexPath string) *objectCountStore {
	return &objectCountStore{path: filepath.Join(indexPath, objectCountsFileName)}
}

// open opens the file unless any earlier store call tried or close has run. A failed
// open is never retried. It returns the open error, or errObjectCountsClosed
// after close.
func (s *objectCountStore) open() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, err := s.handle()
	return err
}

// handle opens the file on the first call that close has not preceded, and
// returns the handle and the open error. After close, it opens nothing and
// returns errObjectCountsClosed. Callers hold s.mu.
func (s *objectCountStore) handle() (*bolt.DB, error) {
	if s.closed {
		return nil, errObjectCountsClosed
	}
	s.once.Do(func() {
		db, err := bolt.Open(s.path, 0o600, &bolt.Options{Timeout: entlsmkv.BoltFlockTimeout})
		if err != nil {
			s.openErr = fmt.Errorf("open object count store %q: %w", s.path, err)
			return
		}
		s.db = db
	})
	return s.db, s.openErr
}

// view runs fn with a lookup that reads inside one read transaction. lookup
// returns false for a shard with no stored count.
func (s *objectCountStore) view(fn func(lookup func(name string) (int64, bool))) error {
	if s == nil {
		return errObjectCountsClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, err := s.handle()
	if err != nil {
		return err
	}
	return db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(objectCountsBucket)
		fn(func(name string) (int64, bool) {
			if b == nil {
				return 0, false
			}
			v := b.Get([]byte(name))
			if len(v) != 8 {
				return 0, false
			}
			return int64(binary.LittleEndian.Uint64(v)), true
		})
		return nil
	})
}

// put stores the count of shard name, replacing any stored one. Concurrent
// writes share one commit.
func (s *objectCountStore) put(name string, count int64) error {
	return s.write(name, count, true)
}

// putIfAbsent stores the count of shard name unless a count is already stored.
// The check and the write share one transaction.
func (s *objectCountStore) putIfAbsent(name string, count int64) error {
	return s.write(name, count, false)
}

func (s *objectCountStore) write(name string, count int64, replace bool) error {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, err := s.handle()
	if err != nil {
		return err
	}
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(count))
	return db.Batch(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(objectCountsBucket)
		if err != nil {
			return err
		}
		if !replace && b.Get([]byte(name)) != nil {
			return nil
		}
		return b.Put([]byte(name), buf[:])
	})
}

// delete removes the count of shard name. It commits only when the key exists,
// so the load of a shard with no stored count writes nothing.
func (s *objectCountStore) delete(name string) error {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	db, err := s.handle()
	if err != nil {
		return err
	}
	var exists bool
	if err := db.View(func(tx *bolt.Tx) error {
		if b := tx.Bucket(objectCountsBucket); b != nil {
			exists = b.Get([]byte(name)) != nil
		}
		return nil
	}); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	return db.Batch(func(tx *bolt.Tx) error {
		b := tx.Bucket(objectCountsBucket)
		if b == nil {
			return nil
		}
		return b.Delete([]byte(name))
	})
}

// forgetObjectCount deletes the stored count of shard name, which goes stale
// once the shard's files change. A failure is logged, never returned.
func (i *Index) forgetObjectCount(name string) {
	if err := i.objectCounts.delete(name); err != nil {
		i.logger.WithField("action", "forget_object_count").WithField("shard", name).
			Warnf("delete stored object count; it is kept until the shard's next teardown: %v", err)
	}
}

// openObjectCounts opens the count store. A failure is logged, never returned.
func (i *Index) openObjectCounts() {
	if err := i.objectCounts.open(); err != nil {
		i.logger.WithField("action", "open_object_counts").
			Warnf("open object count store; stored counts are unavailable while this index is open: %v", err)
	}
}

// closeObjectCounts closes the count store. A failure is logged, never returned.
func (i *Index) closeObjectCounts() {
	if err := i.objectCounts.close(); err != nil {
		i.logger.WithField("action", "close_object_counts").Errorf("close object count store: %v", err)
	}
}

// close closes the file if it is open. A second close returns nil.
func (s *objectCountStore) close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.db == nil {
		return nil
	}
	return s.db.Close()
}
