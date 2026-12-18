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
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
)

// objectCountFile holds the count saved at a clean teardown and a fingerprint
// of the objects bucket it counted. A new meaning of the count needs a new
// version, so that a downgrade does not trust it.
const (
	objectCountFile    = "objectcount"
	objectCountVersion = 1
)

// liveObjects is a shard's exact object count: seeded from Bucket.Count at
// load, then moved by each create or delete under the object's docIdLock.
// The zero value is unknown, as is a count that went negative.
type liveObjects struct {
	known atomic.Bool
	n     atomic.Int64
}

func (l *liveObjects) seed(n int64) {
	l.n.Store(n)
	l.known.Store(true)
}

func (l *liveObjects) add(delta int64) { l.n.Add(delta) }

func (l *liveObjects) get() (int64, bool) {
	n := l.n.Load()
	return n, l.known.Load() && n >= 0
}

// seedLiveObjects runs once the objects bucket has loaded, before any write
// can reach it. A lazy load's client can disconnect mid-load, and a cancelled
// seed would leave the count unknown for as long as the shard stays loaded.
func (s *Shard) seedLiveObjects(ctx context.Context) {
	count, err := s.store.Bucket(helpers.ObjectsBucketLSM).Count(context.WithoutCancel(ctx))
	if err != nil {
		s.index.logger.WithField("shard", s.name).
			Warnf("count objects at load, the shard's object count is unknown until it loads again: %v", err)
		return
	}
	s.liveObjects.seed(int64(count))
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

func writeObjectCount(indexPath, shardName string, count int64) error {
	fingerprint, err := objectsFingerprint(indexPath, shardName)
	if err != nil {
		return err
	}
	buf := []byte{objectCountVersion}
	buf = binary.LittleEndian.AppendUint64(buf, uint64(count))
	buf = binary.LittleEndian.AppendUint64(buf, fingerprint)
	path := filepath.Join(shardPath(indexPath, shardName), objectCountFile)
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
	buf, err := os.ReadFile(filepath.Join(shardPath(indexPath, shardName), objectCountFile))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read object count: %w", err)
	}
	if len(buf) != 17 || buf[0] != objectCountVersion {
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
// segments and WALs, which every write changes.
func objectsFingerprint(indexPath, shardName string) (uint64, error) {
	entries, err := os.ReadDir(filepath.Join(shardPathLSM(indexPath, shardName), helpers.ObjectsBucketLSM))
	if err != nil {
		return 0, fmt.Errorf("list objects bucket: %w", err)
	}
	h := fnv.New64a()
	for _, entry := range entries {
		if ext := filepath.Ext(entry.Name()); entry.IsDir() || (ext != ".db" && ext != ".wal") {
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
