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

package indexcounter

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/entities/diskio"
)

// Counter hands out a shard's doc IDs. An ID must never be handed out twice,
// also not after a crash that loses the file's unsynced writes, or two objects
// would share it in every index. As database sequences do, the counter stores
// a reservation of IDs ahead and syncs it before handing any of them out, so a
// crash skips the rest of a reservation and reuses none. A clean Close stores
// the exact count.
type Counter struct {
	// count is the next ID. Filters read it on every search, so it is read
	// without the lock, which a reservation holds across a sync.
	count atomic.Uint64
	sync.Mutex
	// reserved is on disk: no ID at or past it has been handed out.
	reserved uint64
	// step is the size of the next reservation: it doubles from
	// minReservation, so a crash skips no more IDs than were handed out
	// since the load, and at most maxReservation.
	step      uint64
	f         file
	syncDir   func() error
	dirSynced bool
	closed    bool
}

const (
	minReservation = 64
	maxReservation = 1 << 16
)

// file is the counter's view of its file, which a test replaces to drop the
// unsynced writes as a crash does.
type file interface {
	WriteAt(p []byte, off int64) (int, error)
	Sync() error
	Close() error
	Name() string
}

func New(shardPath string) (cr *Counter, rerr error) {
	fileName := fmt.Sprintf("%s/indexcount", shardPath)
	f, err := os.OpenFile(fileName, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		return nil, err
	}

	// The lifetime of the `f` exceeds this constructor as we store the open file for later use in Counter.
	// invariant: We close `f`  **only** if any error happened after successfully opening the file. To avoid leaking open file descriptor.
	// NOTE: This `defer` works even with `err` being shadowed in the whole function because defer checks for named `rerr` return value.
	defer func() {
		if rerr != nil {
			f.Close()
		}
	}()

	count, err := readCount(f)
	if err != nil {
		return nil, errors.Wrap(err, "read initial count from file")
	}
	return newCounter(f, count, func() error { return diskio.Fsync(shardPath) }), nil
}

func newCounter(f file, count uint64, syncDir func() error) *Counter {
	c := &Counter{
		reserved: count,
		step:     minReservation,
		f:        f,
		syncDir:  syncDir,
	}
	c.count.Store(count)
	return c
}

func (c *Counter) Get() uint64 {
	return c.count.Load()
}

func (c *Counter) GetAndInc() (uint64, error) {
	c.Lock()
	defer c.Unlock()
	if c.closed {
		return 0, fmt.Errorf("get doc id: %w", os.ErrClosed)
	}
	before := c.count.Load()
	if before >= c.reserved {
		if err := c.reserve(before); err != nil {
			return 0, err
		}
	}
	c.count.Store(before + 1)
	return before, nil
}

// reserve stores and syncs the next reservation, and once per load the
// directory, whose entry for a new file a crash could lose too.
func (c *Counter) reserve(count uint64) error {
	reserved := count + c.step
	if err := c.store(reserved); err != nil {
		return errors.Wrap(err, "reserve doc ids on disk")
	}
	if err := c.f.Sync(); err != nil {
		return errors.Wrap(err, "sync the reserved doc ids")
	}
	if !c.dirSynced {
		if err := c.syncDir(); err != nil {
			return errors.Wrap(err, "sync the counter's directory")
		}
		c.dirSynced = true
	}
	c.reserved = reserved
	c.step = min(2*c.step, maxReservation)
	return nil
}

func (c *Counter) store(count uint64) error {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], count)
	_, err := c.f.WriteAt(buf[:], 0)
	return err
}

// PreviewNext can be used to check if there is data present in the index, if
// it returns 0, you can be certain that no data exists
func (c *Counter) PreviewNext() uint64 {
	return c.count.Load()
}

// Close stores the exact count, so a clean restart skips no ID, and releases
// the counter file. Unsynced, the store may be lost, which leaves the
// reservation. Drop still removes the file afterwards.
func (c *Counter) Close() error {
	c.Lock()
	defer c.Unlock()
	var storeErr error
	if count := c.count.Load(); !c.closed && count != c.reserved {
		storeErr = errors.Wrap(c.store(count), "store the exact count")
	}
	c.closed = true
	if err := c.f.Close(); err != nil {
		return errors.Wrap(err, "close counter file")
	}
	return storeErr
}

func (c *Counter) Drop() error {
	c.Lock()
	defer c.Unlock()
	if c.f == nil {
		return nil
	}
	c.closed = true
	filename := c.FileName()
	c.f.Close()
	if err := os.Remove(filename); err != nil {
		return errors.Wrap(err, "drop counter file")
	}
	return nil
}

func (c *Counter) FileName() string {
	return c.f.Name()
}

// Read returns the count stored in a shard's counter file without opening a
// Counter: the exact count after a clean close, else a reservation past every
// ID handed out. A missing or empty file reads as 0. A 0 means the shard never
// handed out an ID, also after a crash, since the first reservation is synced
// before the first ID: a safe, cheap probe for whether a shard not yet loaded
// is empty.
func Read(shardPath string) (uint64, error) {
	f, err := os.Open(filepath.Join(shardPath, "indexcount"))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	count, err := readCount(f)
	if err != nil {
		return 0, errors.Wrap(err, "read counter from file")
	}
	return count, nil
}

func readCount(f *os.File) (uint64, error) {
	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	buf := make([]byte, min(stat.Size(), 8))
	if _, err := f.ReadAt(buf, 0); err != nil {
		return 0, err
	}
	return decodeCount(buf)
}

// decodeCount reads an empty file as 0 and fails on a torn one.
func decodeCount(buf []byte) (uint64, error) {
	switch len(buf) {
	case 0:
		return 0, nil
	case 8:
		return binary.LittleEndian.Uint64(buf), nil
	default:
		return 0, fmt.Errorf("counter file holds %d bytes, want 8: %w", len(buf), io.ErrUnexpectedEOF)
	}
}
