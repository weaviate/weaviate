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
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/entities/diskio"
)

// Counter hands out doc IDs. It syncs a reservation of IDs before handing any
// out, so a crash may skip IDs but never reuses one.
type Counter struct {
	count atomic.Uint64 // lock-free: filters read it while a reservation syncs
	sync.Mutex
	f         *os.File
	reserved  uint64
	step      uint64
	syncFile  func() error
	syncDir   func() error
	dirSynced bool
	closed    bool
}

const (
	minReservation = 64
	maxReservation = 1 << 16
)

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

	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}

	var initialCount uint64 = 0
	if stat.Size() > 0 {
		// the file has existed before, we need to initialize with its content
		err := binary.Read(f, binary.LittleEndian, &initialCount)
		if err != nil {
			return nil, errors.Wrap(err, "read initial count from file")
		}

	}

	c := &Counter{
		f:        f,
		reserved: initialCount,
		step:     minReservation,
		syncFile: f.Sync,
		syncDir:  func() error { return diskio.Fsync(shardPath) },
	}
	c.count.Store(initialCount)
	return c, nil
}

// Read returns the persisted counter value for the shard at shardPath
// without opening/creating the counter for use. It returns 0 when the counter
// file is missing or empty.
//
// Because GetAndInc syncs a reservation before handing out an ID, a zero value reliably means the shard has never held any objects —
// including data still sitting in an unflushed/reused WAL, which segment metadata
// would not yet reflect. This makes it a safe, cheap probe for deciding whether a
// not-yet-loaded shard is empty.
func Read(shardPath string) (uint64, error) {
	f, err := os.Open(filepath.Join(shardPath, "indexcount"))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if stat.Size() == 0 {
		return 0, nil
	}

	var count uint64
	if err := binary.Read(f, binary.LittleEndian, &count); err != nil {
		return 0, errors.Wrap(err, "read counter from file")
	}
	return count, nil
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

func (c *Counter) reserve(count uint64) error {
	reserved := count + c.step
	if err := c.store(reserved); err != nil {
		return errors.Wrap(err, "reserve doc ids")
	}
	if err := c.syncFile(); err != nil {
		return errors.Wrap(err, "sync reserved doc ids")
	}
	if !c.dirSynced {
		if err := c.syncDir(); err != nil {
			return errors.Wrap(err, "sync counter dir")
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

// Close stores the exact count and releases the counter file. Drop still
// removes the file afterwards.
func (c *Counter) Close() error {
	c.Lock()
	defer c.Unlock()
	var storeErr error
	if !c.closed {
		storeErr = errors.Wrap(c.store(c.count.Load()), "store count")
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
