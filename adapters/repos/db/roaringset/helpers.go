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

package roaringset

import (
	"sync"

	"github.com/weaviate/sroar"
)

func NewBitmap(values ...uint64) *sroar.Bitmap {
	bm := sroar.NewBitmap()
	bm.SetMany(values)
	return bm
}

// defaultIdIncrement  is the amount of bits greater than <maxId>
// to reduce the amount of times BitmapFactory has to reallocate.
const defaultIdIncrement = uint64(1024)

// DocIDCountGetterFunc reports how many doc IDs have been allocated, one past
// the highest ever allocated; deletion does not lower it. Exclusive rather than
// inclusive so that "none" has its own value: an inclusive last-ID getter has to
// report something for a shard holding nothing, and every candidate either
// underflows or names a document.
type DocIDCountGetterFunc func() uint64

// BitmapFactory exists to provide prefilled bitmaps using pool (reducing allocation of memory)
// and favor cloning (faster) over prefilling bitmap from scratch each time bitmap is requested
type BitmapFactory struct {
	bufPool        BitmapBufPool
	countGetter    DocIDCountGetterFunc
	lock           *sync.RWMutex
	prefilled      *sroar.Bitmap
	prefilledMaxId uint64
	// pruneWatermark is the doc id count read when the factory was built.
	pruneWatermark uint64
}

func NewBitmapFactory(bufPool BitmapBufPool, countGetter DocIDCountGetterFunc) *BitmapFactory {
	count := countGetter()
	prefilledMaxId := count + defaultIdIncrement

	return &BitmapFactory{
		bufPool:        bufPool,
		countGetter:    countGetter,
		lock:           new(sync.RWMutex),
		prefilled:      sroar.Prefill(prefilledMaxId),
		prefilledMaxId: prefilledMaxId,
		pruneWatermark: count,
	}
}

// BufPool returns the underlying buffer pool used by this factory.
func (bmf *BitmapFactory) BufPool() BitmapBufPool {
	return bmf.bufPool
}

// DocIDCount returns how many doc IDs have ever been allocated — deletion does
// not lower it — for a caller sizing a worst-case bitmap footprint. It reads the
// same getter GetBitmap reads, at a different instant, so a write landing
// between the two makes them differ.
func (bmf *BitmapFactory) DocIDCount() uint64 {
	return bmf.countGetter()
}

// GetBitmap returns a prefilled bitmap, which is cloned from a shared internal.
// This method is safe to call concurrently. The purpose behind sharing an
// internal bitmap, is that a Clone() operation is cheaper than prefilling
// a bitmap up to count.
//
// The universe is the half-open range [0, count), so a shard that has allocated
// no doc ID gets an empty bitmap rather than one holding a document that does
// not exist.
func (bmf *BitmapFactory) GetBitmap() (cloned *sroar.Bitmap, release func()) {
	var count, prefilledMaxId uint64

	cloned, release = func() (*sroar.Bitmap, func()) {
		bmf.lock.RLock()
		defer bmf.lock.RUnlock()

		count = bmf.countGetter()
		prefilledMaxId = bmf.prefilledMaxId

		// No need to expand, the whole range is covered
		if count <= prefilledMaxId {
			return bmf.bufPool.CloneToBuf(bmf.prefilled)
		}
		return nil, nil
	}()

	if cloned == nil {
		cloned, release = func() (*sroar.Bitmap, func()) {
			bmf.lock.Lock()
			defer bmf.lock.Unlock()

			count = bmf.countGetter()
			bmf.growLocked(count)
			prefilledMaxId = bmf.prefilledMaxId
			return bmf.bufPool.CloneToBuf(bmf.prefilled)
		}()
	}
	cloned.RemoveRange(count, prefilledMaxId+1)
	return cloned, release
}

func (bmf *BitmapFactory) remove(ids *sroar.Bitmap) {
	bmf.lock.Lock()
	defer bmf.lock.Unlock()

	bmf.prefilled.AndNot(ids)
}

func (bmf *BitmapFactory) RemoveIds(ids ...uint64) {
	if len(ids) == 0 {
		return
	}

	bmf.lock.Lock()
	defer bmf.lock.Unlock()

	// FillUp refills from the highest bit still set, so an id at or past prefilledMaxId
	// removed before the grow would come back.
	bmf.growLocked(bmf.countGetter())
	for _, id := range ids {
		bmf.prefilled.Remove(id)
	}
}

// growLocked extends the prefilled universe once count passes its ceiling, and is a
// no-op when a concurrent caller already grew it. The caller holds bmf.lock for writing.
func (bmf *BitmapFactory) growLocked(count uint64) {
	if count <= bmf.prefilledMaxId {
		return
	}
	bmf.prefilledMaxId = count + defaultIdIncrement
	bmf.prefilled.FillUp(bmf.prefilledMaxId)
}

// deadDocIDPruneBatch is how many doc ids DeadDocIDPruner collects before it
// removes them from the universe in one go.
const deadDocIDPruneBatch = 1024

// DeadDocIDPruner removes doc ids a read found no object row for from the factory's
// universe. It keeps ids at or above the count read when the factory was built, since
// an insert may have taken one without writing its row yet. It is not safe for concurrent use.
type DeadDocIDPruner struct {
	bmf     *BitmapFactory
	batch   *sroar.Bitmap
	batched int
	pruned  int
	kept    int
}

func (bmf *BitmapFactory) NewDeadDocIDPruner() *DeadDocIDPruner {
	return &DeadDocIDPruner{bmf: bmf, batch: sroar.NewBitmap()}
}

// Note records one doc id with no object row behind it.
func (p *DeadDocIDPruner) Note(docID uint64) {
	if docID >= p.bmf.pruneWatermark {
		p.kept++
		return
	}
	if p.batch.Set(docID) {
		if p.batched++; p.batched >= deadDocIDPruneBatch {
			p.Flush()
		}
	}
}

// Flush removes the ids batched since the last flush. A caller runs it when done noting.
func (p *DeadDocIDPruner) Flush() {
	if p.batched == 0 {
		return
	}
	p.bmf.remove(p.batch)
	p.pruned += p.batched
	p.batch.Reset()
	p.batched = 0
}

// Pruned is how many noted ids have been flushed. They are out of the universe now, but
// some may have been removed earlier, by a delete or another read.
func (p *DeadDocIDPruner) Pruned() int { return p.pruned }

// Kept is how many noted ids were at or above the watermark and left in place.
func (p *DeadDocIDPruner) Kept() int { return p.kept }

// ----------------------------------------------------------------------------

type Iterator struct {
	bm      *sroar.Bitmap
	it      *sroar.Iterator
	started bool
}

func NewIterator(bm *sroar.Bitmap) *Iterator {
	return &Iterator{
		bm:      bm,
		it:      bm.NewIterator(),
		started: false,
	}
}

func (it *Iterator) Next() (val uint64, ok bool) {
	val = it.it.Next()

	if !it.started {
		it.started = true
		return val, val != 0 || !it.bm.IsEmpty()
	}
	return val, val != 0
}

func (it *Iterator) Reset() *Iterator {
	it.started = false
	it.it = it.bm.NewIterator()
	return it
}
