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

package sorter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/filters"
)

// errTooManyCandidates is what Candidates returns past maxIDs. A descending
// walk returns it only after reading its windows.
var errTooManyCandidates = errors.New("too many sort candidates")

// walkMode is how a walk collects IDs. keepTies keeps the whole row holding
// the limit-th ID, and maxIDs caps the IDs it returns.
type walkMode struct {
	keepTies bool
	maxIDs   int
}

var sortWalk = walkMode{maxIDs: math.MaxInt}

type invertedSorter struct {
	store           *lsmkv.Store
	dataTypesHelper *dataTypesHelper
	reader          *sortIndexReader
}

// sortIndexReader reads the first sort property's index for one query. It pins
// the bucket and opens one cursor on first use, so the planner's sampling
// and the walk share one memtable copy. Whoever creates it closes it.
type sortIndexReader struct {
	// ctx sets the cursor's merge budget when it opens
	ctx   context.Context
	store *lsmkv.Store
	prop  string
	// bucket is never handed out, so no second cursor copies the memtable
	bucket  *lsmkv.Bucket
	release func()
	rs      lsmkv.CursorRoaringSet
}

func newSortIndexReader(ctx context.Context, store *lsmkv.Store, prop string) *sortIndexReader {
	return &sortIndexReader{ctx: ctx, store: store, prop: prop}
}

// acquireBucket pins prop's roaring set bucket on the first call, held until
// Close.
func (c *sortIndexReader) acquireBucket() (*lsmkv.Bucket, error) {
	if c.bucket != nil {
		return c.bucket, nil
	}
	bucketName := helpers.BucketFromPropNameLSM(c.prop)
	bucket, release := c.store.AcquireBucketForRead(bucketName)
	if bucket == nil {
		return nil, fmt.Errorf("bucket %q: %w", bucketName, lsmkv.ErrBucketNotFound)
	}
	if bucket.Strategy() != lsmkv.StrategyRoaringSet {
		release()
		return nil, fmt.Errorf("expected roaring set bucket for property %s, got %s",
			c.prop, bucket.Strategy())
	}
	c.bucket, c.release = bucket, release
	return c.bucket, nil
}

// cursor opens the index's cursor on the first call and returns it on every
// call. It stays open until Close.
func (c *sortIndexReader) cursor() (lsmkv.CursorRoaringSet, error) {
	if c.rs != nil {
		return c.rs, nil
	}
	bucket, err := c.acquireBucket()
	if err != nil {
		return nil, err
	}
	c.rs = bucket.CursorRoaringSetCtx(c.ctx)
	return c.rs, nil
}

// quantileKeys returns about q keys splitting the index's disk segments,
// without opening the cursor.
func (c *sortIndexReader) quantileKeys(q int) ([][]byte, error) {
	bucket, err := c.acquireBucket()
	if err != nil {
		return nil, err
	}
	return bucket.QuantileKeys(q), nil
}

// Close closes the cursor and releases the bucket pin, whichever were taken.
func (c *sortIndexReader) Close() {
	if c.rs != nil {
		c.rs.Close()
		c.rs = nil
	}
	if c.bucket != nil {
		c.release()
		c.bucket, c.release = nil, nil
	}
}

// NewInvertedSorter constructs the specialised sorter that walks an
// inverted-index bucket whose *value* layout is a roaring bitmap of docIDs.
//
// Compared with the generic objects-bucket sorter this variant can avoid
// deserialising whole objects and instead streams the docIDs that already
// appear in the required byte order.  It wins whenever:
//
//   - The *first* ORDER-BY key is filterable (hence indexed) **and** uses a
//     byte-order-preserving encoding (date, int, number).
//
// It orders by that one key, docID ascending within a tie. lsmSorter orders
// further keys from the IDs Candidates returns.
//
// No locks are taken; the sorter assumes the underlying lsmkv.Store provides
// its usual read-concurrency guarantees.
func NewInvertedSorter(reader *sortIndexReader, dataTypesHelper *dataTypesHelper) *invertedSorter {
	return &invertedSorter{
		store:           reader.store,
		dataTypesHelper: dataTypesHelper,
		reader:          reader,
	}
}

// SortDocIDs returns at most *limit* document IDs ordered by the clause in
// *sort*. All candidate IDs come from *ids*, a pre-filtered allow-list.
//
// ## Fast path vs. Slow path
//
//   - **Fast path (ASC)** – a forward cursor walk on the roaring-set bucket of
//     the first sort key. Because the inverted index is already ordered
//     `(value, docID)`, the first *limit* matches are immediately correct.
//
//   - **Slow path (DESC)** – instead of a full reverse scan we probe the key
//     space at coarse quantiles (see `quantileKeysForDescSort`) and walk only the
//     tail window that can contain the last *limit* rows. highestRowIDs emits
//     rows highest first, each row's IDs in docID-ascending order.
//
// A concise trace (rows scanned, seeks, elapsed time) is appended to the
// slow-query log stored in `ctx`, allowing operators to review plan quality
// under production load.
func (is *invertedSorter) SortDocIDs(
	ctx context.Context,
	limit int,
	sort filters.Sort,
	ids helpers.AllowList,
) ([]uint64, error) {
	return is.walk(ctx, limit, sort, ids, sortWalk)
}

// Candidates returns the IDs in ids that rank within limit by first alone plus
// those tying with the last, which hold the top limit of any longer sort. It
// omits IDs with no value for first and fails with errTooManyCandidates past
// maxIDs.
func (is *invertedSorter) Candidates(ctx context.Context, limit int, first filters.Sort,
	ids helpers.AllowList, maxIDs int,
) ([]uint64, error) {
	return is.walk(ctx, limit, first, ids, walkMode{keepTies: true, maxIDs: maxIDs})
}

func (is *invertedSorter) walk(
	ctx context.Context,
	limit int,
	sort filters.Sort,
	ids helpers.AllowList,
	mode walkMode,
) ([]uint64, error) {
	propNames, orders, err := extractPropNamesAndOrders([]filters.Sort{sort})
	if err != nil {
		return nil, err
	}

	if propNames[0] != is.reader.prop {
		return nil, fmt.Errorf("sort by %q through the index of %q", propNames[0], is.reader.prop)
	}
	cursor, err := is.reader.cursor()
	if err != nil {
		return nil, err
	}

	switch orders[0] {
	case "asc", "":
		return is.sortRoaringSetASC(ctx, cursor, limit, ids, mode)
	case "desc":
		return is.sortRoaringSetDESC(ctx, cursor, limit, ids, mode)
	default:
		return nil, fmt.Errorf("unsupported sort order %s", orders[0])
	}
}

// sortRoaringSetASC walks the roaring set bucket in ascending order, i.e. the
// fast path. It exits as soon as the limit is reached, or with mode.keepTies
// at the end of the row that reaches it.
func (is *invertedSorter) sortRoaringSetASC(ctx context.Context, cursor lsmkv.CursorRoaringSet,
	limit int, ids helpers.AllowList, mode walkMode,
) ([]uint64, error) {
	startTime := time.Now()

	foundIDs := make([]uint64, 0, limit)
	rowsEvaluated := 0
	defer is.annotateASC(ctx, &rowsEvaluated, &foundIDs, startTime)

	for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
		rowsEvaluated++
		card := v.GetCardinality()
		// unfiltered, card is the row's match count, so a large tie row fails
		// before its IDs are copied
		if ids == nil && len(foundIDs)+card > mode.maxIDs {
			return nil, errTooManyCandidates
		}

		idsFoundInRow, earlyExit := is.extractDocIDsFromBitmap(ctx, limit, ids, v, card, len(foundIDs), mode.keepTies)
		if earlyExit {
			foundIDs = append(foundIDs, idsFoundInRow...)
			return foundIDs, nil
		}

		foundIDs = append(foundIDs, idsFoundInRow...)
		if len(foundIDs) > mode.maxIDs {
			return nil, errTooManyCandidates
		}
		if len(foundIDs) >= limit {
			if !mode.keepTies {
				foundIDs = foundIDs[:limit]
			}
			break
		}
	}

	return foundIDs, nil
}

// sortRoaringSetDESC uses quantile-keys to estimate a window where the
// matching IDs are contained. It will start with the last/highest window as
// the index is in ASC order, but we are interested in DESC values. If it
// cannot find enough IDs, it will move to the previous window. In the worst
// case (perfect negative correlation) this will lead to a full scan of the
// inverted index bucket.
//
// A DESC search can never exit a window early, it always needs to read the
// full window because the best matches will always be at the end of the
// window. The minimum read is always an entire window. However, it uses
// quantile keys to estimate good windows and should not use more than 1 or 2
// windows in most cases.
//
// With mode.keepTies the cut-off falls at the end of the row holding the
// limit-th ID instead of at the limit itself.
func (is *invertedSorter) sortRoaringSetDESC(
	ctx context.Context,
	cursor lsmkv.CursorRoaringSet,
	limit int,
	ids helpers.AllowList,
	mode walkMode,
) ([]uint64, error) {
	startTime := time.Now()
	qks, err := is.quantileKeysForDescSort(ctx, limit, ids)
	if err != nil {
		return nil, err
	}

	// windows holds the rows kept per window, highest window first, each
	// window's rows in ascending key order
	var windows [][]descRow
	seeksRequired := 0
	idCountBeforeCutoff := 0
	rowsEvaluated := 0
	whenComplete := is.annotateDESC(ctx, len(qks), startTime, &rowsEvaluated, &idCountBeforeCutoff, &seeksRequired)
	defer whenComplete()

	for qkIndex := len(qks) - 1; qkIndex >= 0; qkIndex-- {
		seeksRequired++
		startKey, endKey := cursorKeysForDESCWindow(qks, qkIndex)

		window := is.processDESCWindow(ctx, cursor, startKey, endKey, ids, limit-idCountBeforeCutoff)
		rowsEvaluated += window.rowsRead
		idCountBeforeCutoff += window.matched
		windows = append(windows, window.rows)
		if idCountBeforeCutoff >= limit {
			// we have enough ids, no need to continue
			break
		}
	}

	if !mode.keepTies {
		return highestRowIDs(windows, limit), nil
	}
	count := cutoffAfterRow(windows, limit)
	if count > mode.maxIDs {
		return nil, errTooManyCandidates
	}
	return highestRowIDs(windows, count), nil
}

// descRow is one index row sortRoaringSetDESC read. It holds the IDs the row
// matched, or with bm set the whole row, whose IDs are copied only if returned.
type descRow struct {
	ids  []uint64
	bm   *sroar.Bitmap
	card int
}

// descWindow is what processDESCWindow read in one window.
type descWindow struct {
	rows     []descRow
	rowsRead int
	matched  int
}

// cutoffAfterRow returns how many IDs the highest rows hold, taking rows from
// the top until they reach limit.
func cutoffAfterRow(windows [][]descRow, limit int) int {
	count := 0
	for _, rows := range windows {
		for i := len(rows) - 1; i >= 0 && count < limit; i-- {
			count += rows[i].card
		}
	}
	return count
}

// highestRowIDs returns the first n IDs of windows, highest row first.
func highestRowIDs(windows [][]descRow, n int) []uint64 {
	out := make([]uint64, 0, n)
	for _, rows := range windows {
		for i := len(rows) - 1; i >= 0 && len(out) < n; i-- {
			take := min(rows[i].card, n-len(out))
			if rows[i].bm == nil {
				out = append(out, rows[i].ids[:take]...)
				continue
			}
			it := rows[i].bm.NewIterator()
			for range take {
				out = append(out, it.Next())
			}
		}
	}
	return out
}

func cursorKeysForDESCWindow(qks [][]byte, qkIndex int) ([]byte, []byte) {
	startKey := qks[qkIndex]

	var endKey []byte
	if qkIndex < len(qks)-1 {
		endKey = qks[qkIndex+1]
	}

	return startKey, endKey
}

// processDESCWindow reads the rows from startKey up to endKey. It keeps only
// rows with a match, and drops the lowest of them once the rows above hold
// need IDs, since the cut-off takes rows from the top. Unfiltered, a row larger
// than need stays a bitmap, since the cut-off may return only part of it.
func (is *invertedSorter) processDESCWindow(
	ctx context.Context,
	cursor lsmkv.CursorRoaringSet,
	startKey []byte,
	endKey []byte,
	ids helpers.AllowList,
	need int,
) descWindow {
	var w descWindow
	keptIDs := 0
	for k, v := cursor.Seek(startKey); k != nil; k, v = cursor.Next() {
		if endKey != nil && bytes.Compare(k, endKey) >= 0 {
			break
		}
		w.rowsRead++

		row := descRow{bm: v, card: v.GetCardinality()}
		switch {
		case ids != nil:
			forbidEarlyExit := true // early exit is never possible on DESC order
			idsFoundInRow, _ := is.extractDocIDsFromBitmap(ctx, need, ids, v, row.card, 0, forbidEarlyExit)
			row = descRow{ids: idsFoundInRow, card: len(idsFoundInRow)}
		case row.card <= need:
			row = descRow{ids: v.ToArray(), card: row.card}
		}
		if row.card == 0 {
			continue
		}

		w.matched += row.card
		w.rows = append(w.rows, row)
		keptIDs += row.card
		for len(w.rows) > 1 && keptIDs-w.rows[0].card >= need {
			keptIDs -= w.rows[0].card
			w.rows[0] = descRow{}
			w.rows = w.rows[1:]
		}
	}

	return w
}

// extractDocIDsFromBitmap extracts all the docIDs from the current row's
// bitmap that match the specified (pre-filtered) allow-list bitmap. If no
// allow-list is provided, an unfiltered sort is assumed and every bitmap entry
// is considered a match.
func (is *invertedSorter) extractDocIDsFromBitmap(
	ctx context.Context,
	limit int,
	ids helpers.AllowList,
	bm *sroar.Bitmap,
	card int,
	totalCountBefore int,
	forbidEarlyExit bool,
) (found []uint64, earlyExit bool) {
	found = make([]uint64, 0, card)
	it := bm.NewIterator()
	for i := 0; i < card; i++ {
		id := it.Next()
		if ids == nil || ids.Contains(id) {
			found = append(found, id)
			// a row is already in docID order, so the walk can exit early unless
			// it keeps the whole row that reaches the limit
			if !forbidEarlyExit && totalCountBefore+len(found) >= limit {
				earlyExit = true
				return found, earlyExit
			}
		}
	}

	earlyExit = false
	return found, earlyExit
}

func (is *invertedSorter) quantileKeysForDescSort(ctx context.Context, limit int,
	ids helpers.AllowList,
) ([][]byte, error) {
	zeroByte := [][]byte{{0x00}}

	totalCount := countObjects(is.store)
	if totalCount == 0 {
		// no objects, likely no disk segments yet, force a full index scan
		return zeroByte, nil
	}
	var matchRate float64
	if ids == nil {
		// no allow-list, so we assume all IDs match
		matchRate = 1.0
	} else {
		matchRate = float64(ids.Len()) / float64(totalCount)
	}

	estimatedRowsHit := max(1, int(float64(limit)/matchRate*2)) // safety factor of 20
	if estimatedRowsHit > totalCount {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf(" - estimated rows hit (%d) is greater than total count (%d), "+
				"force a full index scan", estimatedRowsHit, totalCount))
		// full scan, just return zero byte (effectively same as cursor.First())
		return zeroByte, nil
	}

	neededQuantiles := totalCount / estimatedRowsHit
	quantiles, err := is.reader.quantileKeys(neededQuantiles)
	if err != nil {
		return nil, err
	}
	if len(quantiles) == 0 {
		// no quantiles found, this can happen if there are no disk segments, but
		// there could still be memtables, force a full scan
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			"no quantiles found, force a full index scan")
		return zeroByte, nil
	}

	return append(zeroByte, quantiles...), nil
}

func (is *invertedSorter) annotateASC(
	ctx context.Context,
	rowsEvaluated *int,
	foundIDs *[]uint64,
	startTime time.Time,
) {
	helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
		fmt.Sprintf(" - evaluated %d rows, found %d ids in %s",
			*rowsEvaluated, len(*foundIDs), time.Since(startTime)))
}

func (is *invertedSorter) annotateDESC(
	ctx context.Context,
	qksLen int,
	startTime time.Time,
	rowsEvaluated, idCountBeforeCutoff, seeksRequired *int,
) func() {
	helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
		fmt.Sprintf(" - identified %d quantile keys for descending sort", qksLen))

	return func() {
		helpers.AnnotateSlowQueryLogAppend(ctx, "sort_query_planner",
			fmt.Sprintf(" - evaluated %d rows, found %d ids, "+
				"actual match ratio is %.2f, seeks required: %d (took %s)",
				*rowsEvaluated, *idCountBeforeCutoff, float64(*idCountBeforeCutoff)/float64(*rowsEvaluated),
				*seeksRequired, time.Since(startTime)))
	}
}
