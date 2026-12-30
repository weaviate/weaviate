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

package inverted

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	entsInverted "github.com/weaviate/weaviate/entities/inverted"

	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
)

type propValuePair struct {
	prop     string
	operator filters.Operator

	// set for all values that can be served by an inverted index, i.e. anything
	// that's not a geoRange
	value []byte

	// only set if operator=OperatorWithinGeoRange, as that cannot be served by a
	// byte value from an inverted index
	valueGeoRange      *filters.GeoRange
	children           []*propValuePair
	hasFilterableIndex bool
	hasSearchableIndex bool
	hasRangeableIndex  bool
	nested             nestedInfo
	Class              *models.Class // The schema

	// containsKeys holds pre-encoded on-disk keys for a flat, single-property
	// Contains(Any|All|None) filter. When it holds any, resolveDocIDs routes to
	// fetchContainsBatch instead of the children-based dispatch below.
	//
	// The key count is what routes — an empty list and an unset field look the
	// same — and newBatchedContainsPair guarantees a batched leaf never holds
	// zero keys, so the two states can't be confused.
	containsKeys entsInverted.SortedKeys
}

func newPropValuePair(class *models.Class) (*propValuePair, error) {
	if class == nil {
		return nil, errors.Errorf("class must not be nil")
	}
	return &propValuePair{Class: class}, nil
}

func (pv *propValuePair) resolveDocIDs(ctx context.Context, s *Searcher, limit int) (*docBitmap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if pv.containsKeys.Len() > 0 {
		dbm, err := pv.fetchContainsBatch(ctx, s)
		if err != nil {
			s.logContainsFault(pv.prop, err)
		}
		return dbm, err
	}

	// Correlated nested AND created during extraction: all children target the
	// same root property (stored in pv.prop) and require same-element semantics.
	if pv.nested.isWithinRootSubtree {
		return pv.resolveNestedSubtree(ctx, s)
	}

	// Nested ContainsNone is a first-class operator (first-class-operator approach) with the
	// scalar-array path on pv.nested.relPath. Dispatch BEFORE the isNested
	// check because the ContainsNone wrapper itself is not a leaf — its
	// children are the per-value pvps.
	if pv.operator == filters.ContainsNone && pv.nested.relPath != "" {
		return pv.fetchNestedContainsNone(ctx, s)
	}

	// All nested-specific dispatch: IsNull, value filters, and correlated AND
	// are all routed here so nested logic stays out of the flat fetch path.
	if pv.nested.isNested {
		switch {
		case pv.operator == filters.OperatorIsNull:
			return pv.fetchNestedIsNull(ctx, s)
		case pv.operator.OnValue():
			return pv.fetchNestedDocIDs(ctx, s)
		}
	}

	if pv.operator.OnValue() {
		return pv.fetchDocIDs(ctx, s, limit)
	}

	ln := len(pv.children)
	switch pv.operator {
	case filters.OperatorAnd, filters.OperatorOr:
		switch ln {
		case 0:
			return nil, fmt.Errorf("no children for operator %q", pv.operator.Name())
		case 1:
			return pv.children[0].resolveDocIDs(ctx, s, limit)
		default:
			return pv.resolveDocIDsAndOr(ctx, s)
		}

	case filters.OperatorNot:
		switch ln {
		case 0:
			return nil, fmt.Errorf("no children for operator %q", pv.operator.Name())
		case 1:
			return pv.resolveDocIDsNot(ctx, s)
		default:
			return nil, fmt.Errorf("too many children for operator %q. Expected 1, given %d", pv.operator.Name(), ln)
		}

	default:
		return nil, fmt.Errorf("unsupported operator: %s", pv.operator.Name())
	}
}

func (pv *propValuePair) resolveDocIDsAndOr(ctx context.Context, s *Searcher) (*docBitmap, error) {
	// Explicitly set the limit to 0 (=unlimited) as this is a nested filter,
	// otherwise we run into situations where each subfilter on their own
	// runs into the limit, possibly yielding in "less than limit" results
	// after merging.
	limit := 0

	maxN := 32                           // number of children to be fetched before merging them
	dbmCh := make(chan *docBitmap, maxN) // subresults to merge
	closeDbmCh := sync.OnceFunc(func() { close(dbmCh) })
	// a child panic escaping with recovery disabled must still end the merge
	defer closeDbmCh()
	var err error

	// merge runs alongside child resolution, which already splits the budget
	// across children: deliberate mild overshoot (mirrors roaringsetrange/reader.go).
	mergeConc := concurrency.BudgetFromCtxCapped(ctx, concurrency.SROAR_MERGE)
	waitMerge := startMerge(maxN, pv.operator, dbmCh, mergeConc, s.logger)

	outerConcurrencyLimit := concurrency.BudgetFromCtx(ctx, concurrency.GOMAXPROCS)
	if outerConcurrencyLimit <= 1 {
		// resolve docIDs sequentially in main goroutine; a panic fails the
		// filter like it does on the parallel path
		err = enterrors.RunRecovered(s.logger, func() error {
			for i, child := range pv.children {
				dbm, err := child.resolveDocIDs(ctx, s, limit)
				if err != nil {
					return errors.Wrapf(err, "nested child %d", i)
				}
				dbmCh <- dbm
			}
			return nil
		})
	} else {
		// resolve docIDs in parallel using goroutines
		concurrencyReductionFactor := min(len(pv.children), outerConcurrencyLimit)

		// collect all errors from goroutines (not only 1st one)
		ec := errorcompounder.NewSafe()
		// use error group's context to skip remaining children after 1st error
		eg, gctx := enterrors.NewErrorGroupWithContextWrapper(s.logger, ctx)
		eg.SetLimit(outerConcurrencyLimit - 1)

		for i, child := range pv.children {
			i, child := i, child
			eg.Go(func() error {
				if err := gctx.Err(); err != nil {
					// some child failed, skip processing
					return nil
				}

				ctx := concurrency.ContextWithFractionalBudget(ctx, concurrencyReductionFactor, concurrency.GOMAXPROCS)
				dbm, err := child.resolveDocIDs(ctx, s, limit)
				if err != nil {
					err = errors.Wrapf(err, "nested child %d", i)
					ec.Add(err)
					return err
				}
				dbmCh <- dbm
				return nil
			})
			// some child failed, skip remaining children
			if gctx.Err() != nil {
				break
			}
		}
		errWait := eg.Wait()
		err = ec.ToError()
		if err == nil {
			// if parent context gets expired/cancelled groupcontext might prevent execution of any goroutine,
			// making error compounder empty. in that case take potencial error (context related) from wait
			err = errWait
		}
	}

	closeDbmCh()
	result, err := waitMerge(err)
	if err != nil {
		return nil, fmt.Errorf("nested AND/OR query: %w", err)
	}
	return result, nil
}

func (pv *propValuePair) resolveDocIDsNot(ctx context.Context, s *Searcher) (*docBitmap, error) {
	// Explicitly set the limit to 0 (=unlimited) as this is a nested filter,
	// otherwise we run into situations where each subfilter on their own
	// runs into the limit, possibly yielding in "less than limit" results
	// after merging.
	limit := 0

	dbm, err := pv.children[0].resolveDocIDs(ctx, s, limit)
	if err != nil {
		return nil, fmt.Errorf("nested NOT query: %w", err)
	}

	dbm.isDenyList = !dbm.isDenyList // invert allow/deny list
	return dbm, nil
}

// startMerge merges the docBitmaps sent on dbmCh in a goroutine until dbmCh is
// closed. wait returns the merged bitmap, or fails with resolveErr, else with a
// merge panic. wait releases a merged bitmap that resolveErr discards.
func startMerge(maxN int, operator filters.Operator, dbmCh <-chan *docBitmap, maxConc int,
	logger logrus.FieldLogger,
) (wait func(resolveErr error) (*docBitmap, error)) {
	var result *docBitmap
	errCh := enterrors.GoWrapperWithErrorCh(func() {
		result = processDocIDs(maxN, operator, dbmCh, maxConc)
	}, logger)

	return func(resolveErr error) (*docBitmap, error) {
		mergeErr := <-errCh
		switch {
		case resolveErr != nil:
			if mergeErr == nil {
				result.release()
			}
			return nil, resolveErr
		case mergeErr != nil:
			return nil, mergeErr
		default:
			return result, nil
		}
	}
}

// processDocIDs merges docBitmaps received from dbmCh, in batches of size [maxN].
func processDocIDs(maxN int, operator filters.Operator, dbmCh <-chan *docBitmap, maxConc int) *docBitmap {
	dbms := make([]*docBitmap, 0, maxN)
	// releases what a merge panic left outside the merge, and keeps receiving so
	// senders never block on a full dbmCh
	defer func() {
		for _, dbm := range dbms {
			if dbm != nil {
				dbm.release()
			}
		}
		for dbm := range dbmCh {
			dbm.release()
		}
	}()

	for dbm := range dbmCh {
		dbms = append(dbms, dbm)
		// merge if [maxN] children is received
		if len(dbms) == maxN {
			dbms = mergeDocIDs(operator, dbms, maxConc)
		}
	}
	// merge remaining children
	if dbms = mergeDocIDs(operator, dbms, maxConc); len(dbms) > 0 {
		result := dbms[0]
		dbms = nil // handed to the caller
		return result
	}
	empty := newDocBitmap()
	return &empty
}

// mergeBitmapsAndOrWithDenyList returns one of a and b holding the result and
// releases the other. After a panic the caller must release neither: sroar
// workers may still be using both.
func mergeBitmapsAndOrWithDenyList(a, b *docBitmap, operator filters.Operator, maxConc int) *docBitmap {
	//	- both A and B are denylists
	//	  !A  or !B -> !(A and B) -> denylist A.And(B)
	//	  !A and !B -> !(A  or B) -> denylist A.Or(B)
	//
	//	- one of A and B is a denylist, the other an allowlist
	//	  !A and B ->   B and !A  -> allowlist B.AndNot(A)
	//	  !A  or B -> !(A and !B) ->  denylist A.AndNot(B)
	//
	//	  (done by swapping A and B in the code below to avoid code duplication)
	//	  A and !B -> allowlist A.AndNot(B): (same as !B and A)
	//	  A  or !B -> !B or A -> !(B and !A) -> denylist B.AndNot(A): (same as !A or B)
	//
	//	- base case: both A and B are allowlists
	//	  A or B -> allowlist A.Or(B)
	//	  A and B -> allowlist A.And(B)
	//
	//	- for completeness, here are the remaining combinations, used as part of the Not and NotEqual operators:
	//	  A -> allowlist A
	//	  !A -> denylist A
	//	  !!A -> allowlist A

	// swapForEfficiency puts the larger bitmap in `a` for Or (fewer union ops),
	// or the smaller bitmap in `a` for And (fewer intersection ops).
	swapForEfficiency := func(op filters.Operator) {
		if (op == filters.OperatorOr && a.docIDs.NumContainers() < b.docIDs.NumContainers()) ||
			(op == filters.OperatorAnd && a.docIDs.NumContainers() > b.docIDs.NumContainers()) {
			a, b = b, a
		}
	}

	switch {
	case a.IsDenyList() && b.IsDenyList():
		// Both denylists — apply De Morgan: invert the operation.
		// !A and !B -> !(A or B)  -> denylist A.Or(B)
		// !A  or !B -> !(A and B) -> denylist A.And(B)
		if operator == filters.OperatorAnd {
			swapForEfficiency(filters.OperatorOr)
			a.docIDs.OrConc(b.docIDs, maxConc)
		} else {
			swapForEfficiency(filters.OperatorAnd)
			a.docIDs.AndConc(b.docIDs, maxConc)
		}

	case a.IsDenyList() || b.IsDenyList():
		// Mixed: one denylist, one allowlist.
		// Normalise so that a=denylist, b=allowlist.
		if b.IsDenyList() {
			a, b = b, a
		}
		// !A and B -> allowlist B.AndNot(A)
		// !A  or B -> denylist  A.AndNot(B)
		if operator == filters.OperatorAnd {
			b.docIDs.AndNotConc(a.docIDs, maxConc)
			a, b = b, a // a=result(allowlist), b=old denylist(released below)
		} else {
			a.docIDs.AndNotConc(b.docIDs, maxConc)
		}

	default:
		// Both allowlists.
		swapForEfficiency(operator)
		if operator == filters.OperatorAnd {
			a.docIDs.AndConc(b.docIDs, maxConc)
		} else {
			a.docIDs.OrConc(b.docIDs, maxConc)
		}
	}
	if b != nil {
		b.release()
	}
	return a
}

// mergeDocIDs merges provided docBitmaps using given operator.
// It mutates given docBitmaps slice, by changing its length to 1 and putting
// merge result as first element.
// If slice of size 0 or 1 is provided, it is returned without any change.
// Merge is performed starting from bitmap with most containers for OR operator
// or starting from bitmap with least containers for AND operator.
func mergeDocIDs(operator filters.Operator, dbms []*docBitmap, maxConc int) []*docBitmap {
	if len(dbms) <= 1 {
		return dbms
	}

	for i := 0; i < len(dbms)-1; i++ {
		a, b := dbms[0], dbms[i+1]
		// TODO aliszka:sroar_panic_wait drop once sroar waits for its workers on a panic
		dbms[0], dbms[i+1] = nil, nil // a panicking merge leaves both to the GC
		dbms[0] = mergeBitmapsAndOrWithDenyList(a, b, operator, maxConc)
	}

	return dbms[:1]
}

// fetchDocIDs resolves a value filter on a flat (non-nested) property.
func (pv *propValuePair) fetchDocIDs(ctx context.Context, s *Searcher, limit int) (*docBitmap, error) {
	return pv.readFromBucket(ctx, s, limit)
}

// fetchContainsBatch resolves a batched Contains(Any|All|None) filter whose keys
// were already encoded into pv.containsKeys, folding every key's bitmap
// through docBitmapContainsBatch under a single consistent view.
//
// The annotation's window starts before the reader is opened, so a filter that
// stalls waiting out an in-flight flush shows that time rather than hiding it.
func (pv *propValuePair) fetchContainsBatch(ctx context.Context, s *Searcher) (_ *docBitmap, err error) {
	// Both hold on the pair, not the store, so they answer before it is opened:
	// keys are attached only on a Contains operator, and dedup can shrink a
	// batch but not empty it. Either here is a pair assembled wrong.
	if !pv.operator.IsContains() {
		return nil, fmt.Errorf("%w: pre-encoded contains keys with non-contains operator %q",
			entsInverted.ErrInternal, pv.operator.Name())
	}
	if pv.containsKeys.Len() == 0 {
		return nil, fmt.Errorf(
			"%w: contains filter on prop %q carries no keys, before the bucket was opened",
			entsInverted.ErrInternal, pv.prop)
	}

	bucketName := pv.getBucketName()
	b := s.store.Bucket(bucketName)
	if b == nil {
		return nil, errors.Errorf("bucket for prop %s not found - is it indexed?", pv.prop)
	}

	before := time.Now()
	var dbm docBitmap

	// The roaring set view pins the key/doc column's state with the memtables, so
	// the column and the fold below answer as of the same moment.
	view := b.GetConsistentRoaringSetView()
	defer view.ReleaseView()

	// Narrowed once, so the column's reader and every fold worker's reader see
	// the same memtables.
	nv := view.WithoutEmptyActiveMemtable()
	// Zero until the fold runs: a zero source holds no readers, which the
	// annotation below reads as a fold that never ran.
	var source roaringSetBatchReaderSource
	// Zero until the fold has planned, so a filter rejected before then is timed
	// without inventing a strategy it never chose.
	var plan containsFoldPlan
	// Nil until the column path opens one, so a filter rejected before then is
	// timed without inventing counts for work that never happened.
	var colReader *lsmkv.RoaringSetKeyDocColumnReader
	// servedBy names the read that answered, without which the counts below say little.
	servedBy := "none"
	// Deferred so a filter that fails partway is timed and reports what it did
	// before it stopped.
	defer helpers.AnnotateSlowQueryLogSlowest(ctx, docBitmapSlowLogKey, before, func() map[string]any {
		fields := map[string]any{
			"prop":     pv.prop,
			"operator": pv.operator.Name(),
			"count":    dbm.count(),
			"failed":   err != nil,
			"strategy": b.Strategy(),
			// Distinct keys, not filter values: dedup means a boolean
			// filter reports at most two regardless of value count.
			"batched_keys": pv.containsKeys.Len(),
			"served_by":    servedBy,
		}
		// A planned fold always takes at least one worker, so this reports
		// the plan whenever there is one — a fold that failed to open a
		// reader included.
		if plan.workers > 0 {
			fields["fold_workers"] = plan.workers
			fields["fold_strategy"] = plan.strategy.String()
		}
		// The stats come from whichever read ran, which served_by names. The fold
		// reports once it opened a reader, the column only once it filled a window.
		st, ok := source.stats()
		if !ok && colReader != nil {
			if colSt := colReader.Stats(); colSt.Fills > 0 {
				st, ok = colSt, true
			}
		}
		if ok {
			fields["window_fills"] = st.Fills
			fields["window_narrowed_fills"] = st.NarrowedFills
			fields["batch_keys_served"] = st.KeysServed
			fields["window_bytes_peak"] = st.BytesPeak
			fields["window_bytes_copied"] = st.BytesCopied
			fields["memtable_reads"] = st.MemtableReads
			// Without this the read count cannot be normalized: reads per
			// fill run from one to one per memtable, so a ratio of 1.0
			// cannot be told from two memtables whose every fill skipped
			// one.
			fields["memtables"] = st.Memtables
		}
		return fields
	})

	// A property with a key/doc column answers ContainsAny, and ContainsNone as a
	// deny list, from it; without one the fold below returns the same documents.
	if servedByKeyDocColumn(pv.operator) && !nv.KeyDocColumnState.Empty() {
		colReader, err = nv.NewRoaringSetKeyDocColumnReader(pv.containsKeys)
		if err != nil {
			return nil, err
		}
		// Set before the read: a failed read's window counts belong to this path.
		servedBy = "key_doc_column"
		dbm, err = s.docBitmapContainsColumn(ctx, colReader,
			pv.operator == filters.ContainsNone)
		if err != nil {
			return nil, err
		}
		return &dbm, nil
	}
	servedBy = "fold"
	source = roaringSetBatchReaderSource{view: nv.NarrowedConsistentView}

	dbm, plan, err = s.docBitmapContainsBatch(ctx, &source, pv)
	if err != nil {
		return nil, err
	}
	return &dbm, nil
}

// readFromBucket is the shared low-level implementation for all fetch methods.
func (pv *propValuePair) readFromBucket(ctx context.Context, s *Searcher, limit int) (*docBitmap, error) {
	// TODO text_rbm_inverted_index find better way check whether prop len
	if strings.HasSuffix(pv.prop, filters.InternalPropertyLength) &&
		!pv.Class.InvertedIndexConfig.IndexPropertyLength {
		return nil, errors.Errorf("Property length must be indexed to be filterable! add `IndexPropertyLength: true` to the invertedIndexConfig in %v.  Geo-coordinates, phone numbers and data blobs are not supported by property length.", pv.Class.Class)
	}

	if pv.operator == filters.OperatorIsNull && !pv.Class.InvertedIndexConfig.IndexNullState {
		return nil, errors.Errorf("Nullstate must be indexed to be filterable! Add `indexNullState: true` to the invertedIndexConfig")
	}

	if (pv.prop == filters.InternalPropCreationTimeUnix ||
		pv.prop == filters.InternalPropLastUpdateTimeUnix) &&
		!pv.Class.InvertedIndexConfig.IndexTimestamps {
		return nil, errors.Errorf("Timestamps must be indexed to be filterable! Add `IndexTimestamps: true` to the InvertedIndexConfig in %v", pv.Class.Class)
	}

	bucketName := pv.getBucketName()
	if bucketName == "" {
		return nil, errors.Errorf("bucket for prop %s not found - is it indexed?", pv.prop)
	}

	b := s.store.Bucket(bucketName)

	// TODO:  I think we can delete this check entirely.  The bucket will never be nill, and routines should now check if their particular feature is active in the schema.  However, not all those routines have checks yet.
	if b == nil && pv.operator != filters.OperatorWithinGeoRange {
		// a nil bucket is ok for a WithinGeoRange filter, as this query is not
		// served by the inverted index, but propagated to a secondary index in
		// .docPointers()
		return nil, errors.Errorf("bucket for prop %s not found - is it indexed?", pv.prop)
	}

	dbm, err := s.docBitmap(ctx, b, limit, pv)
	if err != nil {
		return nil, err
	}
	return &dbm, nil
}

func (pv *propValuePair) getBucketName() string {
	if pv.nested.isNested {
		if pv.hasFilterableIndex {
			return helpers.BucketNestedFromPropNameLSM(pv.prop)
		}
		return ""
	}

	if pv.hasRangeableIndex {
		switch pv.operator {
		// decide whether handle equal/not_equal with rangeable index
		case filters.OperatorGreaterThan,
			filters.OperatorGreaterThanEqual,
			filters.OperatorLessThan,
			filters.OperatorLessThanEqual:
			return helpers.BucketRangeableFromPropNameLSM(pv.prop)
		default:
		}
	}
	if pv.hasFilterableIndex {
		return helpers.BucketFromPropNameLSM(pv.prop)
	}
	// fallback equal/not_equal to rangeable
	if pv.hasRangeableIndex {
		switch pv.operator {
		case filters.OperatorEqual,
			filters.OperatorNotEqual:
			return helpers.BucketRangeableFromPropNameLSM(pv.prop)
		default:
		}
	}
	if pv.hasSearchableIndex {
		return helpers.BucketSearchableFromPropNameLSM(pv.prop)
	}
	return ""
}
