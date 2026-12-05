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
	"os"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/errorcompounder"
	"github.com/weaviate/weaviate/entities/schema"
)

// StalePartialReindexSweep wipes on-disk runtime-reindex state for one
// (collection, property, indexType) tuple across the shards named at
// construction, or every local shard if none were.
//
// One value belongs to one goroutine and must not outlive the request or
// timeout window that built it: it caches directory listings across calls
// (see [dirNamesCache]).
//
// Caller MUST ensure no local reindex goroutine is touching the tuple —
// otherwise the cleanup races the worker's writes to the staged buckets.
type StalePartialReindexSweep func(ctx context.Context, collection, propName, indexType string) error

// NewStalePartialReindexSweep returns the CANCEL→retry counterpart to the
// DELETE path in updatePropertyBuckets.
//
// Call sites: the cancel handler (after DTM cancel and the local reindex
// goroutine exits) and submit-time pre-cleanup (covers a crash between those
// two steps).
//
// A missing local collection reports [ErrCleanupCollectionDropped], not a
// clean sweep.
func (db *DB) NewStalePartialReindexSweep(tenants []string) StalePartialReindexSweep {
	dirs := &dirNamesCache{}
	return func(ctx context.Context, collection, propName, indexType string) error {
		return db.cleanStalePartialReindexState(ctx, collection, propName, indexType, tenants, dirs)
	}
}

// cleanStalePartialReindexState is one sweep of
// [DB.NewStalePartialReindexSweep]. A nil cache reads the filesystem every
// time.
func (db *DB) cleanStalePartialReindexState(
	ctx context.Context,
	collection, propName, indexType string,
	tenants []string,
	dirs *dirNamesCache,
) error {
	idx := db.GetIndex(ctx, schema.ClassName(collection))
	if idx == nil {
		// Reported as dropped rather than clean; see the doc comment above.
		return fmt.Errorf("%w: no local index for collection %q",
			ErrCleanupCollectionDropped, collection)
	}
	return idx.cleanStalePartialReindexState(ctx, propName, indexType, tenants, dirs)
}

// ErrCleanupSweepTruncated marks a sweep that didn't get through every shard —
// timeout, a shutting-down/closing index, an unmappable index type, or a
// shard that left the map mid-walk. These shards are "unknown", not
// "failed" (often benign, e.g. a HOT→COLD tenant transition), but still
// unverified: a shard the run stopped partway through may be partly swept.
//
// Every caller logs it at Warn: unvisited shards are unverified rather than
// known bad, and a healthy node produces them from routine tenant churn.
var ErrCleanupSweepTruncated = errors.New("partial-reindex cleanup did not reach every shard")

// ErrCleanupCollectionDropped marks a sweep that found the collection not on
// this node (deleted, or never held here), possibly after sweeping some
// shards before a mid-walk delete. Whatever state remains is harmless, since
// with the class gone from the schema no later submit can short-circuit on it.
var ErrCleanupCollectionDropped = errors.New("partial-reindex cleanup skipped: the collection is not on this node")

// ErrCleanupShardFailed marks a sweep that reached a shard and could not
// sweep it. A delete landing mid-walk after a shard already failed carries
// both this and [ErrCleanupCollectionDropped].
//
// Exported so callers across the package boundary can classify it with
// errors.Is.
var ErrCleanupShardFailed = errors.New("partial-reindex cleanup could not sweep every shard it reached")

var errCleanupShardWithheld = errors.New("cleanup withheld")

var errCleanupNamespaceClosed = errors.New("cleanup stopped by the namespace state")

type cleanupWithheldError struct{ faults []MigrationRecordUnreadable }

func (e *cleanupWithheldError) Error() string {
	return fmt.Sprintf("%d migration record fault(s), first %q: %s",
		len(e.faults), e.faults[0].FileName, e.faults[0].Reason)
}

func (e *cleanupWithheldError) Is(target error) bool { return target == errCleanupShardWithheld }

// IsCleanupCollectionDropped reports whether the collection being gone is the
// whole of what a sweep error says. Unlike a bare errors.Is check, it returns
// false if a shard also failed before the delete landed.
func IsCleanupCollectionDropped(err error) bool {
	return errors.Is(err, ErrCleanupCollectionDropped) && !errors.Is(err, ErrCleanupShardFailed) &&
		!errors.Is(err, errCleanupShardWithheld)
}

// pinForSweep pins lazy while the collector runs, so an idle unload cannot tear
// it down mid-sweep. It pins under the create lock while mapped is still the map
// entry, so a reload the pin makes after an unload cannot leave an orphan; mapped
// is false once the entry changed. Index literals in tests carry no create locks.
func (i *Index) pinForSweep(name string, mapped ShardLike, lazy *LazyLoadShard) (*Shard, func(), bool, error) {
	if i.shardCreateLocks != nil {
		i.shardCreateLocks.RLock(name)
		defer i.shardCreateLocks.RUnlock(name)
		if i.shards.Load(name) != mapped {
			return nil, func() {}, false, nil
		}
	}
	shard, release, err := lazy.pinLoaded(context.Background(), loadOpts{noAccess: true})
	if err != nil {
		return nil, func() {}, false, err
	}
	return shard, release, true, nil
}

// truncatedByCancellation re-reports a shard error that a cancelled context
// caused as [ErrCleanupSweepTruncated], and returns nil for every other error.
// A run the context stopped confirms nothing about the shard it stopped on, so
// reporting that as a shard that failed would page an operator over a timeout.
// It stops the walk for the same reason the check at the top of the next
// shard's turn does — the context is gone either way. The two checks read
// different keys on purpose: that one asks whether the next shard may start,
// so it reads the clock; this one asks what stopped a shard, so it reads the
// error's cause — the clock would re-badge a shard that broke for a reason of
// its own as a timeout.
//
// The match is a sentinel test, not provenance: any chain reaching
// context.Canceled or context.DeadlineExceeded matches, an inner timeout's or
// a wrapped cause's (entities/errors.CanceledCause) included. That is sound
// here because the two steps this guards carry no context but the sweep's:
// the shard load's permit wait reports this context's cancellation, and the
// sidecar shutdown hands the context to the bucket's shutdown, whose
// compaction and flush waits both wrap it. Both are pinned, since a step that
// started swallowing the cause would silently turn every cancelled run back
// into a broken shard. A cancellation surfacing deeper, inside NewShard, is
// flattened to a string in [LazyLoadShard.loadIfCold] and reads as a shard failure —
// an Error-level false alarm on that arm, accepted over masking a real failure
// as a timeout.
func truncatedByCancellation(reported error) error {
	if !errors.Is(reported, context.Canceled) && !errors.Is(reported, context.DeadlineExceeded) {
		return nil
	}
	return fmt.Errorf("%w: the run's context ended before the sweep finished: %w", ErrCleanupSweepTruncated, reported)
}

// classifyIncompleteWalk tags a walk that did not reach every shard: a
// collection delete as [ErrCleanupCollectionDropped], anything else (shutdown,
// unvisited shards) as [ErrCleanupSweepTruncated]. Other errors pass through
// untouched.
func classifyIncompleteWalk(err error) error {
	switch {
	case errors.Is(err, errIndexDropped):
		return fmt.Errorf("%w: %w", ErrCleanupCollectionDropped, err)
	case errors.Is(err, errIndexShutdown), errors.Is(err, errIndexClosed),
		errors.Is(err, errShardsSkipped):
		return fmt.Errorf("%w: %w", ErrCleanupSweepTruncated, err)
	default:
		return err
	}
}

// cleanStalePartialReindexState iterates the local shards in scope, collecting
// per-shard errors (capped at [maxReportedErrors]) so the caller can decide
// whether to refuse the submit or proceed with a warning.
//
// A stuck shard does NOT stop iteration — that would wedge the tuple at
// every future submit — but context cancellation does, tagged
// [ErrCleanupSweepTruncated] so it isn't mistaken for a bounded set of
// shard failures. A closing index is truncated the same way; a deleted
// collection is [ErrCleanupCollectionDropped] instead, since what it leaves
// behind is harmless.
//
// An unloaded shard is only hydrated if its disk asks for it — state to
// remove, or a completed migration's leftovers only a load reclaims (see
// [LazyLoadShard.canSkipUnloadedSweep]). A walk that starts leaves exactly one
// summary line naming its outcome, at the level that outcome warrants (see
// [CleanupSweepSummary]).
func (i *Index) cleanStalePartialReindexState(
	ctx context.Context,
	propName, indexType string,
	tenants []string,
	dirs *dirNamesCache,
) error {
	// Refused before the walk, not per shard: per-shard refusal would
	// hydrate every unloaded tenant just to reject the same input.
	if _, ok := mainBucketForPropertyIndex(propName, indexType); !ok {
		return fmt.Errorf("%w: unknown indexType %q", ErrCleanupSweepTruncated, indexType)
	}
	shardErrs, withheldShards := errorcompounder.New(), errorcompounder.New()
	skippedShards := 0
	// One cache serves every sweep of a request, so only the delta belongs to
	// this one; its running total would re-report the first sweep's refusals.
	refusedBefore := dirs.refusedListings()
	unreadableBefore, _ := dirs.unreadableRecordSets()
	inScope := make(map[string]struct{}, len(tenants))
	for _, tenant := range tenants {
		inScope[tenant] = struct{}{}
	}
	// forEachShardStrict, not ForEachShard: a closing index must not read as a
	// sweep that reached every shard.
	walkErr := i.forEachShardStrict(inScope, func(name string, shardLike ShardLike) error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("%w: stopped before shard %q: %w", ErrCleanupSweepTruncated, name, ctxErr)
		}
		// Checked per shard, so a namespace suspended mid-walk stops the walk at the next shard.
		if err := i.requireNamespaceAllowsShardLoad(callerUserRequest); err != nil {
			return fmt.Errorf("%w: %w: %w", ErrCleanupSweepTruncated, errCleanupNamespaceClosed, err)
		}
		shard, ok := shardLike.(*Shard)
		if !ok {
			lazy, isLazy := asLazyLoadShard(shardLike)
			if !isLazy {
				// Unreachable in production (only two implementations exist).
				shardErrs.Add(fmt.Errorf(
					"shard %q: partial-reindex cleanup cannot sweep a %T", name, shardLike))
				return nil
			}
			// Unloaded and nothing on disk to sweep or reclaim: skip rather
			// than hydrate.
			if lazy.canSkipUnloadedSweep(propName, indexType, dirs) {
				skippedShards++
				return nil
			}
			unwrapped, _, unwrapErr := lazy.loadIfCold(ctx)
			if unwrapErr != nil {
				reported := fmt.Errorf(
					"shard %q: unwrap for partial-reindex cleanup: %w", name, unwrapErr)
				if truncated := truncatedByCancellation(reported); truncated != nil {
					return truncated
				}
				shardErrs.Add(reported)
				return nil
			}
			shard = unwrapped
			if i.Config.ShardUnloader != nil {
				pinned, release, mapped, pinErr := i.pinForSweep(name, shardLike, lazy)
				if pinErr != nil {
					shardErrs.Add(fmt.Errorf("shard %q: pin for partial-reindex cleanup: %w", name, pinErr))
					return nil
				}
				if !mapped {
					skippedShards++
					return nil
				}
				defer release()
				shard = pinned
			}
		}
		if err := shard.CleanStalePartialReindexState(ctx, propName, indexType, dirs); err != nil {
			reported := fmt.Errorf("shard %q: %w", name, err)
			if truncated := truncatedByCancellation(reported); truncated != nil {
				return truncated
			}
			if errors.Is(err, errCleanupShardWithheld) {
				withheldShards.Add(reported)
				return nil
			}
			shardErrs.Add(reported)
		}
		return nil
	})
	var failedShards error
	if reported := shardErrs.ToErrorLimited(maxReportedErrors); reported != nil {
		failedShards = fmt.Errorf("%w: %w", ErrCleanupShardFailed, reported)
	}
	sweepErr := errors.Join(failedShards, withheldShards.ToErrorLimited(maxReportedErrors),
		classifyIncompleteWalk(walkErr))

	outcome, _ := ClassifyCleanupSweep(sweepErr)
	msg, level := CleanupSweepSummary(sweepPhaseIndexCleanup, outcome)
	uncachedListings := dirs.refusedListings() - refusedBefore
	if uncachedListings > 0 {
		// logrus orders its levels descending, so this only ever raises severity:
		// a bound the cache silently hit has no other signal.
		level = min(level, logrus.WarnLevel)
	}
	fields := map[string]any{
		"property":          propName,
		"index_type":        indexType,
		"operation":         "CleanStalePartialReindexState",
		"skipped_shards":    skippedShards,
		"uncached_listings": uncachedListings,
	}
	if unreadable, reasons := dirs.unreadableRecordSets(); unreadable > unreadableBefore {
		level = min(level, logrus.WarnLevel)
		fields["unreadable_record_sets"] = unreadable
		fields["unreadable_record_set_reasons"] = reasons
	}
	i.logger.WithFields(fields).Log(level, msg)
	return sweepErr
}

// Fails open on an unreadable record set or listing; some unreadable records read as
// clean, since the sweep keeps every sidecar anyway. finalizable is false when stale is.
func hasStalePartialReindexState(
	lsmPath, propName, indexType string, dirs *dirNamesCache, logger logrus.FieldLogger,
) (stale, finalizable bool) {
	mainBucketName, ok := mainBucketForPropertyIndex(propName, indexType)
	if !ok {
		return true, false
	}

	names, err := dirs.listSidecarCandidates(lsmPath)
	if err != nil {
		return !os.IsNotExist(err), false
	}
	committed := dirs.committedMigrations(lsmPath, logger)
	switch {
	case committed.recordSetUnreadable:
		return true, false
	case committed.withholdEverything:
		return false, false
	}
	// Sidecar bucket dirs, minus the ones backing a completed-but-deferred
	// migration — those are live state the sweep must preserve.
	for _, name := range names {
		if !isSidecarDirOf(name, mainBucketName) {
			continue
		}
		if !committed.preservesBucket(name) {
			return true, false
		}
		finalizable = finalizable || committed.bucketNeedsLoad(name)
	}
	return false, finalizable
}

// maxCachedDirNames bounds what one [dirNamesCache] holds, so a node with tens
// of thousands of tenants doesn't keep every listing alive for a whole
// cleanup. Each listing costs 1 plus 1 per name kept; a listing that would
// overflow the bound is not admitted, and the sweeps that ask for it read the
// filesystem instead.
const maxCachedDirNames = 100_000

// dirNamesCache remembers directory listings and each unloaded shard's
// parsed record set across a run of sweeps over the same shards, so each is
// read once. A nil cache reads the filesystem every time; the zero value
// caches. Not safe for concurrent use.
//
// Staleness cuts both ways: a name removed since caching costs an extra
// hydration, and a name added since caching makes the gate skip a shard that
// has since acquired the very state the sweep exists to remove. Both are
// bounded by the cache's lifetime (one HTTP request) and caught by the next
// submit's fresh sweep.
type dirNamesCache struct {
	listings map[dirNamesKey]dirNamesListing
	// cost is what the listings are charged against [maxCachedDirNames].
	cost int
	// refused counts the listings the bound kept out, which the sweep reports
	// so a cache that stopped caching is visible.
	refused           int
	committed         map[string]migrationPreservedState
	unreadableRecords map[string]struct{}
	unreadableErrs    errorcompounder.ErrorCompounder
}

// Records of several units leave the set unreadable without failing Load. A
// path is charged once, so a shard reads as one fault whichever path reads it.
func (c *dirNamesCache) chargeUnreadableRecordSet(lsmPath string,
	faults []MigrationRecordUnreadable, recordSetErr error,
) {
	if c == nil {
		return
	}
	if _, charged := c.unreadableRecords[lsmPath]; charged {
		return
	}
	if recordSetErr == nil {
		i := slices.IndexFunc(faults, func(fault MigrationRecordUnreadable) bool {
			return fault.Scope == MigrationRecordFaultStore
		})
		if i < 0 {
			return
		}
		recordSetErr = errors.New(faults[i].Reason)
	}
	if c.unreadableRecords == nil {
		c.unreadableRecords = map[string]struct{}{}
		c.unreadableErrs = errorcompounder.New()
	}
	c.unreadableRecords[lsmPath] = struct{}{}
	c.unreadableErrs.AddWrapf(recordSetErr, "%s", lsmPath)
}

func (c *dirNamesCache) unreadableRecordSets() (int, error) {
	if c == nil || len(c.unreadableRecords) == 0 {
		return 0, nil
	}
	return len(c.unreadableRecords), c.unreadableErrs.ToErrorLimited(maxReportedErrors)
}

func (c *dirNamesCache) committedMigrations(lsmPath string,
	logger logrus.FieldLogger,
) migrationPreservedState {
	if c == nil {
		state, _ := migrationPreservedStateAt(lsmPath, logger)
		return state
	}
	if state, ok := c.committed[lsmPath]; ok {
		return state
	}
	records, faults, recordSetErr := migrationRecordsAt(lsmPath, logger)
	state := migrationPreservedStateFromRecords(records, faults)
	c.chargeUnreadableRecordSet(lsmPath, faults, recordSetErr)
	if c.committed == nil {
		c.committed = map[string]migrationPreservedState{}
	}
	c.committed[lsmPath] = state
	return state
}

// refusedListings reports how many listings [maxCachedDirNames] kept out. A nil
// cache refuses nothing because it admits nothing.
func (c *dirNamesCache) refusedListings() int {
	if c == nil {
		return 0
	}
	return c.refused
}

// dirNamesKey identifies one cached answer.
type dirNamesKey struct {
	path   string
	filter string
}

type dirNamesListing struct {
	names []string
	err   error
}

// listSidecarCandidates names the directories under a shard's LSM path that
// could be a sidecar of some bucket ("<mainBucket>__<suffix>"). This filter
// holds for every (property, index type) asked about the same path.
func (c *dirNamesCache) listSidecarCandidates(lsmPath string) ([]string, error) {
	return c.listMatching(dirNamesKey{path: lsmPath, filter: "sidecar"}, func(name string) bool {
		return strings.Contains(name, "__")
	})
}

func (c *dirNamesCache) listMatching(key dirNamesKey, keep func(string) bool) ([]string, error) {
	if c == nil {
		return listDirNames(key.path, keep)
	}
	if listing, ok := c.listings[key]; ok {
		return listing.names, listing.err
	}
	names, err := listDirNames(key.path, keep)
	if c.cost+len(names)+1 > maxCachedDirNames {
		c.refused++
		return names, err
	}
	if c.listings == nil {
		c.listings = map[dirNamesKey]dirNamesListing{}
	}
	// Cloned, not clipped: clipping only shrinks the header, so the full
	// backing array from listDirNames would otherwise stay alive for the
	// rest of the run, even for an empty filtered listing.
	c.listings[key] = dirNamesListing{names: slices.Clone(names), err: err}
	c.cost += len(names) + 1
	return names, err
}

// listDirNames names the directories directly under path that keep accepts
// (nil accepts all).
func listDirNames(path string, keep func(string) bool) ([]string, error) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if keep != nil && !keep(entry.Name()) {
			continue
		}
		names = append(names, entry.Name())
	}
	return names, nil
}
