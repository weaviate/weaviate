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

package postingedge

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/entities/storobj"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
	"github.com/weaviate/weaviate/usecases/memwatch"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

// Persistent is the index as a shard runs it: the index that grows on disk
// (grow.go) behind the interface a shard drives every vector index through,
// with what a shard asks for and the experiments never had. It starts empty,
// takes vectors under doc ids that have no bound, deletes, is searched while
// it is written to, and comes back as it was when it is closed and opened
// again.
//
// An empty index cannot be the index that grows: its codes need the mean of
// the vectors, and its first postings and their edges a batch to be built
// from. So the first vectors are kept aside, in a bucket of their own, and
// searched exactly. Once there are BaseSize of them they are built into the
// base in batch, the build the experiments grew every index from, and from
// then on every vector goes in by the incremental path: the search for its
// edges, which only reads (growIndex.plan), and then its writes, in order
// (growIndex.apply).
//
// A deleted vector is marked and nothing else: it keeps its place in its
// posting and goes on routing, and no search returns it (growIndex.remove).
// Nothing takes it out, so the space and the work of a deleted vector stay.
//
// The first build, the search of an insert for its edges, a split: all of it
// runs inside the insert that needs it. One thing runs in the background, in
// a goroutine of the index (persistent_maintenance.go): the exact vectors are
// written again in the order of their postings every time the index doubles.
//
// The base is written with the edges of a posting in one row next to its
// members (v5.3) and the exact vectors by slot. An index that was written
// before, with a value per list of edges and the vectors at their doc ids,
// opens as what it is and stays so.
//
// What it does not do says so with an error: a filtered search, a search by
// distance. Multi-vectors and distances other than cosine are
// refused before an index exists, where a class is parsed.
type Persistent struct {
	cfg      PersistentConfig
	logger   logrus.FieldLogger
	provider distancer.Provider
	// dir holds the files of the index, and buildDir those of the batch
	// build of the base while it runs.
	dir, buildDir string
	store         *lsmkv.Store
	// staging holds the vectors that came before the base was built: doc id
	// -> the vector as the index stores it.
	staging *lsmkv.Bucket

	dims atomic.Int32

	// writeMu lets one writer in at a time: an insert, a delete, a flush, a
	// change of config, the teardown. An insert is its search and then its
	// writes, so nothing changes between the two. The workers of the healing
	// do not take it: they apply their blocks next to each other, holding
	// healWrites for reading.
	writeMu sync.Mutex
	// healWrites keeps the applies of the blocks of the healing, which hold it
	// for reading, from every other writer, which holds it for writing with
	// writeMu (lockWrites), but for the applier of a batch of inserts: the
	// writes of its plans hold the index for writing, which keeps the applies
	// out, and what it does with the index let go changes nothing an apply
	// reads or writes but in its passes in line, which take it
	// (Persistent.applyBatch).
	healWrites sync.RWMutex
	// mu guards what a search reads. The searches hold it for reading, and
	// so does the search of an insert. Whatever changes what they read holds
	// it for writing: the writes of an insert, a delete, the build of the
	// base, the teardown.
	mu sync.RWMutex
	uc ent.UserConfig
	// blocksFollowClass tells that the blocks of the healing are as large as
	// the class says (constructionPostings), and change when it does: the
	// healing of a shard, and that of any config that leaves the size of the
	// blocks of the votes to its default. constructionPostings is what the
	// class says now, for the healing the index opens with; a change of the
	// class sets it, and that of the healing open (growHeal.blockPostings).
	// It does not change after Open.
	blocksFollowClass    bool
	constructionPostings atomic.Int32
	// noCodes tells that the index keeps no code in memory (rq.cacheMode
	// "none"): its postings carry their halo, which its searches read. It is
	// what the index was opened with, and does not change.
	noCodes bool
	// g is the index once its base is built, nil before.
	g *growIndex
	// staged has the doc ids of the vectors kept aside: every vector the
	// index holds while it has no base, and afterwards those that came while
	// the base was built, until the index takes them (persistent_base.go).
	staged map[uint64]struct{}
	// baseMu is held by whoever builds the base, for as long as it builds.
	// building tells that a base is being built, gone has the doc ids that
	// were deleted since it started, which it may hold, and buildFailed how
	// many vectors were kept aside when a build last failed. But for
	// baseMu, mu guards them.
	baseMu      sync.Mutex
	building    bool
	gone        map[uint64]struct{}
	buildFailed int
	// aside lists the doc ids that are still aside once the index has its
	// base, lowest first, for whoever has the index take them, who holds
	// writeMu.
	aside []uint64
	// dirty tells that something changed since the last flush.
	dirty  bool
	closed bool
	// failed is the error of a write that stopped halfway. What it left in
	// the store is not known to be an index, so nothing reads it or adds to
	// it after that.
	failed error

	// What runs in the background (persistent_maintenance.go): wake tells it
	// to look for work, stopMaintenance ends it and waits for it.
	wake            chan struct{}
	stopMaintenance func()
	// passMu lets one pass over the vectors run at a time, whoever calls it:
	// two would write the files of the same generation. It is taken before
	// the two locks above.
	passMu sync.Mutex
	// farMu lets one caller at a time take the steps of the pass that makes
	// the list of far vectors again (rebuildFar). It is taken before the two
	// locks above.
	farMu sync.Mutex
	// layouts counts the passes over the vectors that ended, for whoever
	// waits for one, and layoutNotBefore is how many vectors the file must
	// hold before a pass is tried again after one that failed.
	layouts         atomic.Int64
	layoutNotBefore atomic.Int64
	// cleans counts the passes over the deleted vectors that ended, and
	// refreshes those that built edges again.
	cleans    atomic.Int64
	refreshes atomic.Int64
	// refreshing is the refresh of the edges that is on, and cleaning the
	// pass over the deleted vectors, nil when there is none. Whoever holds
	// writeMu reads and writes them.
	refreshing *growRefresh
	cleaning   *growClean
	// cleanActive tells, with no lock, whether cleaning is set: what the
	// watch of the healing reads (healPending).
	cleanActive atomic.Bool
	// plans has the plans of the inserts, which every caller takes for the
	// vectors it is adding and gives back.
	plans sync.Pool
	// backupHeld tells that a backup holds the index (persistent_backup.go),
	// and resumed is closed when it lets go. Whoever holds writeMu and mu
	// changes them, and either lock is enough to read them.
	backupHeld bool
	resumed    chan struct{}
	// lastInsert is when the last insert was applied, in nanoseconds of the
	// clock of the config: zero for none since the index was opened.
	lastInsert atomic.Int64
	// batches gathers the plans of the callers into batches
	// (persistent_batches.go).
	batches insertBatches
	// healWake tells the workers of the healing by blocks that there may be
	// blocks to cross (persistent_heal.go): it has room for one call a worker.
	healWake chan struct{}
	// lastFlush is when the last flush that synced the index ended, in
	// nanoseconds since flushEpoch, zero for none. It is stored under writeMu
	// and read without it.
	lastFlush atomic.Int64
	// healWorkers counts the workers of the healing that run, and
	// healedInLine the blocks crossed by callers that waited for its brake.
	healWorkers  atomic.Int32
	healedInLine atomic.Int64
	// healRun is what the workers and the callers that cross blocks count of
	// themselves, with the split of their wall time when it is on
	// (grow_heal_timing.go).
	healRun healRunCounts
	// watch publishes what the index counts, and tells of the moments its
	// healing settles (persistent_heal_watch.go).
	watch *healWatch
}

const (
	// DefaultBaseSize is how many vectors an empty index gathers before it
	// builds its first postings. It is what the mean of the quantizer is
	// taken over: the training limit of centered RQ.
	DefaultBaseSize = DefaultTrainingLimit
	// DefaultRoutingBits is the width of the code the postings are ranked
	// by: the one kept in memory (rq.cacheMode "routing"), or the one every
	// posting carries of the endpoints of its edges (rq.cacheMode "none").
	// Vectors whose full code is no wider are ranked by the full code.
	DefaultRoutingBits = 512
	// DefaultSplitThreshold is the size past which a posting splits when
	// maxPostingSizeKB is automatic, and DefaultMeanPostingSize the mean it
	// leaves, which is the one the base is built with: every measurement of
	// the index has it.
	DefaultSplitThreshold  = 360
	DefaultMeanPostingSize = 236
	// minSplitThreshold is the floor of an explicit maxPostingSizeKB, in
	// vectors: the one HFresh has.
	minSplitThreshold = 192
	// The automatic rescore limit never goes under what was measured at
	// 1536 bits nor over what the rule gives at 384, the narrowest code
	// there is a figure for.
	minAutoRescoreLimit = 64
	// autoRescoreAnchor is the automatic rescore limit at 768 bits, which
	// grows with the cube of how much shorter the code is, and
	// maxAutoRescoreLimit what that gives at 384 bits: under them nothing was
	// measured. autoRescorePerK has a query rescore at least four times the
	// results it asks for.
	autoRescoreAnchor   = 150
	maxAutoRescoreLimit = 1200
	autoRescorePerK     = 4
	// keysStep is what the room for doc ids grows by, at least.
	keysStep = 1 << 12
	// DefaultConsolidate is how many changes to the edges of a posting wait
	// before its row of edges is written again: the K of v5.1 and v5.3.
	DefaultConsolidate = 64
	// DefaultPendingBudget caps the heap of the changes to the edges that
	// wait for the rows of their postings (growOpen.pendingBudget): 128 MB, by
	// the user's rule of 2026-11-26. Without a cap it grows with the
	// postings, to about 260 MB at 10M vectors. With 64 MB the index grew 35
	// % slower than with 128 MB (the median of three runs each, 60 000
	// vectors of 768 dimensions with the budget scaled per posting), past the
	// 15 % the rule allowed, and wrote its rows of edges 1.8 times as often.
	DefaultPendingBudget = 128 << 20
	// DefaultApplyChunk is how many inserts of a batch are applied in one
	// hold of the index (PersistentConfig.applyChunk), and DefaultBudgetRows
	// how many rows of edges such a hold writes at most because what waits is
	// past its budget (PersistentConfig.budgetRows). Without them the insert
	// that passes the budget writes every row that is due with the index
	// held: growing to 10M vectors with 8 callers that was some 2 150 rows at
	// once every 34 to 38 s, and a query that came then waited 345 to 355 ms
	// for the index, 5.5 to 5.7 ms at p99. With 8 and 2, over copies of that
	// index, the longest wait was 39.3 ms and the p99 1.40 ms, and at 1M the
	// index grew no slower (bench-report.md of feat/posting-edge-index,
	// "Defecto conocido de la base: la parada de 345 ms a 10M" and "`next` a
	// 1M, las palancas de una en una").
	DefaultApplyChunk = 8
	DefaultBudgetRows = 2
	// DefaultLayoutQuiet is how long after its last insert an index still
	// counts as being ingested into, and layoutIngestFactor how many times
	// the vectors laid out must have come since for a pass to be due
	// meanwhile: with 3, when the index holds four times as many, where an
	// index at rest lays out when it has doubled. A pass writes every exact
	// vector again and competes with the inserts for the disk: growing to
	// 3.3M vectors, the eight passes at every doubling wrote a tenth of all
	// the bytes written, and up to 70 times the bytes of the vectors of a
	// five-minute stretch (bench-report.md of feat/posting-edge-index, "El
	// diario y las reorganizaciones de la noche"). What a query pays for
	// vectors out of order while the index grows is not measured yet.
	DefaultLayoutQuiet = time.Minute
	layoutIngestFactor = 3

	growBucketPrefix = "postingedge_grow_"
)

// PersistentConfig is what the owner of a Persistent index derives.
type PersistentConfig struct {
	ID        string
	ShardName string
	ClassName string
	// RootPath is the directory of the shard. The index keeps its files in a
	// directory of its own under it (helpers.PostingEdgeDirName).
	RootPath         string
	Logger           logrus.FieldLogger
	DistanceProvider distancer.Provider
	AllocChecker     memwatch.AllocChecker
	// MakeBucketOptions gives the options of the buckets the index keeps in
	// the store of the shard.
	MakeBucketOptions lsmkv.MakeBucketOptions
	// ObjectExists tells whether the store of the shard holds the object of a
	// doc id. When the index opens it asks, for every vector its journal put
	// back, and drops those whose objects are not there (dropOrphans): what a
	// transfer that writes after the flush of the store copies with the
	// journal, or a process that dies between the put of a vector and the
	// write of the logs of the store leaves. The shard opens its store of
	// objects before its vector indexes. Nil asks nothing.
	ObjectExists func(ctx context.Context, docID uint64) (bool, error)
	// WriteObjectsLog hands the log of the store of objects to the system,
	// as the store does after a put. The index calls it before what its
	// journal tells leaves the journal (a sync, and the flush of the vectors
	// kept aside), so that a vector reaches the system by its own way only
	// after its object: a shard flushes its vector indexes before it writes
	// the logs of its store, and a process that dies in between would leave
	// the vector without its object and outside the journal, where
	// dropOrphans does not look. Nil calls nothing.
	WriteObjectsLog func() error
	// BaseSize is how many vectors the index gathers before it builds its
	// first postings, DefaultBaseSize when 0.
	BaseSize int
	// Seed makes the base and the splits reproducible.
	Seed uint64
	// TombstoneCallbacks and CommitLogCallbacks are the cycles of the node
	// that keep an HNSW graph, for the graph over the centroids: the first
	// takes out for good the centroids of the postings that were split or
	// merged, and the second condenses and combines the files of its commit
	// log. Without them nothing does either. CommitLogThreshold, when
	// positive, is the size past which a file of that log is closed.
	TombstoneCallbacks cyclemanager.CycleCallbackGroup
	CommitLogCallbacks cyclemanager.CycleCallbackGroup
	CommitLogThreshold int64
	// PrometheusMetrics, when set, has the index publish what it counts in
	// the families and with the labels HFresh publishes its own
	// (persistent_heal_watch.go). Nil publishes nothing.
	PrometheusMetrics *monitoring.PrometheusMetrics
	// BlockHeal has the index heal by blocks (blockHeal), with the defaults
	// of the form that worked: the zero healConfig through its validate. An
	// index with no codes in memory (rq.cacheMode none) cannot, and opens
	// without it, which it says in the log. The refresh of the edges stays
	// off with it.
	BlockHeal bool
	// HealWorkers is how many goroutines of the index heal by blocks with
	// BlockHeal: DefaultHealWorkers when 0. The server sets it from
	// POSTINGEDGE_HEAL_WORKERS.
	HealWorkers int

	// listEdges has the base written as the first version of the index wrote
	// it: a value per list of edges, and the exact vectors at their doc ids.
	// Only the tests set it, to have an index of then to open.
	listEdges bool
	// flatCutoff is the allowed vectors under which a filtered search is the
	// flat search and not the search of the index: 0 for the default,
	// DefaultFlatSearchCutoff, and negative for never. It is not a parameter
	// of a class: the tests and the experiments set it (integration-plan.md,
	// section 8).
	flatCutoff int
	// noneFlatCutoff is flatCutoff for an index with no codes in memory
	// (rq.cacheMode none), whose flat search reads the exact vector of every
	// allowed vector, by the user's order of 2026-11-24: 0 for the default,
	// defaultNoneFlatCutoff (2 400, the user's decision of 2026-11-25), and
	// negative for never. flatCutoff does not govern
	// such an index, and this does not govern one with its codes in memory.
	// It is not a parameter of a class either.
	noneFlatCutoff int
	// refreshEdges has the index build again the edges of its oldest vectors
	// every time it doubles (persistent_refresh.go). It is off by default, by
	// the user's decision of 2026-11-22: measured at 1M it bought nothing
	// that growing without it did not have, for 42 % more search on the way
	// in (integration-plan.md, section 7, piece 3). The code stays, and only
	// the tests and the experiments turn it on.
	refreshEdges bool
	// pendingBudget is the cap of growOpen.pendingBudget: DefaultPendingBudget
	// when zero, none when negative.
	pendingBudget int64
	// The four that follow are on by default, by the user's decision of
	// 2026-11-29, once each was measured with and without. Only the tests and
	// the experiments turn one off.
	//
	// applyChunk is how many inserts of a batch are applied in one hold of
	// the index (Persistent.applyBatch): after so many, the step of the
	// journal ends and the index is let go, for whoever waits to search it,
	// before the batch goes on. DefaultApplyChunk when zero. Negative applies
	// a batch in one hold, whatever it holds.
	applyChunk int
	// budgetRows is how many rows of edges a hold of the index by a batch of
	// inserts writes at most because what waits is past its budget
	// (growOpen.budgetRows). DefaultBudgetRows when zero. Negative has the
	// insert that passes the budget write them all.
	budgetRows int
	// The index keeps, by posting, whether it holds a vector that is marked
	// deleted (growOpen.postingMarks): the scan of a posting that holds none
	// reads no mark. With noPostingMarks it keeps nothing, and a scan reads
	// the mark of every member.
	noPostingMarks bool
	// A batch of inserts reads the exact vectors of the postings its inserts
	// will split before it takes the index, several at once
	// (growOpen.splitPrefetch): the split, with the index taken, finds them
	// read. With noSplitPrefetch a split reads them one after another with
	// the index taken.
	noSplitPrefetch bool
	// noMaintenance leaves out everything the index does by itself, in the
	// background and in line with its writes, for the tests and the
	// experiments that call it themselves. noBackground leaves out only what
	// runs in the background: the writes still pay their share of the
	// passes that are on.
	noMaintenance bool
	noBackground  bool
	// layoutQuiet is how long after its last insert the index still counts
	// as being ingested into, and lays its vectors out less often
	// (Persistent.layoutDue): DefaultLayoutQuiet when zero, never when
	// negative, which is the rule of an index at rest all along. now, if
	// set, is the clock it reads, for the tests.
	layoutQuiet time.Duration
	now         func() time.Time
	// diskFree, if set, tells the bytes free on the disk of a directory in
	// place of the disk itself (diskFree), for the tests: a pass that lays
	// the vectors out asks it before it starts (Persistent.layOut).
	diskFree func(dir string) (uint64, error)
	// float32Centroids has the graph over the centroids keep them in float32
	// in memory, as before, and not as 8-bit RQ codes in a bucket of the
	// store, as HFresh keeps its own: for the tests of the conversion and the
	// measure of what the codes cost (bench-report.md, "Centroides en RQ8").
	float32Centroids bool
	// centroidsEveryCycle has the graph over the centroids cleaned in every
	// cycle of TombstoneCallbacks, and not once every few minutes: for the
	// tests, which run the cycles themselves.
	centroidsEveryCycle bool
	// baseHook, in the tests, is called at every point of the build of the
	// base and of what follows it, with what has just happened.
	baseHook func(point string) error
	// writeHook, in the tests, is called at the points of the write of the
	// base (writeGrowIndex). What it answers is the write failing there.
	writeHook func(point string) error
	// layoutHook, in the tests, is called before every step of a pass over
	// the vectors that runs next to the searches and the inserts, with how
	// many steps it took before, and holding none of the locks of the index.
	layoutHook func(step int)
	// drainHook, in the tests, is called before the index takes a vector
	// kept aside, with no lock held: a test that holds it searches an index
	// with a base and vectors still aside. baseHook is called with the lock
	// of the index held, and a search would wait for it.
	drainHook func()
	// fsync, in the tests, syncs a file or a directory in the place of
	// diskio.Fsync, and tells which it was asked to (persistent_marks.go).
	fsync func(path string) error
	// testPoint, in the tests, is called inside the stretches that hold a
	// lock of the index, with where it is (Persistent.at): a test panics
	// there. Nil but in the tests.
	testPoint func(point string)
	// healFlushPace is how long after the last flush of the index a worker of
	// the healing waits to flush it again: defaultHealFlushPace when zero.
	healFlushPace time.Duration
	// blockHeal, when set, has the index heal by blocks (grow_heal.go,
	// block-healing-design.md): a vector comes in without a search for its
	// edges, with a provisional list read from its posting alone, and workers
	// in the background build the edges afterwards, by blocks of postings.
	// BlockHeal sets it, to its zero value, which is the form that worked in
	// the simulation with its defaults (healFormVotes), the brake on the
	// arrivals with it; the tests and the experiments set it themselves. It
	// is refused with rq.cacheMode none, with listEdges and with
	// refreshEdges.
	blockHeal *healConfig
}

func (c *PersistentConfig) validate() error {
	switch {
	case c.ID == "":
		return errors.New("id cannot be empty")
	case c.RootPath == "":
		return errors.New("rootPath cannot be empty")
	case c.DistanceProvider == nil:
		return errors.New("distanceProvider cannot be nil")
	case c.BaseSize < 0:
		return errors.Errorf("baseSize must not be negative, got %d", c.BaseSize)
	}
	// The public config refuses every other distance where a class is
	// parsed. This is for whoever gets here another way.
	if c.DistanceProvider.Type() != "cosine-dot" {
		return errors.Wrapf(ErrNotSupported, "distance %q: the index only supports cosine in this version",
			c.DistanceProvider.Type())
	}
	c.Logger = common.LoggerOrDiscard(c.Logger)
	if c.AllocChecker == nil {
		c.AllocChecker = memwatch.NewDummyMonitor()
	}
	if c.MakeBucketOptions == nil {
		c.MakeBucketOptions = lsmkv.MakeRegularBucketOptions
	}
	if c.BaseSize == 0 {
		c.BaseSize = DefaultBaseSize
	}
	if c.pendingBudget == 0 {
		c.pendingBudget = DefaultPendingBudget
	}
	if c.applyChunk == 0 {
		c.applyChunk = DefaultApplyChunk
	}
	if c.budgetRows == 0 {
		c.budgetRows = DefaultBudgetRows
	}
	if c.layoutQuiet == 0 {
		c.layoutQuiet = DefaultLayoutQuiet
	}
	if c.now == nil {
		c.now = time.Now
	}
	if c.diskFree == nil {
		c.diskFree = diskFree
	}
	if c.blockHeal != nil {
		// A copy, with its defaults: whoever gave the config keeps its own.
		heal := *c.blockHeal
		if err := heal.validate(); err != nil {
			return errors.Wrap(err, "blockHeal")
		}
		switch {
		case c.listEdges:
			return errors.New("blockHeal: an index heals by blocks with the edges of a posting in one row, not with listEdges")
		case c.refreshEdges:
			return errors.New("blockHeal: healing by blocks and the refresh of the edges both build the edges of a vector, and only one is on")
		}
		c.blockHeal = &heal
	}
	return nil
}

// maxFileName is how long a file system lets a name be.
const maxFileName = 255

// Open opens the index of the given id under the root path, with its buckets
// in the given store: the one that was there, or an empty one.
func Open(cfg PersistentConfig, uc ent.UserConfig, store *lsmkv.Store) (_ *Persistent, err error) {
	// The healing a shard asks for with BlockHeal is the form that worked, with
	// its defaults; a config the tests set themselves stays theirs.
	healByDefault := cfg.BlockHeal && cfg.blockHeal == nil
	if healByDefault {
		if cfg.HealWorkers < 0 {
			return nil, errors.Errorf("invalid config: %d workers of the healing", cfg.HealWorkers)
		}
		cfg.blockHeal = &healConfig{workers: cfg.HealWorkers}
	}
	if err := uc.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid user config")
	}
	// The tests that size the blocks themselves, or heal in the form of the
	// centroids, keep their size.
	blocksFollowClass := cfg.blockHeal != nil && cfg.blockHeal.form == healFormVotes &&
		cfg.blockHeal.blockPostings == 0
	if blocksFollowClass {
		heal := *cfg.blockHeal
		heal.blockPostings = uc.ConstructionPostings
		cfg.blockHeal = &heal
	}
	if err := cfg.validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}
	if store == nil {
		return nil, errors.New("invalid config: store cannot be nil")
	}
	// Before anything is created: with an id too long the index would make
	// some of its directories and buckets and not others.
	for _, name := range helpers.PostingEdgeNames(cfg.ID) {
		if len(name) > maxFileName {
			return nil, errors.Errorf("invalid config: the id of the index, of %d characters, is too long: "+
				"%q, which the index names by it, would have %d, and a file system takes %d",
				len(cfg.ID), name, len(name), maxFileName)
		}
	}
	noCodes := uc.RQ.CacheMode == ent.CacheModeNone
	if noCodes && cfg.listEdges {
		return nil, errors.New("invalid config: an index with no codes in memory is not written with a value per list of edges")
	}
	if noCodes && cfg.blockHeal != nil {
		if !healByDefault {
			return nil, errors.Wrap(ErrNotSupported, "invalid config: healing by blocks with rq.cacheMode none: a vector "+
				"that arrives is ranked by the routing codes in memory")
		}
		// A shard opens the index all the same: it builds the edges of every
		// insert in line, as it does without the healing.
		cfg.blockHeal = nil
		cfg.Logger.WithFields(logrus.Fields{
			"action": "postingedge_block_heal",
			"class":  cfg.ClassName,
			"shard":  cfg.ShardName,
			"id":     cfg.ID,
		}).Info("the posting-edge index does not heal by blocks: with rq.cacheMode none it keeps no codes in " +
			"memory, which a vector that arrives is ranked by; every insert builds its edges in line")
	}
	p := &Persistent{
		cfg: cfg,
		// Whoever opens the index gives it a logger that says which index it
		// is already.
		logger:   cfg.Logger,
		provider: cfg.DistanceProvider,
		dir:      filepath.Join(cfg.RootPath, helpers.PostingEdgeDirName(cfg.ID)),
		buildDir: filepath.Join(cfg.RootPath, helpers.PostingEdgeBuildDirName(cfg.ID)),
		store:    store,
		uc:       uc,
		noCodes:  noCodes,
		staged:   map[uint64]struct{}{},
		gone:     map[uint64]struct{}{},

		blocksFollowClass: blocksFollowClass,
	}
	p.constructionPostings.Store(int32(uc.ConstructionPostings))
	p.plans.New = func() any { return newGrowPlan() }
	p.batches.init()
	// What the index tells of itself, the healing by blocks with it.
	p.watch = newHealWatch(&p.cfg)
	if p.cfg.blockHeal != nil {
		p.cfg.blockHeal.watch = p.watch
	}
	ctx := context.Background()
	// An index whose drop did not end is dropped: what opens is a new one.
	if dropping, err := p.hasMark(dropMarkFile); err != nil {
		return nil, err
	} else if dropping {
		if err := p.removeAll(ctx); err != nil {
			return nil, errors.Wrap(err, "end the drop of the index that did not end")
		}
	}
	_, statErr := os.Stat(filepath.Join(p.dir, diskMetaFile))
	switch {
	case statErr == nil:
		// The meta is written last: the base is whole, and what a build of it
		// left is its scratch. If its list is still there the build died
		// after it wrote the meta, and may not have handed it to the disk:
		// it is synced before the list goes and before the vectors the base
		// was built from are let go of (openLeftovers).
		if listed, err := p.buildListThere(); err != nil {
			return nil, err
		} else if listed {
			if err := p.syncFirstMeta(); err != nil {
				return nil, err
			}
		}
		if err := p.removeBuildDir("the base it wrote is whole: the index has its meta"); err != nil {
			return nil, err
		}
		if err := p.openGrown(ctx); err != nil {
			return nil, errors.Wrap(err, "open the index")
		}
		// What is still kept aside is in the base already, and leaves, or
		// came while the base was built, and waits for the index to take it.
		if err := p.openLeftovers(ctx); err != nil {
			_ = p.g.release(ctx)
			return nil, errors.Wrap(err, "open the vectors kept aside")
		}
		if err := p.dropOrphans(ctx); err != nil {
			_ = p.closeStaging(ctx)
			_ = p.g.release(ctx)
			return nil, errors.Wrap(err, "drop the vectors whose objects are not in the store")
		}
	case os.IsNotExist(statErr):
		// Without a meta there is no base, and the vectors are kept aside.
		if err := p.openWithoutMeta(ctx); err != nil {
			return nil, err
		}
		if err := p.dropOrphans(ctx); err != nil {
			_ = p.closeStaging(ctx)
			return nil, errors.Wrap(err, "drop the vectors whose objects are not in the store")
		}
	default:
		return nil, errors.Wrap(statErr, "look for the meta of the index")
	}
	p.logHealOn()
	p.startMaintenance()
	return p, nil
}

// bucketName is the name in the store of the shard of a bucket of the index
// that grows.
func (p *Persistent) bucketName(bucket string) string {
	return helpers.PostingEdgeBucketName(strings.TrimPrefix(bucket, growBucketPrefix), p.cfg.ID)
}

// centroidsID is the id of the graph over the centroids, which names the
// bucket of their codes in the store, or empty for centroids in float32.
func (p *Persistent) centroidsID() string {
	if p.cfg.float32Centroids {
		return ""
	}
	return helpers.PostingEdgeCentroidsID(p.cfg.ID)
}

func (p *Persistent) stagingName() string {
	return helpers.PostingEdgeBucketName(helpers.PostingEdgeBucketStaging, p.cfg.ID)
}

func (p *Persistent) growOpen() growOpen {
	return growOpen{
		store: p.store, makeOptions: p.cfg.MakeBucketOptions, names: p.bucketName, deletes: true,
		// A shard flushes its indexes and may stop without closing them:
		// what waits in memory of the edges is on disk too. And it may die
		// in the middle of a write: every write goes through the journal.
		keepPending:  true,
		journal:      true,
		noCodes:      p.noCodes,
		centroidsID:  p.centroidsID(),
		checkObjects: p.cfg.ObjectExists != nil,
		objectsFirst: p.cfg.WriteObjectsLog,
		// An index with no list of far vectors it can trust opens without
		// it and makes it in the background (persistent_far.go).
		farLater: true,
		// What waits of the edges takes at most its budget of heap, and no
		// table of when the edges were built is kept while nothing refreshes
		// them.
		heal:          p.healNow(),
		pendingBudget: max(p.cfg.pendingBudget, 0),
		budgetRows:    max(p.cfg.budgetRows, 0),
		postingMarks:  !p.cfg.noPostingMarks,
		splitPrefetch: !p.cfg.noSplitPrefetch,
		dropBuilt:     !p.cfg.refreshEdges,
		cycles: centroidCycles{
			tombstones: p.cfg.TombstoneCallbacks, commitLogs: p.cfg.CommitLogCallbacks,
			logThreshold: p.cfg.CommitLogThreshold, everyCycle: p.cfg.centroidsEveryCycle,
		},
	}
}

// healNow is the config of the healing an index opens with now: the one the
// index was opened with, with the blocks the class says now when they follow
// it (blocksFollowClass).
func (p *Persistent) healNow() *healConfig {
	c := p.cfg.blockHeal
	if c == nil || !p.blocksFollowClass {
		return c
	}
	now := *c
	now.blockPostings = int(p.constructionPostings.Load())
	return &now
}

func (p *Persistent) openStaging(ctx context.Context) error {
	name := p.stagingName()
	err := p.store.CreateOrLoadBucket(ctx, name, p.cfg.MakeBucketOptions(lsmkv.StrategyReplace)...)
	if err != nil {
		return errors.Wrapf(err, "open the bucket %s", name)
	}
	p.staging = p.store.Bucket(name)
	return nil
}

func (p *Persistent) closeStaging(ctx context.Context) error {
	if p.staging == nil {
		return nil
	}
	p.staging = nil
	return shutdownBucket(ctx, p.store, p.stagingName())
}

// loadStaged reads which vectors are kept aside, and their dimensions.
func (p *Persistent) loadStaged() error {
	err := growScan(p.staging, func(key, value []byte) error {
		if len(key) == 4 && isGoneMark(value) {
			p.gone[uint64(binary.BigEndian.Uint32(key))] = struct{}{}
			return nil
		}
		if len(key) != 4 || len(value) == 0 || len(value)%4 != 0 {
			return errors.Errorf("a vector kept aside with a key of %d bytes and a value of %d", len(key), len(value))
		}
		dims := len(value) / 4
		if held := int(p.dims.Load()); held != 0 && held != dims {
			return errors.Errorf("vectors of %d and of %d dimensions kept aside", held, dims)
		}
		p.dims.Store(int32(dims))
		p.staged[uint64(binary.BigEndian.Uint32(key))] = struct{}{}
		return nil
	})
	return errors.Wrap(err, "read the vectors kept aside")
}

// dropStaging lets go of every vector kept aside, for good: their bucket
// leaves the store and its directory is removed. Deleting them one by one
// would leave their bytes in the segments of the bucket, under their
// tombstones, for as long as the store did not compact them away: a copy of
// every vector of the base that nothing reads again. An index with a base
// keeps nothing aside, so the bucket is not opened again.
func (p *Persistent) dropStaging(ctx context.Context) error {
	name := p.stagingName()
	p.staging = nil
	if err := shutdownBucket(ctx, p.store, name); err != nil {
		return errors.Wrapf(err, "close the bucket %s", name)
	}
	if err := os.RemoveAll(filepath.Join(p.store.GetDir(), name)); err != nil {
		return errors.Wrapf(err, "remove the bucket %s", name)
	}
	clear(p.staged)
	return nil
}

// searchConfig is the config of the search of the index: what a class
// configures, and the defaults of everything it does not. scanBits is the
// width of the code a posting is scanned by, 0 while there is none.
func searchConfig(uc ent.UserConfig, scanBits int) UserConfig {
	in := NewDefaultUserConfig()
	in.Distance = uc.Distance
	in.EF = uc.EF
	in.RescoreLimit = uc.RQ.RescoreLimit
	if in.RescoreLimit == ent.RescoreLimitAuto {
		// What a query rescores is the larger of the rule and four times
		// its k, which only a query knows.
		in.RescoreLimit, in.RescorePerK = autoRescoreLimit(scanBits), autoRescorePerK
	}
	return in
}

// autoRescoreLimit is the rescore limit of an index that was given none, by
// the width of the code its postings are scanned by: the larger of 64 and
// 150 x (768 / bits)^3, the rule the user settled on 2026-11-22
// (integration-plan.md, "El valor automático de rq.rescoreLimit"). 150 at 768
// bits leaves a recall of 0.99 within reach of ef alone at 1M and at 10M, and
// the rule has no term for the size of the index. Under 384 bits there is no
// measurement at all and the rule grows without bound, so it stops at what it
// gives there. A query raises it to four times its k (searchConfig).
func autoRescoreLimit(scanBits int) int {
	if scanBits <= 0 {
		return minAutoRescoreLimit
	}
	ratio := 768 / float64(scanBits)
	limit := math.Ceil(autoRescoreAnchor * ratio * ratio * ratio)
	return int(min(max(limit, minAutoRescoreLimit), maxAutoRescoreLimit))
}

// splitThreshold is the size past which a posting splits, in vectors. The
// automatic one is the same at every dimension. An explicit size in KiB is
// converted as HFresh converts its own, so that the same figure means the
// same threshold in the two indexes: an entry is its code of a bit per
// dimension and 25 bytes more, and no threshold goes under 192 vectors.
func splitThreshold(maxPostingSizeKB, dims int) int {
	if maxPostingSizeKB == ent.MaxPostingSizeAuto {
		return DefaultSplitThreshold
	}
	entry := float64(dims)/8 + 8 + 1 + compressionhelpers.RQMetadataSize
	return max(int(math.Ceil(float64(maxPostingSizeKB)*1024/entry)), minSplitThreshold)
}

// keysFor is the room for doc ids an index gets to hold the given one: past
// it by a quarter, and by keysStep at least, so that the tables by doc id are
// not copied for every vector.
func keysFor(docID uint64) int {
	keys := docID + 1 + max(docID/4, keysStep)
	return int(min(keys, maxVectors))
}

// openGrown opens the index from its directory and its buckets.
func (p *Persistent) openGrown(ctx context.Context) error {
	g, err := openGrowIndex(ctx, p.logger, p.dir, p.provider, searchConfig(p.uc, 0), p.growOpen())
	if err != nil {
		return err
	}
	g.ix.storeSearchConfig(searchConfig(p.uc, scanBitsOf(&g.meta)))
	g.insertEF = p.uc.EFConstruction
	if g.heal != nil {
		// A query that hands over what it loaded tells the workers.
		g.heal.wake = p.wakeHeal
	}
	p.dims.Store(int32(g.meta.Dims))
	p.g = g
	return nil
}

// scanBitsOf is the width of the code the members of a posting carry: a code
// is a header word and its sign bits.
func scanBitsOf(meta *growMeta) int {
	return (meta.ScanCodeWords - 1) * 64
}

func (p *Persistent) Type() common.IndexType {
	return common.IndexTypePostingEdge
}

// at calls the test point of the config, if there is one
// (PersistentConfig.testPoint).
func (p *Persistent) at(point string) {
	if p.cfg.testPoint != nil {
		p.cfg.testPoint(point)
	}
}

// A panic while the index is held leaves it as a write that fails does, or
// as a read that ends: every lock is let go with a defer, and a write that
// panics part-way stops the index first (failed), since what it left in
// memory and in the store is not known to be an index. Whoever recovers the
// panic, as the goroutines of a node do, finds the index refusing what it is
// asked, until the node opens it again. A read that panics, a search, only
// lets go of what it held.

// unlockWrite lets mu go at the end of a write that holds it, and writeMu,
// deferred: if the write panics, the index stops first.
func (p *Persistent) unlockWrite() {
	if r := recover(); r != nil {
		p.stopForPanic(r)
		p.mu.Unlock()
		panic(r)
	}
	p.mu.Unlock()
}

// stopOnPanic, deferred by a write that holds writeMu and not mu, stops the
// index if the write panics.
func (p *Persistent) stopOnPanic() {
	if r := recover(); r != nil {
		p.mu.Lock()
		p.stopForPanic(r)
		p.mu.Unlock()
		panic(r)
	}
}

// stopOnPanicUnheld, deferred by a write that holds neither writeMu nor mu
// when it panics, stops the index if it does.
func (p *Persistent) stopOnPanicUnheld() {
	if r := recover(); r != nil {
		p.writeMu.Lock()
		p.mu.Lock()
		p.stopForPanic(r)
		p.mu.Unlock()
		p.writeMu.Unlock()
		panic(r)
	}
}

// stopForPanic stops the index after a write that panicked. The caller holds
// writeMu and mu.
func (p *Persistent) stopForPanic(r any) {
	if p.failed == nil {
		p.failed = errors.Errorf("a write of the index panicked part-way: %v", r)
	}
}

// usable tells why the index takes no call, if it does not: a write that
// failed halfway next to the searches stops it as soon as it failed
// (growIndex.broken), before it is marked failed.
func (p *Persistent) usable() error {
	if p.closed {
		return errors.New("posting-edge index is shut down")
	}
	if p.failed != nil {
		return stoppedBy(p.failed)
	}
	if p.g != nil {
		return p.g.brokenErr()
	}
	return nil
}

// stoppedBy is the error of an index that a write which failed halfway, with
// err, stopped.
func stoppedBy(err error) error {
	return errors.Wrap(err, "posting-edge index stopped: a write to it failed halfway, "+
		"and what it left is not known to be an index")
}

func (p *Persistent) Add(ctx context.Context, id uint64, vector []float32) error {
	return p.AddBatch(ctx, []uint64{id}, [][]float32{vector})
}

// AddBatch adds the vectors, in their order. A doc id the index holds already
// is refused, with the whole batch: that would be an update, and the index
// has none. A shard gives a vector that changes a new doc id, and deletes the
// old one.
//
// Several callers add at once: the shared workers of the node each bring a
// part of what a queue holds, and so do the goroutines of an import. Once the
// index has its base, the callers are the searchers of batches of inserts,
// and one of them the applier of each (persistent_batches.go): the searches
// run next to each other over the index as the last batch left it, and the
// writes of a batch one after another, with the index held for writing once.
func (p *Persistent) AddBatch(ctx context.Context, ids []uint64, vectors [][]float32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ids) != len(vectors) {
		return errors.Errorf("ids and vectors sizes does not match")
	}
	if len(ids) == 0 {
		return errors.Errorf("addBatch called with empty lists")
	}

	ids, vectors, err := p.addAlone(ctx, ids, vectors)
	if err != nil || len(ids) == 0 {
		return err
	}
	return p.addInBatches(ctx, ids, vectors)
}

// addAlone admits the vectors of a call, with writeMu held, and adds them if
// the index has no base. It returns the vectors left to add in batches, none
// if there are none.
func (p *Persistent) addAlone(ctx context.Context, ids []uint64, vectors [][]float32,
) ([]uint64, [][]float32, error) {
	p.lockWrites()
	defer p.unlockWrites()
	based, err := p.admit(ids, vectors)
	if err != nil {
		return nil, nil, err
	}
	// A doc id the index holds is left out: the batch is a replay of the
	// queue, or a conflict, logged (persistent_replay.go).
	if ids, vectors = p.leaveOutReplayed(ids, vectors); len(ids) == 0 || based {
		return ids, vectors, nil
	}
	// Without a base the vectors are kept aside, one after another, and the
	// one that completes the base builds it. Those after it are inserted, by
	// this caller alone.
	for i, vec := range vectors {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		normalized := distancer.Normalize(vec)
		admitted, left, err := p.admitInLine(ctx, ids[i], normalized)
		if err != nil {
			return nil, nil, err
		}
		if left {
			continue
		}
		if err := p.add(ctx, ids[i], normalized, admitted); err != nil {
			return nil, nil, errors.Wrapf(err, "add vector of id %d", ids[i])
		}
		p.watch.inserted(1)
		if err := p.payInLine(ctx, ids[i]); err != nil {
			return nil, nil, err
		}
	}
	p.wakeIfDue()
	return nil, nil, nil
}

// insertWindow is how many inserts of a caller search before it leaves their
// plans in the batch that gathers.
const insertWindow = 4

// admit checks a batch before any of it goes in: its dimensions and its
// values. The doc ids the index holds, or that come twice, are left out of it
// afterwards (leaveOutReplayed). It gives the index room for its doc ids, and
// tells whether the index has its base. The caller holds writeMu.
func (p *Persistent) admit(ids []uint64, vectors [][]float32) (based bool, err error) {
	if err := p.usable(); err != nil {
		return false, err
	}
	dims := int(p.dims.Load())
	if dims == 0 {
		dims = len(vectors[0])
	}
	if dims == 0 {
		return false, errors.New("cannot add a vector without dimensions")
	}
	for i, vec := range vectors {
		id := ids[i]
		if id >= maxVectors {
			return false, errors.Errorf("doc id %d: the index addresses doc ids up to %d", id, uint64(maxVectors-1))
		}
		if len(vec) != dims {
			return false, errors.Wrapf(common.ErrWrongDimensions,
				"vector of id %d has length %d, the index holds vectors of length %d", id, len(vec), dims)
		}
		if err := checkValues(vec); err != nil {
			return false, errors.Wrapf(err, "vector of id %d", id)
		}
	}
	p.dims.Store(int32(dims))
	if p.g == nil {
		return false, nil
	}
	if last := slices.Max(ids); last >= uint64(p.g.meta.Keys) {
		if err := p.widen(p.g, last); err != nil {
			return false, err
		}
	}
	return true, nil
}

// widen gives the tables by doc id of the index room for the given one. The
// caller holds writeMu.
func (p *Persistent) widen(g *growIndex, docID uint64) error {
	p.mu.Lock()
	defer p.unlockWrite()
	p.at("widen the tables")
	return g.extend(keysFor(docID))
}

// prepare is what an insert whose search is done does before its writes:
// it tells whether they go on, false for a doc id given since, which is left
// out, and searches again where what it read changed. It writes nothing of
// the index but a count only the inserts keep (growStats.PlansReassign), and
// the same plan prepared again is left as it is. The caller holds writeMu,
// and mu for reading at least: whatever writes next to it, the applies of the
// healing, changes nothing it reads.
func (p *Persistent) prepare(ctx context.Context, g *growIndex, plan *growPlan) (bool, error) {
	if err := p.usable(); err != nil {
		return false, err
	}
	if p.placed(plan.docID) {
		// Another caller gave the doc id since this one was let in: the
		// later one is left out, as a replay or a conflict.
		p.leaveOutPlaced(plan.docID, plan.vector)
		return false, nil
	}
	if err := g.insertable(plan.docID, plan.vector); err != nil {
		return false, err
	}
	if g.outdated(plan) {
		// A vector left the index since the search: it runs again, with
		// nobody else in.
		if err := g.plan(ctx, plan, plan.docID, plan.vector); err != nil {
			return false, err
		}
	} else if err := g.refresh(ctx, plan); err != nil {
		// The posting the search chose was split since.
		return false, err
	}
	return true, nil
}

// writePrepared applies the writes of an insert whose plan is prepared
// (prepare), and tells whether the vector went in. They are not left halfway
// because whoever asked stopped waiting: the caller passes a context that
// is not cancelled. The caller holds writeMu, and mu for writing.
func (p *Persistent) writePrepared(ctx context.Context, g *growIndex, plan *growPlan) (bool, error) {
	if hook := p.batches.onWrite; hook != nil {
		hook(plan)
	}
	if err := g.apply(ctx, plan); err != nil {
		p.failed = err
		return false, err
	}
	p.dirty = true
	p.lastInsert.Store(p.cfg.now().UnixNano())
	return true, nil
}

// payInLine has an insert pay its share of the passes that are on: of the
// refresh of the edges of the oldest vectors, and of the one that takes the
// deleted vectors out. The caller holds writeMu and healWrites
// (lockWrites): with the index let go, it is the one writer.
func (p *Persistent) payInLine(ctx context.Context, id uint64) error {
	if err := p.refreshInLine(ctx); err != nil {
		return errors.Wrapf(err, "refresh edges after the vector of id %d", id)
	}
	if err := p.cleanInLine(ctx, 1); err != nil {
		return errors.Wrapf(err, "take the deleted vectors out after the vector of id %d", id)
	}
	if err := p.drainInLine(ctx); err != nil {
		return errors.Wrapf(err, "take in a vector kept aside after the vector of id %d", id)
	}
	return nil
}

// wakeIfDue tells what runs in the background that there is work, if there
// is. The caller holds writeMu.
func (p *Persistent) wakeIfDue() {
	if p.g != nil && (p.layoutDue(false) || p.refreshing != nil || p.refreshDue() || p.cleaning != nil ||
		len(p.staged) > 0) {
		p.wakeMaintenance()
	}
	if p.g != nil && p.g.heal != nil && p.g.heal.due() {
		p.wakeHeal()
	}
}

// placed tells whether a doc id is taken: kept aside, or in a posting, where
// a deleted vector still is. The caller holds writeMu.
func (p *Persistent) placed(id uint64) bool {
	if _, staged := p.staged[id]; staged {
		return true
	}
	// One that was deleted while the base is built may be in it.
	if _, gone := p.gone[id]; gone {
		return true
	}
	return p.g != nil && id < uint64(len(p.g.live)) && p.g.live[id]
}

// admitInLine lets one vector of a caller that holds writeMu in through the
// brake of the healing, once the index has its base: at once if the backlog
// has room, and otherwise with writeMu let go while it waits, which another
// caller may give the doc id in. Such a doc id is left out, as a replay
// (left). admitted tells that the vector counts with the brake.
func (p *Persistent) admitInLine(ctx context.Context, id uint64, normalized []float32) (admitted, left bool, err error) {
	if p.g == nil || p.g.heal == nil {
		return false, false, nil
	}
	taken, counted := p.tryAdmitHeal(1)
	if taken > 0 {
		return counted, false, nil
	}
	p.unlockWrites()
	_, counted, err = p.admitHeal(ctx, 1)
	p.lockWrites()
	if err != nil {
		return false, false, err
	}
	release := func() {
		if counted {
			p.releaseHeal(1)
		}
	}
	if err := p.usable(); err != nil {
		release()
		return false, false, err
	}
	if p.placed(id) {
		release()
		p.leaveOutPlaced(id, normalized)
		return false, true, nil
	}
	return counted, false, nil
}

// add takes one vector, normalized. admitted tells that the brake of the
// healing let it in, and it is given back if the vector does not arrive. The
// caller holds writeMu.
func (p *Persistent) add(ctx context.Context, id uint64, vector []float32, admitted bool) error {
	g := p.g
	if g == nil {
		if admitted {
			p.releaseHeal(1)
		}
		return p.stage(ctx, id, vector)
	}
	plan := g.own
	plan.admitted = admitted
	defer func() {
		if plan.admitted {
			// It did not arrive.
			plan.admitted = false
			if g.heal != nil && g.heal.brake != nil {
				g.heal.brake.release(1)
			}
		}
	}()
	if id >= uint64(g.meta.Keys) {
		if err := p.widen(g, id); err != nil {
			return err
		}
	}
	if err := g.insertable(id, vector); err != nil {
		return err
	}

	// The search for its edges, which reads and writes nothing: it runs next
	// to the queries. This is the step that goes to the shared workers of
	// the node, several at once.
	plan.work = nil
	if err := p.planAlone(ctx, g, plan, id, vector); err != nil {
		return err
	}

	// Its writes, in order. No search runs next to them, and they are not
	// left halfway because whoever asked stopped waiting.
	p.mu.Lock()
	defer p.unlockWrite()
	p.at("the writes of a single insert")
	if err := g.apply(context.WithoutCancel(ctx), plan); err != nil {
		p.failed = err
		return err
	}
	p.dirty = true
	return nil
}

// planAlone is the search of a single insert, which only reads. The caller
// holds writeMu.
func (p *Persistent) planAlone(ctx context.Context, g *growIndex, plan *growPlan, id uint64, vector []float32) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	p.at("the search of a single insert")
	return g.plan(ctx, plan, id, vector)
}

// stage keeps a vector aside while there is no base, and builds the base
// once there are enough.
func (p *Persistent) stage(ctx context.Context, id uint64, vector []float32) error {
	raw := make([]byte, 4*len(vector))
	for i, x := range vector {
		putFloat32(raw[4*i:], x)
	}
	due, err := p.keepAside(id, raw)
	if err != nil || !due {
		return err
	}
	// The base is due: what is kept aside is what it is built of.
	p.watch.poke()
	if p.cfg.noMaintenance || p.cfg.noBackground {
		// Nothing runs in the background: the base is built here, by
		// whoever brought the vector that completes it.
		return errors.Wrap(p.buildBase(context.WithoutCancel(ctx), true), "build the first postings")
	}
	p.wakeMaintenance()
	return nil
}

// keepAside writes a vector aside and tells whether the base is due. The
// caller holds writeMu.
func (p *Persistent) keepAside(id uint64, raw []byte) (bool, error) {
	p.mu.Lock()
	defer p.unlockWrite()
	p.at("keep a vector aside")
	if err := p.staging.Put(growDocKey(id), raw); err != nil {
		return false, errors.Wrap(err, "keep the vector aside")
	}
	p.staged[id] = struct{}{}
	p.dirty = true
	return p.baseDue(), nil
}

// readStaged reads the vectors kept aside, in the order of their doc ids.
func (p *Persistent) readStaged() (ids []uint64, vectors [][]float32, err error) {
	dims := int(p.dims.Load())
	err = growScan(p.staging, func(key, value []byte) error {
		if isGoneMark(value) {
			return nil
		}
		if len(key) != 4 || len(value) != 4*dims {
			return errors.Errorf("a vector kept aside with a key of %d bytes and a value of %d, for %d dimensions",
				len(key), len(value), dims)
		}
		vector := make([]float32, dims)
		for i := range vector {
			vector[i] = getFloat32(value[4*i:])
		}
		ids, vectors = append(ids, uint64(binary.BigEndian.Uint32(key))), append(vectors, vector)
		return nil
	})
	return ids, vectors, errors.Wrap(err, "read the vectors kept aside")
}

// buildBase builds the vectors kept aside into the base of the index, in
// batch, writes it and makes it the index. The base has a meta only once it
// is whole: if anything fails before, what was written is removed, the
// vectors stay aside, and the base is tried again once more have come.
// Before it writes anything of the base, the build leaves the list of what it
// creates in its directory, which is its mark while it runs; and it does not
// start if anything of that list is there already. Only what the list names
// is ever removed, here or when the index opens after a build that did not
// end (cleanBuild, integration-plan.md, section 9).
//
// It builds with none of the locks of the index: the vectors that come
// meanwhile are kept aside as those before them, and the searches go on
// reading every vector kept aside. Only its end keeps everybody out, while
// the base becomes the index and the vectors it was built from are let go.
// Those that came meanwhile stay aside until the index takes them, one by
// one (drainStep). holdsWriteMu tells that the caller is the writer.
func (p *Persistent) buildBase(ctx context.Context, holdsWriteMu bool) (err error) {
	p.baseMu.Lock()
	defer p.baseMu.Unlock()
	ids, vectors, due, err := p.readForBase()
	if err != nil || !due {
		return err
	}
	// ended tells that the build got to its end, where whatever goes wrong
	// stops the index. Before it, an error or a panic is a build that
	// failed: the vectors stay aside, and those deleted meanwhile are gone.
	ended := false
	defer func() {
		if err == nil && ended {
			return
		}
		p.baseFailed(len(ids))
	}()
	if err := p.baseHook("the vectors of the base are read"); err != nil {
		return err
	}
	dims := int(p.dims.Load())
	threshold := splitThreshold(p.uc.MaxPostingSizeKB, dims)
	buildConfig := NewDefaultUserConfig()
	buildConfig.Distance = p.uc.Distance
	buildConfig.TargetPostingSize = max(1, threshold*DefaultMeanPostingSize/DefaultSplitThreshold)

	batch, err := New(Config{
		ID:               p.cfg.ID,
		ShardName:        p.cfg.ShardName,
		ClassName:        p.cfg.ClassName,
		RootPath:         p.buildDir,
		Logger:           p.cfg.Logger,
		DistanceProvider: p.provider,
		AllocChecker:     p.cfg.AllocChecker,
		// The build reads the vectors it was given, and nothing searches
		// what it builds.
		TempVectorForIDWithViewThunk: func(_ context.Context, id uint64, _ *common.VectorSlice, _ common.BucketView,
		) ([]float32, error) {
			return nil, storobj.NewErrNotFoundf(id, "the build of the base reads no vector by id")
		},
		GetViewThunk: func() common.BucketView { return noopBucketView{} },
		Seed:         p.cfg.Seed,
	}, buildConfig)
	if err != nil {
		return errors.Wrap(err, "configure the build")
	}
	// The directory of the build stays when what is on disk of a base is not
	// known to be removed: its list is what an index that opens needs to
	// remove it.
	keepMark := false
	defer func() {
		if dropped := batch.Drop(ctx); err == nil && dropped != nil {
			p.logger.Warnf("drop the build of the base: %v", dropped)
		}
		if keepMark {
			return
		}
		if removed := os.RemoveAll(p.buildDir); err == nil && removed != nil {
			p.logger.Warnf("remove the directory of the build of the base: %v", removed)
		}
	}()
	if err := batch.AddBatch(ctx, ids, vectors); err != nil {
		return err
	}
	if err := batch.Build(ctx); err != nil {
		return err
	}
	st := batch.state.Load()
	// The base is written with the vectors as they were kept aside,
	// normalized once, which is how every later insert writes its own. The
	// build normalized its copies again, as it does with whatever it is
	// given: its codes are of vectors that may differ from these in the last
	// bit, as they do wherever the experiments write a base.
	byID := make(map[uint64][]float32, len(ids))
	for i, id := range ids {
		byID[id] = vectors[i]
	}
	vectorOf := func(id uint64) []float32 { return byID[id] }

	// The code the postings are ranked by, which is the one that stays in
	// memory, where the full code is wider than it.
	if fullBits := (st.postings.codeWords - 1) * 64; fullBits > DefaultRoutingBits {
		routing, err := st.quantizer.withBits(DefaultRoutingBits)
		if err != nil {
			return errors.Wrap(err, "routing code")
		}
		if st, err = haloState(ctx, p.logger, st, routing, vectorOf); err != nil {
			return err
		}
	}

	cfg := growConfig{
		keys: keysFor(slices.Max(ids)), neighbors: buildConfig.Edges, threshold: threshold, seed: p.cfg.Seed,
		open: p.growOpen(),
	}
	if !p.cfg.listEdges {
		// The format the experiments left as the candidate (v5.3): the edges
		// of a posting in one row, next to its members, and the vectors by
		// slot, so that they can be laid out again as the index grows.
		cfg.consolidate, cfg.rowsWithMembers, cfg.slots = DefaultConsolidate, true, true
		// With no codes in memory, every posting carries the codes of the
		// endpoints of its edges: the base is written with them, and every
		// write keeps them up.
		cfg.halo = p.noCodes
	}
	cfg.hook = p.cfg.writeHook

	// What the write creates is listed on disk before it creates any of it,
	// and nothing of a base may be there already, of the list or not.
	leftFiles, leftBuckets, err := p.baseLeft()
	if err != nil {
		return err
	}
	if len(leftFiles)+len(leftBuckets) > 0 {
		// Whatever is there is not of this build, and its directory may hold
		// the list of the one that wrote it.
		keepMark = true
		return errors.Errorf("the build of the base does not start: the index holds %s already",
			strings.Join(p.paths(leftFiles, leftBuckets), ", "))
	}
	files, buckets := cfg.creates()
	list, err := p.writeBuildList(files, buckets, ids)
	if err != nil {
		return err
	}
	// unwrite removes what the build wrote, by its list. While a base is
	// built, a vector of it that is deleted leaves a mark in its place: every
	// one of them is kept aside, or marked.
	unwrite := func(why string) {
		kept := func(id uint64) bool {
			p.mu.RLock()
			defer p.mu.RUnlock()
			_, staged := p.staged[id]
			_, gone := p.gone[id]
			return staged || gone
		}
		if cleaned := p.cleanBuild(context.WithoutCancel(ctx), list, kept, why); cleaned != nil {
			keepMark = true
			p.logger.Errorf("a build of the base failed, and what it wrote is still on disk: %v", cleaned)
		}
	}
	if err := writeGrowIndex(ctx, p.logger, p.dir, st, cfg, p.provider, vectorOf); err != nil {
		unwrite("the build failed: " + err.Error())
		return errors.Wrap(err, "write the base")
	}
	// The meta reaches the disk, its file and the directory that names it,
	// before the list of the build goes and before the vectors the base was
	// built from are let go of (reconcileStaged), with none of the locks of
	// the index: a machine that went down after either would be left with a
	// base and no meta, which does not open. A base whose meta cannot be
	// synced was not written.
	if err := p.syncFirstMeta(); err != nil {
		unwrite("the meta of the base could not be synced: " + err.Error())
		return err
	}
	_ = p.baseHook("the base is written")

	// The base becomes the index, with nobody else in. It is whole on disk:
	// what is left to do is not left halfway because whoever runs the build
	// was told to stop.
	ctx = context.WithoutCancel(ctx)
	ended = true
	if !holdsWriteMu {
		p.lockWrites()
		defer p.unlockWrites()
	}
	p.mu.Lock()
	defer p.unlockWrite()
	p.building = false
	if p.closed {
		// The base is whole on disk: it is the index when the shard opens.
		return nil
	}
	// From here on the base is whole on disk, and it is what the index is:
	// whatever fails stops the index, which opens when the shard does.
	if opened := p.openGrown(ctx); opened != nil {
		p.failed = opened
		return nil
	}
	_ = p.baseHook("the base is the index")
	if reconciled := p.reconcileStaged(ctx); reconciled != nil {
		p.failed = reconciled
		return nil
	}
	p.dirty = true
	p.logger.WithFields(logrus.Fields{
		"action":    "postingedge_build_base",
		"vectors":   len(ids),
		"postings":  p.g.meta.Postings,
		"leftAside": len(p.staged),
	}).Info("built the first postings of the index")
	// What is kept aside now is what the index takes in next.
	p.watch.poke()
	return nil
}

// readForBase reads the vectors kept aside for a build of the base, if it is
// due, and marks it as being built.
func (p *Persistent) readForBase() (ids []uint64, vectors [][]float32, due bool, err error) {
	// It only reads, and nothing of the index changes but that a build
	// starts, at its end.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.failed != nil || !p.baseDue() {
		return nil, nil, false, nil
	}
	p.at("read the vectors aside")
	ids, vectors, err = p.readStaged()
	if err == nil && len(ids) != len(p.staged) {
		err = errors.Errorf("%d vectors kept aside in the store, %d counted", len(ids), len(p.staged))
	}
	if err != nil {
		p.buildFailed = len(p.staged)
		return nil, nil, false, err
	}
	p.building = true
	return ids, vectors, true, nil
}

// baseFailed ends a build of the base that failed, or panicked, before its
// end: the vectors stay aside, and those deleted meanwhile are gone. The base
// is tried again once more than the given number are aside.
func (p *Persistent) baseFailed(built int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.building, p.buildFailed = false, built
	if settled := p.settleGone(); settled != nil {
		p.logger.Errorf("forget the vectors deleted while a base was built: %v", settled)
	}
}

// Delete marks the vectors deleted. A doc id the index never held, or one
// that is deleted already, is not an error: a shard deletes from every index
// it has, and more than once.
func (p *Persistent) Delete(ids ...uint64) error {
	p.lockWrites()
	defer p.unlockWrites()
	if err := p.usable(); err != nil {
		return err
	}
	marks, err := p.mark(ids)
	if err != nil {
		return err
	}
	// While a pass takes the deleted vectors out, every delete pays its
	// share of it.
	if err := p.cleanInLine(context.Background(), marks); err != nil {
		return errors.Wrap(err, "take the deleted vectors out")
	}
	if p.g != nil && (p.cleaning != nil || p.g.cleanDue()) {
		p.wakeMaintenance()
	}
	return nil
}

// mark marks the vectors deleted, with no search in the index, and tells how
// many it marked. The caller holds writeMu.
func (p *Persistent) mark(ids []uint64) (int, error) {
	p.mu.Lock()
	defer p.unlockWrite()
	marks := 0
	for _, id := range ids {
		if _, staged := p.staged[id]; !staged {
			continue
		}
		// Nothing leads to a vector that is kept aside: it goes for good.
		// While a base is built it may be in it: a mark takes its place, and
		// goes to the index when the base does (reconcileStaged).
		var err error
		if p.building {
			err = p.staging.Put(growDocKey(id), goneMark)
			p.gone[id] = struct{}{}
		} else {
			err = p.staging.Delete(growDocKey(id))
		}
		if err != nil {
			return marks, errors.Wrapf(err, "delete doc %d", id)
		}
		delete(p.staged, id)
		p.dirty = true
	}
	if p.g == nil {
		return marks, nil
	}
	// The marks of a call are one write of the index.
	err := p.g.step(func() error {
		for _, id := range ids {
			marked, err := p.g.remove(id)
			if err != nil {
				return errors.Wrapf(err, "delete doc %d", id)
			}
			if marked {
				marks++
				p.dirty = true
			}
		}
		return nil
	})
	if err != nil {
		// What the index has in memory is not what is on disk.
		p.failed = err
		return 0, err
	}
	return marks, nil
}

// SearchByVector returns the k nearest vectors to the query, nearest first.
// An index without vectors returns none.
func (p *Persistent) SearchByVector(ctx context.Context, vector []float32, k int,
	allow helpers.AllowList,
	params *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	return p.search(ctx, vector, k, allow, params, nil)
}

// search is SearchByVector, with the stats of the search of the index when
// they are asked for: a search of the vectors kept aside leaves them as they
// are. Of the parameters of the request the index reads the ef alone
// (Index.searchEF); the search of the vectors kept aside is exact and has
// none.
func (p *Persistent) search(ctx context.Context, vector []float32, k int, allow helpers.AllowList,
	params *searchparams.VectorIndexParams, stats *diskSearchStats,
) ([]uint64, []float32, error) {
	if k < 1 {
		return nil, nil, errors.Errorf("k must be positive, got %d", k)
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if err := p.usable(); err != nil {
		return nil, nil, err
	}
	dims := int(p.dims.Load())
	if dims == 0 {
		return nil, nil, nil
	}
	if allow != nil && allow.IsEmpty() {
		// Nothing is allowed.
		return nil, nil, nil
	}
	if p.g != nil {
		ids, dists, err := p.searchIndex(ctx, vector, k, allow, params.EFOrZero(), stats)
		if broken := p.g.brokenErr(); broken != nil {
			// A write next to the search failed halfway: what it read may be
			// what that write left (grow_heal_locks.go).
			return nil, nil, broken
		}
		if err != nil || len(p.staged) == 0 {
			return ids, dists, err
		}
		// What came while the base was built and the index has not taken
		// yet is searched as everything was before the base: exactly.
		aside, asideDists, err := p.searchStaged(ctx, distancer.Normalize(vector), k, allow)
		if err != nil {
			return nil, nil, err
		}
		ids, dists = mergeNearest(ids, dists, aside, asideDists, k)
		return ids, dists, nil
	}
	if len(vector) != dims {
		return nil, nil, errors.Wrapf(common.ErrWrongDimensions,
			"query has length %d, the index holds vectors of length %d", len(vector), dims)
	}
	if err := checkValues(vector); err != nil {
		return nil, nil, errors.Wrap(err, "query")
	}
	return p.searchStaged(ctx, distancer.Normalize(vector), k, allow)
}

// searchStaged is the search while there is no base: the exact distance to
// every vector kept aside, read from its bucket.
func (p *Persistent) searchStaged(ctx context.Context, query []float32, k int, allow helpers.AllowList,
) ([]uint64, []float32, error) {
	var best topK
	best.reset(k)
	vector := make([]float32, len(query))
	seen := 0
	err := growScan(p.staging, func(key, value []byte) error {
		if seen++; seen%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if isGoneMark(value) {
			return nil
		}
		if len(key) != 4 || len(value) != 4*len(query) {
			return errors.Errorf("a vector kept aside with a key of %d bytes and a value of %d", len(key), len(value))
		}
		if allow != nil && !allow.Contains(uint64(binary.BigEndian.Uint32(key))) {
			return nil
		}
		for i := range vector {
			vector[i] = getFloat32(value[4*i:])
		}
		dist, err := p.provider.SingleDist(query, vector)
		if err != nil {
			return err
		}
		best.push(uint64(binary.BigEndian.Uint32(key)), dist)
		return nil
	})
	if err != nil {
		return nil, nil, errors.Wrap(err, "search the vectors kept aside")
	}
	return topResults(best.sorted(), k)
}

// SearchByVectorDistance is not supported yet.
func (p *Persistent) SearchByVectorDistance(ctx context.Context, vector []float32, dist float32,
	maxLimit int64, allow helpers.AllowList,
	_ *searchparams.VectorIndexParams,
) ([]uint64, []float32, error) {
	return nil, nil, errors.Wrap(ErrNotSupported, "search by distance")
}

// UpdateUserConfig applies a new config. What a search reads on every query
// can change at any time. What shaped what is on disk cannot.
func (p *Persistent) UpdateUserConfig(updated schemaConfig.VectorIndexConfig, callback func()) error {
	defer callback()

	p.lockWrites()
	defer p.unlockWrites()
	if err := ent.ValidateUserConfigUpdate(p.uc, updated); err != nil {
		return err
	}
	parsed := updated.(ent.UserConfig)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.blocksFollowClass && parsed.ConstructionPostings != p.uc.ConstructionPostings {
		// The blocks picked from now on, by the healing open and by the one
		// an index that is not grown yet opens with.
		if p.g != nil && p.g.heal != nil {
			if err := p.g.heal.setBlockPostings(parsed.ConstructionPostings); err != nil {
				return err
			}
		}
		p.constructionPostings.Store(int32(parsed.ConstructionPostings))
		p.logger.WithFields(logrus.Fields{
			"action": "postingedge_construction_postings",
			"class":  p.cfg.ClassName,
			"shard":  p.cfg.ShardName,
			"id":     p.cfg.ID,
			"from":   p.uc.ConstructionPostings,
			"to":     parsed.ConstructionPostings,
		}).Info("the blocks of the healing picked from now on have the postings the class says")
	}
	p.uc = parsed
	if p.g != nil {
		p.g.ix.storeSearchConfig(searchConfig(parsed, scanBitsOf(&p.g.meta)))
	}
	return nil
}

func (p *Persistent) ValidateBeforeInsert(vector []float32) error {
	dims := int(p.dims.Load())
	if dims != 0 && dims != len(vector) {
		return errors.Wrapf(common.ErrWrongDimensions,
			"new vector has length %d, the index holds vectors of length %d", len(vector), dims)
	}
	return checkValues(vector)
}

// ContainsDoc tells whether the index holds a vector under the doc id. A
// deleted one is not held.
func (p *Persistent) ContainsDoc(docID uint64) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if _, staged := p.staged[docID]; staged {
		return true
	}
	if p.g == nil {
		return false
	}
	// An insert may be giving the doc id its vector (growIndex.liveMu).
	p.g.liveMu.RLock()
	defer p.g.liveMu.RUnlock()
	return p.g.holds(docID)
}

// Iterate calls fn with every doc id the index holds, lowest first, with none
// of the locks of the index held: fn may call the index, and whatever it
// does, panic too, holds nothing of it.
func (p *Persistent) Iterate(fn func(docID uint64) bool) {
	for _, id := range p.heldIDs() {
		if !fn(id) {
			return
		}
	}
}

// heldIDs lists the doc ids the index holds, lowest first.
func (p *Persistent) heldIDs() []uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	p.at("list the doc ids")
	ids := make([]uint64, 0, len(p.staged))
	for id := range p.staged {
		ids = append(ids, id)
	}
	if p.g != nil {
		// An insert may be giving a doc id its vector (growIndex.liveMu).
		p.g.liveMu.RLock()
		for id := range p.g.live {
			if p.g.holds(uint64(id)) {
				ids = append(ids, uint64(id))
			}
		}
		p.g.liveMu.RUnlock()
	}
	slices.Sort(ids)
	return ids
}

func (p *Persistent) Compressed() bool {
	return true
}

func (p *Persistent) Multivector() bool {
	return false
}

func (p *Persistent) CompressionStats() compressionhelpers.CompressionStats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.g == nil {
		return compressionhelpers.UncompressedStats{}
	}
	if scan := p.g.st.scanQuantizer; scan != nil {
		return scan.Stats()
	}
	return p.g.st.quantizer.Stats()
}

// QueryVectorDistancer returns the exact distance from the query to a doc,
// read from where the index keeps its vectors.
func (p *Persistent) QueryVectorDistancer(queryVector []float32) common.QueryVectorDistancer {
	query := distancer.Normalize(queryVector)
	return common.QueryVectorDistancer{
		DistanceFunc: func(docID uint64) (float32, error) {
			p.mu.RLock()
			defer p.mu.RUnlock()
			if err := p.usable(); err != nil {
				return 0, err
			}
			vector, err := p.vectorOf(docID)
			if err != nil {
				return 0, err
			}
			if len(vector) != len(query) {
				return 0, errors.Wrapf(common.ErrWrongDimensions,
					"query has length %d, the index holds vectors of length %d", len(query), len(vector))
			}
			return p.provider.SingleDist(query, vector)
		},
	}
}

// vectorOf reads the vector the index holds under a doc id, as it stores it.
// The caller holds mu.
func (p *Persistent) vectorOf(docID uint64) ([]float32, error) {
	if p.g != nil {
		if !p.g.holds(docID) {
			return nil, storobj.NewErrNotFoundf(docID, "the index does not hold it")
		}
		_, vector, err := p.g.exact(docID, nil, nil)
		return vector, err
	}
	if _, staged := p.staged[docID]; !staged {
		return nil, storobj.NewErrNotFoundf(docID, "the index does not hold it")
	}
	raw, err := p.staging.Get(growDocKey(docID))
	if err != nil {
		return nil, errors.Wrapf(err, "read the vector of doc %d", docID)
	}
	if len(raw) == 0 || len(raw)%4 != 0 {
		return nil, errors.Errorf("the vector of doc %d takes %d bytes", docID, len(raw))
	}
	vector := make([]float32, len(raw)/4)
	for i := range vector {
		vector[i] = getFloat32(raw[4*i:])
	}
	return vector, nil
}

// Preload has nothing to warm: the index keeps no vector in memory.
func (p *Persistent) Preload(id uint64, vector []float32) {}

// PostStartup has nothing left to restore: Open reads what the index keeps in
// memory.
func (p *Persistent) PostStartup(ctx context.Context) {}

// Flush hands to the system what the index has written since the last one:
// the logs of its buckets, the log of the centroid graph and its meta. It
// does not wait for any of it to reach the disk.
func (p *Persistent) Flush() error {
	return p.flush(healFlushOther, nil)
}

// flush is Flush, counted by who called it, with the wait for writeMu and
// the sync on the clock of a worker or a caller of the healing, if timed.
func (p *Persistent) flush(from healFlushSource, clock *healClock) error {
	if from != healFlushWorkers {
		p.healRun.flushes[from].Add(1)
	}
	clock.lap(healComputeFree)
	p.lockWrites()
	clock.lap(healWaitFlushMu)
	defer func() {
		p.unlockWrites()
		clock.lap(healFlushSync)
	}()
	if p.closed || p.failed != nil || !p.dirty {
		return nil
	}
	// A worker that read the pace before it had the lock may find another
	// has synced since.
	if from == healFlushWorkers {
		if !p.flushPaceOver() {
			p.healRun.flushesSkipped.Add(1)
			return nil
		}
		p.healRun.flushes[from].Add(1)
	}
	p.healRun.syncs[from].Add(1)
	if p.staging != nil {
		// Nothing journals the vectors kept aside: their objects reach the
		// system first.
		if err := p.writeObjectsLog(); err != nil {
			return err
		}
		if err := p.staging.WriteWAL(); err != nil {
			return errors.Wrap(err, "write the log of the vectors kept aside")
		}
	}
	if p.g != nil {
		if err := p.g.sync(); err != nil {
			return err
		}
	}
	p.dirty = false
	p.lastFlush.Store(max(1, int64(time.Since(flushEpoch))))
	return nil
}

var flushEpoch = time.Now()

// lockWrites takes the index for a writer that is not a worker of the
// healing: writeMu, and healWrites for writing, which waits for the applies
// of the workers that run and keeps new ones out until unlockWrites.
func (p *Persistent) lockWrites() {
	p.writeMu.Lock()
	p.healWrites.Lock()
}

// unlockWrites lets go of what lockWrites took.
func (p *Persistent) unlockWrites() {
	p.healWrites.Unlock()
	p.writeMu.Unlock()
}

const defaultHealFlushPace = 200 * time.Millisecond

// flushByWorker is the flush of a worker of the healing: skipped when the
// index was flushed less than a pace ago. Skipping is safe, the journal holds
// every step already; the flush only bounds it.
func (p *Persistent) flushByWorker(clock *healClock) error {
	if !p.flushPaceOver() {
		p.healRun.flushesSkipped.Add(1)
		return nil
	}
	if err := p.flush(healFlushWorkers, clock); err != nil {
		return &workerFlushError{err}
	}
	return nil
}

func (p *Persistent) flushPaceOver() bool {
	last := p.lastFlush.Load()
	if last == 0 {
		return true
	}
	pace := p.cfg.healFlushPace
	if pace == 0 {
		pace = defaultHealFlushPace
	}
	return time.Since(flushEpoch)-time.Duration(last) >= pace
}

// Shutdown writes what the index has not written yet and releases it. Its
// buckets leave the store: the index that opens them next gives them to it
// again.
func (p *Persistent) Shutdown(ctx context.Context) error {
	// Whoever waits for the brake of the healing is let go first: the workers
	// it waits for are about to end.
	p.mu.RLock()
	p.stopBrake()
	p.mu.RUnlock()
	// What runs in the background ends first: it takes the locks below.
	p.stopMaintenance()
	p.lockWrites()
	defer p.unlockWrites()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.teardown(ctx)
}

// Drop releases the index and removes its directory and its buckets, under
// a mark that whoever opens the index after a drop that did not end goes on
// from (persistent_marks.go).
func (p *Persistent) Drop(ctx context.Context) error {
	p.mu.RLock()
	p.stopBrake()
	p.mu.RUnlock()
	p.stopMaintenance()
	p.lockWrites()
	defer p.unlockWrites()
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.teardown(ctx); err != nil {
		return err
	}
	// The mark first: a drop that does not end is ended by whoever opens the
	// index, which without it would find an index with no meta, or one whose
	// meta tells of buckets that are gone.
	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return errors.Wrap(err, "mark the drop of the index")
	}
	if err := p.putMark(dropMarkFile); err != nil {
		return errors.Wrap(err, "mark the drop of the index")
	}
	return p.removeAll(ctx)
}

// teardown closes the index. The caller holds writeMu and mu.
func (p *Persistent) teardown(ctx context.Context) error {
	if p.closed {
		return nil
	}
	p.stopBrake()
	p.closed = true
	// A pass that waits for a backup to let go ends: the index is closed.
	p.releaseBackup()
	// Nothing of a closed index is pending.
	p.watch.close()
	var first error
	keep := func(err error) {
		if first == nil {
			first = err
		}
	}
	if p.g != nil {
		if p.failed != nil {
			// What a write left halfway is not written down as the index:
			// the meta stays as the last flush left it.
			keep(p.g.release(ctx))
		} else {
			keep(p.g.close(ctx))
		}
		p.g = nil
	}
	keep(p.closeStaging(ctx))
	return first
}
