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
// distance, a backup. Multi-vectors and distances other than cosine are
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
	// writes, so nothing changes between the two.
	writeMu sync.Mutex
	// mu guards what a search reads. The searches hold it for reading, and
	// so does the search of an insert. Whatever changes what they read holds
	// it for writing: the writes of an insert, a delete, the build of the
	// base, the teardown.
	mu sync.RWMutex
	// deliverMu is held for writing by a batch that delivers after it lets
	// the index go (persistent_late.go), from before it takes mu until its
	// writes are delivered: for that while what is in memory is ahead of the
	// journal. Whoever reads the index to write what it reads to the disk
	// without writeMu, the dump of the lists to the rows (dumpRoundOf), holds
	// it for reading, before mu. It is taken after writeMu.
	deliverMu sync.RWMutex
	uc        ent.UserConfig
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
	// lastInsert is when the last insert was applied, in nanoseconds of the
	// clock of the config: zero for none since the index was opened.
	lastInsert atomic.Int64
	// batches gathers the plans of the callers into batches
	// (persistent_batches.go).
	batches insertBatches
	// healWake tells the workers of the healing by blocks that there may be
	// blocks to cross (persistent_heal.go): it has room for one call a worker.
	healWake chan struct{}
	// healWorkers counts the workers of the healing that run, and
	// healedInLine the blocks crossed by callers that waited for its brake.
	healWorkers  atomic.Int32
	healedInLine atomic.Int64
	// healPaused tells that the healing is paused (PersistentConfig.healPaused)
	// until resumeHeal, and startHealers starts the workers then, nil with
	// none to start. startHealers is set before the index is shared, and read
	// under writeMu.
	healPaused   atomic.Bool
	startHealers func()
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
	// DefaultInsertSources is the most members of a loaded posting whose
	// edges the search of an insert follows: those of the best estimates
	// within the source margin (postingSearch.sourceLimit). It is the lowest
	// limit whose index, consulted with no limit, was not told apart from one
	// built with none: inside the three bands of dbpedia 1M, within the draws
	// of its session at the first million of wiki-dpr, and within the five
	// draws of today's index at 10M at every ef, with 24, 33 and 38 % more
	// inserts a second. Built with 32 the index loads faster still, and one
	// of its three draws at dbpedia is out of two bands, and at 10M its
	// recall from ef 20 to ef 40 is under the worst of the five draws; with
	// 16 it is out of the bands in two draws of two (bench-report.md of
	// feat/posting-edge-index, "El M de construir y el M de consultar" and
	// "El M de construir pasa a 64").
	DefaultInsertSources = 64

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
	// DumpInsertsPercent and DumpSeconds are when an index in memory laid out
	// by posting dumps its lists in the background (grow_dump.go, startDump):
	// once DumpInsertsPercent of its live vectors were inserted since its
	// last dump, or DumpSeconds passed, whichever comes first, if any list
	// changed. DefaultDumpInsertsPercent and DefaultDumpSeconds when 0; a
	// percentage over 100, or anything negative, is refused. The server sets
	// them from POSTINGEDGE_DUMP_INSERTS_PERCENT and POSTINGEDGE_DUMP_SECONDS.
	DumpInsertsPercent float64
	DumpSeconds        int
	// QuerySources, when positive, is the most members of a loaded posting
	// whose edges the search of a query follows: those of the best estimates
	// within the source margin (querySources, postingSearch.sourceLimit).
	// 0, the default, is no limit, as before it was a setting; a negative
	// number is refused. The server sets it from POSTINGEDGE_QUERY_SOURCES.
	// It changes no list and nothing on disk: an index opened again without
	// it searches as it did before it was set.
	QuerySources int
	// InsertSources is that limit in the search of an insert: the most
	// members of a loaded posting whose edges it follows (insertSources).
	// 0, the default, is DefaultInsertSources; a negative number is no limit.
	// The server sets it from POSTINGEDGE_INSERT_SOURCES, where no limit is
	// written 0. It is a setting of the node and not of the index: nothing
	// on disk tells it, the lists built with one limit stay as they are, and
	// an index opened again with another builds its next lists with that
	// one.
	InsertSources int

	// listEdges has the base written as the first version of the index wrote
	// it: a value per list of edges, and the exact vectors at their doc ids.
	// Only the tests set it, to have an index of then to open.
	listEdges bool
	// rowEdges has the base written with the edges of a posting in one row
	// next to its members (v5.3), the index of before the prototype of the
	// edges in memory: the tests of the rows, and the rows arm of the
	// experiments, set it. Its zero value writes an index that keeps
	// everything it consults in memory (grow_mem.go). It shapes the base
	// only: an index opens as its meta says it was written.
	rowEdges bool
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
	// The two parts of the step 2 of the windows (bench-report.md of
	// feat/posting-edge-index, "El paso 2 de las ventanas: pre-registro"),
	// which apply where the index is in memory laid out by posting, with its
	// routing codes in memory and no healing (growIndex.late). The late
	// delivery is on by default and the late split off, by the user's rule
	// evaluated on 2026-12-07 ("El split tardío: la regla"): on wiki-dpr 1M
	// the loads at recall 0.99 without the late split (66.93, three draws)
	// were nearer to those of the index with the step off (66.87, six draws)
	// than to those of the whole step 2 (68.87, three draws), and the late
	// delivery alone kept +11.9 % of the +12.8 % inserts a second of the
	// whole step on dbpedia, and +5.4 % of the +6.4 % on wiki-dpr. Only the
	// tests and the experiments set either.
	//
	// A batch of inserts writes its record to the journal, the log of its
	// lists and its writes to the buckets after it lets the index go, and
	// before its callers return (Persistent.applyLate): with the index held
	// it changes what is in memory and stages the rest, in one hold. With
	// noLateDelivery it writes them with the index held, in holds of
	// applyChunk inserts, as before, and lateSplit does nothing.
	//
	// With lateSplit, a posting that passes its threshold in such a batch
	// stays whole and is split by whoever applied the batch once it is
	// delivered: the 2-means computed with no lock held, and published in a
	// hold of its own with a record of its own (Persistent.splitLate).
	// Without it, the posting splits in the hold of its batch, as before.
	noLateDelivery bool
	lateSplit      bool
	// noMaintenance leaves out everything the index does by itself, in the
	// background and in line with its writes, for the tests and the
	// experiments that call it themselves. noBackground leaves out only what
	// runs in the background: the writes still pay their share of the
	// passes that are on.
	noMaintenance bool
	noBackground  bool
	// rescoreCopies has the search of an insert keep a copy of every exact
	// vector its rescore reads, as it did until the plan read those of the
	// neighbors it chose once the search is done, which are the ones its
	// writes use (growIndex.captureChosen). The two grow the same index, to
	// the last list and distance, and the copies are most of the bytes an
	// insert allocates (82 and 89 % of them at dbpedia and wiki-dpr 1M): it
	// stays for the test that says so.
	rescoreCopies bool
	// insertSources is the most members of a loaded posting whose edges the
	// search of an insert follows: those of the best estimates within the
	// source margin (postingSearch.sourceLimit). DefaultInsertSources when
	// zero, and every member within the margin when negative.
	// querySources, when positive, is that limit in the searches of the
	// queries, which have none by default: a limit there gives more queries
	// a second in memory and takes recall at a given ef, and reads more of
	// the store at a given recall where the postings are rows.
	insertSources int
	querySources  int
	// batchClocks has the batches of the inserts add up where the time of
	// their callers goes (batchClocks). An experiment: there are none
	// without it.
	batchClocks bool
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
	// switchHook, in the tests, is called at every step of a switch to rows
	// (persistent_switch.go): waited, dumped, synced and turned.
	switchHook func(step string) error
	// baseHook, in the tests, is called at every point of the build of the
	// base and of what follows it, with what has just happened.
	baseHook func(point string) error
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
	// healPaused opens an index that heals by blocks with its healing paused,
	// for the mass load of the experiments (memedges-diag, measure 4): the
	// vectors arrive as with the healing on, recent, with their provisional
	// lists and their notices, and nothing crosses a block: the workers do
	// not start, whoever settles the index does not heal it, and the arrivals
	// meet no brake. resumeHeal ends the pause. For the experiments and the
	// tests only.
	healPaused bool
	// memPages keeps an index in memory that does not heal by blocks by doc
	// id, in pages, as before its layout by posting (growOpen.memPages): for
	// the tests, which compare the two.
	memPages bool
	// dumpEvery and dumpShare are the rule of the dump in the background, as
	// startDump reads it: DumpSeconds and DumpInsertsPercent, with their
	// defaults, unless a test sets them first; a negative dumpEvery dumps
	// only at close and before a backup.
	dumpEvery time.Duration
	dumpShare float64
	// rowDump has an index in memory laid out by posting dump its lists to the
	// rows of its store, by the rule above (grow_dump.go), where it otherwise
	// keeps the log of their changes, with checkpoints (grow_edgelog.go): the
	// dump of before, for the tests of it and of the switch to rows it
	// prepares.
	rowDump bool
	// edgeLogHold is how many postings a checkpoint of the lists reads with
	// the index held once (growOpen.edgeLogHold): the tests that change the
	// index between two postings of a checkpoint set it to 1.
	edgeLogHold int
	// edgeLogFloor is the least log a checkpoint of the lists is written for,
	// edgeLogFloor if 0, and edgeLogCheckEvery how often whoever writes them
	// in the background looks, dumpCheckEvery if 0: for the tests, which have
	// neither a megabyte of log nor a second to wait.
	edgeLogFloor      int64
	edgeLogCheckEvery time.Duration
	// edgeLogCrash, in the tests, is called at every point a process can die
	// at while it writes to the log of the lists or one of its checkpoints,
	// with how many blocks the checkpoint has written where that is the point
	// (grow_edgelog.go).
	edgeLogCrash func(point string, n int)
	// fsync, in the tests, syncs a file or a directory in the place of
	// diskio.Fsync, and tells which it was asked to (growIndex.syncMeta).
	fsync func(path string) error
}

const (
	// DefaultDumpInsertsPercent and DefaultDumpSeconds are when an index in
	// memory laid out by posting dumps its lists in the background
	// (PersistentConfig): the user's rule of 4 December, 5 % of the inserts
	// or 60 s, to be looked at again with the measure at 10M.
	DefaultDumpInsertsPercent = 5.0
	DefaultDumpSeconds        = 60
	// DefaultDumpEvery and DefaultDumpShare are the same rule as startDump
	// reads it.
	DefaultDumpEvery = DefaultDumpSeconds * time.Second
	DefaultDumpShare = DefaultDumpInsertsPercent / 100
	// dumpCheckEvery is how often whoever dumps in the background looks.
	dumpCheckEvery = time.Second
)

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
	case math.IsNaN(c.DumpInsertsPercent) || c.DumpInsertsPercent < 0 || c.DumpInsertsPercent > 100:
		return errors.Errorf("dumpInsertsPercent must be a percentage from 0 (the default, %v) to 100, got %v",
			DefaultDumpInsertsPercent, c.DumpInsertsPercent)
	case c.DumpSeconds < 0:
		return errors.Errorf("dumpSeconds must not be negative (0 is the default, %d), got %d", DefaultDumpSeconds,
			c.DumpSeconds)
	case c.QuerySources < 0:
		return errors.Errorf("querySources must not be negative (0 is no limit, the default), got %d", c.QuerySources)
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
	if c.insertSources == 0 {
		// The node's setting, unless a test set its own.
		c.insertSources = c.InsertSources
	}
	if c.insertSources == 0 {
		c.insertSources = DefaultInsertSources
	}
	if c.querySources == 0 {
		// The node's setting, unless a test set its own.
		c.querySources = c.QuerySources
	}
	if c.dumpShare == 0 {
		c.dumpShare = DefaultDumpShare
		if c.DumpInsertsPercent > 0 {
			c.dumpShare = c.DumpInsertsPercent / 100
		}
	}
	if c.dumpEvery == 0 {
		c.dumpEvery = DefaultDumpEvery
		if c.DumpSeconds > 0 {
			c.dumpEvery = time.Duration(c.DumpSeconds) * time.Second
		}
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
	if err := cfg.validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}
	if err := uc.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid user config")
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
	if noCodes && !cfg.rowEdges && !cfg.listEdges {
		// An index in memory keeps its codes there: with none, it keeps its
		// edges in rows, with their halo, as before.
		cfg.rowEdges = true
		cfg.Logger.WithFields(logrus.Fields{
			"action": "postingedge_mem_edges",
			"class":  cfg.ClassName,
			"shard":  cfg.ShardName,
			"id":     cfg.ID,
		}).Info("the posting-edge index keeps its edges in rows on disk: with rq.cacheMode none it keeps no codes in " +
			"memory, which the index with its edges in memory needs")
	}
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
	if healByDefault && cfg.blockHeal != nil {
		// An index in memory laid out by posting that has its lists on disk
		// stays as it was created, whatever its node asks for: healing by
		// blocks keeps the lists in pages by doc id, with no log and no dump,
		// and would drop every one of them to heal them all again. The
		// setting of the node is ignored for it. A config the tests set
		// themselves stays theirs.
		dir := filepath.Join(cfg.RootPath, helpers.PostingEdgeDirName(cfg.ID))
		if had, vectors := listsOnDisk(dir); had != "" {
			cfg.blockHeal = nil
			cfg.Logger.WithFields(logrus.Fields{
				"action":  "postingedge_block_heal_ignored",
				"class":   cfg.ClassName,
				"shard":   cfg.ShardName,
				"id":      cfg.ID,
				"vectors": vectors,
				"had":     had,
			}).Warnf("the posting-edge index does not heal by blocks, whatever POSTINGEDGE_BLOCK_HEAL says: it is in "+
				"memory laid out by posting and has the lists of its %d vectors on disk, in %s, which an index that "+
				"heals by blocks does not keep and would drop to build them all again. It opens as it was created, "+
				"and the setting is ignored for this index", vectors, had)
		}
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
	}
	p.plans.New = func() any { return newGrowPlan() }
	p.batches.init()
	if cfg.batchClocks {
		now := time.Now()
		p.batches.clocks = &batchClocks{at: now, since: now}
	}
	// What the index tells of itself, the healing by blocks with it.
	p.watch = newHealWatch(&p.cfg)
	if p.cfg.blockHeal != nil {
		p.cfg.blockHeal.watch = p.watch
		if p.cfg.healPaused {
			p.healPaused.Store(true)
			p.cfg.blockHeal.paused = &p.healPaused
		}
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
	building := false
	if os.IsNotExist(statErr) {
		// Without a meta, what there is of a base is of a build that did not
		// end, which left its mark. With no mark it is an index that lost its
		// meta: it is refused before anything of it is touched, the directory
		// of the index and what a build left included.
		var err error
		if building, err = p.hasMark(buildMarkFile); err != nil {
			return nil, err
		}
		if !building {
			left, err := p.leftOfABase()
			if err != nil {
				return nil, err
			}
			if len(left) > 0 {
				return nil, p.refuseWithoutMeta(left)
			}
		}
	}
	if err := os.MkdirAll(p.dir, 0o755); err != nil {
		return nil, errors.Wrap(err, "create the directory of the index")
	}
	// Whatever a build of the base left when it did not end.
	if err := os.RemoveAll(p.buildDir); err != nil {
		return nil, errors.Wrap(err, "remove what a build left")
	}

	switch {
	case statErr == nil:
		// The mark of a build that wrote its meta and died before it took
		// the mark away: the meta reaches the disk before the vectors the
		// base was built from are let go of (openLeftovers).
		if marked, err := p.hasMark(buildMarkFile); err != nil {
			return nil, err
		} else if marked {
			if err := p.baseBuilt(); err != nil {
				return nil, err
			}
		}
		if err := p.openGrown(ctx, nil); err != nil {
			return nil, errors.Wrap(err, "open the index")
		}
		// What is still kept aside is in the base already, and leaves, or
		// came while the base was built, and waits for the index to take it.
		if err := p.openLeftovers(ctx); err != nil {
			_ = p.g.release(ctx)
			return nil, errors.Wrap(err, "open the vectors kept aside")
		}
	case os.IsNotExist(statErr):
		// Without a meta there is no base: what there is of one is of a
		// build that did not end, and the vectors it was built from are
		// still kept aside.
		if building {
			if err := p.discardBase(ctx); err != nil {
				return nil, err
			}
		}
		if err := p.openStaging(ctx); err != nil {
			return nil, err
		}
		if err := p.loadStaged(); err != nil {
			_ = p.closeStaging(ctx)
			return nil, err
		}
		// A vector that was deleted while a base was built: that base is not
		// there, and neither is the vector.
		if err := p.settleGone(); err != nil {
			_ = p.closeStaging(ctx)
			return nil, err
		}
	default:
		return nil, errors.Wrap(statErr, "look for the meta of the index")
	}
	p.logHealOn()
	p.logModeOn()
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
		keepPending: true,
		journal:     true,
		noCodes:     p.noCodes,
		centroidsID: p.centroidsID(),
		// An index with no list of far vectors it can trust opens without
		// it and makes it in the background (persistent_far.go).
		farLater: true,
		// What waits of the edges takes at most its budget of heap, and no
		// table of when the edges were built is kept while nothing refreshes
		// them.
		heal:          p.cfg.blockHeal,
		memPages:      p.cfg.memPages,
		edgeLog:       !p.cfg.rowDump,
		edgeLogHold:   p.cfg.edgeLogHold,
		edgeLogFloor:  p.cfg.edgeLogFloor,
		edgeLogCrash:  p.cfg.edgeLogCrash,
		fsync:         p.cfg.fsync,
		pendingBudget: max(p.cfg.pendingBudget, 0),
		budgetRows:    max(p.cfg.budgetRows, 0),
		postingMarks:  !p.cfg.noPostingMarks,
		splitPrefetch: !p.cfg.noSplitPrefetch,
		lateDelivery:  !p.cfg.noLateDelivery,
		lateSplits:    !p.cfg.noLateDelivery && p.cfg.lateSplit,
		dropBuilt:     !p.cfg.refreshEdges,
		cycles: centroidCycles{
			tombstones: p.cfg.TombstoneCallbacks, commitLogs: p.cfg.CommitLogCallbacks,
			logThreshold: p.cfg.CommitLogThreshold, everyCycle: p.cfg.centroidsEveryCycle,
		},
	}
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
func (p *Persistent) openGrown(ctx context.Context, base *growBaseEdges) error {
	opts := p.growOpen()
	opts.baseEdges = base
	g, err := openGrowIndex(ctx, p.logger, p.dir, p.provider, searchConfig(p.uc, 0), opts)
	if err != nil {
		return err
	}
	if g.mem != nil && !g.mem.byPosting && g.heal == nil && base == nil {
		// In pages nothing of its edges was kept, and nothing would build
		// them again.
		_ = g.release(ctx)
		return errors.Wrap(ErrNotSupported, "the edges of the index were in memory alone and it opens without healing "+
			"by blocks, which would build them again: open it with BlockHeal")
	}
	g.ix.storeSearchConfig(searchConfig(p.uc, scanBitsOf(&g.meta)))
	g.insertEF = p.uc.EFConstruction
	g.captureChosen = !p.cfg.rescoreCopies
	g.insertSources = p.cfg.insertSources
	g.ix.sourceLimit.Store(int32(max(p.cfg.querySources, 0)))
	// The log of its lists, if it opened from it: what the repair below
	// changes, if anything is left to repair, is logged (grow_edgelog.go).
	if err := g.elogOpen(); err != nil {
		_ = g.release(ctx)
		return err
	}
	if g.mem != nil && g.mem.byPosting && base == nil {
		// Laid out by posting it opened from its dump: what has no list it
		// can trust is repaired with the search of the insert, before any
		// insert (grow_dump.go).
		if !g.dumpLoad.Valid && len(g.dumpLoad.repair) > 0 {
			// No log and no dump it can read: the list of every vector is
			// built again before the index opens, which takes as long as
			// inserting them did. Said before it starts, not once it is done.
			p.logger.WithFields(logrus.Fields{
				"action":  "postingedge_lists_rebuild",
				"class":   p.cfg.ClassName,
				"shard":   p.cfg.ShardName,
				"id":      p.cfg.ID,
				"vectors": len(g.dumpLoad.repair),
				"reason":  g.dumpLoad.Why,
			}).Warnf("the posting-edge index in memory has no log or dump of its lists it can read (%s): the list of "+
				"every vector, %d of them, is built again with a search each before the index opens", g.dumpLoad.Why,
				len(g.dumpLoad.repair))
		}
		if err := g.repairLists(ctx); err != nil {
			_ = g.release(ctx)
			return errors.Wrap(err, "repair the lists the dump did not have")
		}
		load := g.dumpLoad
		p.logger.WithFields(logrus.Fields{
			"action":           "postingedge_dump_load",
			"class":            p.cfg.ClassName,
			"shard":            p.cfg.ShardName,
			"id":               p.cfg.ID,
			"from":             load.From,
			"postings_read":    load.Rows,
			"bytes_read":       load.ReadBytes,
			"dump_valid":       load.Valid,
			"lists_loaded":     load.ListsLoaded,
			"lists_dropped":    load.ListsDropped(),
			"edges_dropped":    load.EdgesNotLive + load.EdgesStale,
			"vectors_repaired": load.Repaired,
			"load_seconds":     load.LoadTime.Seconds(),
			"repair_seconds":   load.RepairTime.Seconds(),
			"rows_invalid":     load.RowsInvalid,
			"edges_stale":      load.EdgesStale,
			"edges_not_live":   load.EdgesNotLive,
		}).Infof("the index in memory opened with its lists read from %s (whole: %t): %d lists loaded, %d dropped, "+
			"%d edges dropped, %d vectors repaired with the search of the insert", fromOrNone(load.From), load.Valid,
			load.ListsLoaded, load.ListsDropped(), load.EdgesNotLive+load.EdgesStale, load.Repaired)
	}
	// An index that keeps the log of its lists and has none yet, just built
	// or opened from what it had before, starts it with its first checkpoint,
	// before it takes an insert.
	if err := g.elogStart(ctx); err != nil {
		_ = g.release(ctx)
		return errors.Wrap(err, "start the log of the lists")
	}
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

	p.writeMu.Lock()
	based, err := p.admit(ids, vectors)
	if err == nil {
		// A doc id the index holds is left out: the batch is a replay of the
		// queue, or a conflict, logged (persistent_replay.go).
		ids, vectors = p.leaveOutReplayed(ids, vectors)
		if len(ids) == 0 {
			p.writeMu.Unlock()
			return nil
		}
	}
	if err != nil || !based {
		defer p.writeMu.Unlock()
		if err != nil {
			return err
		}
		// Without a base the vectors are kept aside, one after another, and
		// the one that completes the base builds it. Those after it are
		// inserted, by this caller alone.
		for i, vec := range vectors {
			if err := ctx.Err(); err != nil {
				return err
			}
			normalized := distancer.Normalize(vec)
			admitted, left, err := p.admitInLine(ctx, ids[i], normalized)
			if err != nil {
				return err
			}
			if left {
				continue
			}
			if err := p.add(ctx, ids[i], normalized, admitted); err != nil {
				return errors.Wrapf(err, "add vector of id %d", ids[i])
			}
			p.watch.inserted(1)
			if err := p.payInLine(ctx, ids[i]); err != nil {
				return err
			}
		}
		p.wakeIfDue()
		return nil
	}
	p.writeMu.Unlock()
	return p.addInBatches(ctx, ids, vectors)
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
		p.mu.Lock()
		err := p.g.extend(keysFor(last))
		p.mu.Unlock()
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

// write applies the writes of an insert whose search is done, and tells
// whether the vector went in: a doc id given since is left out. They are not
// left halfway because whoever asked stopped waiting. The caller holds
// writeMu, and mu for writing: the applier of a batch, once for all of it.
func (p *Persistent) write(ctx context.Context, g *growIndex, plan *growPlan) (bool, error) {
	ctx = context.WithoutCancel(ctx)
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
// deleted vectors out. The caller holds writeMu.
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
	p.writeMu.Unlock()
	_, counted, err = p.admitHeal(ctx, 1)
	p.writeMu.Lock()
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
		p.mu.Lock()
		err := g.extend(keysFor(id))
		p.mu.Unlock()
		if err != nil {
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
	p.mu.RLock()
	err := g.plan(ctx, plan, id, vector)
	p.mu.RUnlock()
	if err != nil {
		return err
	}

	// Its writes, in order. No search runs next to them, and they are not
	// left halfway because whoever asked stopped waiting.
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := g.apply(context.WithoutCancel(ctx), plan); err != nil {
		p.failed = err
		return err
	}
	p.dirty = true
	return nil
}

// stage keeps a vector aside while there is no base, and builds the base
// once there are enough.
func (p *Persistent) stage(ctx context.Context, id uint64, vector []float32) error {
	raw := make([]byte, 4*len(vector))
	for i, x := range vector {
		putFloat32(raw[4*i:], x)
	}
	p.mu.Lock()
	if err := p.staging.Put(growDocKey(id), raw); err != nil {
		p.mu.Unlock()
		return errors.Wrap(err, "keep the vector aside")
	}
	p.staged[id] = struct{}{}
	p.dirty = true
	due := p.baseDue()
	p.mu.Unlock()
	if !due {
		return nil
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
	p.mu.Lock()
	if p.closed || p.failed != nil || !p.baseDue() {
		p.mu.Unlock()
		return nil
	}
	ids, vectors, err := p.readStaged()
	if err == nil && len(ids) != len(p.staged) {
		err = errors.Errorf("%d vectors kept aside in the store, %d counted", len(ids), len(p.staged))
	}
	if err != nil {
		p.buildFailed = len(p.staged)
		p.mu.Unlock()
		return err
	}
	p.building = true
	p.mu.Unlock()
	defer func() {
		if err == nil {
			return
		}
		// The vectors stay aside, and those deleted meanwhile are gone.
		p.mu.Lock()
		p.building, p.buildFailed = false, len(ids)
		if settled := p.settleGone(); settled != nil {
			p.logger.Errorf("forget the vectors deleted while a base was built: %v", settled)
		}
		p.mu.Unlock()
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
	defer func() {
		if dropped := batch.Drop(ctx); err == nil && dropped != nil {
			p.logger.Warnf("drop the build of the base: %v", dropped)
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
		open: p.growOpen(), mark: buildMarkFile,
	}
	var base *growBaseEdges
	switch {
	case p.cfg.listEdges:
	case !p.cfg.rowEdges:
		// The index in memory (grow_mem.go): nothing of the edges is written,
		// and the lists of the base go to the index that opens over it. The
		// vectors by slot, as below.
		base = &growBaseEdges{}
		cfg.memEdges, cfg.baseEdges, cfg.slots = true, base, true
	default:
		// The format the experiments left as the candidate (v5.3): the edges
		// of a posting in one row, next to its members, and the vectors by
		// slot, so that they can be laid out again as the index grows.
		cfg.consolidate, cfg.rowsWithMembers, cfg.slots = DefaultConsolidate, true, true
		// With no codes in memory, every posting carries the codes of the
		// endpoints of its edges: the base is written with them, and every
		// write keeps them up.
		cfg.halo = p.noCodes
	}
	// From the mark to the first meta on disk, what there is of the base is
	// of a build that did not end, for whoever opens the index.
	if err := p.markBuild(); err != nil {
		return err
	}
	if err := writeGrowIndex(ctx, p.logger, p.dir, st, cfg, p.provider, vectorOf); err != nil {
		if discarded := p.discardBase(ctx); discarded != nil {
			p.logger.Errorf("remove a base that was not written whole: %v", discarded)
		}
		return errors.Wrap(err, "write the base")
	}
	// The meta reaches the disk before the vectors the base was built from
	// are let go of (reconcileStaged), with none of the locks of the index.
	if err := p.baseBuilt(); err != nil {
		if discarded := p.discardBase(ctx); discarded != nil {
			p.logger.Errorf("remove a base whose meta did not reach the disk: %v", discarded)
		}
		return err
	}
	_ = p.baseHook("the base is written")

	// The base becomes the index, with nobody else in. It is whole on disk:
	// what is left to do is not left halfway because whoever runs the build
	// was told to stop.
	ctx = context.WithoutCancel(ctx)
	if !holdsWriteMu {
		p.writeMu.Lock()
		defer p.writeMu.Unlock()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.building = false
	if p.closed {
		// The base is whole on disk: it is the index when the shard opens.
		return nil
	}
	// From here on the base is whole on disk, and it is what the index is:
	// whatever fails stops the index, which opens when the shard does.
	if opened := p.openGrown(ctx, base); opened != nil {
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

// Delete marks the vectors deleted. A doc id the index never held, or one
// that is deleted already, is not an error: a shard deletes from every index
// it has, and more than once.
func (p *Persistent) Delete(ids ...uint64) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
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
	defer p.mu.Unlock()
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
) ([]uint64, []float32, error) {
	// A filter that is dropped would return what the filter leaves out, and
	// nothing above the index checks.
	if allow != nil {
		return nil, nil, errors.Wrap(ErrNotSupported, "filtered search")
	}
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
	if p.g != nil {
		search := p.g.searcher()
		if heal := p.g.heal; heal != nil && heal.cfg.demandQueries {
			// Where the index heals by what its queries load, the search
			// hands that over when it ends: it does not wait for it.
			search.record = heal.record
		}
		ids, dists, err := search.run(ctx, vector, k, nil, nil)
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
		aside, asideDists, err := p.searchStaged(ctx, distancer.Normalize(vector), k)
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
	return p.searchStaged(ctx, distancer.Normalize(vector), k)
}

// searchStaged is the search while there is no base: the exact distance to
// every vector kept aside, read from its bucket.
func (p *Persistent) searchStaged(ctx context.Context, query []float32, k int) ([]uint64, []float32, error) {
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
) ([]uint64, []float32, error) {
	return nil, nil, errors.Wrap(ErrNotSupported, "search by distance")
}

// UpdateUserConfig applies a new config. What a search reads on every query
// can change at any time. What shaped what is on disk cannot.
func (p *Persistent) UpdateUserConfig(updated schemaConfig.VectorIndexConfig, callback func()) error {
	defer callback()

	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := ent.ValidateUserConfigUpdate(p.uc, updated); err != nil {
		return err
	}
	parsed := updated.(ent.UserConfig)

	p.mu.Lock()
	defer p.mu.Unlock()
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
	return p.g != nil && p.g.holds(docID)
}

func (p *Persistent) Iterate(fn func(docID uint64) bool) {
	p.mu.RLock()
	ids := make([]uint64, 0, len(p.staged))
	for id := range p.staged {
		ids = append(ids, id)
	}
	if p.g != nil {
		for id := range p.g.live {
			if p.g.holds(uint64(id)) {
				ids = append(ids, uint64(id))
			}
		}
	}
	slices.Sort(ids)
	p.mu.RUnlock()

	for _, id := range ids {
		if !fn(id) {
			return
		}
	}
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
	p.healRun.flushes[from].Add(1)
	clock.lap(healComputeFree)
	p.writeMu.Lock()
	clock.lap(healWaitFlushMu)
	defer func() {
		p.writeMu.Unlock()
		clock.lap(healFlushSync)
	}()
	if p.closed || p.failed != nil || !p.dirty {
		return nil
	}
	p.healRun.syncs[from].Add(1)
	if p.staging != nil {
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
	return nil
}

// ListFiles is of a backup, which the index does not take part in.
func (p *Persistent) ListFiles(ctx context.Context, basePath string) ([]string, error) {
	return nil, errors.Wrap(ErrNotSupported, "backup")
}

// PrepareForBackup fails rather than let a backup complete without the files
// of the index in it. An index in memory laid out by posting dumps its lists
// first (grow_dump.go), so that what is on disk is the index as it is: the
// backup itself is not supported on this branch (feat/posting-edge-backup
// has it).
func (p *Persistent) PrepareForBackup(ctx context.Context) error {
	if err := p.dumpNow(ctx); err != nil {
		return errors.Wrap(err, "dump the lists before a backup")
	}
	return errors.Wrap(ErrNotSupported, "backup")
}

// ResumeAfterBackup has nothing to resume, PrepareForBackup never succeeds.
func (p *Persistent) ResumeAfterBackup(ctx context.Context) error {
	return nil
}

// SnapshotMutableFiles fails for the same reason PrepareForBackup does.
func (p *Persistent) SnapshotMutableFiles(ctx context.Context, basePath string, dstFor func(relPath string) string) ([]string, error) {
	return nil, errors.Wrap(ErrNotSupported, "backup")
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
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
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
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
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

// fromOrNone is where the lists of an index were read from, as its line at
// the open says it.
func fromOrNone(from string) string {
	if from == "" {
		return "nowhere"
	}
	return from
}
