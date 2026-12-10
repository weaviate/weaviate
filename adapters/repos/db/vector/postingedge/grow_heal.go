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
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
)

// Healing by blocks, of an index that grows on disk (block-healing-design.md,
// and bench-report.md of feat/posting-edge-index, "Sanado por bloques, la
// investigación"). It is another way for a vector to come in, off unless the
// index is opened with it (growOpen.heal):
//
//   - The vector arrives without a search (provisional, arrive): it goes to
//     the posting the centroid graph gives it and is written there, with a
//     provisional list of edges read from that posting alone, and it leaves a
//     notice with every vector of that list: an inverse edge that waits in
//     memory, which a search follows when it loads the posting of the noticed
//     vector (withNotices). No list of another vector is written. The vector
//     is recent.
//   - A worker heals the lists afterwards, by blocks of postings
//     (grow_heal_block.go): the recent vectors of a block rank its members,
//     compare the best exactly, and every pair compared is offered to the
//     lists of both. The blocks are chosen around the posting with the most
//     recent vectors, by the votes of its recent vectors (grow_heal_votes.go)
//     or by the centroids, and, where that is switched on, by what a search
//     loaded (grow_heal_demand.go).
//   - In the form that worked, the default (healFormVotes), the blocks cross
//     by code: what is offered to a recent vector waits in its deposit until
//     its posting settles, and is read exactly then; the vectors of a posting
//     that settles are completed with the postings near them it did not cross
//     with (grow_heal_complete.go); and the arrivals wait while the recent
//     vectors are too many (grow_heal_brake.go).
//
// This file has what the mode keeps, the arrival, the notices, and what the
// rest of the index tells it of: a vector marked deleted or taken out, a list
// that lost an edge, a posting split, merged or retired.
//
// What is on disk of it is one file of the index, with a byte for every doc
// id: whether the vector is recent, the holes of its list, and whether a
// crossing by demand tried it in vain. A byte is written through the journal
// with the step that changes it. Everything else here is in memory and built
// again when the index opens: the notices from the lists the recent vectors
// have on disk, and the crossings from nothing.
//
// Whoever changes anything here writes alone, as for every write of the
// index; whoever reads holds what a search holds. The apply of a block is the
// one write that runs next to the readers (grow_heal_locks.go): it changes
// what is kept here with mu held for writing, and whoever reads it next to
// such an apply holds mu for reading. What the workers share while they only
// read is under pickMu.

const (
	// growHealFile holds, for every doc id, its byte of the healing.
	growHealFile = "heal.u8"
)

// growHealStats counts what the healing did since the index was opened. The
// last fields are not counts: they tell what waits now.
type growHealStats struct {
	// The arrivals: the vectors that came without a search, the rows read for
	// their provisional lists, the members scored by scan code and the
	// endpoints scored by routing code for them, the edges of those lists,
	// the notices they left, and the lists taken again under the lock because
	// the posting had been split since.
	Arrivals          int64  `json:"arrivals"`
	ArrivalRows       growIO `json:"arrivalRowReads"`
	Companions        int64  `json:"companionsScored"`
	Endpoints         int64  `json:"endpointsScored"`
	ProvisionalEdges  int64  `json:"provisionalEdges"`
	Notices           int64  `json:"notices"`
	ArrivalsReplanned int64  `json:"arrivalsReplanned"`

	// The blocks applied, those dropped because the index changed under them,
	// and the applied ones by who chose them.
	Blocks         int64 `json:"blocks"`
	BlocksAborted  int64 `json:"blocksAborted"`
	CentroidBlocks int64 `json:"centroidBlocks"`
	QueryBlocks    int64 `json:"queryBlocks"`
	OwnBlocks      int64 `json:"ownSearchBlocks"`
	// The pairs of postings the blocks of the centroids crossed: those of a
	// seed, those of two postings near each other, and the postings crossed
	// with themselves.
	Pairs         int64 `json:"pairs"`
	SeedPairs     int64 `json:"seedPairs"`
	NearPairs     int64 `json:"nearPairs"`
	SelfCrossings int64 `json:"selfCrossings"`
	// What the blocks read and computed, those that were dropped too.
	PostingsLoaded int64  `json:"postingsLoaded"`
	RowsRead       growIO `json:"rowReads"`
	VectorsRead    growIO `json:"vectorReads"`
	DistsRead      growIO `json:"distReads"`
	CodeDistances  int64  `json:"codeDistances"`
	ExactDistances int64  `json:"exactDistances"`
	GraphQueries   int64  `json:"centroidGraphQueries"`
	// The entries the crossings of the blocks applied put into lists: Entered
	// those of two vectors of different postings, into the list of a recent
	// vector or of an old one, HolesFilled those of them that took a hole,
	// and EnteredSelf those of two vectors of one posting, which are no
	// edges.
	Entered       int64 `json:"entered"`
	EnteredRecent int64 `json:"enteredRecent"`
	EnteredOld    int64 `json:"enteredOld"`
	HolesFilled   int64 `json:"holesFilled"`
	EnteredSelf   int64 `json:"enteredSelf"`
	// What the blocks applied wrote: the lists, the bytes of the healing, the
	// changes logged to what waits, the rows of edges written whole with
	// their distances, and the records of the journal.
	ListsWritten growIO `json:"listsWritten"`
	MarksWritten growIO `json:"marksWritten"`
	BlockPending growIO `json:"blockPendingLog"`
	BlockRows    growIO `json:"blockRowWrites"`
	BlockJournal growIO `json:"blockJournal"`
	// The postings settled, the recent vectors that became old with them, and
	// how far they went: the postings each crossed with since its last change,
	// added up and the most, the blocks each was the seed of, and those
	// settled because they crossed with as many as a seed may.
	Settled         int64 `json:"settled"`
	SettledVectors  int64 `json:"settledVectors"`
	SettledPairs    int64 `json:"settledPairs"`
	SettledPairsMax int64 `json:"settledPairsMax"`
	SettledBlocks   int64 `json:"settledBlocks"`
	SettledByCap    int64 `json:"settledByCap"`
	// The searches: the postings loaded that held a notice, and the notices
	// followed with them.
	NoticedLoads int64 `json:"noticedLoads"`
	NoticeEdges  int64 `json:"noticeEdges"`
	// The blocks a search chose. The records the queries left, those dropped
	// because too many waited, those a worker took, those of them with nobody
	// to heal, and the queries whose record was crossed. The searches of the
	// worker's own, the postings they loaded and what they took. The vectors
	// that ranked, recent and badly connected, the recent ones healed, the
	// badly connected ones tried in vain, and the entries those crossings put
	// into lists.
	RecordsQueued  int64         `json:"recordsQueued"`
	RecordsDropped int64         `json:"recordsDropped"`
	RecordsTaken   int64         `json:"recordsTaken"`
	RecordsEmpty   int64         `json:"recordsEmpty"`
	QueriesCrossed int64         `json:"queriesCrossed"`
	OwnSearches    int64         `json:"ownSearches"`
	OwnSearchLoads int64         `json:"ownSearchLoads"`
	OwnSearchTime  time.Duration `json:"ownSearchNs"`
	DemandRecent   int64         `json:"demandRecentRanked"`
	DemandBad      int64         `json:"demandBadlyConnectedRanked"`
	DemandHealed   int64         `json:"demandHealed"`
	DemandTried    int64         `json:"demandTriedInVain"`
	DemandEntered  int64         `json:"demandEntered"`

	// The votes (grow_heal_votes.go): the recounts, one a seed that planned,
	// the rows of edges they read for the lists of the old vectors of their
	// first hop, the entries they went through in the first hop and in the
	// second, the seeds that waited because a posting their votes chose was in
	// a block in flight, and the seeds settled before a block for having
	// nobody left to cross with. VoteParks are the seeds that waited and are
	// not picked again while the posting they waited for is taken, and
	// VoteKept the blocks made with the votes of a block of their seed that
	// waited, not counted again.
	VoteRecounts  int64  `json:"voteRecounts"`
	VoteRows      growIO `json:"voteRowReads"`
	VoteFirstHop  int64  `json:"voteFirstHopEntries"`
	VoteSecondHop int64  `json:"voteSecondHopEntries"`
	VoteWaits     int64  `json:"voteSeedsThatWaited"`
	VoteParks     int64  `json:"voteSeedsParked"`
	VoteKept      int64  `json:"voteSeedsThatKeptVotes"`
	// The crossing by code (healBlock.decide, offerByCode, flush): the exact
	// vectors read for entries an old list took, and those read when the
	// deposits of a posting that settles were read into the lists of its
	// recent vectors.
	InverseReads int64 `json:"inverseExactReads"`
	SettleReads  int64 `json:"settleExactReads"`
	// The completions (grow_heal_complete.go): the vectors of the postings
	// settled that were checked, the badly covered among them, the
	// completions applied, the postings they loaded, the entries they put
	// into lists, and the queries of the centroid graph for the nearest
	// postings of the vectors checked.
	CompleteChecked int64 `json:"completeChecked"`
	CompleteBad     int64 `json:"completeBadlyCovered"`
	Completions     int64 `json:"completions"`
	CompleteLoads   int64 `json:"completePostingsLoaded"`
	CompleteEntered int64 `json:"completeEntered"`
	CompleteGraph   int64 `json:"completeGraphQueries"`
	// The completion with the rule of the batch (healCompleteBatch): the
	// queries of the centroid graph for the reach of a badly covered vector,
	// apart from those of the detection (CompleteGraph). Its completions that
	// waited for their postings, holding them, are in CompleteRequeued.
	CompleteReachGraph int64 `json:"completeReachGraphQueries"`

	PickTime  time.Duration `json:"pickNs"`
	LoadTime  time.Duration `json:"loadNs"`
	RankTime  time.Duration `json:"rankNs"`
	OfferTime time.Duration `json:"offerNs"`
	ApplyTime time.Duration `json:"applyNs"`

	// The work of the blocks by kind, for a diagnosis of the CPU a vector
	// (heal1m/diag of the experiments), the blocks dropped too unless told:
	// what a reader divides by the recent vectors settled. A block of the
	// votes is of the kind of the centroids (a seed).
	//
	// The seeds picked, those whose votes ended without a block because the
	// seed was retired (stale) or was not open any more (gone); the blocks
	// dropped, by kind, and those of them dropped at their apply; the
	// completions that found nobody badly covered, and those that waited in
	// line again for their postings.
	SeedPicks          int64 `json:"seedPicks"`
	VoteStale          int64 `json:"voteStale"`
	VoteGone           int64 `json:"voteGone"`
	AbortedSeedBlocks  int64 `json:"abortedSeedBlocks"`
	AbortedCompletions int64 `json:"abortedCompletions"`
	AbortedAtApply     int64 `json:"abortedAtApply"`
	CompleteNoneBad    int64 `json:"completeNoneBadlyCovered"`
	CompleteRequeued   int64 `json:"completeRequeued"`
	// CompleteFoundAgain counts the completions whose detection ended and
	// that were emptied before their block took its postings: a vector of
	// them left the index (forgetCompleting), and they were found again.
	CompleteFoundAgain int64 `json:"completeFoundAgain"`
	// The postings a block of a seed loaded and their members, and the
	// members the completions loaded (their postings are CompleteLoads).
	SeedPostingsLoaded    int64 `json:"seedPostingsLoaded"`
	SeedMembersLoaded     int64 `json:"seedMembersLoaded"`
	CompleteMembersLoaded int64 `json:"completeMembersLoaded"`
	// Who ranked: the recent vectors of a block of a seed, those of them of
	// the seed, those of the blocks applied, and the badly covered of a
	// completion; the candidates they kept; and the estimators made for them
	// and those kept from a crossing before (healConfig.keepEstimators).
	SeedRanked        int64 `json:"seedRanked"`
	SeedRankedOfSeed  int64 `json:"seedRankedOfSeed"`
	SeedRankedApplied int64 `json:"seedRankedApplied"`
	CompleteRanked    int64 `json:"completeRanked"`
	Kept              int64 `json:"candidatesKept"`
	EstimatorsMade    int64 `json:"estimatorsMade"`
	EstimatorsReused  int64 `json:"estimatorsReused"`
	// EstimatorsNotKept counts the estimators made for a recent vector in its
	// first crossing that were not kept because the cap was reached
	// (healConfig.estimatorBudget): they are made again in its next blocks.
	EstimatorsNotKept int64 `json:"estimatorsNotKept"`
	// The distances by code of the completions (of CodeDistances), and the
	// distances of two centroids the order of the votes took. The exact
	// distances (ExactDistances) by where: the offers of a crossing, the
	// flush of the deposits of a seed that settles, and the completions.
	CompleteCodeDistances int64 `json:"completeCodeDistances"`
	VoteCentroidDistances int64 `json:"voteCentroidDistances"`
	OfferExact            int64 `json:"offerExactDistances"`
	FlushExact            int64 `json:"flushExactDistances"`
	CompleteExact         int64 `json:"completeExactDistances"`
	// The reads of the store by kind: the rows of members (of the blocks and
	// of the seeds of the votes) and of edges (RowsRead, apart), and the
	// exact vectors (VectorsRead) by what for: to rank, for the offers, for
	// the flush of the deposits, and to detect the badly covered.
	MemberRowReads    growIO `json:"memberRowReads"`
	EdgeRowReads      growIO `json:"edgeRowReads"`
	VectorReadsRank   growIO `json:"vectorReadsToRank"`
	VectorReadsOffer  growIO `json:"vectorReadsToOffer"`
	VectorReadsFlush  growIO `json:"vectorReadsToFlush"`
	VectorReadsDetect growIO `json:"vectorReadsToDetect"`
	// What of the exact vectors and of the distances of the lists
	// (VectorsRead, DistsRead) the completions read, those to detect too;
	// and the lists the blocks took with their distances to offer to, read
	// from the store (DistsRead) or found waiting in memory.
	CompleteVectorReads growIO `json:"completeVectorReads"`
	CompleteDistReads   growIO `json:"completeDistReads"`
	ListsTaken          int64  `json:"listsTaken"`
	// EdgesWritten is the entries of the lists the blocks applied wrote
	// (ListsWritten).
	EdgesWritten int64 `json:"edgesWritten"`
	// The rows the blocks read with no lock of the index held, by posting
	// (grow_heal_prefetch.go): those used; those not, because the rows of
	// the posting were written, or its count of members changed, since they
	// were planned (read again under the lock); those with nothing written
	// whose read failed or did not run, the index closing (read again under
	// the lock); those read that the block did not come to use (it was
	// dropped, or the posting retired); and the
	// postings loaded, or rows of the votes read, under the lock with
	// nothing planned for them while the reads are on. PrefetchWasted is
	// what was read and not used, and PrefetchTime the time of the reads.
	PrefetchHits      int64         `json:"prefetchHits"`
	PrefetchMisses    int64         `json:"prefetchMisses"`
	PrefetchUnread    int64         `json:"prefetchUnread"`
	PrefetchUnused    int64         `json:"prefetchUnused"`
	PrefetchUnplanned int64         `json:"prefetchUnplanned"`
	PrefetchWasted    growIO        `json:"prefetchWasted"`
	PrefetchTime      time.Duration `json:"prefetchNs"`
	// The members of the postings the blocks and the votes took from memory
	// (grow_heal_kept.go), those of them of the seeds of the votes, those read
	// from their rows and kept, and those taken from memory checked against
	// their rows (healConfig.verifyKept).
	KeptHits     int64 `json:"keptHits"`
	KeptSeedHits int64 `json:"keptSeedHits"`
	KeptMisses   int64 `json:"keptMisses"`
	KeptVerified int64 `json:"keptVerified"`
	// The distances of the lists the blocks took from memory
	// (grow_heal_dists.go), and those of them checked against their bucket
	// (healConfig.verifyDists): of the lists with edges, as DistsRead.
	DistsKept     growIO `json:"distsKept"`
	DistsVerified int64  `json:"distsVerified"`
	// The times the backlog emptied and what the healing kept for it was let
	// go (growHeal.countLetGo).
	LetGoes int64 `json:"letGoes"`

	// The merges of the cleanup (growHeal.merged): those the healing was told
	// of, and the members that came from the posting merged away old and held,
	// made recent again (requeued) as an arrival is, and the holes their
	// lists had, which their crossings fill as those of any recent vector. The
	// blocks applied in which one of them ranked, and how many ranked in
	// those; the blocks of a seed whose recent vectors were all requeued ones,
	// which only the merges brought, and how long they took, from their pick
	// to their apply; and the requeued vectors that became old.
	Merges             int64         `json:"merges"`
	Requeued           int64         `json:"requeued"`
	RequeuedHoles      int64         `json:"requeuedHoles"`
	RequeuedBlocks     int64         `json:"requeuedBlocks"`
	RequeuedRanked     int64         `json:"requeuedRanked"`
	RequeuedOnlyBlocks int64         `json:"requeuedOnlyBlocks"`
	RequeuedOnlyTime   time.Duration `json:"requeuedOnlyNs"`
	RequeuedHealed     int64         `json:"requeuedHealed"`

	// The vectors the cleanup took out of what the healing keeps
	// (growHeal.forget), and the recent vectors it looked at for them: those
	// whose deposit or notices it took them out of, or looked for them in.
	Forgotten     int64 `json:"forgotten"`
	ForgetVisited int64 `json:"forgetRecentsVisited"`

	// Workers is what the workers and the callers that cross blocks counted
	// of themselves (grow_heal_timing.go): not of the blocks, and filled by
	// Persistent.healStats.
	Workers healWorkerStats `json:"workers"`

	// The brake (grow_heal_brake.go): the callers that waited for it and how
	// long in all, the blocks crossed by callers that waited with no worker
	// to wait for, the vectors let in past B because nothing could heal, the
	// arrivals that left more recent vectors than B but for what the merges
	// brought, and the merges whose members, made recent again with no wait,
	// took the backlog past B. Then what it reads now: B, and the backlog, the
	// recent vectors and those let in that have not arrived, those let in
	// apart, and the most recent vectors at once since the index opened.
	BrakeWaits       int64         `json:"brakeWaits"`
	BrakeWaitTime    time.Duration `json:"brakeWaitNs"`
	BrakeHelped      int64         `json:"brakeBlocksCrossedByCallers"`
	BrakeGaveWay     int64         `json:"brakeLetInPastB"`
	BrakeOver        int64         `json:"brakeArrivalsPastB"`
	BrakeMergesPastB int64         `json:"brakeMergesPastB"`
	BrakeCap         int           `json:"brakeB"`
	BrakeBacklog     int           `json:"brakeBacklog"`
	BrakeAdmitted    int           `json:"brakeLetInNotArrived"`
	BrakeMostRecent  int           `json:"brakeMostRecent"`

	// What waits now: the recent vectors, the open postings, the notices held
	// in memory, the recent vectors that keep their nearest in memory, the
	// old lists with holes that no crossing tried in vain, the records of
	// queries in line, and how long ago the oldest recent vector came.
	RecentVectors  int           `json:"recentVectors"`
	OpenPostings   int           `json:"openPostings"`
	NoticesHeld    int           `json:"noticesHeld"`
	CandidateLists int           `json:"candidateLists"`
	HoledLists     int           `json:"holedLists"`
	RecordsWaiting int           `json:"recordsWaiting"`
	OldestRecent   time.Duration `json:"oldestRecentNs"`
	// And of the form that worked: the recent vectors that hold a deposit, or
	// keep their estimator, and the completions that wait for a worker.
	Deposits           int `json:"deposits"`
	KeptEstimators     int `json:"keptEstimators"`
	CompletionsWaiting int `json:"completionsWaiting"`
	// The completions a worker took and has not ended, and the postings the
	// blocks in flight hold: what is crossed now.
	CompletionsInFlight int `json:"completionsInFlight"`
	BusyPostings        int `json:"busyPostings"`
	// ReservedPostings is, in the batch form of the completion, the postings
	// held now for completions that wait for them.
	ReservedPostings int `json:"reservedPostings"`
	// The heap of the members kept in memory now, the most it was since the
	// index opened, and the postings kept.
	KeptBytes     int64 `json:"keptBytes"`
	KeptPeakBytes int64 `json:"keptPeakBytes"`
	KeptPostings  int   `json:"keptPostings"`
	// The heap of the distances of the edges kept in memory now
	// (grow_heal_dists.go), and the most it was since the index opened.
	DistsBytes     int64 `json:"distsBytes"`
	DistsPeakBytes int64 `json:"distsPeakBytes"`
	// The heap of the estimators the recent vectors keep, with their vectors,
	// now and the most it was since the index opened, and the cap.
	KeptEstimatorBytes     int64 `json:"keptEstimatorBytes"`
	KeptEstimatorPeakBytes int64 `json:"keptEstimatorPeakBytes"`
	EstimatorBudget        int64 `json:"estimatorBudget"`
	// The index of the deposits by member (healHolders): its heap now, and
	// the entries of deposits it holds.
	DepositIndexBytes   int64 `json:"depositIndexBytes"`
	DepositIndexEntries int   `json:"depositIndexEntries"`
}

// add adds what a block counted to the counts.
func (s *growHealStats) add(o *growHealStats) {
	s.Blocks += o.Blocks
	s.BlocksAborted += o.BlocksAborted
	s.CentroidBlocks += o.CentroidBlocks
	s.QueryBlocks += o.QueryBlocks
	s.OwnBlocks += o.OwnBlocks
	s.Pairs += o.Pairs
	s.SeedPairs += o.SeedPairs
	s.NearPairs += o.NearPairs
	s.SelfCrossings += o.SelfCrossings
	s.PostingsLoaded += o.PostingsLoaded
	s.RowsRead.add(int(o.RowsRead.N), int(o.RowsRead.Bytes))
	s.VectorsRead.add(int(o.VectorsRead.N), int(o.VectorsRead.Bytes))
	s.DistsRead.add(int(o.DistsRead.N), int(o.DistsRead.Bytes))
	s.CodeDistances += o.CodeDistances
	s.ExactDistances += o.ExactDistances
	s.GraphQueries += o.GraphQueries
	s.Entered += o.Entered
	s.EnteredRecent += o.EnteredRecent
	s.EnteredOld += o.EnteredOld
	s.HolesFilled += o.HolesFilled
	s.EnteredSelf += o.EnteredSelf
	s.ListsWritten.add(int(o.ListsWritten.N), int(o.ListsWritten.Bytes))
	s.BlockPending.add(int(o.BlockPending.N), int(o.BlockPending.Bytes))
	s.BlockRows.add(int(o.BlockRows.N), int(o.BlockRows.Bytes))
	s.BlockJournal.add(int(o.BlockJournal.N), int(o.BlockJournal.Bytes))
	s.Settled += o.Settled
	s.SettledVectors += o.SettledVectors
	s.SettledPairs += o.SettledPairs
	s.SettledPairsMax = max(s.SettledPairsMax, o.SettledPairsMax)
	s.SettledBlocks += o.SettledBlocks
	s.SettledByCap += o.SettledByCap
	s.RecordsTaken += o.RecordsTaken
	s.RecordsEmpty += o.RecordsEmpty
	s.QueriesCrossed += o.QueriesCrossed
	s.OwnSearches += o.OwnSearches
	s.OwnSearchLoads += o.OwnSearchLoads
	s.OwnSearchTime += o.OwnSearchTime
	s.DemandRecent += o.DemandRecent
	s.DemandBad += o.DemandBad
	s.DemandHealed += o.DemandHealed
	s.DemandTried += o.DemandTried
	s.DemandEntered += o.DemandEntered
	s.VoteRecounts += o.VoteRecounts
	s.VoteRows.add(int(o.VoteRows.N), int(o.VoteRows.Bytes))
	s.VoteFirstHop += o.VoteFirstHop
	s.VoteSecondHop += o.VoteSecondHop
	s.VoteWaits += o.VoteWaits
	s.VoteParks += o.VoteParks
	s.VoteKept += o.VoteKept
	s.InverseReads += o.InverseReads
	s.SettleReads += o.SettleReads
	s.CompleteChecked += o.CompleteChecked
	s.CompleteBad += o.CompleteBad
	s.Completions += o.Completions
	s.CompleteLoads += o.CompleteLoads
	s.CompleteEntered += o.CompleteEntered
	s.CompleteGraph += o.CompleteGraph
	s.CompleteReachGraph += o.CompleteReachGraph
	s.PickTime += o.PickTime
	s.LoadTime += o.LoadTime
	s.RankTime += o.RankTime
	s.OfferTime += o.OfferTime
	s.ApplyTime += o.ApplyTime
	s.SeedPicks += o.SeedPicks
	s.VoteStale += o.VoteStale
	s.VoteGone += o.VoteGone
	s.AbortedSeedBlocks += o.AbortedSeedBlocks
	s.AbortedCompletions += o.AbortedCompletions
	s.AbortedAtApply += o.AbortedAtApply
	s.CompleteNoneBad += o.CompleteNoneBad
	s.CompleteRequeued += o.CompleteRequeued
	s.CompleteFoundAgain += o.CompleteFoundAgain
	s.SeedPostingsLoaded += o.SeedPostingsLoaded
	s.SeedMembersLoaded += o.SeedMembersLoaded
	s.CompleteMembersLoaded += o.CompleteMembersLoaded
	s.SeedRanked += o.SeedRanked
	s.SeedRankedOfSeed += o.SeedRankedOfSeed
	s.SeedRankedApplied += o.SeedRankedApplied
	s.CompleteRanked += o.CompleteRanked
	s.Kept += o.Kept
	s.EstimatorsMade += o.EstimatorsMade
	s.EstimatorsReused += o.EstimatorsReused
	s.EstimatorsNotKept += o.EstimatorsNotKept
	s.CompleteCodeDistances += o.CompleteCodeDistances
	s.VoteCentroidDistances += o.VoteCentroidDistances
	s.OfferExact += o.OfferExact
	s.FlushExact += o.FlushExact
	s.CompleteExact += o.CompleteExact
	s.MemberRowReads.add(int(o.MemberRowReads.N), int(o.MemberRowReads.Bytes))
	s.EdgeRowReads.add(int(o.EdgeRowReads.N), int(o.EdgeRowReads.Bytes))
	s.VectorReadsRank.add(int(o.VectorReadsRank.N), int(o.VectorReadsRank.Bytes))
	s.VectorReadsOffer.add(int(o.VectorReadsOffer.N), int(o.VectorReadsOffer.Bytes))
	s.VectorReadsFlush.add(int(o.VectorReadsFlush.N), int(o.VectorReadsFlush.Bytes))
	s.VectorReadsDetect.add(int(o.VectorReadsDetect.N), int(o.VectorReadsDetect.Bytes))
	s.CompleteVectorReads.add(int(o.CompleteVectorReads.N), int(o.CompleteVectorReads.Bytes))
	s.CompleteDistReads.add(int(o.CompleteDistReads.N), int(o.CompleteDistReads.Bytes))
	s.ListsTaken += o.ListsTaken
	s.EdgesWritten += o.EdgesWritten
	s.PrefetchHits += o.PrefetchHits
	s.PrefetchMisses += o.PrefetchMisses
	s.PrefetchUnread += o.PrefetchUnread
	s.PrefetchUnused += o.PrefetchUnused
	s.PrefetchUnplanned += o.PrefetchUnplanned
	s.PrefetchWasted.add(int(o.PrefetchWasted.N), int(o.PrefetchWasted.Bytes))
	s.PrefetchTime += o.PrefetchTime
	s.KeptHits += o.KeptHits
	s.KeptSeedHits += o.KeptSeedHits
	s.KeptMisses += o.KeptMisses
	s.KeptVerified += o.KeptVerified
	s.DistsKept.add(int(o.DistsKept.N), int(o.DistsKept.Bytes))
	s.RequeuedBlocks += o.RequeuedBlocks
	s.RequeuedRanked += o.RequeuedRanked
	s.RequeuedOnlyBlocks += o.RequeuedOnlyBlocks
	s.RequeuedOnlyTime += o.RequeuedOnlyTime
}

// healRecord is what a query handed over: the postings its search loaded
// (grow_heal_demand.go).
type healRecord struct {
	posts []uint32
}

// healArrival is the working memory of the provisional list of one vector.
type healArrival struct {
	dp        diskPosting
	byCode    topK
	nearest   topK
	seen      map[uint32]struct{}
	endpoints []uint32
	dists     []float32
}

// growHeal is the healing by blocks of an index that grows on disk.
type growHeal struct {
	g   *growIndex
	cfg healConfig
	// mu is for what the healing keeps in memory, the bytes and the maps
	// below, against the apply of a block, which changes them next to the
	// searches and to the reads of the other workers (grow_heal_locks.go).
	// stripes are the locks of the postings that apply writes.
	mu      sync.RWMutex
	stripes healStripes
	// file holds the byte of every doc id, and state has them in memory.
	file  *os.File
	state []uint8
	// recents has what is kept of every recent vector, and postings of every
	// open posting: the ones that hold a recent vector.
	recents  map[uint32]*healRecent
	postings map[uint32]*healPosting
	// changes numbers the changes of the open postings (healPosting.change).
	changes uint64
	// deletes counts the vectors marked deleted. The votes a seed counted
	// are of the vectors held then, which a recent vector or an old one of its
	// first hop may leave (healPosting.votedDeletes).
	deletes uint64
	// notices has, by noticed doc, the recent vectors that left it a notice,
	// and noticedIn, by posting, how many notices its members hold.
	notices   map[uint32][]uint32
	noticedIn map[uint32]int
	// holedIn counts, by posting, its old vectors whose list has holes and
	// that no crossing by demand tried in vain.
	holedIn map[uint32]int
	// parents has, at every posting born of a split, the posting that was
	// split plus one, and 0 at any other (parentOf): whoever crossed with
	// the parent has crossed with it. A slice by posting id, which are dense:
	// crossedIn reads it for every posting a pick looks at, with pickMu held,
	// and as a Go map those reads were three quarters of the 6.1 s of map
	// lookups of pickVotes in a CPU profile of an import at 300k (group 2 of
	// the round of 10 December; the user's order of that night).
	parents []uint32
	// demand counts the recent vectors and the old ones healWaits tells of: a
	// query hands over what it loaded only while it is not zero.
	demand atomic.Int64
	// live counts the postings that are not retired, and brake is the brake
	// on the arrivals, nil without one (grow_heal_brake.go). progress counts
	// the blocks applied, for whoever waits for the brake to see that the
	// workers are healing.
	live     int
	brake    *healBrake
	progress atomic.Int64
	// completions has the vectors of the postings settled that wait to be
	// completed (grow_heal_complete.go), the oldest first, and completing
	// those in flight. Both are read and changed under pickMu only, the
	// writer's reads too: a worker lets go of a completion with nothing of
	// the index held (requeueCompletion, completed).
	completions []*healCompletion
	completing  map[*healCompletion]struct{}
	// completionMarks has, with healConfig.markCompletions, the vectors the
	// completion found badly covered and those it completed; nil without it.
	completionMarks *healCompletionMarks

	// pickMu is for what the workers share while they hold what a search
	// holds: the postings that are in a block in flight, the nearest postings
	// of every open one, the line of the recent vectors that wait for a
	// search of the worker, and whose turn it is.
	pickMu sync.Mutex
	busy   map[uint32]struct{}
	// reserved has, by posting, how many completions of the batch form wait
	// for it (grow_heal_complete.go, reserve): no new block of a seed takes it
	// meanwhile. Empty in today's form.
	reserved map[uint32]int32
	line     []uint32
	lineAt   int
	turn     uint64
	// awaited has, under pickMu, the postings a seed waits for
	// (healPosting.waits): their release wakes the workers (freeAwaited).
	awaited map[uint32]struct{}
	// seedLooks keeps the seeds a pick of the votes looked at, with their
	// buffers, for the next pick (lookSeeds).
	seedLooks sync.Pool
	// marksOut, under the lock of the healing held for writing, is where the
	// bytes of the healing set go instead of to the store: those of the apply
	// of a block, worked out before its step, which writes them
	// (growHeal.change, growHeal.write). Nil otherwise.
	marksOut *[]healMark

	// centroidVecs has the centroids decoded so far, by posting, and
	// centroidMu guards it: the workers read it next to each other with
	// pickMu released. A centroid never changes while its posting is live (a
	// split gives new postings), so one is decoded once (centroidOf), from
	// within a read hold, and dropPosting, with the index held for writing,
	// forgets that of a retired posting. Its heap is that of a float32 vector
	// a live posting at most.
	centroidMu   sync.RWMutex
	centroidVecs [][]float32

	// records has what the queries handed over and no worker took yet, and
	// wake, when set, tells whoever runs the workers that one came.
	records    chan *healRecord
	recordPool sync.Pool
	wake       func()
	// picked is called by a worker right after it picked a block, with none
	// of the locks of the healing held: it tells the next worker. It never
	// waits and takes no lock.
	picked func()

	arrivals sync.Pool // *healArrival
	// blockFree has the blocks done, with their buffers, for the next ones
	// (takeBlock, putBlock): a sync.Pool would lose them to the collector.
	// They are let go once the backlog is empty (letGoOfBlocks).
	blockMu   sync.Mutex
	blockFree []*healBlock
	// recentN is how many vectors are recent (len(recents)), set by whoever
	// changes recents, for those that read it holding nothing of the index.
	recentN atomic.Int64

	// kept has, by posting, the members the healing keeps in memory
	// (grow_heal_kept.go), and keptMu guards it: the workers fill it next to
	// each other, within their read holds, and whoever writes the row of
	// members of a posting, or retires it, forgets them; all of them are let
	// go once the backlog is empty (letGoOfBlocks). keptBytes is its heap,
	// keptPeak the most it was, and keptPostings the postings kept.
	keptMu       sync.RWMutex
	kept         []*healKept
	keptBytes    int64
	keptPeak     int64
	keptPostings int

	// dists has, by doc id, the distances of the edges the index wrote or the
	// blocks read while the backlog lasts (grow_heal_dists.go), nil when there
	// is none; distsFill has a lock a stripe for those that fill it, distsPeak
	// the most it took, and distsVerified the reads of it checked against the
	// bucket (healConfig.verifyDists).
	dists         atomic.Pointer[healEdgeDists]
	distsFill     [healStripeCount]sync.Mutex
	distsPeak     atomic.Int64
	distsVerified atomic.Int64

	// letGoes counts the times the backlog emptied and letGoOfBlocks let go
	// of something it kept for it (countLetGo); letGoLog has when its last
	// line was and the count it said, under its lock.
	letGoes atomic.Int64
	// blockPostings is how many postings the blocks picked from now on have,
	// their seed with them: cfg.blockPostings when the healing opens, and
	// what a change of the class sets (setBlockPostings). A pick reads it
	// once, and its block keeps what it read (healBlock.size).
	blockPostings atomic.Int32
	letGoLog      struct {
		sync.Mutex
		at     time.Time
		logged int64
	}

	// estBytes is the heap of the estimators the recent vectors keep, with
	// their vectors (healRecent.estBytes), and estPeak the most it was: under
	// mu.
	estBytes, estPeak int64

	// holders indexes the deposits the recent vectors keep by member
	// (grow_heal_holders.go): whose deposit holds a doc id. Changed by the
	// writer only, with what it keeps of the deposits.
	holders healHolders

	// statsMu is for stats. What the searches count is apart, since they run
	// next to each other.
	statsMu        sync.Mutex
	stats          growHealStats
	noticedLoads   atomic.Int64
	noticeEdges    atomic.Int64
	recordsQueued  atomic.Int64
	recordsDropped atomic.Int64
}

// openHeal ends the opening of an index that heals by blocks: it reads the
// byte of every doc id and builds what the healing keeps in memory. A nil
// config leaves the index without it, as every index was.
//
// What a process that died left is taken as it is: the vectors that were
// recent are recent, with the lists they have on disk and a notice for every
// edge of them, and their postings are open with nothing crossed.
func (g *growIndex) openHeal(cfg *healConfig) error {
	if cfg == nil {
		return nil
	}
	switch {
	case !g.consolidated():
		return errors.New("the edges of the index are a value per list: it does not heal by blocks")
	case g.haloed() || g.noCodes:
		return errors.Wrap(ErrNotSupported, "healing by blocks of an index whose postings carry their halo")
	case g.frozen:
		return errors.New("the index was laid out again to be searched: it does not grow, nor heal")
	}
	h := &growHeal{
		g: g, cfg: *cfg,
		recents: make(map[uint32]*healRecent), postings: make(map[uint32]*healPosting),
		notices: make(map[uint32][]uint32), noticedIn: make(map[uint32]int), holedIn: make(map[uint32]int),
		busy:       make(map[uint32]struct{}),
		completing: make(map[*healCompletion]struct{}),
	}
	if err := h.cfg.validate(); err != nil {
		return errors.Wrap(err, "healing by blocks")
	}
	h.blockPostings.Store(int32(h.cfg.blockPostings))
	h.arrivals.New = func() any { return &healArrival{seen: make(map[uint32]struct{})} }
	h.recordPool.New = func() any { return &healRecord{} }
	if h.cfg.demandQueries {
		h.records = make(chan *healRecord, h.cfg.records)
	}
	if h.cfg.markCompletions {
		h.completionMarks = newHealCompletionMarks()
	}

	path := filepath.Join(g.dir, growHealFile)
	raw, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "read the marks of the healing")
	}
	if h.file, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644); err != nil {
		return errors.Wrap(err, "open the marks of the healing")
	}
	h.state = make([]uint8, len(g.live))
	copy(h.state, raw)
	now := h.cfg.now().UnixNano()
	side := g.st.side
	for docID, b := range h.state {
		if b == 0 {
			continue
		}
		if !g.live[docID] || (g.deleted != nil && g.deleted[docID]) {
			// A doc that left while the index did not heal, or that was marked
			// deleted in a step of its own that the step of its byte did not
			// follow: it is neither recent nor does anybody fill its holes.
			if _, err := h.file.WriteAt([]byte{0}, int64(docID)); err != nil {
				_ = h.file.Close()
				return errors.Wrapf(err, "clear the mark of doc %d", docID)
			}
			h.state[docID] = 0
			continue
		}
		p := side.postingOf[docID]
		if b&healRecentBit != 0 {
			hp := h.open(p)
			hp.recent++
			if b&healKeptBit != 0 {
				hp.kept++
			}
			hp.oldest = now
			h.recents[uint32(docID)] = &healRecent{at: now, since: hp.change, keeps: b&healKeptBit != 0}
			h.line = append(h.line, uint32(docID))
			h.demand.Add(1)
		} else if healWaits(b) {
			h.holedIn[p]++
			h.demand.Add(1)
		}
	}
	// The notices, from the lists the recent vectors have on disk: one row
	// an open posting.
	open := make([]uint32, 0, len(h.postings))
	for p := range h.postings {
		open = append(open, p)
	}
	slices.Sort(open)
	for _, p := range open {
		_, ids, lists, err := g.readEdges(p)
		if err != nil {
			_ = h.file.Close()
			return err
		}
		for i, docID := range ids {
			r := h.recents[uint32(docID)]
			if r == nil {
				continue
			}
			r.left = lists[i]
			if r.keeps {
				// The list a merge left it with, as the merge noticed it.
				r.left = h.leftOf(p, lists[i])
			}
			h.notice(uint32(docID), r.left)
		}
	}
	h.holders.grow(len(h.state))
	h.recentN.Store(int64(len(h.recents)))
	for _, retired := range g.retired {
		if !retired {
			h.live++
		}
	}
	if h.cfg.brakeEvery > 0 {
		h.brake = newHealBrake(h.cfg.brakeEvery, h.live, len(h.recents))
	}
	g.heal = h
	return nil
}

// setBlockPostings has the blocks picked from now on have n postings, their
// seed with them. The blocks in flight keep the size they were picked with.
func (h *growHeal) setBlockPostings(n int) error {
	if n < minHealBlock || n > maxHealBlock {
		return errors.Errorf("a block of %d postings: a block has from %d to %d", n, minHealBlock, maxHealBlock)
	}
	h.blockPostings.Store(int32(n))
	return nil
}

// blockSize is how many postings a block picked now has, its seed with them.
// A pick reads it once.
func (h *growHeal) blockSize() int {
	return int(h.blockPostings.Load())
}

// open returns what is kept of an open posting, which it opens if it was not.
func (h *growHeal) open(p uint32) *healPosting {
	hp := h.postings[p]
	if hp == nil {
		h.changes++
		hp = &healPosting{change: h.changes}
		h.postings[p] = hp
	}
	return hp
}

// changed notes that an open posting changed: what it crossed with it has to
// cross again. When it crossed with each stays (crossedAt, selfAt): it is
// still true of the recent vectors that were in it then.
func (h *growHeal) changed(hp *healPosting) {
	h.changes++
	hp.change = h.changes
	hp.crossed = hp.crossed[:0]
	hp.self = false
}

// extend gives the bytes room for the doc ids [0, keys).
func (h *growHeal) extend(keys int) {
	if keys <= len(h.state) {
		return
	}
	state := make([]uint8, keys)
	copy(state, h.state)
	h.state = state
	h.holders.grow(keys)
	h.extendDists(keys)
}

// set gives a doc its byte, in memory and, with the step that runs, in its
// file; for the apply of a block, before its step, the byte goes to marksOut,
// and that step writes it. The doc is in a posting.
func (h *growHeal) set(docID uint32, b uint8) error {
	old := h.state[docID]
	if old == b {
		return nil
	}
	if out := h.marksOut; out != nil {
		*out = append(*out, healMark{docID: docID, b: b})
	} else if err := h.g.writeFile(growTargetHeal, []byte{b}, int64(docID)); err != nil {
		return errors.Wrapf(err, "write the mark of the healing of doc %d", docID)
	}
	h.state[docID] = b
	was, is := healWaits(old), healWaits(b)
	if was != is {
		p := h.g.st.side.postingOf[docID]
		if is {
			h.holedIn[p]++
		} else if h.holedIn[p]--; h.holedIn[p] <= 0 {
			delete(h.holedIn, p)
		}
	}
	wanted, wants := was || old&healRecentBit != 0, is || b&healRecentBit != 0
	switch {
	case wants && !wanted:
		h.demand.Add(1)
	case wanted && !wants:
		h.demand.Add(-1)
	}
	h.statsMu.Lock()
	h.stats.MarksWritten.add(1, 1)
	h.statsMu.Unlock()
	return nil
}

// notice leaves a notice of a recent vector with each of the given ones.
func (h *growHeal) notice(recent uint32, noticed []uint32) {
	postingOf := h.g.st.side.postingOf
	for _, u := range noticed {
		h.notices[u] = append(h.notices[u], recent)
		h.noticedIn[postingOf[u]]++
	}
}

// dropNotices takes away the notices a recent vector left.
func (h *growHeal) dropNotices(recent uint32, r *healRecent) {
	if r == nil {
		return
	}
	postingOf := h.g.st.side.postingOf
	for _, u := range r.left {
		list := h.notices[u]
		at := slices.Index(list, recent)
		if at < 0 {
			// The noticed vector left the index, and its notices with it.
			continue
		}
		if list = slices.Delete(list, at, at+1); len(list) == 0 {
			delete(h.notices, u)
		} else {
			h.notices[u] = list
		}
		p := postingOf[u]
		if h.noticedIn[p]--; h.noticedIn[p] <= 0 {
			delete(h.noticedIn, p)
		}
	}
	r.left = nil
}

// withNotices lays the edges of a posting a search fetched out again with the
// notices its members hold after their own edges, if they hold any, and has
// the posting the search visits read them from there: a notice is followed as
// one more edge of the noticed vector. What the index holds of the edges of
// the posting, which is what the writes read, stays as it was fetched. The
// caller holds what a search holds; the notices are read, and copied, under
// the lock of the healing.
func (h *growHeal) withNotices(p uint32, dp *diskPosting) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.noticedIn[p] == 0 {
		return
	}
	n := len(dp.docIDs)
	dp.noticedStart, dp.noticed = resized(dp.noticedStart, n+1), dp.noticed[:0]
	dp.noticedStart[0] = 0
	added := 0
	for i, docID := range dp.docIDs {
		dp.noticed = append(dp.noticed, dp.edges[dp.edgeStart[i]:dp.edgeStart[i+1]]...)
		if list := h.notices[uint32(docID)]; len(list) > 0 {
			dp.noticed = append(dp.noticed, list...)
			added += len(list)
		}
		dp.noticedStart[i+1] = uint32(len(dp.noticed))
	}
	if added == 0 {
		return
	}
	dp.post.edges, dp.post.edgeStart = dp.noticed, dp.noticedStart
	h.noticedLoads.Add(1)
	h.noticeEdges.Add(int64(added))
}

// provisional is the plan of a vector that arrives without a search, once
// the centroid graph gave it its posting: the provisional list of its edges,
// read from that posting alone. Of the members of the posting, the nearest
// by their scan codes are its companions; of the endpoints of the edges of
// its companions, the nearest by the routing codes the index keeps in memory
// are the list, with the distance the code tells. No exact vector is read and
// no other posting is loaded. It writes nothing, as every plan: the caller
// holds what a search holds, and the posting is read locked, as a search
// reads it (readPosting).
func (h *growHeal) provisional(plan *growPlan) error {
	g := h.g
	st := g.st
	p := uint32(plan.entry[0])
	sc := h.arrivals.Get().(*healArrival)
	defer h.arrivals.Put(sc)
	dp := &sc.dp
	dp.bytes = [3]int{}
	if err := h.readPosting(p, dp, nil); err != nil {
		return err
	}
	plan.arrival, plan.arrivalRows = p, dp.bytes[diskBlockMembers]+dp.bytes[diskBlockEdges]
	plan.neighbors, plan.dists = plan.neighbors[:0], plan.dists[:0]
	plan.companions, plan.endpoints = 0, 0

	scan := scanCodec(st).NewEstimator(plan.vector)
	words := g.meta.ScanCodeWords
	sc.byCode.reset(h.cfg.companions)
	for i, docID := range dp.docIDs {
		if docID == plan.docID || !g.holds(docID) {
			// A member that is marked deleted gives nobody its edges.
			continue
		}
		dist, err := scan.Distance(dp.codes[i*words : (i+1)*words])
		if err != nil {
			return errors.Wrapf(err, "estimate the distance from doc %d to doc %d", plan.docID, docID)
		}
		sc.byCode.push(uint64(i), dist)
		plan.companions++
	}
	clear(sc.seen)
	sc.endpoints = sc.endpoints[:0]
	side := st.side
	for _, companion := range sc.byCode.items {
		for _, endpoint := range dp.edgesOfMember(int(companion.id)) {
			if _, twice := sc.seen[endpoint]; twice {
				continue
			}
			sc.seen[endpoint] = struct{}{}
			// A neighbor is a vector the index holds, outside the posting.
			if uint64(endpoint) == plan.docID || !g.holds(uint64(endpoint)) || side.postingOf[endpoint] == p {
				continue
			}
			sc.endpoints = append(sc.endpoints, endpoint)
		}
	}
	plan.endpoints = len(sc.endpoints)
	if len(sc.endpoints) == 0 {
		return nil
	}
	routing := scan
	if st.scanQuantizer != nil {
		routing = st.quantizer.NewEstimator(plan.vector)
	}
	sc.dists = resized(sc.dists, len(sc.endpoints))
	if err := side.score(routing, sc.endpoints, sc.dists); err != nil {
		return err
	}
	sc.nearest.reset(g.meta.Neighbors)
	for i, endpoint := range sc.endpoints {
		sc.nearest.push(uint64(endpoint), sc.dists[i])
	}
	for _, neighbor := range sc.nearest.sorted() {
		plan.neighbors, plan.dists = append(plan.neighbors, neighbor.id), append(plan.dists, neighbor.dist)
	}
	return nil
}

// arrive is the writes of a vector that arrives without a search, inside
// their step: the vector in its posting, as an insert writes it
// (growIndex.applyWrites), with its provisional list as its list of edges,
// and the byte that tells it is recent. It enters the list of nobody: each
// vector of its list holds a notice of it in memory instead. Then the split
// of its posting and the rows of edges that are due, as for any insert.
func (h *growHeal) arrive(ctx context.Context, plan *growPlan) error {
	g := h.g
	st := g.st
	docID, vector := plan.docID, plan.vector
	p := uint32(plan.entry[0])
	g.begin(plan)
	replanned := plan.arrival != p
	if replanned {
		// An insert of its batch split the posting the plan read, and the
		// vector goes to another: its list is taken from that one.
		if err := h.provisional(plan); err != nil {
			return err
		}
	}
	g.stats.AssignTime += plan.assignTime
	reads, bytes, err := g.counted()
	if err != nil {
		return err
	}

	clock := time.Now()
	routingCode := st.quantizer.Encode(vector)
	scanCode := routingCode
	if st.scanQuantizer != nil {
		scanCode = st.scanQuantizer.Encode(vector)
	}
	// Of its provisional list, those the index still holds, outside its
	// posting. Their distances are the estimates of the code: its first
	// crossing replaces the list, with exact ones.
	edges := make([]uint32, 0, len(plan.neighbors))
	edgeDists := make([]float32, 0, len(plan.neighbors))
	for i, u := range plan.neighbors {
		if !g.holds(u) || st.side.postingOf[u] == p {
			continue
		}
		edges, edgeDists = append(edges, uint32(u)), append(edgeDists, plan.dists[i])
	}
	member := growMemberValue(docID, scanCode)
	g.membersWritten(p)
	if err := g.postings.SetAdd(diskKey(p, diskBlockMembers), [][]byte{member}); err != nil {
		return errors.Wrapf(err, "write doc %d to posting %d", docID, p)
	}
	if err := g.posts.Put(growDocKey(docID), growUint32Value(p)); err != nil {
		return errors.Wrap(err, "write the posting map")
	}
	routingValue := growCodeValue(routingCode)
	if err := g.routing.Put(growDocKey(docID), routingValue); err != nil {
		return errors.Wrap(err, "write a routing code")
	}
	if err := g.edgeStore.add(p, docID, edges, edgeDists); err != nil {
		return err
	}
	raw := make([]byte, 4*len(vector))
	for i, x := range vector {
		putFloat32(raw[4*i:], x)
	}
	at := docID
	if g.meta.VectorGen > 0 {
		at = uint64(g.nextSlot)
	}
	delete(g.prefetched, docID)
	if err := g.writeVector(raw, int64(at)*int64(len(raw))); err != nil {
		return errors.Wrapf(err, "write the vector of doc %d", docID)
	}
	if g.meta.VectorGen > 0 {
		if err := g.takeSlot(docID); err != nil {
			return err
		}
	}
	g.stats.MemberRow.add(1, len(member))
	g.stats.MemberMap.add(1, 4)
	g.stats.MemberRouting.add(1, len(routingValue))
	g.stats.MemberVector.add(1, len(raw))
	words := st.side.codeWords
	copy(st.side.codes[int(docID)*words:(int(docID)+1)*words], routingCode)
	st.side.postingOf[docID] = p
	// Whoever reads the bytes of doc ids it did not find in a posting may
	// read next to the write (growIndex.liveMu).
	g.liveMu.Lock()
	g.live[docID] = true
	g.liveMu.Unlock()
	g.size[p]++
	g.meta.Live++
	// As an insert does (growIndex.applyWrites): its distance to the centroid
	// of its posting goes to the histogram, and a far vector to the list.
	if err := g.farArrived(docID, p, vector, scanCode); err != nil {
		return err
	}
	if err := g.setBuilt(docID, g.held()); err != nil {
		return err
	}
	g.stats.Inserted++
	g.lastPosting, g.lastEdges = p, edges
	if err := h.came(p, uint32(docID), edges, plan.admitted); err != nil {
		return err
	}
	plan.admitted = false
	g.stats.WriteTime += time.Since(clock)
	h.statsMu.Lock()
	h.stats.Arrivals++
	h.stats.ArrivalRows.add(2, plan.arrivalRows)
	h.stats.Companions += int64(plan.companions)
	h.stats.Endpoints += int64(plan.endpoints)
	h.stats.ProvisionalEdges += int64(len(edges))
	h.stats.Notices += int64(len(edges))
	if replanned {
		h.stats.ArrivalsReplanned++
	}
	h.statsMu.Unlock()

	if int(g.size[p]) > g.meta.Threshold {
		if g.sharedWrite() {
			// Never: an insert that splits its posting holds the index for
			// writing (growIndex.sharesInsert).
			return errors.Errorf("doc %d arrived next to the searches and splits posting %d", docID, p)
		}
		clock = time.Now()
		if err := g.split(ctx, p); err != nil {
			return errors.Wrapf(err, "split posting %d", p)
		}
		readsAfter, bytesAfter, err := g.counted()
		if err != nil {
			return err
		}
		g.stats.StoreSplit.add(int(readsAfter-reads), int(bytesAfter-bytes))
		reads, bytes = readsAfter, bytesAfter
		g.stats.SplitTime += time.Since(clock)
	}
	clock = time.Now()
	if err := g.edgeStore.settle(); err != nil {
		return err
	}
	readsAfter, bytesAfter, err := g.counted()
	if err != nil {
		return err
	}
	g.stats.StoreRows.add(int(readsAfter-reads), int(bytesAfter-bytes))
	g.stats.RowTime += time.Since(clock)

	if g.sinceCycle++; g.sinceCycle >= growCycleEvery {
		if g.sharedWrite() && !g.shared {
			// Never: the insert that is due a cycle of the store of the index
			// holds the index for writing (growIndex.sharesInsert).
			return errors.Errorf("doc %d arrived next to the searches and is due a cycle of the store", docID)
		}
		clock = time.Now()
		g.sinceCycle = 0
		g.cycle()
		g.stats.CycleTime += time.Since(clock)
	}
	return nil
}

// came notes that a vector arrived in posting p with the given provisional
// list: it is recent, its posting is open and has changed, every vector of
// its list holds a notice of it, and it is last in the line of those that
// wait for a search of the worker. admitted tells that the brake let it in
// before its plan, and counts it as arrived.
func (h *growHeal) came(p, docID uint32, edges []uint32, admitted bool) error {
	now := h.cfg.now().UnixNano()
	// With the lock of the healing held for writing: the workers read what
	// it keeps next to an insert that writes next to the searches
	// (grow_insert_shared.go). Its line after, under pickMu, which comes
	// before it in the order of the locks (grow_heal_locks.go).
	recents, err := func() (int, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		// The byte of a doc id is cleared when its vector leaves (forget):
		// the doc id comes with nothing kept of whoever had it before.
		if err := h.set(docID, healRecentBit); err != nil {
			return 0, err
		}
		h.cameIn(p, docID, now, edges)
		h.notice(docID, edges)
		return len(h.recents), nil
	}()
	if err != nil {
		return err
	}
	h.pickMu.Lock()
	h.line = append(h.line, docID)
	h.pickMu.Unlock()
	if h.brake != nil {
		h.brake.arrived(admitted, recents)
	}
	// One more recent vector: the pending gauge rises with it.
	h.cfg.watch.poke()
	return nil
}

// cameIn notes in memory that a vector came into posting p, recent, with the
// given provisional list, at the clock's now: what is kept of it, with the
// change of its posting it came at (healRecent.since), and its posting open
// and changed.
func (h *growHeal) cameIn(p, docID uint32, now int64, edges []uint32) {
	hp := h.open(p)
	hp.recent++
	if hp.oldest == 0 {
		hp.oldest = now
	}
	h.changed(hp)
	if old := h.recents[docID]; old != nil {
		// Never, as the arrivals go: a doc id that is recent is in the index,
		// and takes no arrival. What it kept goes all the same, out of the
		// notices and the deposits by member.
		h.dropNotices(docID, old)
		h.holders.set(docID, old, nil)
		h.estBytes -= old.estBytes
	}
	h.recents[docID] = &healRecent{at: now, left: slices.Clone(edges), since: hp.change}
	h.recentN.Store(int64(len(h.recents)))
}

// heal makes a recent vector old, with the given holes in its list: its bit
// goes, with the step that runs, and so do its notices and what it keeps in
// memory, its nearest, its deposit and its estimator. Its posting has one
// recent vector less, and is no longer open if it has none.
func (h *growHeal) heal(docID uint32, holes int) error {
	if h.state[docID]&healRecentBit == 0 {
		return nil
	}
	r := h.recents[docID]
	if r != nil && r.keeps {
		h.statsMu.Lock()
		h.stats.RequeuedHealed++
		h.statsMu.Unlock()
	}
	h.dropNotices(docID, r)
	if r != nil {
		// One recent vector less: it settled, or left as it was. Its estimator
		// goes, or goes to its completion, out of the cap, and its deposit out
		// of the index by member.
		h.estBytes -= r.estBytes
		h.holders.set(docID, r, nil)
		delete(h.recents, docID)
		h.recentN.Store(int64(len(h.recents)))
		if len(h.recents) == 0 {
			h.holders.letGo()
		}
		h.cfg.watch.settledOne()
	}
	if h.brake != nil {
		h.brake.healed(len(h.recents))
	}
	if err := h.set(docID, uint8(min(max(holes, 0), healMaxHoles))<<healHolesShift); err != nil {
		return err
	}
	p := h.g.st.side.postingOf[docID]
	if hp := h.postings[p]; hp != nil {
		if r != nil && r.keeps {
			hp.kept--
		}
		if hp.recent--; hp.recent <= 0 {
			delete(h.postings, p)
		}
	}
	return nil
}

// marked notes that a vector was marked deleted, with the step that runs.
// One that was recent is old at once: nobody is given an edge to a marked
// vector, and its own list is only where the substitutes of its edges come
// from. One that had holes has none: nobody fills them.
func (h *growHeal) marked(docID uint32) error {
	h.deletes++
	if h.state[docID]&healRecentBit != 0 {
		return h.heal(docID, 0)
	}
	return h.set(docID, 0)
}

// forget notes that a vector is being taken out of the index for good, while
// it is still in its posting: the notices it held go, with it from the lists
// of those the recent vectors noticed (healRecent.left), which their votes
// read, and its byte is cleared, since its doc id is free to be given again
// and is then another vector, which nobody noticed. The nearest that the
// recent vectors keep in memory may name it: they are built again from the
// lists on disk, which the cleanup left without it (healList.seq). The
// deposits, which are only in memory, and the completions that wait, lose it
// here: whatever has its doc id next is another vector. It looks at the
// recent vectors that left it a notice and at those whose deposit holds it
// (healHolders), and at no other: not at every recent vector, which a merge
// past the brake, or an index in memory that opens, leaves far past B (D2 of
// the audit of the index in memory, TestHealForgetVisitsOnlyWhoHoldsIt).
func (h *growHeal) forget(docID uint32) error {
	if h.state[docID]&healRecentBit != 0 {
		// It was marked first, which made it old: this is for a byte nobody
		// expected.
		if err := h.heal(docID, 0); err != nil {
			return err
		}
	}
	visited := int64(0)
	if list := h.notices[docID]; len(list) > 0 {
		p := h.g.st.side.postingOf[docID]
		if h.noticedIn[p] -= len(list); h.noticedIn[p] <= 0 {
			delete(h.noticedIn, p)
		}
		delete(h.notices, docID)
		// Those that left it a notice have it in their provisional lists, once
		// a notice (notice, dropNotices), and no other recent vector has.
		for _, v := range list {
			visited++
			if r := h.recents[v]; r != nil {
				if at := slices.Index(r.left, docID); at >= 0 {
					r.left = slices.Delete(r.left, at, at+1)
				}
			}
		}
	}
	// Those whose deposit holds it, by the index of the deposits by member,
	// and no other recent vector.
	took, err := h.holders.take(docID, h.recents, func(_ uint32, r *healRecent) {
		if r.dep != nil {
			// A copy: a block in flight may share the one kept.
			r.dep = r.dep.without(docID)
		}
	})
	visited += took
	if err != nil {
		return errors.Wrapf(err, "forget doc %d", docID)
	}
	h.statsMu.Lock()
	h.stats.Forgotten++
	h.stats.ForgetVisited += visited
	h.statsMu.Unlock()
	h.forgetCompleting(docID)
	return h.set(docID, 0)
}

// holed notes that the cleanup of the deleted vectors took edges out of the
// list of a vector and gave them no substitute: the list of an old vector
// has that many holes more, and may be tried again by a crossing by demand.
// A recent vector takes whatever it is offered as it is.
func (h *growHeal) holed(docID uint32, edges int) error {
	b := h.state[docID]
	if edges <= 0 || b&healRecentBit != 0 {
		return nil
	}
	return h.set(docID, uint8(min(healHoles(b)+edges, healMaxHoles))<<healHolesShift)
}

// count tells what the healing keeps of the given members of a posting: how
// many are recent and when the oldest of those came, how many notices they
// hold, and how many are old with holes that wait.
func (h *growHeal) count(members []uint64) (recent int, oldest int64, noticed, holed int) {
	for _, docID := range members {
		b := h.state[docID]
		if b&healRecentBit != 0 {
			recent++
			if r := h.recents[uint32(docID)]; r != nil && (oldest == 0 || r.at < oldest) {
				oldest = r.at
			}
		}
		if healWaits(b) {
			holed++
		}
		noticed += len(h.notices[uint32(docID)])
	}
	return recent, oldest, noticed, holed
}

// keptIn tells how many of the given members are recent vectors a merge made
// recent again, by their bytes.
func (h *growHeal) keptIn(members []uint64) int {
	kept := 0
	for _, docID := range members {
		if b := h.state[docID]; b&healRecentBit != 0 && b&healKeptBit != 0 {
			kept++
		}
	}
	return kept
}

// split notes that posting p was split into the two postings from first on,
// whose members are the given ones: each half is open with the recent
// vectors it got, has crossed with what its parent crossed that is true of
// all of them (inherit), and remembers its parent. The lineage is forgotten,
// if nobody can ask for it, only after the halves took what they name by it.
func (h *growHeal) split(p, first uint32, halves *[2][]uint64) {
	parent := h.postings[p]
	delete(h.postings, p)
	delete(h.noticedIn, p)
	delete(h.holedIn, p)
	// One posting less and two more: B follows.
	h.postingsLive(h.live + 1)
	for c := range uint32(2) {
		child := first + c
		recent, oldest, noticed, holed := h.count(halves[c])
		if recent > 0 {
			hp := h.open(child)
			hp.recent, hp.oldest = recent, oldest
			hp.kept = h.keptIn(halves[c])
			h.inherit(hp, parent, halves[c])
		}
		if noticed > 0 {
			h.noticedIn[child] = noticed
		}
		if holed > 0 {
			h.holedIn[child] = holed
		}
		h.setParent(child, p)
	}
	h.forgetLineage()
}

// inherit gives a half of a split posting, open with the given members, what
// its parent crossed that is true of every recent vector of the half (B3 of
// the code check of the diagnosis, *mine*: the simulation never splits). What
// a posting crossed is true of every vector that was in it when it crossed,
// and a recent vector came into it at a change (healRecent.since): the half
// has crossed with every posting its parent crossed with at the change the
// last of its recent vectors came at or after, and with itself if the parent
// did, and goes to postings not crossed yet. Of what its parent crossed, it
// keeps what is true of the first of them, with the change of each, for its
// own halves. A half with a recent vector of which nothing is kept takes
// nothing.
func (h *growHeal) inherit(hp, parent *healPosting, members []uint64) {
	if parent == nil || (len(parent.crossedAt) == 0 && parent.selfAt == 0) {
		return
	}
	var earliest, latest uint64
	for _, docID := range members {
		if h.state[docID]&healRecentBit == 0 {
			continue
		}
		r := h.recents[uint32(docID)]
		if r == nil || r.since == 0 {
			return
		}
		if earliest == 0 || r.since < earliest {
			earliest = r.since
		}
		latest = max(latest, r.since)
	}
	if latest == 0 {
		return
	}
	for q, at := range parent.crossedAt {
		if at < earliest {
			continue
		}
		if hp.crossedAt == nil {
			hp.crossedAt = make(map[uint32]uint64)
		}
		hp.crossedAt[q] = at
		if at >= latest {
			hp.crossed = append(hp.crossed, q)
		}
	}
	slices.Sort(hp.crossed)
	if parent.selfAt >= earliest {
		hp.selfAt = parent.selfAt
		hp.self = parent.selfAt >= latest
	}
}

// merged notes that the given members of posting p, which was retired, are
// in posting target now, with their lists of edges (lists[i], that of
// moved[i]), and writes, with the step that runs, the bytes it changes.
//
// They came into target at one change of it. Whoever crossed with target
// before, directly or by the lineage of the splits, and not with p, has not
// met them: its recent vectors never ranked them, nor did they get those as
// inverse edges, and it still counts target as crossed, as a completion that
// waits does. So every member that came old and that the index holds is made
// recent again, as an arrival is (the user's order on the block-healing
// investigation, amendment 5): its byte, what is kept of it, a notice with
// each vector of its list the index holds outside target, the line, and the
// count of the brake. target is open with them and has changed, and its
// blocks cross it, with them ranking, against the postings their votes take,
// every pair offered to the lists of the two: whoever had crossed with target
// meets them from target's side, as it meets any vector that arrives in it.
//
// Unlike the provisional list of an arrival, the list of such a member is the
// one it had, with exact distances: it keeps it (healRecent.keeps,
// healKeptBit). Its crossings start from it, leave it on disk until its
// posting settles, and then read it with its deposit, keeping the nearest:
// an edge goes only for a nearer one, or because it leads into target, where
// it is no edge. The members that came recent stay so, and came with the
// change too. Those marked deleted stay as they are: nobody is given an edge
// to them.
func (h *growHeal) merged(target uint32, moved []uint64, lists [][]uint32) error {
	g := h.g
	// What the members hold of the healing goes with them, before a byte
	// changes: the notices they hold, and the holes that wait.
	_, _, noticed, holed := h.count(moved)
	if noticed > 0 {
		h.noticedIn[target] += noticed
	}
	if holed > 0 {
		h.holedIn[target] += holed
	}
	requeue := make([]int, 0, len(moved))
	holes := 0
	for i, docID := range moved {
		if h.state[docID]&healRecentBit != 0 || !g.holds(docID) {
			continue
		}
		holes += healHoles(h.state[docID])
		if err := h.set(uint32(docID), healRecentBit|healKeptBit); err != nil {
			return err
		}
		requeue = append(requeue, i)
	}
	h.mergedIn(target, moved, h.cfg.now().UnixNano())
	for _, i := range requeue {
		docID := uint32(moved[i])
		r := h.recents[docID]
		r.left = h.leftOf(target, lists[i])
		h.notice(docID, r.left)
	}
	if len(requeue) > 0 {
		h.pickMu.Lock()
		for _, i := range requeue {
			h.line = append(h.line, uint32(moved[i]))
		}
		h.pickMu.Unlock()
		if h.brake != nil {
			h.brake.requeued(len(h.recents))
		}
	}
	h.statsMu.Lock()
	h.stats.Merges++
	h.stats.Requeued += int64(len(requeue))
	h.stats.RequeuedHoles += int64(holes)
	h.statsMu.Unlock()
	return nil
}

// mergedIn is merged in memory, once the bytes are written: every member that
// came recent, those that were and those made recent again (whose byte is
// recent and of which nothing is kept yet), makes target open, and came with
// its change; of those made recent again, at the clock's now, it keeps that
// they keep their lists. It returns how many it made recent again.
func (h *growHeal) mergedIn(target uint32, moved []uint64, now int64) int {
	recent, oldest, _, _ := h.count(moved)
	if recent == 0 {
		return 0
	}
	hp := h.open(target)
	hp.recent += recent
	hp.kept += h.keptIn(moved)
	h.changed(hp)
	requeued := 0
	for _, docID := range moved {
		if h.state[docID]&healRecentBit == 0 {
			continue
		}
		if r := h.recents[uint32(docID)]; r != nil {
			r.since = hp.change
			continue
		}
		h.recents[uint32(docID)] = &healRecent{at: now, since: hp.change, keeps: true}
		requeued++
	}
	h.recentN.Store(int64(len(h.recents)))
	if requeued > 0 && (oldest == 0 || now < oldest) {
		oldest = now
	}
	if oldest != 0 && (hp.oldest == 0 || oldest < hp.oldest) {
		hp.oldest = oldest
	}
	return requeued
}

// leftOf returns the vectors of a list of a vector of posting p that the
// index holds outside p: those a notice of it goes to.
func (h *growHeal) leftOf(p uint32, list []uint32) []uint32 {
	g := h.g
	left := make([]uint32, 0, len(list))
	for _, u := range list {
		if g.holds(uint64(u)) && g.st.side.postingOf[u] != p {
			left = append(left, u)
		}
	}
	return left
}

// retired notes that a posting holds no member any more, the cleanup of the
// deleted vectors emptied it or merged it into another: one live posting
// less.
func (h *growHeal) retired(p uint32) {
	h.dropPosting(p)
	h.postingsLive(h.live - 1)
}

// dropPosting forgets what the healing keeps of a posting that is retired.
// The caller writes alone.
func (h *growHeal) dropPosting(p uint32) {
	h.centroidMu.Lock()
	if int(p) < len(h.centroidVecs) {
		h.centroidVecs[p] = nil
	}
	h.centroidMu.Unlock()
	h.forgetMembers(p)
	delete(h.postings, p)
	delete(h.noticedIn, p)
	delete(h.holedIn, p)
	h.forgetLineage()
}

// forgetLineage forgets whose child every posting is once nobody can ask for
// it: no posting is open, and no completion waits or is in flight, to be
// completed by what its posting crossed with. One in flight may go stale and
// be found again from the start (requeueCompletion), with the lineage
// (crossedIn): B1 of the code check of the diagnosis. The completions are
// read under pickMu, as the workers change them with nothing of the index
// held. The caller writes alone.
func (h *growHeal) forgetLineage() {
	if len(h.postings) > 0 {
		return
	}
	h.pickMu.Lock()
	completing := len(h.completions) > 0 || len(h.completing) > 0
	h.pickMu.Unlock()
	if !completing {
		clear(h.parents)
	}
}

// parentOf returns the posting q was split from, and whether it was born of
// a split the lineage remembers. The caller holds what a pick holds, or
// writes alone.
func (h *growHeal) parentOf(q uint32) (uint32, bool) {
	if int(q) >= len(h.parents) || h.parents[q] == 0 {
		return 0, false
	}
	return h.parents[q] - 1, true
}

// setParent notes that posting child was split from posting p. The caller
// writes alone.
func (h *growHeal) setParent(child, p uint32) {
	if n := int(child) + 1; n > len(h.parents) {
		from := len(h.parents)
		h.parents = slices.Grow(h.parents, n-from)[:n]
		clear(h.parents[from:])
	}
	h.parents[child] = p + 1
}

// centroidOf returns the centroid of live posting p, decoded the first time it
// is asked for and kept (centroidVecs). The vector is shared: whoever gets it
// does not change it. The caller holds what a search holds.
func (h *growHeal) centroidOf(p uint32) ([]float32, error) {
	h.centroidMu.RLock()
	if int(p) < len(h.centroidVecs) {
		if vec := h.centroidVecs[p]; vec != nil {
			h.centroidMu.RUnlock()
			return vec, nil
		}
	}
	h.centroidMu.RUnlock()
	vec, err := h.g.st.centroids.vector(p)
	if err != nil {
		return nil, err
	}
	h.centroidMu.Lock()
	if int(p) >= len(h.centroidVecs) {
		h.centroidVecs = append(h.centroidVecs, make([][]float32, int(p)+1-len(h.centroidVecs))...)
	}
	h.centroidVecs[p] = vec
	h.centroidMu.Unlock()
	return vec, nil
}

// postingsLive notes how many postings are live: B of the brake follows them.
func (h *growHeal) postingsLive(live int) {
	h.live = live
	if h.brake != nil {
		h.brake.postings(live)
	}
}

// close lets go of the file of the healing.
func (h *growHeal) close() error {
	if h.file == nil {
		return nil
	}
	return h.file.Close()
}

// snapshot returns the counts of the healing, with what waits now. The caller
// holds what a search holds; what waits is read under the lock of the
// healing.
func (h *growHeal) snapshot() growHealStats {
	h.statsMu.Lock()
	stats := h.stats
	h.statsMu.Unlock()
	stats.NoticedLoads, stats.NoticeEdges = h.noticedLoads.Load(), h.noticeEdges.Load()
	stats.RecordsQueued, stats.RecordsDropped = h.recordsQueued.Load(), h.recordsDropped.Load()
	h.mu.RLock()
	stats.RecentVectors, stats.OpenPostings = len(h.recents), len(h.postings)
	oldest := int64(0)
	for _, r := range h.recents {
		if r.cand != nil {
			stats.CandidateLists++
		}
		if r.dep != nil {
			stats.Deposits++
		}
		if r.est != nil {
			stats.KeptEstimators++
		}
		if oldest == 0 || r.at < oldest {
			oldest = r.at
		}
	}
	for _, n := range h.noticedIn {
		stats.NoticesHeld += n
	}
	for _, n := range h.holedIn {
		stats.HoledLists += n
	}
	stats.DepositIndexBytes, stats.DepositIndexEntries = h.holders.bytes(), h.holders.used
	stats.KeptEstimatorBytes, stats.KeptEstimatorPeakBytes = h.estBytes, h.estPeak
	stats.EstimatorBudget = h.cfg.estimatorBudget
	h.mu.RUnlock()
	stats.RecordsWaiting = len(h.records)
	stats.KeptBytes, stats.KeptPeakBytes, stats.KeptPostings = h.keptHeap()
	stats.DistsBytes, stats.DistsPeakBytes = h.distsHeap()
	stats.DistsVerified = h.distsVerified.Load()
	stats.LetGoes = h.letGoes.Load()
	h.pickMu.Lock()
	stats.CompletionsWaiting, stats.ReservedPostings = len(h.completions), len(h.reserved)
	stats.CompletionsInFlight, stats.BusyPostings = len(h.completing), len(h.busy)
	h.pickMu.Unlock()
	if oldest != 0 {
		stats.OldestRecent = time.Duration(h.cfg.now().UnixNano() - oldest)
	}
	if h.brake != nil {
		b := h.brake.snapshot()
		stats.BrakeWaits, stats.BrakeWaitTime, stats.BrakeHelped = b.waits, b.waited, b.helped
		stats.BrakeGaveWay, stats.BrakeOver, stats.BrakeMergesPastB = b.gaveWay, b.over, b.mergesPast
		stats.BrakeCap, stats.BrakeBacklog, stats.BrakeAdmitted = b.cap, b.recent+b.admitted, b.admitted
		stats.BrakeMostRecent = b.mostSeen
	}
	return stats
}
