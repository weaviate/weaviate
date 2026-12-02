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

//go:build postingedgebench && darwin

package postingedge

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// The part of the harness of the ingest at 1M (bench_heal1m_test.go) that
// only the tree of the prototype has, the one whose index heals by blocks
// (PersistentConfig.blockHeal, Persistent.healStats): with it, PE_HEAL turns
// the healing on, settled is when no recent vector is left, and a query is
// readied as SearchByVector readies it there. The other trees build without
// this file and have no healing.
//
// Parameters, from the environment:
//   - PE_HEAL: heal by blocks, with the defaults of the prototype.
//   - PE_HEAL_WORKERS: its workers, the default of the prototype if 0.
//   - PE_HEAL_TIMING: the workers, and the callers that cross blocks
//     themselves, split their wall time by what they wait for and do
//     (healConfig.timing, grow_heal_timing.go), for the diagnosis of
//     heal1m/diag; off unless set. The counts of the blocks and of the
//     workers are there either way.
//
// The knobs the prototype adds (the votes, the brake and its cap) are left at
// their defaults: set them here, from the environment, if a run needs
// another value, and name them in the map it returns.

func init() {
	heal1mHooks = &heal1mHooksT{
		configure: func(t *testing.T, cfg *PersistentConfig) map[string]any {
			heal := &healConfig{}
			set := map[string]any{"blockHeal": "on, the defaults of the prototype"}
			if workers := nightEnvInt(t, "PE_HEAL_WORKERS", 0); workers > 0 {
				heal.workers = int(workers)
				set["workers"] = workers
			}
			if os.Getenv("PE_HEAL_TIMING") != "" {
				heal.timing = true
				set["timing"] = true
			}
			cfg.blockHeal = heal
			return set
		},
		stats: func(p *Persistent) (int, any, bool) {
			counts, on := p.healStats()
			return counts.RecentVectors, counts, on
		},
		searcher: func(g *growIndex, s *fetchedSearch) {
			if heal := g.heal; heal != nil && heal.cfg.demandQueries {
				s.record = heal.record
			}
		},
		report: func(t *testing.T, counts any) {
			if s, ok := counts.(growHealStats); ok {
				heal1mReportHeal(t, s)
			}
		},
	}
}

// heal1mReportHeal logs what the healing did, by recent vector settled, what
// its workers counted of themselves, and, timed, the split of their wall
// time and of that of the callers that crossed blocks.
func heal1mReportHeal(t *testing.T, s growHealStats) {
	t.Helper()
	settled := float64(max(s.SettledVectors, 1))
	per := func(n int64) float64 { return float64(n) / settled }
	t.Logf("heal work a recent vector settled (%d settled, %d arrived): blocks applied %.3f (seed %.3f, completions %.3f), "+
		"dropped %.3f (%d at their apply), seeds picked %.3f, vote waits %.3f | postings loaded %.2f (seeds %.2f), members "+
		"%.0f | ranked %.2f (of the seed %.2f), kept %.1f, estimators made %.3f and kept %.3f | code distances %.0f "+
		"(completions %.0f), vote entries %.0f + %.0f | exact distances %.1f (offers %.1f, flush %.1f, completions %.1f)",
		s.SettledVectors, s.Arrivals, per(s.Blocks), per(s.CentroidBlocks), per(s.Completions), per(s.BlocksAborted),
		s.AbortedAtApply, per(s.SeedPicks), per(s.VoteWaits), per(s.PostingsLoaded), per(s.SeedPostingsLoaded),
		per(s.SeedMembersLoaded+s.CompleteMembersLoaded), per(s.SeedRanked+s.CompleteRanked), per(s.SeedRankedOfSeed),
		per(s.Kept), per(s.EstimatorsMade), per(s.EstimatorsReused), per(s.CodeDistances), per(s.CompleteCodeDistances),
		per(s.VoteFirstHop), per(s.VoteSecondHop), per(s.ExactDistances), per(s.OfferExact), per(s.FlushExact),
		per(s.CompleteExact))
	t.Logf("heal store a recent vector settled: reads of member rows %.2f (%.0f B), edge rows %.2f (%.0f B), exact "+
		"vectors %.2f (to rank %.2f, offer %.2f, flush %.2f, detect %.2f), distance rows %.2f (%.0f B), vote rows %.2f "+
		"(%.0f B) | writes of lists %.2f (%.0f B, %.1f edges), marks %.2f, pending log %.0f B, rows %.0f B, journal %.0f B",
		per(s.MemberRowReads.N), per(s.MemberRowReads.Bytes), per(s.EdgeRowReads.N), per(s.EdgeRowReads.Bytes),
		per(s.VectorsRead.N), per(s.VectorReadsRank.N), per(s.VectorReadsOffer.N), per(s.VectorReadsFlush.N),
		per(s.VectorReadsDetect.N), per(s.DistsRead.N), per(s.DistsRead.Bytes), per(s.VoteRows.N), per(s.VoteRows.Bytes),
		per(s.ListsWritten.N), per(s.ListsWritten.Bytes), per(s.EdgesWritten), per(s.MarksWritten.N),
		per(s.BlockPending.Bytes), per(s.BlockRows.Bytes), per(s.BlockJournal.Bytes))
	w := s.Workers
	t.Logf("heal workers: %d wakes, %d ticks, %d of them with nothing to cross | %d steps, %d that found nothing | "+
		"flushes by the workers %d (%d synced), by the callers %d (%d), others %d (%d) | brake: %d waits, %.1f s, %d blocks "+
		"crossed by callers", w.Wakes, w.Ticks, w.WokeEmpty, w.Steps, w.EmptySteps, w.FlushesWorkers, w.SyncsWorkers,
		w.FlushesCallers, w.SyncsCallers, w.FlushesOther, w.SyncsOther, s.BrakeWaits, s.BrakeWaitTime.Seconds(),
		s.BrakeHelped)
	tm := w.Timing
	if tm == nil {
		return
	}
	split := func(of healTimeSplit, wall float64) string {
		var line strings.Builder
		for _, name := range healBucketNames {
			seconds := of.Ns[name].Seconds()
			if wall > 0 {
				fmt.Fprintf(&line, " | %s %.1f s %.1f %%", name, seconds, 100*seconds/wall)
			} else {
				fmt.Fprintf(&line, " | %s %.1f s", name, seconds)
			}
		}
		return line.String()
	}
	wall := tm.WorkerWall.Seconds()
	t.Logf("heal split of the workers, %d × %.1f s = %.1f s: %.1f s split, %.1f s not (%.1f %%)%s", tm.Workers,
		wall/float64(max(tm.Workers, 1)), wall, tm.ByWorkers.Total.Seconds(), tm.Unaccounted.Seconds(),
		100*tm.Unaccounted.Seconds()/max(wall, 1e-9), split(tm.ByWorkers, wall))
	t.Logf("heal split of the callers that crossed blocks, %.1f s, shares of it%s", tm.ByCallers.Total.Seconds(),
		split(tm.ByCallers, tm.ByCallers.Total.Seconds()))
}
