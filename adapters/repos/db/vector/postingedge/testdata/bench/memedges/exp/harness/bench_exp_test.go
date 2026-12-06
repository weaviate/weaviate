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

//go:build postingedgebench

package postingedge

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The switches and the outputs of the two experiments on the search of an
// insert (bench-report.md of feat/posting-edge-index, "Los dos experimentos de
// la búsqueda del insert"), over TestHeal1MGrow. All of them are off unless
// their variable is set, and a run without them is the run of always:
//
//	PE_CAPTURE_CHOSEN=1      a) the rescore of the search of an insert keeps no
//	                         copy of the vectors it reads, and the plan reads
//	                         those of the neighbors it chose (captureChosen)
//	PE_SOURCES=<M>           b) at most M sources a loaded posting, in the
//	                         searches of the inserts and of the queries
//	                         (sourceLimit)
//	PE_BATCH_CLOCKS=1        the clocks of the batches of the inserts
//	                         (batchClocks), in extra.batchClocks
//	PE_PLAN_COUNTS=<N>       once settled, the first N queries planned as
//	                         inserts with the counts of their searches, none
//	                         applied: the work a loaded posting, in
//	                         inproc.planCounts
//	PE_POINTS_ALL_SOURCES=1  with PE_SOURCES: once settled and measured, the
//	                         points again with no limit of sources in the
//	                         queries, over the index the limit built, in
//	                         inproc.allSources

// expConfigure reads the switches of the experiments into the config of the
// index.
func expConfigure(t *testing.T, cfg *PersistentConfig) {
	t.Helper()
	cfg.captureChosen = os.Getenv("PE_CAPTURE_CHOSEN") != ""
	cfg.sourceLimit = int(nightEnvInt(t, "PE_SOURCES", 0))
	require.GreaterOrEqual(t, cfg.sourceLimit, 0, "PE_SOURCES")
	cfg.batchClocks = os.Getenv("PE_BATCH_CLOCKS") != ""
}

// expRecord leaves the switches the index was opened with in the extra of
// the result.
func expRecord(extra map[string]any, cfg *PersistentConfig) {
	extra["captureChosen"] = cfg.captureChosen
	extra["sourceLimit"] = cfg.sourceLimit
}

// expPlanCounts is the work of the searches of the plans of PE_PLAN_COUNTS,
// added up and by loaded posting.
type expPlanCounts struct {
	Plans int `json:"plans"`
	// What the searches add up to (SearchStats).
	PostingsLoaded    int `json:"postingsLoaded"`
	VectorsScanned    int `json:"vectorsScanned"`
	SourcesCut        int `json:"sourcesCut"`
	EdgesFollowed     int `json:"edgesFollowed"`
	EdgesCut          int `json:"edgesCut"`
	EndpointsInLoaded int `json:"endpointsInLoaded"`
	EndpointsRepeated int `json:"endpointsRepeated"`
	EndpointsScored   int `json:"endpointsScored"`
	Rescored          int `json:"rescored"`
	// By plan and by loaded posting: the members scanned, those of them that
	// are sources, the edges followed, and the endpoints of those edges that
	// live in a posting already loaded, that were scored before, and that
	// are new and are scored.
	LoadsAPlan       float64 `json:"loadsAPlan"`
	MembersAPosting  float64 `json:"membersAPosting"`
	SourcesAPosting  float64 `json:"sourcesAPosting"`
	EdgesAPosting    float64 `json:"edgesFollowedAPosting"`
	InLoadedAPosting float64 `json:"endpointsInLoadedAPosting"`
	RepeatedAPosting float64 `json:"endpointsRepeatedAPosting"`
	NewAPosting      float64 `json:"endpointsScoredAPosting"`
	// SourceLimit is the limit of sources the searches ran with.
	SourceLimit int `json:"sourceLimit"`
}

// expCountPlans plans the first PE_PLAN_COUNTS queries as inserts, with the
// counts of their searches on, and applies none: the queries are not vectors
// of the index, as the next inserts would not be. It reads the index and
// writes nothing of it. The counts cost the search a second pass over every
// posting, which is why they are taken here and not in the timed inserts.
func expCountPlans(t *testing.T, env *memEnv, p *Persistent) *expPlanCounts {
	t.Helper()
	n := int(nightEnvInt(t, "PE_PLAN_COUNTS", 0))
	if n <= 0 {
		return nil
	}
	n = min(n, len(env.queries))
	counts := &expPlanCounts{}
	p.mu.RLock()
	err := p.usable()
	if err == nil {
		g := p.g
		counts.SourceLimit = int(g.ix.sourceLimit.Load())
		plan := newGrowPlan()
		// The doc id of a plan that is never applied: one the index does not
		// hold.
		docID := uint64(g.meta.Keys)
		for q := range n {
			var work SearchStats
			plan.work = &work
			if err = g.plan(env.ctx, plan, docID, distancer.Normalize(env.queries[q])); err != nil {
				break
			}
			counts.Plans++
			counts.PostingsLoaded += work.PostingsLoaded
			counts.VectorsScanned += work.VectorsScanned
			counts.SourcesCut += work.SourcesCut
			counts.EdgesFollowed += work.EdgesFollowed
			counts.EdgesCut += work.EdgesCut
			counts.EndpointsInLoaded += work.EndpointsInLoaded
			counts.EndpointsRepeated += work.EndpointsRepeated()
			counts.EndpointsScored += work.EndpointsScored
			counts.Rescored += work.Rescored
		}
	}
	p.mu.RUnlock()
	require.NoError(t, err, "PE_PLAN_COUNTS")
	if counts.Plans > 0 && counts.PostingsLoaded > 0 {
		loads := float64(counts.PostingsLoaded)
		counts.LoadsAPlan = loads / float64(counts.Plans)
		counts.MembersAPosting = float64(counts.VectorsScanned) / loads
		counts.SourcesAPosting = float64(counts.VectorsScanned-counts.SourcesCut) / loads
		counts.EdgesAPosting = float64(counts.EdgesFollowed) / loads
		counts.InLoadedAPosting = float64(counts.EndpointsInLoaded) / loads
		counts.RepeatedAPosting = float64(counts.EndpointsRepeated) / loads
		counts.NewAPosting = float64(counts.EndpointsScored) / loads
	}
	t.Logf("the searches of %d plans, with at most %d sources a posting (0: no limit): %.1f loads a plan; a loaded "+
		"posting: %.1f members, %.1f sources, %.1f edges followed, %.1f to a loaded posting, %.1f seen before, %.1f new",
		counts.Plans, counts.SourceLimit, counts.LoadsAPlan, counts.MembersAPosting, counts.SourcesAPosting,
		counts.EdgesAPosting, counts.InLoadedAPosting, counts.RepeatedAPosting, counts.NewAPosting)
	return counts
}

// expAllSources measures the points again with no limit of sources in the
// queries, over the index its limit built (PE_POINTS_ALL_SOURCES), and puts
// the limit back: what the limit takes from the queries, apart from what it
// took from the build. Nil without the variable or without a limit.
func expAllSources(t *testing.T, env *memEnv, p *Persistent) *heal1mAfter {
	t.Helper()
	if os.Getenv("PE_POINTS_ALL_SOURCES") == "" {
		return nil
	}
	p.mu.RLock()
	limit := p.g.ix.sourceLimit.Load()
	p.mu.RUnlock()
	if limit == 0 {
		return nil
	}
	p.g.ix.sourceLimit.Store(0)
	defer p.g.ix.sourceLimit.Store(limit)
	return memPoints(t, env, p, "with no limit of sources in the queries")
}
