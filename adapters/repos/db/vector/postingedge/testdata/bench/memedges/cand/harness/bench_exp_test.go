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
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
)

// The settings of the search of an insert and of the queries, and what the
// harness reads of them (bench-report.md of feat/posting-edge-index, "El M de
// construir y el M de consultar"), over TestHeal1MGrow. Without any of these
// variables the index is the one a Persistent opens: the plan of an insert
// reads the vectors of the neighbors it chose, the search of an insert has at
// most DefaultInsertSources sources a loaded posting, and the queries have no
// limit.
//
//	PE_RESCORE_COPIES=1      the rescore of the search of an insert keeps a
//	                         copy of every vector it reads, as before
//	                         (rescoreCopies)
//	PE_INSERT_SOURCES=<M>    at most M sources a loaded posting in the search
//	                         of an insert; -1 for none (insertSources)
//	PE_QUERY_SOURCES=<M>     at most M sources a loaded posting in the searches
//	                         of the queries (querySources)
//	PE_BATCH_CLOCKS=1        the clocks of the batches of the inserts
//	                         (batchClocks), in extra.batchClocks
//	PE_PLAN_COUNTS=<N>       once settled, the first N queries planned as
//	                         inserts with the counts of their searches, none
//	                         applied: the work a loaded posting, in
//	                         inproc.planCounts
//	PE_POINTS_QUERY_SOURCES=<M>  once settled and measured, the points again
//	                         with at most M sources a loaded posting in the
//	                         queries, over the same index, in
//	                         inproc.querySources; the limit of the queries is
//	                         put back after
//	PE_ROWS_QUERY_SOURCES=<M>  after the switch to rows and its measure, the
//	                         measure of the rows again (the heap, the points
//	                         and, with PE_COLD, the cold queries at the efs
//	                         of those points) with at most M sources a loaded
//	                         posting in the queries, in
//	                         inproc.switch.rowsQuerySources; the limit of the
//	                         queries is put back after

// expConfigure reads the settings into the config of the index.
func expConfigure(t *testing.T, cfg *PersistentConfig) {
	t.Helper()
	cfg.rescoreCopies = os.Getenv("PE_RESCORE_COPIES") != ""
	cfg.insertSources = int(nightEnvInt(t, "PE_INSERT_SOURCES", 0))
	cfg.querySources = int(nightEnvInt(t, "PE_QUERY_SOURCES", 0))
	require.GreaterOrEqual(t, cfg.querySources, 0, "PE_QUERY_SOURCES")
	cfg.batchClocks = os.Getenv("PE_BATCH_CLOCKS") != ""
}

// expRecord leaves the settings the index was opened with in the extra of
// the result: insertSources is the limit its inserts search with, negative
// for none.
func expRecord(extra map[string]any, cfg *PersistentConfig) {
	insert := cfg.insertSources
	if insert == 0 {
		insert = DefaultInsertSources
	}
	extra["captureChosen"] = !cfg.rescoreCopies
	extra["insertSources"] = insert
	extra["querySources"] = cfg.querySources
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
	// SourceLimit is the limit of sources the searches of the plans ran
	// with, that of the inserts: negative for none.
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
		counts.SourceLimit = g.insertSources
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
	t.Logf("the searches of %d plans, with at most %d sources a posting (negative: no limit): %.1f loads a plan; a loaded "+
		"posting: %.1f members, %.1f sources, %.1f edges followed, %.1f to a loaded posting, %.1f seen before, %.1f new",
		counts.Plans, counts.SourceLimit, counts.LoadsAPlan, counts.MembersAPosting, counts.SourcesAPosting,
		counts.EdgesAPosting, counts.InLoadedAPosting, counts.RepeatedAPosting, counts.NewAPosting)
	return counts
}

// expQuerySources measures the points again with a limit of sources in the
// queries, over the index as it is (PE_POINTS_QUERY_SOURCES), and puts the
// limit of the queries back: what a limit in the queries gives and takes over
// this index, next to the points without it. Nil without the variable.
func expQuerySources(t *testing.T, env *memEnv, p *Persistent) *heal1mAfter {
	t.Helper()
	limit := int32(nightEnvInt(t, "PE_POINTS_QUERY_SOURCES", 0))
	if limit <= 0 {
		return nil
	}
	p.mu.RLock()
	before := p.g.ix.sourceLimit.Load()
	p.mu.RUnlock()
	p.g.ix.sourceLimit.Store(limit)
	defer p.g.ix.sourceLimit.Store(before)
	return memPoints(t, env, p, fmt.Sprintf("with at most %d sources a posting in the queries", limit))
}

// expRowsQuerySources measures the index in rows again with a limit of
// sources in the queries (PE_ROWS_QUERY_SOURCES), as memMeasure measured it
// without: the points, and the cold queries at the efs those points reach
// 0.95 and 0.99 at, which with a limit are other efs. It puts the limit of
// the queries back. Nil without the variable.
func expRowsQuerySources(t *testing.T, env *memEnv, p *Persistent, st *nightStore) *memPhase {
	t.Helper()
	limit := int32(nightEnvInt(t, "PE_ROWS_QUERY_SOURCES", 0))
	if limit <= 0 {
		return nil
	}
	p.mu.RLock()
	before := p.g.ix.sourceLimit.Load()
	p.mu.RUnlock()
	p.g.ix.sourceLimit.Store(limit)
	defer p.g.ix.sourceLimit.Store(before)
	phase := memMeasure(t, env, p, st, fmt.Sprintf("rows with at most %d sources a posting in the queries", limit))
	return &phase
}
