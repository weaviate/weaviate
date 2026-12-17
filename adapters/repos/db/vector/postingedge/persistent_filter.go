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

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// The filtered search of the index a shard opens (integration-plan.md,
// section 8, amendment 1). A filter is the doc ids a search may return. With
// fewer allowed than the cutoff the search is flat: the routing code of every
// allowed vector ranks it, and the best are rescored; with no codes in memory
// the exact vector of every allowed vector is read instead, under a cutoff of
// its own (the user's order of 2026-11-24). With more, the index is searched
// as without a filter, and a member the filter leaves out routes and is never
// a candidate (postingSearch.allow). No path returns a doc id the filter
// leaves out.

// DefaultFlatSearchCutoff is the allowed vectors under which a filtered
// search is flat: the flatSearchCutoff of HNSW, compared the same way.
const DefaultFlatSearchCutoff = 40_000

// defaultNoneFlatCutoff is the cutoff of an index with no codes in memory,
// whose flat search reads the exact vector of every allowed vector: 2 400
// allowed, the user's decision of 2026-11-25. It is where the direct read
// stops reading fewer vectors than the index, 2 432 by linear interpolation
// in the untimed measure on 1M dbpedia (integration-plan.md, section 8),
// rounded. That measure counts reads and not bytes, and the reads of the
// index in none in it are computed from the index with its codes in memory,
// one more read per posting loaded. It is to be checked on Linux, where the
// bytes may weigh more than the count of reads.
const defaultNoneFlatCutoff = 2_400

// flatCutoff is the cutoff of the index: the default, the one the config
// gives, or none at all.
func (p *Persistent) flatCutoff() int {
	switch {
	case p.cfg.flatCutoff == 0:
		return DefaultFlatSearchCutoff
	case p.cfg.flatCutoff < 0:
		return 0
	}
	return p.cfg.flatCutoff
}

// noneFlatCutoff is the cutoff of an index with no codes in memory, whose
// flat search reads the exact vector of every allowed vector: the default,
// defaultNoneFlatCutoff, the one the config gives, or none at all.
func (p *Persistent) noneFlatCutoff() int {
	switch {
	case p.cfg.noneFlatCutoff == 0:
		return defaultNoneFlatCutoff
	case p.cfg.noneFlatCutoff < 0:
		return 0
	}
	return p.cfg.noneFlatCutoff
}

// cutoff is the cutoff of the index as it keeps its codes.
func (p *Persistent) cutoff() int {
	if p.g.noCodes {
		return p.noneFlatCutoff()
	}
	return p.flatCutoff()
}

// searchIndex is the search of an index with a base: the flat search of a
// filter that allows fewer vectors than the cutoff, and otherwise the search
// of the index, with the filter if there is one. askedEF is the ef the
// request asks for, 0 for the one of the index (Index.searchEF): both
// searches take it. The caller holds mu for reading.
func (p *Persistent) searchIndex(ctx context.Context, vector []float32, k int, allow helpers.AllowList,
	askedEF int, stats *diskSearchStats,
) ([]uint64, []float32, error) {
	if allow != nil && allow.Len() < p.cutoff() {
		return p.g.flatSearch(ctx, vector, k, p.flatRescore(k, p.g.flatBits(), askedEF), allow, stats)
	}
	search := p.g.searcher()
	search.allow = allow
	search.ef = askedEF
	if heal := p.g.heal; heal != nil && heal.cfg.demandQueries {
		// Where the index heals by what its queries load, the search hands
		// that over when it ends: it does not wait for it.
		search.record = heal.record
	}
	return search.run(ctx, vector, k, nil, stats)
}

// liveOf lists the allowed doc ids the index holds and has not marked
// deleted. An insert of a batch may be giving one of them its vector next to
// the searches: the bytes of live are read under liveMu, which the insert
// sets its byte under after it wrote the code and the slot of the doc id
// (grow_insert_shared.go), so that what is read of a doc id found live is
// what the insert wrote. The caller holds the index for reading.
func (g *growIndex) liveOf(allow helpers.AllowList) []uint32 {
	it := allow.Iterator()
	defer it.Stop()
	g.liveMu.RLock()
	defer g.liveMu.RUnlock()
	ids := make([]uint32, 0, min(allow.Len(), len(g.live)))
	for id, ok := it.Next(); ok; id, ok = it.Next() {
		if id >= uint64(len(g.live)) || !g.live[id] || g.deleted != nil && g.deleted[id] {
			continue
		}
		ids = append(ids, uint32(id))
	}
	return ids
}

// flatRescore is how many of the allowed vectors a flat search rescores, by
// the width in bits of the code that ranks them there: with the automatic
// limit, the rule of the rescore applied to that width, and at least four
// times k; with a limit of its own, that limit and at least k. ef raises it,
// the one the request asks for or the one of the index (Index.searchEF), so
// that the flat search too finds more as ef grows (integration-plan.md,
// section 8, amendment 3). The code that ranks is the routing code, 512 bits
// at 1 536 dimensions, where the rule gives 507: with the 64 it gives for the
// full code, the routing code has a ceiling of recall of 0.9255 on dbpedia
// (integration-plan.md, section 4).
func (p *Persistent) flatRescore(k, bits, askedEF int) int {
	limit, perK := p.uc.RQ.RescoreLimit, 0
	if limit == ent.RescoreLimitAuto {
		limit, perK = autoRescoreLimit(bits), autoRescorePerK
	}
	return max(limit, k, perK*k, p.g.ix.searchEF(k, askedEF))
}

// routingBitsOf is the width of the code the postings are ranked by: the
// routing code, or the full code where the routing code is no narrower.
func routingBitsOf(meta *growMeta) int {
	if meta.RoutingBits > 0 {
		return meta.RoutingBits
	}
	return scanBitsOf(meta)
}

// flatBits is the width of the code the flat search ranks the allowed
// vectors by: the routing code, which is in memory. With no codes in memory
// no code ranks them: every one is read.
func (g *growIndex) flatBits() int {
	return routingBitsOf(&g.meta)
}

// flatSearch is the flat search of a filter: every allowed doc id the index
// holds and has not marked deleted is ranked by its routing code, which is in
// memory; the best rescore of them are rescored with their exact vectors, all
// of them where there are no more than that; and the best k of those are the
// answer. It loads no posting. With no codes in memory nothing ranks them:
// the exact vector of every one is read, once, in parallel within the budget
// of the query, and the answer is the exact one (the direct read, by the
// user's order of 2026-11-24, which replaced the ranking by the full codes of
// the postings of amendment 3).
func (g *growIndex) flatSearch(ctx context.Context, vector []float32, k, rescore int, allow helpers.AllowList,
	stats *diskSearchStats,
) ([]uint64, []float32, error) {
	if k < 1 {
		return nil, nil, errors.Errorf("k must be positive, got %d", k)
	}
	if len(vector) != g.meta.Dims {
		return nil, nil, errors.Wrapf(common.ErrWrongDimensions,
			"query has length %d, the index holds vectors of length %d", len(vector), g.meta.Dims)
	}
	if err := checkValues(vector); err != nil {
		return nil, nil, errors.Wrap(err, "query")
	}
	if stats == nil {
		stats = &diskSearchStats{}
	}
	stats.Flat = true
	query := g.ix.normalized(vector)

	ids := g.liveOf(allow)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	var candidates []scored
	switch {
	case len(ids) <= rescore || g.noCodes:
		candidates = make([]scored, len(ids))
		for i, id := range ids {
			candidates[i] = scored{id: uint64(id)}
		}
	default:
		estimator := g.st.quantizer.NewEstimator(query)
		var best topK
		best.reset(rescore)
		dists := make([]float32, len(ids))
		if err := g.st.side.score(estimator, ids, dists); err != nil {
			return nil, nil, err
		}
		for i, id := range ids {
			best.push(uint64(id), dists[i])
		}
		stats.Scored = len(ids)
		candidates = best.sorted()
	}

	asked := len(candidates)
	candidates, err := g.ix.rescore(ctx, query, candidates)
	if err != nil {
		return nil, nil, err
	}
	stats.Rescored = asked
	var result topK
	result.reset(k)
	for _, cand := range candidates {
		result.push(cand.id, cand.dist)
	}
	return topResults(result.sorted(), k)
}
