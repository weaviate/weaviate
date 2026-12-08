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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/searchparams"
)

// The ef of a request in the searches with a filter (persistent_filter.go):
// the search of the index with the filter takes it as the search without one
// does, and the flat search, whose rescore the ef raises, rescores by it.

// everyOther allows the doc ids under n that are even.
func everyOther(n int) helpers.AllowList {
	ids := make([]uint64, 0, n/2)
	for id := 0; id < n; id += 2 {
		ids = append(ids, uint64(id))
	}
	return helpers.NewAllowList(ids...)
}

// persistentFilteredRun is persistentRun with a filter.
func persistentFilteredRun(t *testing.T, f *persistentFixture, k int, allow helpers.AllowList,
	params *searchparams.VectorIndexParams,
) requestAnswers {
	t.Helper()
	ctx := persistentCtx()
	var out requestAnswers
	for _, query := range f.queries {
		stats := diskSearchStats{Work: &SearchStats{}}
		reads := f.index.g.vectorReads.Load()
		ids, dists, err := f.index.search(ctx, query, k, allow, params, &stats)
		require.NoError(t, err)
		for _, id := range ids {
			require.True(t, allow.Contains(id), "doc %d is not allowed", id)
		}
		out.ids, out.dists = append(out.ids, ids), append(out.dists, dists)
		work := workOf(stats.Work)
		work.Members = stats.Members
		work.DiskPostings = int64(stats.Postings)
		work.VectorReads = f.index.g.vectorReads.Load() - reads
		out.work.add(work)
	}
	return out
}

// A search with a filter that allows more vectors than the cutoff is the
// search of the index, and it takes the ef of its request: its answers and
// its work are those of an index configured with that ef, the limit of loads
// and the vectors it rescores with them, and the work moves as the ef does.
func TestPersistentFilteredSearchRequestEF(t *testing.T) {
	t.Parallel()
	const k, n = 10, requestEFVectors
	f := newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) {
		// No filter is searched flat.
		cfg.BaseSize, cfg.flatCutoff = n, -1
	})
	f.add(t, 0, n)
	f.queries = f.queries[:requestEFQueries]
	allow := everyOther(n)
	baseEF := f.uc.EF

	configured := func(t *testing.T, ef int) requestAnswers {
		t.Helper()
		var out requestAnswers
		t.Run("configured", func(t *testing.T) {
			configurePersistentEF(t, f, ef)
			out = persistentFilteredRun(t, f, k, allow, nil)
		})
		return out
	}
	base := configured(t, baseEF)
	require.Positive(t, base.work.PostingsLoaded, "the search of the index, not the flat one")

	for _, tt := range requestEFCases(baseEF, k, 200, 12, requestEFVectors+500) {
		t.Run(tt.name, func(t *testing.T) {
			got := persistentFilteredRun(t, f, k, allow, tt.params)
			want := configured(t, tt.configuredEF)
			require.Equal(t, want.ids, got.ids)
			require.Equal(t, want.dists, got.dists)
			require.Equal(t, want.work, got.work)
			requireWorkFollows(t, got.work, base.work, tt.configuredEF, baseEF)
		})
	}
}

// A search with a filter that allows fewer vectors than the cutoff is flat,
// and the ef raises how many of the allowed vectors it rescores: the ef of
// the request does as the one of the index, and with none the one of the
// index stays. The rescore limit of the class is small here, so that the ef
// is what decides: with the automatic limit of these dimensions it would be
// the limit.
func TestPersistentFlatSearchRescoresByRequestEF(t *testing.T) {
	t.Parallel()
	const k, n, limit = 10, requestEFVectors, 20
	f := newPersistentFixtureWith(t, n, func(cfg *PersistentConfig) { cfg.BaseSize = n })
	f.add(t, 0, n)
	f.queries = f.queries[:requestEFQueries]
	small := f.uc
	small.RQ.RescoreLimit = limit
	require.NoError(t, f.index.UpdateUserConfig(small, func() {}))
	f.uc = small
	allow := everyOther(n)
	require.Less(t, allow.Len(), f.index.flatCutoff(), "the filter is searched flat")
	baseEF := f.uc.EF
	require.Greater(t, baseEF, limit, "the ef of the index is past the rescore limit")
	bits := f.index.g.flatBits()

	// What the flat search rescores, by the ef asked for.
	require.Equal(t, baseEF, f.index.flatRescore(k, bits, 0), "with no ef asked for, the ef of the index")
	require.Equal(t, baseEF, f.index.flatRescore(k, bits, -5), "a negative ef is none")
	require.Equal(t, 300, f.index.flatRescore(k, bits, 300), "a larger ef")
	require.Equal(t, limit, f.index.flatRescore(k, bits, 12), "a smaller ef leaves the limit of the class")
	require.Equal(t, 4*limit, f.index.flatRescore(4*limit, bits, 3), "never fewer than k")

	configured := func(t *testing.T, ef int) requestAnswers {
		t.Helper()
		var out requestAnswers
		t.Run("configured", func(t *testing.T) {
			configurePersistentEF(t, f, ef)
			out = persistentFilteredRun(t, f, k, allow, nil)
		})
		return out
	}
	base := configured(t, baseEF)
	require.Zero(t, base.work.PostingsLoaded, "the flat search loads no posting")
	require.Equal(t, int64(baseEF*len(f.queries)), base.work.VectorReads, "it rescores as many as the ef of the index")

	for _, tt := range requestEFCases(baseEF, k, 300, 12, requestEFVectors+500) {
		t.Run(tt.name, func(t *testing.T) {
			got := persistentFilteredRun(t, f, k, allow, tt.params)
			want := configured(t, tt.configuredEF)
			require.Equal(t, want.ids, got.ids)
			require.Equal(t, want.dists, got.dists)
			require.Equal(t, want.work, got.work)
			rescored := min(max(limit, k, tt.configuredEF), allow.Len())
			require.Equal(t, int64(rescored*len(f.queries)), got.work.VectorReads,
				"it rescores as many as the ef asked for, the rescore limit of the class at least")
		})
	}
}
