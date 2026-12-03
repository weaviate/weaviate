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

package monitoring

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seriesOf counts the series of a collector whose labels hold every one of
// the given ones.
func seriesOf(t *testing.T, c prometheus.Collector, labels prometheus.Labels) int {
	t.Helper()
	// A registry of its own gathers the collector, which the default one
	// holds too.
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)
	n := 0
	for _, family := range families {
		for _, m := range family.GetMetric() {
			if holds(m, labels) {
				n++
			}
		}
	}
	return n
}

// holds tells whether a series has every one of the given labels.
func holds(m *dto.Metric, labels prometheus.Labels) bool {
	held := 0
	for _, label := range m.GetLabel() {
		if want, ok := labels[label.GetName()]; ok && want == label.GetValue() {
			held++
		}
	}
	return held == len(labels)
}

// The series a vector index of a shard sets, in every family of the vector
// indexes with a class and a shard label, are gone once the shard is deleted,
// as HFresh relies on (hfresh/metrics.go) and the posting-edge index too. The
// count of the background operations was left behind: a dropped shard kept
// its vector_index_background_operations_count series.
func TestDeleteShardRemovesTheVectorIndexSeries(t *testing.T) {
	pm := GetMetrics()
	const class, shard = "DeleteShardVectorIndexSeries", "shard-1"
	shardLabels := prometheus.Labels{"class_name": class, "shard_name": shard}
	op := func(name string) prometheus.Labels {
		return prometheus.Labels{"class_name": class, "shard_name": shard, "operation": name}
	}
	families := map[string]prometheus.Collector{
		"vector_index_operations":                         pm.VectorIndexOperations,
		"vector_index_size":                               pm.VectorIndexSize,
		"vector_index_durations_ms":                       pm.VectorIndexDurations,
		"vector_index_postings":                           pm.VectorIndexPostings,
		"vector_index_posting_size_vectors":               pm.VectorIndexPostingSize,
		"vector_index_pending_background_operations":      pm.VectorIndexPendingBackgroundOperations,
		"vector_index_background_operations_durations_ms": pm.VectorIndexBackgroundOperationsDurations,
		"vector_index_background_operations_count":        pm.VectorIndexBackgroundOperationsCount,
		"vector_index_store_operations_durations_ms":      pm.VectorIndexStoreOperationsDurations,
	}
	t.Cleanup(func() {
		for _, c := range families {
			if vec, ok := c.(interface {
				DeletePartialMatch(prometheus.Labels) int
			}); ok {
				vec.DeletePartialMatch(shardLabels)
			}
		}
	})

	pm.VectorIndexOperations.With(op("create")).Inc()
	pm.VectorIndexSize.With(shardLabels).Set(10)
	pm.VectorIndexDurations.With(prometheus.Labels{
		"class_name": class, "shard_name": shard, "operation": "create", "step": "n/a",
	}).Observe(1)
	pm.VectorIndexPostings.With(shardLabels).Set(2)
	pm.VectorIndexPostingSize.With(shardLabels).Observe(5)
	pm.VectorIndexPendingBackgroundOperations.With(op("heal")).Set(3)
	pm.VectorIndexBackgroundOperationsDurations.With(op("split")).Observe(1)
	pm.VectorIndexBackgroundOperationsCount.With(op("heal")).Inc()
	pm.VectorIndexStoreOperationsDurations.With(op("get")).Observe(1)
	for name, c := range families {
		require.Equal(t, 1, seriesOf(t, c, shardLabels), "%s holds the series of the shard", name)
	}

	require.NoError(t, pm.DeleteShard(class, shard))

	for name, c := range families {
		assert.Zero(t, seriesOf(t, c, shardLabels), "%s keeps a series of the deleted shard", name)
	}
}
