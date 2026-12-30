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

package test

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/backups"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/helper"
	graphqlhelper "github.com/weaviate/weaviate/test/helper/graphql"
)

const metricClassPrefix = "MetricsClassPrefix"

// metricsCount checks that the number of metric series does not grow with the
// number of classes. Comparing raw line counts is flaky: some series are only
// registered on their first event (e.g. the first compaction), which can land
// between the two scrapes. Those carry bounded label values, whereas a series
// keyed per class or shard adds a new label value for every added class.
func metricsCount(t *testing.T) {
	const classesPerRound = 10
	defer cleanupMetricsClasses(t, 0, 2*classesPerRound)
	createImportQueryMetricsClasses(t, 0, classesPerRound)
	backupMetricsClasses(t, 0, classesPerRound)
	linesBefore := scrapeMetricsLines(t)

	createImportQueryMetricsClasses(t, classesPerRound, 2*classesPerRound)
	backupMetricsClasses(t, 0, 2*classesPerRound)

	// The compaction duration has no series before the first compaction, which takes
	// two segments in a bucket. The second round is flushed by now. A backup flushes
	// this batch sooner than the flush timer, so fewer classes miss a compaction check.
	for i := classesPerRound; i < 2*classesPerRound; i++ {
		importMetricsBatch(t, i, 0)
	}
	backupMetricsClasses(t, classesPerRound, 2*classesPerRound)
	// A shard that compacted before the first scrape adds no new label value after
	// it, so only later compactions count.
	compactionsBefore := objectsBucketCompactions(t, linesBefore)
	require.EventuallyWithT(t, func(collectT *assert.CollectT) {
		compactions := objectsBucketCompactions(collectT, scrapeMetricsLines(collectT))
		assert.GreaterOrEqual(collectT, compactions-compactionsBefore, classesPerRound)
	}, 90*time.Second, 500*time.Millisecond, "one bucket per added class must compact after the first scrape")
	linesAfter := scrapeMetricsLines(t)

	added := addedSeries(linesBefore, linesAfter)
	if len(added) > 0 {
		t.Logf("series added after creating %d more classes:\n%s", classesPerRound, strings.Join(added, "\n"))
	}
	assert.Empty(t, labelsScalingWithClasses(added, classesPerRound),
		"metric labels must not get a new value per class or shard")
}

var (
	seriesLineRe = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s`)
	labelPairRe  = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"`)
)

// addedSeries returns the series, without their values, present in after but
// not in before.
func addedSeries(before, after []string) []string {
	seen := make(map[string]struct{}, len(before))
	for _, line := range before {
		if m := seriesLineRe.FindStringSubmatch(line); m != nil {
			seen[m[0]] = struct{}{}
		}
	}
	var added []string
	for _, line := range after {
		m := seriesLineRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, ok := seen[m[0]]; !ok {
			added = append(added, strings.TrimSpace(m[0]))
		}
	}
	return added
}

// labelsScalingWithClasses returns "metric/label" for every label that got at
// least classesAdded distinct values across the added series. Histogram
// buckets and summary quantiles are bounded and skipped.
func labelsScalingWithClasses(added []string, classesAdded int) []string {
	values := map[string]map[string]struct{}{}
	for _, series := range added {
		m := seriesLineRe.FindStringSubmatch(series + " ")
		if m == nil {
			continue
		}
		for _, pair := range labelPairRe.FindAllStringSubmatch(m[2], -1) {
			if pair[1] == "le" || pair[1] == "quantile" {
				continue
			}
			key := m[1] + "/" + pair[1]
			if values[key] == nil {
				values[key] = map[string]struct{}{}
			}
			values[key][pair[2]] = struct{}{}
		}
	}
	var scaling []string
	for key, vals := range values {
		if len(vals) >= classesAdded {
			scaling = append(scaling, key)
		}
	}
	sort.Strings(scaling)
	return scaling
}

func createImportQueryMetricsClasses(t *testing.T, start, end int) {
	for i := start; i < end; i++ {
		createMetricsClass(t, i)
		importMetricsClass(t, i)
		queryMetricsClass(t, i)
	}
}

func createMetricsClass(t *testing.T, classIndex int) {
	createObjectClass(t, &models.Class{
		Class:      metricsClassName(classIndex),
		Vectorizer: "none",
		Properties: []*models.Property{
			{
				Name:     "some_text",
				DataType: schema.DataTypeText.PropString(),
			},
		},
		VectorIndexConfig: map[string]any{
			"efConstruction": 10,
			"maxConnextions": 2,
			"ef":             10,
		},
	})
}

func queryMetricsClass(t *testing.T, classIndex int) {
	// object by ID which exists
	resp, err := helper.Client(t).Objects.
		ObjectsClassGet(
			objects.NewObjectsClassGetParams().
				WithID(helper.IntToUUID(1)).
				WithClassName(metricsClassName(classIndex)),
			nil)

	require.Nil(t, err)
	assert.NotNil(t, resp.Payload)

	// object by ID which doesn't exist
	// ignore any return values
	helper.Client(t).Objects.
		ObjectsClassGet(
			objects.NewObjectsClassGetParams().
				WithID(helper.IntToUUID(math.MaxUint64)).
				WithClassName(metricsClassName(classIndex)),
			nil)

	// vector search
	assert.EventuallyWithT(t, func(collectT *assert.CollectT) {
		result := graphqlhelper.AssertGraphQL(t, helper.RootAuth,
			fmt.Sprintf(
				"{  Get { %s(nearVector:{vector: [0.3,0.3,0.7,0.7]}, limit:5) { some_text } } }",
				metricsClassName(classIndex),
			),
		)
		objs := result.Get("Get", metricsClassName(classIndex)).AsSlice()
		assert.Len(collectT, objs, 5)
	}, 15*time.Second, 500*time.Millisecond)

	// filtered vector search (which has specific metrics)
	// vector search
	result := graphqlhelper.AssertGraphQL(t, helper.RootAuth,
		fmt.Sprintf(
			"{  Get { %s(nearVector:{vector:[0.3,0.3,0.7,0.7]}, limit:5, where: %s) { some_text } } }",
			metricsClassName(classIndex),
			`{operator:Equal, valueText: "individually", path:["some_text"]}`,
		),
	)
	objs := result.Get("Get", metricsClassName(classIndex)).AsSlice()
	assert.Len(t, objs, 1)
}

// make sure that we use both individual as well as batch imports, as they
// might produce different metrics
func importMetricsClass(t *testing.T, classIndex int) {
	// individual
	createObject(t, &models.Object{
		Class: metricsClassName(classIndex),
		Properties: map[string]interface{}{
			"some_text": "this object was created individually",
		},
		ID:     helper.IntToUUID(1),
		Vector: randomVector(4),
	})

	// with batches
	const numBatches = 5
	for i := range numBatches {
		importMetricsBatch(t, classIndex, i)
	}

	waitForIndexing(t, metricsClassName(classIndex))
}

func importMetricsBatch(t *testing.T, classIndex, batchIndex int) {
	const batchSize = 100
	batch := make([]*models.Object, batchSize)
	for i := range batch {
		batch[i] = &models.Object{
			Class: metricsClassName(classIndex),
			Properties: map[string]interface{}{
				"some_text": fmt.Sprintf("this is object %d of batch %d", i, batchIndex),
			},
			Vector: randomVector(4),
		}
	}
	createObjectsBatch(t, batch)
}

// objectsBucketCompactions counts the compactions of all objects buckets, the
// only bucket of these classes with the replace strategy.
func objectsBucketCompactions(t require.TestingT, metricsLines []string) int {
	total := 0
	for _, line := range metricsLines {
		if !strings.HasPrefix(line, "weaviate_lsm_bucket_compaction_duration_seconds_count{") ||
			!strings.Contains(line, `strategy="replace"`) {
			continue
		}
		count, err := strconv.Atoi(line[strings.LastIndexByte(line, ' ')+1:])
		require.NoError(t, err)
		total += count
	}
	return total
}

func cleanupMetricsClasses(t *testing.T, start, end int) {
	for i := start; i < end; i++ {
		deleteObjectClass(t, metricsClassName(i))
	}
}

func randomVector(dims int) []float32 {
	out := make([]float32, dims)
	for i := range out {
		out[i] = rand.Float32()
	}
	return out
}

func scrapeMetricsLines(t require.TestingT) []string {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://localhost:2112/metrics", nil)
	require.Nil(t, err)

	c := &http.Client{}
	res, err := c.Do(req)
	require.Nil(t, err)

	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)

	scanner := bufio.NewScanner(res.Body)
	var lines []string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "shards_loaded") || strings.Contains(line, "shards_loading") || strings.Contains(line, "shards_unloading") || strings.Contains(line, "shards_unloaded") {
			continue
		}
		if strings.Contains(line, "weaviate_lsm_bucket_cursor_duration_seconds") {
			continue
		}
		if strings.Contains(line, "weaviate_lsm_bucket_read_operation") {
			continue
		}
		require.NotContains(
			t,
			strings.ToLower(line),
			strings.ToLower(metricClassPrefix),
		)
		lines = append(lines, line)
	}

	require.Nil(t, scanner.Err())

	return lines
}

func metricsClassName(classIndex int) string {
	return fmt.Sprintf("%s_%d", metricClassPrefix, classIndex)
}

func backupMetricsClasses(t *testing.T, start, end int) {
	var includeClasses []string
	for i := start; i < end; i++ {
		includeClasses = append(includeClasses, metricsClassName(i))
	}

	backupID := fmt.Sprintf("metrics-test-backup-%d", rand.Intn(100000000))

	_, err := helper.Client(t).Backups.BackupsCreate(
		backups.NewBackupsCreateParams().
			WithBackend("filesystem").
			WithBody(&models.BackupCreateRequest{
				ID:      backupID,
				Include: includeClasses,
			}),
		nil)
	require.Nil(t, err)

	helper.ExpectBackupEventuallyCreated(t, backupID, "filesystem", nil, helper.WithPollInterval(time.Second), helper.WithDeadline(helper.MaxDeadline))
}

func TestLabelsScalingWithClasses(t *testing.T) {
	base := []string{
		`# TYPE weaviate_background_process_active gauge`,
		`weaviate_background_process_active{process="flush"} 0`,
		`objects_durations_ms_count{class_name="n/a",operation="put",shard_name="n/a"} 50`,
	}
	perShard := func(metric string, n int) []string {
		var lines []string
		for i := range n {
			lines = append(lines, fmt.Sprintf(`%s{class_name="n/a",shard_name="shard%d"} 1`, metric, i))
		}
		return lines
	}

	tests := []struct {
		name  string
		after []string
		want  []string
	}{
		{
			name:  "unchanged",
			after: base,
		},
		{
			name: "values change, series do not",
			after: []string{
				`weaviate_background_process_active{process="flush"} 1`,
				`objects_durations_ms_count{class_name="n/a",operation="put",shard_name="n/a"} 5050`,
			},
		},
		{
			name: "series registered on first compaction",
			after: append(append([]string{}, base...),
				`# HELP weaviate_lsm_bucket_compaction_duration_seconds Duration of LSM bucket compaction in seconds`,
				`weaviate_background_process_active{process="compaction"} 0`,
				`mmap_operations_total{operation="munmap",strategy="setcollection"} 3`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.01"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.02"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.04"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.08"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.16"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.32"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="0.64"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="1.28"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="2.56"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_bucket{strategy="setcollection",le="+Inf"} 1`,
				`weaviate_lsm_bucket_compaction_duration_seconds_sum{strategy="setcollection"} 0.003`,
				`weaviate_lsm_bucket_compaction_duration_seconds_count{strategy="setcollection"} 1`,
			),
		},
		{
			name:  "one series per added shard",
			after: append(append([]string{}, base...), perShard("objects_count", 10)...),
			want:  []string{"objects_count/shard_name"},
		},
		{
			name:  "fewer new values than added classes",
			after: append(append([]string{}, base...), perShard("objects_count", 9)...),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, labelsScalingWithClasses(addedSeries(base, tt.after), 10))
		})
	}
}
