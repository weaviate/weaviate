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

// Package reindexhelpers provides HTTP-level helpers shared across
// the runtime-reindex acceptance test packages.
package reindexhelpers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

// Option configures optional behavior of a helper call.
type Option func(*options)

type options struct {
	tenants []string
	timeout time.Duration
}

func applyOptions(opts []Option) options {
	o := options{timeout: 120 * time.Second}
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// WithTenants appends `?tenants=t1,t2,…` to the URL. Empty/nil is a no-op.
func WithTenants(tenants []string) Option {
	return func(o *options) { o.tenants = tenants }
}

// WithTimeout overrides the default 120s require.Eventually timeout.
func WithTimeout(d time.Duration) Option {
	return func(o *options) { o.timeout = d }
}

// IndexResponse captures the status and raw body of any index-resource
// request. Used by the *Raw helpers for negative / status-taxonomy tests.
type IndexResponse struct {
	StatusCode int
	Body       string
}

// SubmitIndexUpsert PUTs the GA upsert body (e.g. `{"tokenization":"word"}`
// or `{}`), asserts 202, and returns the taskId. Use SubmitIndexUpsertRaw for
// NO_OP or negative cases.
func SubmitIndexUpsert(t *testing.T, restURI, collection, property, indexType, jsonBody string, opts ...Option) string {
	t.Helper()
	resp := SubmitIndexUpsertRaw(t, restURI, collection, property, indexType, jsonBody, opts...)
	require.Equal(t, http.StatusAccepted, resp.StatusCode,
		"index upsert endpoint returned non-202: %s", resp.Body)
	return taskIDFromBody(t, resp.Body)
}

// SubmitIndexUpsertRaw fires PUT .../index/{indexType} and returns the raw
// status + body without asserting a specific code. The caller asserts.
func SubmitIndexUpsertRaw(t *testing.T, restURI, collection, property, indexType, jsonBody string, opts ...Option) IndexResponse {
	t.Helper()
	o := applyOptions(opts)
	url := indexResourceURL(restURI, collection, property, indexType, "", o.tenants)
	return doIndexRequest(t, http.MethodPut, url, jsonBody)
}

// RebuildIndex fires POST .../index/{indexType}/rebuild, asserts 202, and
// returns the taskId.
func RebuildIndex(t *testing.T, restURI, collection, property, indexType string, opts ...Option) string {
	t.Helper()
	resp := RebuildIndexRaw(t, restURI, collection, property, indexType, opts...)
	require.Equal(t, http.StatusAccepted, resp.StatusCode,
		"index rebuild endpoint returned non-202: %s", resp.Body)
	return taskIDFromBody(t, resp.Body)
}

// RebuildIndexRaw fires POST .../index/{indexType}/rebuild and returns the
// raw status + body.
func RebuildIndexRaw(t *testing.T, restURI, collection, property, indexType string, opts ...Option) IndexResponse {
	t.Helper()
	o := applyOptions(opts)
	url := indexResourceURL(restURI, collection, property, indexType, "rebuild", o.tenants)
	return doIndexRequest(t, http.MethodPost, url, "")
}

// CancelIndex fires POST .../index/{indexType}/cancel, asserts 202, and
// returns the decoded response (taskId + status: CANCELLED or NO_OP). Use
// CancelIndexRaw where the task may have left the cancellable state, which
// the endpoint answers with 409.
func CancelIndex(t *testing.T, restURI, collection, property, indexType string, opts ...Option) *models.IndexUpdateResponse {
	t.Helper()
	resp := CancelIndexRaw(t, restURI, collection, property, indexType, opts...)
	require.Equal(t, http.StatusAccepted, resp.StatusCode,
		"index cancel endpoint returned non-202: %s", resp.Body)
	var out models.IndexUpdateResponse
	require.NoError(t, json.Unmarshal([]byte(resp.Body), &out))
	return &out
}

// CancelIndexRaw fires POST .../index/{indexType}/cancel and returns the raw
// status + body.
func CancelIndexRaw(t *testing.T, restURI, collection, property, indexType string, opts ...Option) IndexResponse {
	t.Helper()
	o := applyOptions(opts)
	url := indexResourceURL(restURI, collection, property, indexType, "cancel", o.tenants)
	return doIndexRequest(t, http.MethodPost, url, "")
}

// doIndexRequest performs a single index-resource request and returns the
// raw status + body. An empty jsonBody sends no request body (rebuild/cancel).
func doIndexRequest(t *testing.T, method, url, jsonBody string) IndexResponse {
	t.Helper()
	var reader io.Reader
	if jsonBody != "" {
		reader = bytes.NewReader([]byte(jsonBody))
	}
	req, err := http.NewRequest(method, url, reader)
	require.NoError(t, err)
	if jsonBody != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err, "index request failed")
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	t.Logf("%s %s response (status=%d): %s", method, url, resp.StatusCode, string(body))
	return IndexResponse{StatusCode: resp.StatusCode, Body: string(body)}
}

func taskIDFromBody(t *testing.T, body string) string {
	t.Helper()
	var result map[string]string
	require.NoError(t, json.Unmarshal([]byte(body), &result))
	// A 202 must carry a non-empty taskId. Without this, a submit that
	// returns 202 with a missing/empty taskId flows through silently and
	// only surfaces downstream as a misleading 120s AwaitReindexFinished("")
	// timeout — every submit in every package funnels through here.
	require.NotEmpty(t, result["taskId"], "202 response missing taskId: %s", body)
	return result["taskId"]
}

func indexResourceURL(restURI, collection, property, indexType, verb string, tenants []string) string {
	u := fmt.Sprintf("http://%s/v1/schema/%s/properties/%s/index/%s", restURI, collection, property, indexType)
	if verb != "" {
		u += "/" + verb
	}
	if len(tenants) > 0 {
		u += "?tenants=" + strings.Join(tenants, ",")
	}
	return u
}

// IndexesResponse mirrors the GET /v1/schema/{class}/indexes response.
// Algorithm and TargetAlgorithm are populated only for BM25 (Map↔Blockmax).
type IndexesResponse struct {
	Collection string `json:"collection"`
	Properties []struct {
		Name    string       `json:"name"`
		Indexes []IndexEntry `json:"indexes"`
	} `json:"properties"`
}

// IndexEntry is one index's status in an IndexesResponse.
type IndexEntry struct {
	Type               string  `json:"type"`
	Status             string  `json:"status"`
	Progress           float32 `json:"progress"`
	TaskID             string  `json:"taskId,omitempty"`
	Tokenization       string  `json:"tokenization,omitempty"`
	TargetTokenization string  `json:"targetTokenization,omitempty"`
	Algorithm          string  `json:"algorithm,omitempty"`
	TargetAlgorithm    string  `json:"targetAlgorithm,omitempty"`
	MigratedTenants    int64   `json:"migratedTenants,omitempty"`
	TotalTenants       int64   `json:"totalTenants,omitempty"`
}

func (r *IndexesResponse) find(property, indexType string) (IndexEntry, bool) {
	for _, prop := range r.Properties {
		if prop.Name != property {
			continue
		}
		for _, idx := range prop.Indexes {
			if idx.Type == indexType {
				return idx, true
			}
		}
	}
	return IndexEntry{}, false
}

// GetIndexes fires GET /v1/schema/{collection}/indexes and returns the
// parsed response. Asserts 200.
func GetIndexes(t *testing.T, restURI, collection string) *IndexesResponse {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("http://%s/v1/schema/%s/indexes", restURI, collection))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "get indexes failed: %s", string(body))
	var result IndexesResponse
	require.NoError(t, json.Unmarshal(body, &result))
	return &result
}

// TryFetchTasks does one tolerant GET /v1/tasks: ok=false on any error so
// Eventually polls can retry post-restart transients. No *testing.T: require
// in an Eventually condition would runtime.Goexit the wrong goroutine.
func TryFetchTasks(restURI string) (models.DistributedTasks, bool) {
	resp, err := http.Get(fmt.Sprintf("http://%s/v1/tasks", restURI))
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var tasks models.DistributedTasks
	if json.Unmarshal(body, &tasks) != nil {
		return nil, false
	}
	return tasks, true
}

// TryGetIndexes is the GET /v1/schema/{collection}/indexes counterpart of
// TryFetchTasks: same tolerant, no-*testing.T contract.
func TryGetIndexes(restURI, collection string) (*IndexesResponse, bool) {
	resp, err := http.Get(fmt.Sprintf("http://%s/v1/schema/%s/indexes", restURI, collection))
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var out IndexesResponse
	if json.Unmarshal(body, &out) != nil {
		return nil, false
	}
	return &out, true
}

// RunPoller reports a gone run as FINISHED, since a finished full run removes itself.
type RunPoller struct {
	restURI string
	taskID  string
	payload *db.ReindexTaskPayload
}

func NewRunPoller(restURI, taskID string) *RunPoller {
	return &RunPoller{restURI: restURI, taskID: taskID}
}

func (p *RunPoller) Poll() (models.DistributedTask, bool) {
	tasks, ok := TryFetchTasks(p.restURI)
	if !ok {
		return models.DistributedTask{}, false
	}
	for _, task := range tasks["reindex"] {
		if task.ID == p.taskID {
			p.remember(task)
			return task, true
		}
	}
	// A run that ended before the first poll never shows its payload; its ID still names the scope.
	if p.payload == nil {
		p.payload = payloadFromTaskID(p.taskID)
	}
	if p.payload == nil || !p.indexesShowTarget() {
		return models.DistributedTask{}, false
	}
	return models.DistributedTask{ID: p.taskID, Status: "FINISHED"}, true
}

func payloadFromTaskID(taskID string) *db.ReindexTaskPayload {
	parts := strings.Split(taskID, ":")
	if len(parts) != 4 {
		return nil
	}
	mt := db.ReindexMigrationType(parts[1])
	if _, known := db.ReindexIndexTypes(mt); !known {
		return nil
	}
	return &db.ReindexTaskPayload{Collection: parts[0], MigrationType: mt, Properties: []string{parts[2]}}
}

func (p *RunPoller) remember(task models.DistributedTask) {
	if p.payload != nil {
		return
	}
	raw, err := json.Marshal(task.Payload)
	if err != nil {
		return
	}
	var payload db.ReindexTaskPayload
	if json.Unmarshal(raw, &payload) == nil && payload.Collection != "" {
		p.payload = &payload
	}
}

func (p *RunPoller) indexesShowTarget() bool {
	resp, ok := TryGetIndexes(p.restURI, p.payload.Collection)
	if !ok {
		return false
	}
	indexTypes, _ := db.ReindexIndexTypes(p.payload.MigrationType)
	for _, prop := range p.payload.Properties {
		checked := 0
		for _, indexType := range indexTypes {
			if indexType == "rangeable" {
				indexType = models.IndexStatusTypeRangeFilters
			}
			e, found := resp.find(prop, indexType)
			if !found {
				continue
			}
			checked++
			if e.Status != "ready" || e.TaskID != "" {
				return false
			}
			if p.payload.TargetTokenization != "" && e.Tokenization != p.payload.TargetTokenization {
				return false
			}
		}
		if checked == 0 {
			return false
		}
	}
	return true
}

func (p *RunPoller) Status() string {
	task, ok := p.Poll()
	if !ok {
		return ""
	}
	return task.Status
}

// AwaitReindexLive blocks until the task reaches a live status.
//
// Sync here, not on GET /v1/schema/<class>/indexes: the backup gate reads
// DTM liveness, and the two can lag ~1s, so index-status races the gate.
func AwaitReindexLive(t *testing.T, restURI, taskID string, opts ...Option) {
	t.Helper()
	o := applyOptions(opts)

	// atomic.Pointer: require.Eventually's channel sync makes a plain var
	// safe today, but a switch to assert.Eventually (returns on timeout)
	// would make a plain capture a live race.
	var terminalErr atomic.Pointer[error]
	poller := NewRunPoller(restURI, taskID)
	require.Eventually(t, func() bool {
		task, ok := poller.Poll()
		if !ok {
			return false
		}
		t.Logf("task %s status: %s", taskID, task.Status)
		switch task.Status {
		case "FAILED", "CANCELLED":
			err := fmt.Errorf("reindex task %s reached terminal status %s before going live: %s",
				taskID, task.Status, task.Error)
			terminalErr.Store(&err)
			return true // exit Eventually; Fatalf below on the test goroutine
		case "FINISHED":
			// Drained before a live status was observed (fixture too small).
			err := fmt.Errorf("reindex task %s reached FINISHED before a live status was observed; "+
				"increase the import corpus so the migration outlives the gate-arming poll",
				taskID)
			terminalErr.Store(&err)
			return true
		case "STARTED", "PREPARING", "SWAPPING":
			return true
		}
		return false
	}, o.timeout, 200*time.Millisecond,
		"reindex task %s should reach a live (STARTED/PREPARING/SWAPPING) status", taskID)
	if errp := terminalErr.Load(); errp != nil {
		t.Fatal(*errp)
	}
}

func AwaitReindexFinished(t *testing.T, restURI, taskID string, opts ...Option) {
	t.Helper()
	o := applyOptions(opts)

	// atomic.Pointer for the same future-proofing as AwaitReindexLive.
	var terminalErr atomic.Pointer[error]
	poller := NewRunPoller(restURI, taskID)
	require.Eventually(t, func() bool {
		task, ok := poller.Poll()
		if !ok {
			return false
		}
		t.Logf("task %s status: %s", taskID, task.Status)
		if task.Status == "FAILED" || task.Status == "CANCELLED" {
			err := fmt.Errorf("reindex task %s: %s", task.Status, task.Error)
			terminalErr.Store(&err)
			return true // exit Eventually; Fatalf below on the test goroutine
		}
		// Non-terminal tasks (PREPARING, SWAPPING) must report no finish time.
		if task.FinishedAt != nil && !distributedtask.TaskStatus(task.Status).IsTerminal() {
			err := fmt.Errorf("reindex task %s reports finishedAt %s while still in status %s",
				taskID, task.FinishedAt, task.Status)
			terminalErr.Store(&err)
			return true
		}
		return task.Status == "FINISHED"
	}, o.timeout, 1*time.Second, "reindex task %s should reach FINISHED status", taskID)
	if errp := terminalErr.Load(); errp != nil {
		t.Fatal(*errp)
	}
}

// FetchClass: local=true sends consistency:false for the node's own FSM
// state; the default GET proxies to the leader, not a per-node visibility gate.
func FetchClass(restURI, className string, local bool) (*models.Class, bool) {
	req, err := http.NewRequest(http.MethodGet,
		fmt.Sprintf("http://%s/v1/schema/%s", restURI, className), nil)
	if err != nil {
		return nil, false
	}
	if local {
		req.Header.Set("consistency", "false")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		return nil, false
	}
	var class models.Class
	if err := json.Unmarshal(body, &class); err != nil {
		return nil, false
	}
	return &class, true
}

func fetchLocalTokenization(restURI, className, propName string) (string, bool) {
	class, ok := FetchClass(restURI, className, true)
	if !ok {
		return "", false
	}
	for _, prop := range class.Properties {
		if prop.Name == propName {
			return prop.Tokenization, true
		}
	}
	return "", false
}

// AwaitTokenizationVisible gates on the node's local schema: /v1/tasks
// FINISHED is leader-forwarded, but the indexes PUT validates locally.
func AwaitTokenizationVisible(t *testing.T, restURI, className, propName, wantTok string, opts ...Option) {
	t.Helper()
	o := applyOptions(opts)

	lastSeen := "(no successful read)"
	deadline := time.Now().Add(o.timeout)
	for time.Now().Before(deadline) {
		if tok, ok := fetchLocalTokenization(restURI, className, propName); ok {
			lastSeen = tok
			if tok == wantTok {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("property %s.%s tokenization not %q in local schema of %s within %s (last seen: %q)",
		className, propName, wantTok, restURI, o.timeout, lastSeen)
}

// AwaitReindexViaIndexes polls GET /v1/schema/{collection}/indexes until
// the named (property, indexType) reports `ready`. Unlike
// AwaitReindexFinished, this polls the index-status surface — useful for
// verifying the index is queryable end-to-end. Default timeout 120s.
func AwaitReindexViaIndexes(t *testing.T, restURI, collection, property, indexType string, opts ...Option) {
	t.Helper()
	o := applyOptions(opts)

	// Atomics for the same future-proofing as AwaitReindexLive.
	var lastProgress atomic.Value // float32
	var sawIndexing atomic.Bool

	require.Eventually(t, func() bool {
		resp, ok := TryGetIndexes(restURI, collection)
		if !ok {
			return false // transient read (e.g. post-restart gRPC reconnect) — retry
		}
		for _, prop := range resp.Properties {
			if prop.Name == property {
				for _, idx := range prop.Indexes {
					if idx.Type == indexType {
						switch idx.Status {
						case "indexing":
							sawIndexing.Store(true)
							lastProgress.Store(idx.Progress)
							return false
						case "ready":
							return true
						case "pending":
							return false
						}
					}
				}
			}
		}
		return false
	}, o.timeout, 1*time.Second, "expected property %s index %s to reach ready status", property, indexType)

	if sawIndexing.Load() {
		t.Logf("index monitoring: saw indexing->ready for %s/%s (final progress: %f)", property, indexType, lastProgress.Load())
	} else {
		t.Logf("index monitoring: task completed too fast for %s/%s", property, indexType)
	}
}

// IndexWant is the index state AwaitIndexOnNodes waits for. An empty field
// matches any value.
type IndexWant struct {
	Status    string
	Algorithm string
}

func (w IndexWant) matches(e IndexEntry) bool {
	return (w.Status == "" || w.Status == e.Status) &&
		(w.Algorithm == "" || w.Algorithm == e.Algorithm)
}

const nodeCatchUpTimeout = 10 * time.Second

// AwaitIndexOnNodes waits until each node's own GET /indexes reports want.
// Use after AwaitReindexFinished: /v1/tasks answers from the leader, but
// /indexes from the node's own task copy, which can lag FINISHED.
func AwaitIndexOnNodes(t *testing.T, nodeURIs []string, collection, property, indexType string, want IndexWant) {
	t.Helper()
	for _, uri := range nodeURIs {
		last := "no successful read"
		deadline := time.Now().Add(nodeCatchUpTimeout)
		for polls := 1; ; polls++ {
			if resp, ok := TryGetIndexes(uri, collection); ok {
				last = fmt.Sprintf("no %s/%s entry", property, indexType)
				if e, found := resp.find(property, indexType); found {
					if want.matches(e) {
						if polls > 1 {
							t.Logf("node %s: %s/%s reached %+v after %d polls", uri, property, indexType, want, polls)
						}
						break
					}
					last = fmt.Sprintf("status=%q algorithm=%q", e.Status, e.Algorithm)
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s: %s.%s %s index did not reach %+v within %s (last: %s)",
					uri, collection, property, indexType, want, nodeCatchUpTimeout, last)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// GetFirstShardName resolves the first shard name for `collection` via
// GET /v1/nodes?output=verbose. Returns "" if the collection has no
// shards on any node.
func GetFirstShardName(t *testing.T, restURI, collection string) string {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("http://%s/v1/nodes?output=verbose", restURI))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var nodesResp struct {
		Nodes []struct {
			Shards []struct {
				Class string `json:"class"`
				Name  string `json:"name"`
			} `json:"shards"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(body, &nodesResp))

	for _, node := range nodesResp.Nodes {
		for _, shard := range node.Shards {
			if shard.Class == collection {
				return shard.Name
			}
		}
	}
	return ""
}

// AwaitNoScanScratch exists because a backup that flushes a cancelled scan's scratch while it is deleted fails.
func AwaitNoScanScratch(t *testing.T, node *docker.DockerContainer, collection string) {
	t.Helper()
	list := fmt.Sprintf("ls -d /data/%s/*/lsm/*.build 2>/dev/null; echo listed", strings.ToLower(collection))
	require.EventuallyWithTf(t, func(c *assert.CollectT) {
		_, out, err := node.Container().Exec(context.Background(), []string{"sh", "-c", list}, tcexec.Multiplexed())
		if !assert.NoError(c, err) {
			return
		}
		got, err := io.ReadAll(out)
		if assert.NoError(c, err) {
			assert.Equal(c, "listed", strings.TrimSpace(string(got)))
		}
	}, 2*time.Minute, 500*time.Millisecond, "scan scratch of %s left on %s", collection, node.Name())
}

// BoolPtr returns a pointer to its bool argument.
func BoolPtr(b bool) *bool { return &b }

// IdsMatchUnordered reports whether two ID slices contain the same
// elements regardless of order.
func IdsMatchUnordered(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, v := range a {
		seen[v]++
	}
	for _, v := range b {
		if seen[v] == 0 {
			return false
		}
		seen[v]--
	}
	return true
}

// SetupClass creates a single-tenant class with the named properties and
// Vectorizer "none", and registers a t.Cleanup that deletes the class.
// Requires helper.SetupClient to have been called at the suite level.
func SetupClass(t *testing.T, class string, props []*models.Property) {
	t.Helper()
	helper.CreateClass(t, &models.Class{
		Class:      class,
		Properties: props,
		Vectorizer: "none",
	})
	t.Cleanup(func() { helper.DeleteClass(t, class) })
}

// SetupClassWithConfig is the SetupClass variant that accepts arbitrary
// class-level config.
func SetupClassWithConfig(t *testing.T, c *models.Class) {
	t.Helper()
	require.NotEmpty(t, c.Class, "Class name must be set on the models.Class")
	if c.Vectorizer == "" {
		c.Vectorizer = "none"
	}
	helper.CreateClass(t, c)
	t.Cleanup(func() { helper.DeleteClass(t, c.Class) })
}

// ImportObjects creates one object per entry in `objects` against the
// given class. Each entry is the Properties map. For large object counts
// callers should use helper.CreateObjectsBatch directly.
func ImportObjects(t *testing.T, class string, objects []map[string]interface{}) {
	t.Helper()
	for i, props := range objects {
		require.NoError(t, helper.CreateObject(t, &models.Object{
			Class:      class,
			Properties: props,
		}), "create object %d", i)
	}
}

// WithEnv is the closure-style fixture for the "create class, import N
// objects, run body, delete class" pattern.
func WithEnv(
	t *testing.T,
	class string,
	props []*models.Property,
	objects []map[string]interface{},
	body func(),
) {
	t.Helper()
	SetupClass(t, class, props)
	ImportObjects(t, class, objects)
	body()
}

// SingleNodeCompose is the single-node configuration the runtime-reindex
// suites share: the feature flag on (the server default is off, so a suite
// that bypasses this silently tests nothing), the legacy searchable path
// off, and a 1s scheduler tick so task transitions land inside test
// timeouts. Callers needing extra env keep chaining before Start.
func SingleNodeCompose() *docker.Compose {
	return docker.New().
		WithWeaviate().
		WithWeaviateEnv("RUNTIME_REINDEX_ENABLED", "true").
		WithWeaviateEnv("USE_INVERTED_SEARCHABLE", "false").
		WithWeaviateEnv("DISTRIBUTED_TASKS_SCHEDULER_TICK_INTERVAL_SECONDS", "1")
}

// StartSingleNode starts [SingleNodeCompose] with no further tuning.
func StartSingleNode(ctx context.Context) (*docker.DockerCompose, error) {
	return SingleNodeCompose().Start(ctx)
}
