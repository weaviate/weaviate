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

package db

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/replication"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/verbosity"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/objects"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
	"golang.org/x/sync/semaphore"
)

func TestGetIndex(t *testing.T) {
	const class = "Article"
	registered := &Index{Config: IndexConfig{ClassName: class}}

	tests := []struct {
		name string
		// indices is db.indices when GetIndex is called; afterWait replaces it
		// once the wait returns.
		indices   map[string]*Index
		afterWait map[string]*Index
		// version is the class version in the local schema, 0 for a class it
		// does not hold. waitErr is what waiting for it returns.
		version uint64
		waitErr error
		want    *Index
	}{
		{
			name:    "a registered index needs no schema lookup",
			indices: map[string]*Index{"article": registered},
			want:    registered,
		},
		{
			name: "a class the local schema does not hold is missing at once",
		},
		{
			name:      "a class being applied is found once its version is applied",
			version:   7,
			afterWait: map[string]*Index{"article": registered},
			want:      registered,
		},
		{
			name:    "a class whose apply registered no index is missing",
			version: 7,
		},
		{
			name:    "a failed wait reads as missing",
			version: 7,
			waitErr: errors.New("wait timed out"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			schemaReader := local.NewMockSchemaReader(t)
			db := &DB{logger: logger, indices: tt.indices, schemaReader: schemaReader}
			if tt.indices == nil {
				db.indices = map[string]*Index{}
				schemaReader.EXPECT().ReadOnlyVersionedClass(class).
					Return(versioned.Class{Version: tt.version}).Once()
			}
			if tt.version > 0 {
				schemaReader.EXPECT().WaitForUpdate(mock.Anything, tt.version).
					RunAndReturn(func(context.Context, uint64) error {
						if tt.afterWait != nil {
							db.indexLock.Lock()
							db.indices = tt.afterWait
							db.indexLock.Unlock()
						}
						return tt.waitErr
					}).Once()
			}

			require.Same(t, tt.want, db.GetIndex(context.Background(), class))
		})
	}
}

// TestCaseVariantCollectionIsNotFound checks a request for Target, e.g. one authorized
// before Target was deleted and recreated as TARGET, does not reach TARGET.
func TestCaseVariantCollectionIsNotFound(t *testing.T) {
	const id = strfmt.UUID("5b1b1f0c-6d0a-4a55-9d53-0a3f4d5d0001")
	ctx := t.Context()
	db := createTestDatabaseWithClass(t, monitoring.GetMetrics(), &models.Class{
		Class:               "TARGET",
		VectorIndexConfig:   enthnsw.NewDefaultUserConfig(),
		InvertedIndexConfig: invertedConfig(),
	})
	require.NoError(t, db.PutObject(ctx, &models.Object{Class: "TARGET", ID: id}, []float32{1, 2}, nil, nil, nil, 0))

	// Each returns whether class was found.
	lookups := map[string]func(class string) bool{
		"Exists": func(class string) bool {
			ok, err := db.Exists(ctx, class, id, nil, "")
			require.NoError(t, err)
			return ok
		},
		"Object": func(class string) bool {
			obj, err := db.Object(ctx, class, id, nil, additional.Properties{}, nil, "")
			require.NoError(t, err)
			return obj != nil
		},
		"Query": func(class string) bool {
			res, _ := db.Query(ctx, &objects.QueryInput{Class: class, Limit: 1})
			return len(res) > 0
		},
		"LocalNodeStatus": func(class string) bool {
			status, err := db.LocalNodeStatus(ctx, class, "", verbosity.OutputVerbose)
			require.NoError(t, err)
			return len(status.Shards) > 0
		},
		"UsageForIndex": func(class string) bool {
			usage, err := db.UsageForIndex(ctx, schema.ClassName(class), semaphore.NewWeighted(1), false, nil)
			require.NoError(t, err)
			return usage != nil
		},
		"SnapshotShards": func(class string) bool {
			_, err := db.SnapshotShards(ctx, class, nil, "export")
			return err == nil
		},
		"read from another node": func(class string) bool {
			return db.IndexForIncomingRead(ctx, schema.ClassName(class), 0) != nil
		},
		"replica read from another node": func(class string) bool {
			_, resp := db.replicatedIndexForRead(ctx, class, 0)
			return resp == nil
		},
		"AddBatchReferences": func(class string) bool {
			refs, err := db.AddBatchReferences(ctx, objects.BatchReferences{{
				From: crossref.NewSource(schema.ClassName(class), "ref", id),
				To:   crossref.NewLocalhost("TARGET", id),
			}}, nil, 0)
			require.NoError(t, err)
			return refs[0].Err == nil || !strings.Contains(refs[0].Err.Error(), "could not find index")
		},
		"UpdateShardStatus": func(class string) bool {
			shard := getSingleShardNameFromRepo(db, "TARGET")
			err := NewMigrator(db, db.logger, "node1").UpdateShardStatus(ctx, class, shard, "READY", 0)
			return err == nil
		},
		"DeleteExpiredObjects": func(class string) bool {
			// A found collection reports that it lacks the property.
			eg, ec := enterrors.NewErrorGroupWrapper(db.logger), errorcompounder.NewSafe()
			db.DeleteExpiredObjects(ctx, eg, ec, class, "missing", time.Now(), time.Now(), func(int32) {}, 0)
			require.NoError(t, eg.Wait())
			return ec.ToError() != nil
		},
		"BatchPutObjects": func(class string) bool {
			objs, err := db.BatchPutObjects(ctx, objects.BatchObjects{{
				UUID: id, Object: &models.Object{Class: class, ID: id},
			}}, nil, 0)
			require.NoError(t, err)
			return objs[0].Err == nil || !strings.Contains(objs[0].Err.Error(), "could not find index")
		},
	}
	for name, found := range lookups {
		t.Run(name, func(t *testing.T) {
			require.True(t, found("TARGET"))
			require.True(t, found("tARGET"), "the first letter may be lowercase")
			require.False(t, found("Target"))
		})
	}

	t.Run("DeleteObject", func(t *testing.T) {
		require.Error(t, db.DeleteObject(ctx, "Target", id, time.Now(), nil, "", 0))
		require.NoError(t, db.DeleteObject(ctx, "TARGET", id, time.Now(), nil, "", 0))
	})
}

// The wait runs on the caller's ctx, so a request that goes away stops it.
func TestGetIndexWaitsOnTheCallersContext(t *testing.T) {
	logger, _ := test.NewNullLogger()
	schemaReader := local.NewMockSchemaReader(t)
	db := &DB{logger: logger, indices: map[string]*Index{}, schemaReader: schemaReader}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var waitErr error
	schemaReader.EXPECT().ReadOnlyVersionedClass("Article").Return(versioned.Class{Version: 7}).Once()
	schemaReader.EXPECT().WaitForUpdate(mock.Anything, uint64(7)).
		RunAndReturn(func(waitCtx context.Context, _ uint64) error {
			waitErr = waitCtx.Err()
			return waitErr
		}).Once()

	require.Nil(t, db.GetIndex(ctx, "Article"))
	require.ErrorIs(t, waitErr, context.Canceled)
}

// TestIndexForIncoming checks a read another node sent waits for the asker's
// class version only, and that an index this node has still answers when that
// wait fails. The mock fails any read of this node's own class version.
func TestIndexForIncoming(t *testing.T) {
	const class = "Article"
	errWait := errors.New("wait timed out")

	tests := []struct {
		name string
		// registered: this node has the index from the start; registerOnWait:
		// the wait's apply registers it.
		registered, registerOnWait bool
		askerVersion               uint64
		waitErr                    error
		wantIndex                  bool
		wantErr                    error
	}{
		{
			name: "a node with the class waits for the asker's version", registered: true,
			askerVersion: 7, wantIndex: true,
		},
		{
			name: "a node without the class waits for the asker's version", registerOnWait: true,
			askerVersion: 9, wantIndex: true,
		},
		{
			name: "a node stuck behind a slow apply still answers from its index", registered: true,
			askerVersion: 9, waitErr: errWait, wantIndex: true,
		},
		{
			name:         "a node without the class reports a failed wait",
			askerVersion: 9, waitErr: errWait, wantErr: errWait,
		},
		{
			// e.g. a class created again after the asker's version
			name:         "a node that has the asker's version but no index reads as missing",
			askerVersion: 7,
		},
		{
			name: "an older asker sends no version and reads a class this node has", registered: true,
			wantIndex: true,
		},
		{
			name: "an older asker sends no version and reads a class this node lacks as missing",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := &Index{Config: IndexConfig{ClassName: class}}
			schemaReader := local.NewMockSchemaReader(t)
			db := &DB{indices: map[string]*Index{}, schemaReader: schemaReader}
			if tt.registered {
				db.indices["article"] = index
			}
			if tt.askerVersion > 0 {
				schemaReader.EXPECT().WaitForUpdate(mock.Anything, tt.askerVersion).
					RunAndReturn(func(context.Context, uint64) error {
						if tt.registerOnWait {
							db.indexLock.Lock()
							db.indices["article"] = index
							db.indexLock.Unlock()
						}
						return tt.waitErr
					}).Once()
			}

			got, err := db.indexForIncoming(t.Context(), class, tt.askerVersion)

			require.ErrorIs(t, err, tt.wantErr)
			if tt.wantIndex {
				require.Same(t, index, got)
			} else {
				require.Nil(t, got)
			}
		})
	}
}

// TestIndexForIncomingReadLogsAFailedWait checks a failed wait with no index
// is logged and reads as a missing index, as in GetIndexForIncomingSharding.
func TestIndexForIncomingReadLogsAFailedWait(t *testing.T) {
	logger, hook := test.NewNullLogger()
	schemaReader := local.NewMockSchemaReader(t)
	schemaReader.EXPECT().WaitForUpdate(mock.Anything, uint64(9)).Return(errors.New("wait timed out")).Once()
	db := &DB{logger: logger, indices: map[string]*Index{}, schemaReader: schemaReader}

	require.Nil(t, db.IndexForIncomingRead(t.Context(), "Article", 9))
	require.Len(t, hook.AllEntries(), 1)
	require.Contains(t, hook.LastEntry().Message, "look up index for incoming request")
	require.Contains(t, hook.LastEntry().Message, "wait timed out")
}

// TestDB_scanStartupProgress covers the subtle counting in scanStartupProgress
// and localShardsToLoad: the schema-derived HOT-local-shard total, discounting
// lazily-loaded shards, and counting eagerly-loaded shards.
func TestDB_scanStartupProgress(t *testing.T) {
	const localNode = "node1"

	stateWith := func(physicals ...sharding.Physical) *sharding.State {
		m := make(map[string]sharding.Physical, len(physicals))
		for _, p := range physicals {
			m[p.Name] = p
		}
		s := &sharding.State{Physical: m}
		s.SetLocalName(localNode)
		return s
	}

	tests := []struct {
		name string
		// storeShards mimics what initAndStoreShards does for this class: it
		// bumps the tallies as each shard is stored. Progress is read from those
		// counters, not from db.indices, so it moves per shard rather than per
		// published index.
		storeShards func(db *DB)
		classes     []*models.Class
		states      map[string]*sharding.State
		wantLoaded  int64
		wantTotal   int64
	}{
		{
			name:    "eager class: a loaded shard counts toward loaded and total",
			classes: []*models.Class{{Class: "Eager"}},
			states: map[string]*sharding.State{
				// non-multi-tenant shard: empty status normalises to HOT.
				"Eager": stateWith(sharding.Physical{Name: "s1", BelongsToNodes: []string{localNode}}),
			},
			storeShards: func(db *DB) { db.startupShards.eager.Add(1) },
			wantLoaded:  1,
			wantTotal:   1,
		},
		{
			name:    "lazy class: the shard is discounted from total and not counted as loaded",
			classes: []*models.Class{{Class: "Lazy"}},
			states: map[string]*sharding.State{
				"Lazy": stateWith(sharding.Physical{Name: "s1", BelongsToNodes: []string{localNode}}),
			},
			storeShards: func(db *DB) { db.startupShards.lazy.Add(1) },
			wantLoaded:  0,
			wantTotal:   0,
		},
		{
			name: "multi-tenant: only HOT local tenants count toward total",
			classes: []*models.Class{
				{Class: "MT", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			},
			states: map[string]*sharding.State{
				"MT": stateWith(
					sharding.Physical{Name: "hot", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusHOT},
					sharding.Physical{Name: "cold", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusCOLD},
					sharding.Physical{Name: "remote", BelongsToNodes: []string{"node2"}, Status: models.TenantActivityStatusHOT},
				),
			},
			wantLoaded: 0,
			wantTotal:  1,
		},
		{
			// The counters are monotonic but total is recomputed from the live
			// schema, so a class dropped mid-load leaves lazy above what the
			// schema still accounts for.
			name:    "counters outliving the schema clamp total at zero",
			classes: []*models.Class{{Class: "Gone"}},
			states: map[string]*sharding.State{
				"Gone": stateWith(sharding.Physical{Name: "s1", BelongsToNodes: []string{localNode}}),
			},
			storeShards: func(db *DB) { db.startupShards.lazy.Add(5) },
			wantLoaded:  0,
			wantTotal:   0,
		},
		{
			name: "partly loaded class: progress advances before the index is published",
			classes: []*models.Class{
				{Class: "MT", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			},
			states: map[string]*sharding.State{
				"MT": stateWith(
					sharding.Physical{Name: "t1", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusHOT},
					sharding.Physical{Name: "t2", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusHOT},
					sharding.Physical{Name: "t3", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusHOT},
					sharding.Physical{Name: "t4", BelongsToNodes: []string{localNode}, Status: models.TenantActivityStatusHOT},
				),
			},
			// Two of four tenants stored so far and db.indices still empty, as it
			// is until NewIndex returns. Reading db.indices would report 0/4 here
			// for the whole load, then jump to 4/4.
			storeShards: func(db *DB) {
				db.startupShards.eager.Add(2)
			},
			wantLoaded: 2,
			wantTotal:  4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := testDB(t, t.TempDir(), tt.classes, tt.states)
			if tt.storeShards != nil {
				tt.storeShards(db)
			}
			require.Empty(t, db.indices, "progress must not depend on published indices")

			loaded, total := db.scanStartupProgress(db.startupClassNames())
			assert.Equal(t, tt.wantLoaded, loaded, "loaded")
			assert.Equal(t, tt.wantTotal, total, "total")
		})
	}
}

// TestDB_scanStartupProgressDuringLoad pins that progress advances while a
// collection's shards load, before its Index is published to db.indices. With
// one multi-tenant collection holding every shard, counting published indices
// reads 0% for the whole load and then jumps to 100%.
func TestDB_scanStartupProgressDuringLoad(t *testing.T) {
	const localNode = "node1"

	hotShards := func(class string, n int) *sharding.State {
		m := make(map[string]sharding.Physical, n)
		for i := range n {
			name := fmt.Sprintf("%s-s%d", class, i)
			m[name] = sharding.Physical{
				Name:           name,
				BelongsToNodes: []string{localNode},
				Status:         models.TenantActivityStatusHOT,
			}
		}
		s := &sharding.State{Physical: m}
		s.SetLocalName(localNode)
		return s
	}

	// step stores more shards, then states the reading expected at that instant.
	type step struct {
		eager, lazy           int64
		wantLoaded, wantTotal int64
	}

	tests := []struct {
		name    string
		classes []*models.Class
		states  map[string]*sharding.State
		steps   []step
	}{
		{
			name: "one multi-tenant collection: progress advances as its tenants load",
			classes: []*models.Class{
				{Class: "MT", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			},
			states: map[string]*sharding.State{"MT": hotShards("MT", 8)},
			steps: []step{
				{eager: 2, wantLoaded: 2, wantTotal: 8},
				{eager: 2, wantLoaded: 4, wantTotal: 8},
				{eager: 4, wantLoaded: 8, wantTotal: 8},
			},
		},
		{
			name: "one multi-tenant collection: empty tenants leave the total as they are skipped",
			classes: []*models.Class{
				{Class: "MT", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			},
			states: map[string]*sharding.State{"MT": hotShards("MT", 8)},
			steps: []step{
				// Empty tenants become LazyLoadShards and drop out of the total as
				// that decision is made, rather than all at once at the end.
				{eager: 1, lazy: 3, wantLoaded: 1, wantTotal: 5},
				{eager: 4, wantLoaded: 5, wantTotal: 5},
			},
		},
		{
			name: "many collections: progress advances while later collections still load",
			classes: []*models.Class{
				{Class: "Alpha"}, {Class: "Beta"}, {Class: "Gamma"},
			},
			states: map[string]*sharding.State{
				"Alpha": hotShards("Alpha", 4),
				"Beta":  hotShards("Beta", 4),
				"Gamma": hotShards("Gamma", 4),
			},
			steps: []step{
				{eager: 4, wantLoaded: 4, wantTotal: 12},
				{eager: 2, wantLoaded: 6, wantTotal: 12},
				{eager: 3, wantLoaded: 9, wantTotal: 12},
				{eager: 3, wantLoaded: 12, wantTotal: 12},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := testDB(t, t.TempDir(), tt.classes, tt.states)

			for i, s := range tt.steps {
				db.startupShards.eager.Add(s.eager)
				db.startupShards.lazy.Add(s.lazy)

				// Still inside NewIndex: nothing published yet.
				require.Empty(t, db.indices, "step %d", i)

				loaded, total := db.scanStartupProgress(db.startupClassNames())
				assert.Equal(t, s.wantLoaded, loaded, "step %d loaded", i)
				assert.Equal(t, s.wantTotal, total, "step %d total", i)
			}
		})
	}
}

// listAnswer holds what LocalIndexClassNames or OpenLocalShardNames returned, sent
// out of the goroutine that called it.
type listAnswer struct {
	names []string
	err   error
}

// callParkedOnIndexLock starts list and returns once it waits for indexLock inside
// DB.<method>. A sleep cannot prove the call got past the entry check.
func callParkedOnIndexLock(t *testing.T, method string, list func() ([]string, error)) <-chan listAnswer {
	t.Helper()

	done := make(chan listAnswer, 1)
	caller := make(chan string, 1)
	go func() {
		var self [64]byte
		caller <- strings.Fields(string(self[:runtime.Stack(self[:], false)]))[1]
		names, err := list()
		done <- listAnswer{names: names, err: err}
	}()

	// Match only this call's goroutine, since a row that failed earlier can
	// leave one parked on another DB's indexLock.
	want := "goroutine " + <-caller + " ["
	buf := make([]byte, 1<<20)
	var last string
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			buf = make([]byte, 2*len(buf)) // a truncated dump reads as never parked
			continue
		}
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.HasPrefix(g, want) {
				continue
			}
			if strings.Contains(g, ".(*DB)."+method+"(") &&
				strings.Contains(g, "RWMutex).RLock(") {
				return done
			}
			last = g
		}
		if time.Now().After(deadline) {
			t.Fatalf("the call never parked on indexLock, last seen at:\n%s", last)
		}
	}
}

func TestLocalIndexClassNames(t *testing.T) {
	dbWithIndices := func(t *testing.T, classNames ...string) *DB {
		t.Helper()

		db := &DB{indices: map[string]*Index{}, shutdown: make(chan struct{})}
		for _, name := range classNames {
			idx := newTestIndex(t, nil, name, nil, nil)
			idx.Config.RootPath = t.TempDir()
			db.indices[indexID(idx.Config.ClassName)] = idx
		}
		return db
	}

	tests := []struct {
		name    string
		classes []string
		want    []string
	}{
		{name: "no indices", want: []string{}},
		{
			// Go randomises map order, and the listed order is no rotation of the
			// sorted one, so an implementation that never sorts fails this row.
			name:    "several indices come back sorted",
			classes: []string{"zeta:Product", "alpha:Product", "Movie"},
			want:    []string{"Movie", "alpha:Product", "zeta:Product"},
		},
		{
			// A schema read matches the name exactly and reports a lowercased one as not found.
			name:    "a name keeps its case",
			classes: []string{"MyNs:MyCollection"},
			want:    []string{"MyNs:MyCollection"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := dbWithIndices(t, tc.classes...).LocalIndexClassNames()

			require.NoError(t, err)
			require.NotNil(t, got, "a caller ranging over this needs no nil check")
			assert.Equal(t, tc.want, got)
		})
	}

	// forEachIndexOutsideIndexLock skips a closed index, so a caller iterating with
	// it would miss a collection. This accessor lists one beginClose already closed.
	t.Run("a closed index is still listed", func(t *testing.T) {
		db := dbWithIndices(t, "Product")
		for _, idx := range db.indices {
			require.NoError(t, idx.beginClose())
		}

		got, err := db.LocalIndexClassNames()

		require.NoError(t, err)
		assert.Equal(t, []string{"Product"}, got)
	})

	// Holding indexLock is what makes this row fail without the entry check.
	t.Run("it refuses a stop already under way without waiting for the lock", func(t *testing.T) {
		db := dbWithIndices(t, "Product")
		close(db.shutdown)

		db.indexLock.Lock()
		defer db.indexLock.Unlock()

		done := make(chan listAnswer, 1)
		go func() {
			names, err := db.LocalIndexClassNames()
			done <- listAnswer{names: names, err: err}
		}()

		select {
		case got := <-done:
			require.ErrorIs(t, got.err, ErrIndexClosing)
			require.ErrorIs(t, got.err, errIndexShutdown)
			assert.Nil(t, got.names, "a refusal carries no names a caller could diff against")
		case <-time.After(2 * time.Second):
			t.Fatal("queued behind indexLock instead of answering from db.shutdown")
		}
	})

	// Once the call parks on indexLock it is past the entry check, so only the
	// second check can refuse it.
	t.Run("it refuses a stop that begins while it is parked", func(t *testing.T) {
		db := dbWithIndices(t, "Product")

		db.indexLock.Lock()
		done := callParkedOnIndexLock(t, "LocalIndexClassNames", db.LocalIndexClassNames)

		close(db.shutdown)
		db.indexLock.Unlock()

		select {
		case got := <-done:
			require.ErrorIs(t, got.err, ErrIndexClosing)
			require.ErrorIs(t, got.err, errIndexShutdown)
			assert.Nil(t, got.names, "the list describes a node whose indices are all closed")
		case <-time.After(5 * time.Second):
			t.Fatal("still blocked after indexLock was released")
		}
	})

	// The rows above close db.shutdown themselves. This one checks that DB.Shutdown
	// closes it before taking indexLock, which the entry check relies on.
	t.Run("it refuses a real stop that has not yet taken indexLock", func(t *testing.T) {
		logger, _ := test.NewNullLogger()
		db := newShutdownTestDB(t, logger, 0)

		db.indexLock.Lock()
		stopped := make(chan error, 1)
		go func() { stopped <- db.Shutdown(context.Background()) }()

		select {
		case <-db.shutdown:
		case <-time.After(5 * time.Second):
			t.Error("Shutdown took indexLock before closing db.shutdown")
		}

		done := make(chan listAnswer, 1)
		go func() {
			names, err := db.LocalIndexClassNames()
			done <- listAnswer{names: names, err: err}
		}()

		var got listAnswer
		select {
		case got = <-done:
		case <-time.After(2 * time.Second):
			t.Error("queued behind the stop instead of answering from db.shutdown")
		}

		db.indexLock.Unlock()
		require.NoError(t, <-stopped)
		require.ErrorIs(t, got.err, errIndexShutdown)
		assert.Nil(t, got.names, "a refusal carries no names a caller could diff against")
	})
}

func TestOpenLocalShardNames(t *testing.T) {
	dbWithShards := func(t *testing.T, collection string, shardNames ...string) (*DB, *Index) {
		t.Helper()

		logger, _ := test.NewNullLogger()
		shards := make(map[string]ShardLike, len(shardNames))
		for _, name := range shardNames {
			// OpenLocalShardNames reads only the shard names, so these mocks expect no call.
			shards[name] = NewMockShardLike(t)
		}
		idx := newTestIndex(t, logger, collection, nil, shards)
		idx.Config.RootPath = t.TempDir()

		return &DB{
			indices:      map[string]*Index{indexID(idx.Config.ClassName): idx},
			shutdown:     make(chan struct{}),
			schemaReader: emptySchemaReader(t),
		}, idx
	}

	// A shutdown variant and a drop variant would run identical code, because
	// enterRead refuses on i.closed alone and never reads the cause.
	t.Run("a closing index refuses", func(t *testing.T) {
		db, idx := dbWithShards(t, "Product", "s1")
		idx.signalCloseRequested(errIndexDropped)
		require.NoError(t, idx.beginClose())

		got, err := db.OpenLocalShardNames("Product")

		require.ErrorIs(t, err, ErrIndexClosing)
		require.NotErrorIs(t, err, clusterSchema.ErrClassNotFound)
		// Only this assertion fails if errAlreadyShutdown's %w becomes %v.
		require.ErrorIs(t, err, errAlreadyShutdown)
		// The enterRead refusal carries the cause too.
		require.ErrorIs(t, err, errIndexDropped)
		require.ErrorContains(t, err, `"Product"`,
			"an operator reading one line needs the collection it was asked about")
		assert.Nil(t, got, "a refusal carries no names a caller could diff against")
	})

	// The delete has not reached beginClose, so ForEachShard walks every shard and
	// only the check after the walk refuses.
	t.Run("an index committed for deletion refuses after collecting names", func(t *testing.T) {
		db, idx := dbWithShards(t, "Product", "s1", "s2")
		idx.signalCloseRequested(errIndexDropped)

		got, err := db.OpenLocalShardNames("Product")

		require.ErrorIs(t, err, ErrIndexClosing)
		require.ErrorIs(t, err, errIndexDropped)
		require.NotErrorIs(t, err, errAlreadyShutdown)
		assert.Nil(t, got, "a refusal carries no names a caller could diff against")
	})

	// ForEachLoadedShard would skip both unloaded shards.
	t.Run("it lists a never-loaded shard and a recovering placeholder", func(t *testing.T) {
		db, idx := dbWithShards(t, "Product", "s1")
		idx.shards.Store("lazy", &LazyLoadShard{})
		idx.shards.Store("recovering", &RecoveringShard{LazyLoadShard: &LazyLoadShard{}})

		got, err := db.OpenLocalShardNames("Product")

		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"s1", "lazy", "recovering"}, got)
	})

	// A schema change holds indexLock while DB.Shutdown begins, so DB.GetIndex returns
	// an open index and only the check after the walk can refuse.
	t.Run("a node stop that begins during the lookup refuses", func(t *testing.T) {
		db, _ := dbWithShards(t, "Product", "s1")

		db.indexLock.Lock()
		done := callParkedOnIndexLock(t, "OpenLocalShardNames", func() ([]string, error) {
			return db.OpenLocalShardNames("Product")
		})

		close(db.shutdown)
		db.indexLock.Unlock()

		select {
		case got := <-done:
			require.ErrorIs(t, got.err, ErrIndexClosing)
			require.ErrorIs(t, got.err, errIndexShutdown)
			assert.Nil(t, got.names, "a refusal carries no names a caller could diff against")
		case <-time.After(5 * time.Second):
			t.Fatal("still blocked after indexLock was released")
		}
	})

	// The node stop has to be answered before db.GetIndex, which parks on
	// indexLock for the whole of DB.Shutdown's close loop.
	t.Run("a node stopping refuses before it looks the index up", func(t *testing.T) {
		db, _ := dbWithShards(t, "Product", "s1")
		close(db.shutdown)

		got, err := db.OpenLocalShardNames("Product")

		require.ErrorIs(t, err, ErrIndexClosing)
		require.ErrorIs(t, err, errIndexShutdown)
		assert.Nil(t, got, "a refusal carries no names a caller could diff against")
	})

	t.Run("a collection with no index wraps ErrClassNotFound", func(t *testing.T) {
		db, _ := dbWithShards(t, "Product", "s1")

		got, err := db.OpenLocalShardNames("Absent")

		require.ErrorIs(t, err, clusterSchema.ErrClassNotFound)
		require.NotErrorIs(t, err, ErrIndexClosing)
		require.ErrorContains(t, err, `collection "Absent"`,
			"an operator reading one line needs the collection it was asked about")
		assert.Nil(t, got)
	})

	// A caller diffs this against the shards it should hold, so an empty set
	// has to be an answer rather than a refusal.
	t.Run("it counts 0 and N shards", func(t *testing.T) {
		tests := []struct {
			name   string
			shards []string
		}{
			{name: "no local shards"},
			{name: "several local shards", shards: []string{"s1", "s2", "s3"}},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db, _ := dbWithShards(t, "Product", tc.shards...)

				got, err := db.OpenLocalShardNames("Product")

				require.NoError(t, err)
				assert.NotNil(t, got, "a caller ranging over this needs no nil check")
				assert.ElementsMatch(t, tc.shards, got)
			})
		}
	})

	// A skipped exitRead passes every other row but leaves beginClose hanging in
	// inflight.Wait.
	t.Run("the index is still closable after a successful call", func(t *testing.T) {
		db, idx := dbWithShards(t, "Product", "s1")
		_, err := db.OpenLocalShardNames("Product")
		require.NoError(t, err)

		closed := make(chan error, 1)
		go func() { closed <- idx.beginClose() }()

		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("beginClose never drained: the read was entered and not exited")
		}
	})
}

func TestUnloadShard(t *testing.T) {
	// newTestIndex lacks the create locks and cycle callbacks UnloadLocalShard uses.
	dbWithShard := func(t *testing.T, className, shardName string) (*DB, *Index) {
		t.Helper()
		idx, _ := newDropTestIndex(t)
		idx.Config.ClassName = schema.ClassName(className)
		idx.namespace = namespacing.NamespaceFromQualified(className)
		shard := NewMockShardLike(t)
		shard.On("Shutdown", mock.Anything).Return(nil).Maybe()
		idx.shards.Store(shardName, shard)
		return &DB{
			indices:      map[string]*Index{indexID(idx.Config.ClassName): idx},
			shutdown:     make(chan struct{}),
			schemaReader: emptySchemaReader(t),
		}, idx
	}

	// installOp gives idx a replication FSM holding one FINALIZING op on s1.
	installOp := func(t *testing.T, idx *Index, source, target string) {
		t.Helper()
		fsm := replication.NewShardReplicationFSM(prometheus.NewPedanticRegistry())
		require.NoError(t, fsm.Replicate(1, &api.ReplicationReplicateShardRequest{
			Version:          api.ReplicationCommandVersionV0,
			Uuid:             "00000000-0000-0000-0000-000000000001",
			SourceNode:       source,
			SourceCollection: idx.Config.ClassName.String(),
			SourceShard:      "s1",
			TargetNode:       target,
			TransferType:     api.COPY.String(),
		}))
		require.NoError(t, fsm.UpdateReplicationOpStatus(&api.ReplicationUpdateOpStateRequest{
			Version: api.ReplicationCommandVersionV0,
			Id:      1,
			State:   api.FINALIZING,
		}))
		idx.SetReplicationFSMReader(fsm)
	}

	t.Run("a class with no local index fails the whole call", func(t *testing.T) {
		db, _ := dbWithShard(t, "Product", "s1")

		outcome, err := db.UnloadShard(context.Background(), "Absent", "s1")

		require.ErrorIs(t, err, clusterSchema.ErrClassNotFound)
		assert.Equal(t, ShardUnloadOutcomeFailed, outcome,
			"a missing class is not an unload outcome, and a consumer tells it apart by the error")
	})

	t.Run("a resident idle shard unloads", func(t *testing.T) {
		db, idx := dbWithShard(t, "Product", "s1")

		outcome, err := db.UnloadShard(context.Background(), "Product", "s1")

		require.NoError(t, err)
		assert.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
		assert.Nil(t, idx.shards.Load("s1"), "the shard reaching UnloadLocalShard is the delegation")
	})

	t.Run("a name not in this class's map reports unloaded, even held by another class", func(t *testing.T) {
		db, _ := dbWithShard(t, "Product", "s1")
		_, other := dbWithShard(t, "Order", "s2")
		db.indices[indexID(other.Config.ClassName)] = other

		outcome, err := db.UnloadShard(context.Background(), "Product", "s2")

		require.NoError(t, err)
		assert.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
		assert.NotNil(t, other.shards.Load("s2"), "the wrong class must not release it")
	})

	t.Run("a closing index reports index_closing, not the adjacent failed", func(t *testing.T) {
		db, idx := dbWithShard(t, "Product", "s1")
		require.NoError(t, idx.beginClose())

		outcome, err := db.UnloadShard(context.Background(), "Product", "s1")

		require.ErrorIs(t, err, errAlreadyShutdown)
		require.ErrorIs(t, err, ErrIndexClosing,
			"a caller outside this package classifies the refusal on this sentinel")
		assert.Equal(t, ShardUnloadOutcomeIndexClosing, outcome,
			"UnloadShard's own failed literal sits one arm away, and a flatten to it would pass a weaker row")
	})

	t.Run("a suspended namespace still unloads", func(t *testing.T) {
		db, idx := dbWithShard(t, namespacedClass, "s1")
		exister := existerWithState(t, api.NamespaceStateSuspended)
		db.namespacesExister, idx.namespacesExister = exister, exister

		outcome, err := db.UnloadShard(context.Background(), namespacedClass, "s1")

		require.NoError(t, err)
		assert.Equal(t, ShardUnloadOutcomeUnloaded, outcome)
		assert.Nil(t, idx.shards.Load("s1"))
	})

	// Promotion finds the shard through the placeholder and fails without it.
	// It leaves the bare lazy shard, which the next call unloads.
	t.Run("a self-recovery placeholder stays until it is promoted", func(t *testing.T) {
		tests := []struct {
			name        string
			shard       ShardLike
			wantOutcome ShardUnloadOutcome
			wantErr     error
			wantKept    bool
		}{
			{
				name:        "placeholder",
				shard:       &RecoveringShard{LazyLoadShard: &LazyLoadShard{}},
				wantOutcome: ShardUnloadOutcomeRecovering,
				wantErr:     enterrors.ErrShardRecovering,
				wantKept:    true,
			},
			{
				name:        "promoted",
				shard:       &LazyLoadShard{},
				wantOutcome: ShardUnloadOutcomeUnloaded,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db, idx := dbWithShard(t, "Product", "s1")
				idx.shards.Store("s1", tc.shard)

				outcome, err := db.UnloadShard(context.Background(), "Product", "s1")

				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, tc.wantOutcome, outcome)
				if tc.wantKept {
					assert.Same(t, tc.shard, idx.shards.Load("s1"))
				} else {
					assert.Nil(t, idx.shards.Load("s1"))
				}
			})
		}
	})

	// The FSM's own tests cover which op states hold a shard, so every row seeds a
	// FINALIZING op.
	t.Run("a replication op keeps the shards it copies out of and into", func(t *testing.T) {
		sweepUnload := func(db *DB, _ *Index) (ShardUnloadOutcome, error) {
			return db.UnloadShard(context.Background(), namespacedClass, "s1")
		}
		tests := []struct {
			name           string
			source, target string
			unload         func(db *DB, idx *Index) (ShardUnloadOutcome, error)
			notInMap       bool
			wantOutcome    ShardUnloadOutcome
		}{
			{
				name:   "the sweep keeps this node's target",
				source: "node2", target: "node1", unload: sweepUnload,
				wantOutcome: ShardUnloadOutcomeMovementTarget,
			},
			{
				name:   "the sweep keeps this node's source",
				source: "node1", target: "node2", unload: sweepUnload,
				wantOutcome: ShardUnloadOutcomeMovementSource,
			},
			{
				name:   "the sweep unloads a shard whose op moves other nodes' replicas",
				source: "node2", target: "node3", unload: sweepUnload,
				wantOutcome: ShardUnloadOutcomeUnloaded,
			},
			{
				name:   "UnloadLocalShard unloads this node's target",
				source: "node2", target: "node1",
				unload: func(_ *DB, idx *Index) (ShardUnloadOutcome, error) {
					return idx.UnloadLocalShard(context.Background(), "s1")
				},
				wantOutcome: ShardUnloadOutcomeUnloaded,
			},
			{
				name:   "a target missing from the map reports unloaded",
				source: "node2", target: "node1", unload: sweepUnload, notInMap: true,
				wantOutcome: ShardUnloadOutcomeUnloaded,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db, idx := dbWithShard(t, namespacedClass, "s1")
				shard := idx.shards.Load("s1").(*MockShardLike)
				if tc.notInMap {
					idx.shards.LoadAndDelete("s1")
				}
				installOp(t, idx, tc.source, tc.target)

				outcome, err := tc.unload(db, idx)

				require.NoError(t, err)
				assert.Equal(t, tc.wantOutcome, outcome)
				if tc.wantOutcome == ShardUnloadOutcomeUnloaded {
					assert.Nil(t, idx.shards.Load("s1"))
				} else {
					assert.Same(t, shard, idx.shards.Load("s1"))
					shard.AssertNotCalled(t, "Shutdown", mock.Anything)
				}
			})
		}
	})
}
