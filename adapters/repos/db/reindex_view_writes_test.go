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
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
)

func cardinality(t *testing.T, b *lsmkv.Bucket, key []byte) uint64 {
	require.NotNil(t, b)
	bm, release, err := b.RoaringSetGet(context.Background(), key)
	require.NoError(t, err)
	defer release()
	return uint64(bm.GetCardinality())
}

func (f *viewFixture) refreshTo(states ...distributedtask.ShardTaskState) {
	f.tasks.set(states...)
	require.NoError(f.t, f.shard.refreshView(context.Background()))
}

func (f *viewFixture) putTitle(obj *storobj.Object, title any) {
	obj.Object.Properties = map[string]any{}
	if title != nil {
		obj.Object.Properties = map[string]any{"title": title}
	}
	require.NoError(f.t, f.shard.PutObject(context.Background(), obj))
}

func stagedTitle(f *viewFixture) *lsmkv.Bucket {
	staged := f.shard.loadView().staged
	require.Len(f.t, staged, 1)
	return staged[0].bucket
}

func postings(t *testing.T, b *lsmkv.Bucket, terms ...string) string {
	require.NotNil(t, b)
	var out []string
	for _, term := range terms {
		pairs, err := b.MapList(context.Background(), []byte(term))
		require.NoError(t, err)
		lens := []float32{}
		for _, p := range pairs {
			lens = append(lens, math.Float32frombits(binary.LittleEndian.Uint32(p.Value[4:8])))
		}
		out = append(out, fmt.Sprintf("%s:%v", term, lens))
	}
	return strings.Join(out, " ")
}

func TestReindexViewWrites(t *testing.T) {
	off, on := false, true
	tests := []struct {
		name  string
		props []*models.Property // the fixture's default title when empty
		run   func(f *viewFixture) string
		want  string
	}{
		{
			name: "an update after a switch to BlockMax writes whole term sets that survive a reload",
			props: []*models.Property{{
				Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord,
				IndexFilterable: &on, IndexSearchable: &off,
			}},
			run: func(f *viewFixture) string {
				enable := func(switched bool) distributedtask.ShardTaskState {
					st := viewTaskState("en", 1, ReindexTypeEnableSearchable, distributedtask.TaskStatusStarted, switched, true)
					h := st.Header.(ReindexTaskHeader)
					h.TargetTokenization = models.PropertyTokenizationWord
					st.Header = h
					return st
				}
				f.refreshTo(enable(false))
				f.refreshTo(enable(true))
				obj := testObject(f.class.Class)
				f.putTitle(obj, "a b")
				f.putTitle(obj, "a b c")
				f.editTitle(func(p *models.Property) { p.IndexSearchable = &on })
				f.setLive(map[string]uint64{indexTypeSearchable: 1})
				f.tasks.set()
				f.reload()
				return postings(f.t, f.shard.store.Bucket(reindexBucketName("title", indexTypeSearchable, 1)), "a", "b", "c")
			},
			want: "a:[3] b:[3] c:[3]",
		},
		{
			name: "a write on the old view lands in the served and the staged folder",
			run: func(f *viewFixture) string {
				f.refreshTo(stagedTask("a"))
				f.putTitle(testObject(f.class.Class), "hello")
				return fmt.Sprint(cardinality(f.t, f.shard.store.Bucket(plainTitle), []byte("hello")),
					cardinality(f.t, stagedTitle(f), []byte("hello")))
			},
			want: "1 1",
		},
		{
			name: "an update on the old view moves the staged entry",
			run: func(f *viewFixture) string {
				f.refreshTo(stagedTask("a"))
				obj := testObject(f.class.Class)
				f.putTitle(obj, "hello")
				f.putTitle(obj, "bye")
				return fmt.Sprint(cardinality(f.t, stagedTitle(f), []byte("hello")),
					cardinality(f.t, stagedTitle(f), []byte("bye")))
			},
			want: "0 1",
		},
		{
			name: "a delete on the old view removes the staged entry",
			run: func(f *viewFixture) string {
				f.refreshTo(stagedTask("a"))
				obj := testObject(f.class.Class)
				f.putTitle(obj, "hello")
				require.NoError(f.t, f.shard.DeleteObject(context.Background(), obj.ID(), time.Now()))
				return fmt.Sprint(cardinality(f.t, stagedTitle(f), []byte("hello")))
			},
			want: "0",
		},
		{
			name: "a write on the new view is analyzed with the view's tokenization",
			run: func(f *viewFixture) string {
				tok := func(switched bool) distributedtask.ShardTaskState {
					return viewTaskState("tok", 1, ReindexTypeChangeTokenization, distributedtask.TaskStatusStarted, switched, true)
				}
				f.refreshTo(tok(false))
				f.refreshTo(tok(true))
				f.putTitle(testObject(f.class.Class), "hello world")
				served := f.shard.loadView().Bucket(plainTitle)
				return fmt.Sprint(filepath.Base(served.GetDir()), " ",
					cardinality(f.t, served, []byte("hello world")), cardinality(f.t, served, []byte("hello")))
			},
			want: gen1Title + " 1 0",
		},
		{
			name: "a staged build is analyzed with the view's tokenization, not the class's",
			run: func(f *viewFixture) string {
				tok := func(switched bool) distributedtask.ShardTaskState {
					return viewTaskState("tok", 1, ReindexTypeChangeTokenization, distributedtask.TaskStatusFinished, switched, true)
				}
				f.refreshTo(tok(false))
				f.refreshTo(tok(true), viewTaskState("rep", 2, ReindexTypeRepairFilterable, distributedtask.TaskStatusStarted, false, true))
				f.putTitle(testObject(f.class.Class), "hello world")
				return fmt.Sprint(cardinality(f.t, stagedTitle(f), []byte("hello world")), cardinality(f.t, stagedTitle(f), []byte("hello")))
			},
			want: "1 0",
		},
		{
			name: "a write between a reload and the first refresh lands in a started unit's build",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(stagedTask("a")))
				f.reload()
				f.putTitle(testObject(f.class.Class), "hello")
				f.refreshTo(withUnitStarted(switchedTask("a")))
				return fmt.Sprint(countHello(f.t, f.shard.loadView()))
			},
			want: "1",
		},
		{
			name: "a relaunch replaces the reloaded build during writes, losing no write or delete",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(stagedTask("a")))
				f.reload()
				require.NoError(f.t, stagedTitle(f).RoaringSetAddOne([]byte("ghost"), 1<<40)) // an earlier scan's entry
				defer keepRefreshing(f)()
				lost, stray := f.writeDuring(func() {
					require.NoError(f.t, f.shard.ReindexBuild(context.Background(), "a", 1, "title",
						func(context.Context) error { return nil }))
				})
				return fmt.Sprint(cardinality(f.t, stagedTitle(f), []byte("ghost")), lost, stray)
			},
			want: "0 0 0",
		},
		{
			name: "a build whose task ends while it is reset is deleted",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(stagedTask("a")))
				f.reload()
				held := f.shard.acquireView()
				ctx, cancel := context.WithCancel(context.Background())
				built := make(chan error, 1)
				go func() {
					built <- f.shard.ReindexBuild(ctx, "a", 1, "title", func(context.Context) error { return nil })
				}()
				require.Eventually(f.t, func() bool { return f.shard.resetting(gen1Title) }, 5*time.Second, 10*time.Millisecond)
				f.refreshTo()
				held.release()
				defer keepRefreshing(f)()
				require.Eventually(f.t, func() bool {
					_, err := os.Stat(filepath.Join(f.shard.pathLSM(), gen1Title))
					return errors.Is(err, os.ErrNotExist) && !f.shard.resetting(gen1Title)
				}, 5*time.Second, 10*time.Millisecond)
				cancel()
				return fmt.Sprint(<-built)
			},
			want: context.Canceled.Error(),
		},
		{
			name: "a length or null write after a switch lands in the plain length and null folders",
			run: func(f *viewFixture) string {
				f.refreshTo(stagedTask("a"))
				f.refreshTo(switchedTask("a"))
				f.putTitle(testObject(f.class.Class), "hi")
				f.putTitle(testObject(f.class.Class), nil)
				lengthKey, err := bucketKeyPropertyLength(2)
				require.NoError(f.t, err)
				nullKey, err := bucketKeyPropertyNull(true)
				require.NoError(f.t, err)
				return fmt.Sprint(
					cardinality(f.t, f.shard.store.Bucket(helpers.BucketFromPropNameLengthLSM("title")), lengthKey),
					cardinality(f.t, f.shard.store.Bucket(helpers.BucketFromPropNameNullLSM("title")), nullKey))
			},
			want: "1 1",
		},
		{
			name: "a started unit's build that cannot open at load fails the load",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(stagedTask("a")))
				return f.reloadOverBlockedBuild(gen1Title, replaceWithFile)
			},
			want: "load failed, names the cancel",
		},
		{
			name: "a completed unit's build that cannot open at load fails the load",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(viewTaskState("a", 1, ReindexTypeRepairFilterable,
					distributedtask.TaskStatusSwapping, false, true)))
				return f.reloadOverBlockedBuild(gen1Title, replaceWithFile)
			},
			want: "load failed, names the cancel",
		},
		{
			name: "an unstarted unit's build that cannot open at load leaves it to the refresh",
			run: func(f *viewFixture) string {
				f.refreshTo(stagedTask("a"))
				return f.reloadOverBlockedBuild(gen1Title, holdUndeletable)
			},
			want: "published, staged []",
		},
		{
			name: "an unstarted unit's build that cannot open beside a started unit's build fails the load",
			run: func(f *viewFixture) string {
				f.refreshTo(withUnitStarted(stagedTask("a")),
					viewTaskState("b", 2, ReindexTypeRepairFilterable, distributedtask.TaskStatusStarted, false, true))
				return f.reloadOverBlockedBuild("property_title.gen2", holdUndeletable)
			},
			want: "load failed, names the cancel",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.run(newViewFixture(t, "ViewTest", tc.props...)))
		})
	}
}

func (s *Shard) resetting(name string) bool {
	s.view.mu.Lock()
	defer s.view.mu.Unlock()
	return s.view.emptying[name]
}

func keepRefreshing(f *viewFixture) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_ = f.shard.refreshView(ctx)
			time.Sleep(10 * time.Millisecond)
		}
	}()
	return func() { cancel(); <-done }
}

// writeDuring writes and deletes objects before, during and after run, then counts the values the staged build lost
// or still holds after their delete.
func (f *viewFixture) writeDuring(run func()) (lost, stray int) {
	var mu sync.Mutex
	live := map[string]bool{}
	written := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(live)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil; i++ {
			obj, value := testObject(f.class.Class), fmt.Sprintf("v%d", i)
			obj.Object.Properties = map[string]any{"title": value}
			err := f.shard.PutObject(context.Background(), obj)
			if err == nil && i%3 == 0 {
				err = f.shard.DeleteObject(context.Background(), obj.ID(), time.Now())
			}
			if err != nil {
				f.t.Errorf("write %s: %v", value, err)
				return
			}
			mu.Lock()
			live[value] = i%3 != 0
			mu.Unlock()
		}
	}()
	require.Eventually(f.t, func() bool { return written() >= 20 }, 5*time.Second, time.Millisecond)
	run()
	after := written()
	require.Eventually(f.t, func() bool { return written() >= after+20 }, 5*time.Second, time.Millisecond)
	cancel()
	<-done
	for value, isLive := range live {
		switch got := cardinality(f.t, stagedTitle(f), []byte(value)); {
		case isLive && got != 1:
			lost++
		case !isLive && got != 0:
			stray++
		}
	}
	return lost, stray
}

func withUnitStarted(st distributedtask.ShardTaskState) distributedtask.ShardTaskState {
	st.LocalUnitStarted = true
	return st
}

// A started unit keeps its folder, so a file in its place fails the open.
func replaceWithFile(t *testing.T, dir string) {
	require.NoError(t, os.RemoveAll(dir))
	require.NoError(t, os.WriteFile(dir, nil, 0o644))
}

// An unstarted unit empties its folder first, so a folder it cannot empty fails the open.
func holdUndeletable(t *testing.T, dir string) {
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "held"), 0o755))
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
}

func (f *viewFixture) reloadOverBlockedBuild(folder string, block func(*testing.T, string)) string {
	ctx := context.Background()
	require.NoError(f.t, f.shard.Shutdown(ctx))
	block(f.t, filepath.Join(f.shard.pathLSM(), folder))
	sl, err := f.idx.initShard(ctx, f.shard.name, f.class, nil, true, true)
	if err != nil {
		if strings.Contains(err.Error(), "cancel the task") {
			return "load failed, names the cancel"
		}
		return "load failed: " + err.Error()
	}
	f.idx.shards.Store(f.shard.name, sl)
	f.shard = sl.(*Shard)
	return fmt.Sprintf("published, staged %v", stagedTasks(f.shard.loadView()))
}

func titleBuckets(s *Shard) []string {
	var out []string
	for name := range s.store.GetBucketsByName() {
		if strings.HasPrefix(name, "property_title") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func TestReindexViewWritesEnableFirstIndex(t *testing.T) {
	off, on := false, true
	for _, tc := range []struct {
		mt       ReindexMigrationType
		dataType []string
		value    any
		length   int // the length key the value writes; 0 for a type without a length index
		enable   func(p *models.Property)
	}{
		{ReindexTypeEnableFilterable, schema.DataTypeText.PropString(), "hi", 2, func(p *models.Property) { p.IndexFilterable = &on }},
		{ReindexTypeEnableSearchable, schema.DataTypeText.PropString(), "hi", 2, func(p *models.Property) { p.IndexSearchable = &on }},
		{ReindexTypeEnableRangeable, schema.DataTypeInt.PropString(), float64(2), 0, func(p *models.Property) { p.IndexRangeFilters = &on }},
	} {
		t.Run(string(tc.mt), func(t *testing.T) {
			f := newViewFixture(t, "ViewTest", &models.Property{
				Name: "title", DataType: tc.dataType, Tokenization: models.PropertyTokenizationWord,
				IndexFilterable: &off, IndexSearchable: &off, IndexRangeFilters: &off,
			})
			if tc.length == 0 {
				f.class.Properties[0].Tokenization = ""
			}
			run := func(switched bool) distributedtask.ShardTaskState {
				return viewTaskState("en", 1, tc.mt, distributedtask.TaskStatusStarted, switched, true)
			}
			f.refreshTo(run(false))
			staged := titleBuckets(f.shard)
			f.refreshTo(run(true))
			require.Equal(t, staged, titleBuckets(f.shard), "the switch opens nothing")
			f.putTitle(testObject(f.class.Class), tc.value)

			nullKey, err := bucketKeyPropertyNull(false)
			require.NoError(t, err)
			require.Equal(t, uint64(1), cardinality(t, f.shard.store.Bucket(helpers.BucketFromPropNameNullLSM("title")), nullKey))
			if tc.length > 0 {
				lengthKey, err := bucketKeyPropertyLength(tc.length)
				require.NoError(t, err)
				require.Equal(t, uint64(1), cardinality(t, f.shard.store.Bucket(helpers.BucketFromPropNameLengthLSM("title")), lengthKey))
			}

			afterSwitch := titleBuckets(f.shard)
			types, _ := ReindexIndexTypes(tc.mt)
			tc.enable(f.class.Properties[0])
			f.setLive(map[string]uint64{types[0]: 1})
			f.tasks.set()
			f.reload()
			require.Equal(t, titleBuckets(f.shard), afterSwitch, "a load opens the same buckets")
		})
	}
}

func TestReindexBuildAnalyzesItsOwnIndex(t *testing.T) {
	off := false
	for _, tc := range []struct {
		mt       ReindexMigrationType
		dataType []string
		value    any
		has      func(p inverted.Property) bool
	}{
		{ReindexTypeEnableFilterable, schema.DataTypeText.PropString(), "hi", func(p inverted.Property) bool { return p.HasFilterableIndex }},
		{ReindexTypeEnableSearchable, schema.DataTypeText.PropString(), "hi", func(p inverted.Property) bool { return p.HasSearchableIndex }},
		{ReindexTypeEnableRangeable, schema.DataTypeInt.PropString(), float64(2), func(p inverted.Property) bool { return p.HasRangeableIndex }},
	} {
		t.Run(string(tc.mt), func(t *testing.T) {
			f := newViewFixture(t, "ViewTest", &models.Property{
				Name: "title", DataType: tc.dataType, Tokenization: models.PropertyTokenizationWord,
				IndexFilterable: &off, IndexSearchable: &off, IndexRangeFilters: &off,
			})
			f.refreshTo(viewTaskState("en", 1, tc.mt, distributedtask.TaskStatusStarted, false, true))
			staged := f.shard.loadView().staged
			require.Len(t, staged, 1)
			obj := testObject(f.class.Class)
			obj.Object.Properties = map[string]any{"title": tc.value}
			props, err := f.shard.analyzeForBuild(staged[0], obj)
			require.NoError(t, err)
			require.Len(t, props, 1)
			require.True(t, tc.has(props[0]))
		})
	}
}

func viewShape(s *Shard) []string {
	v := s.loadView()
	out := titleBuckets(s)
	for plain, b := range v.served {
		folder := "off"
		if b != nil {
			folder = filepath.Base(b.GetDir())
		}
		out = append(out, "serves "+plain+" from "+folder)
	}
	for _, b := range v.staged {
		out = append(out, "stages "+b.name+" for "+b.taskID)
	}
	out = append(out, fmt.Sprint("blockmax ", v.servesBlockmax("title")))
	slices.Sort(out)
	return out
}

func TestReindexViewRefreshOpensWhatALoadOpens(t *testing.T) {
	off, on := false, true
	text := func(filterable, searchable bool) *models.Property {
		return &models.Property{
			Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord,
			IndexFilterable: &filterable, IndexSearchable: &searchable, IndexRangeFilters: &off,
		}
	}
	number := func(rangeable bool) *models.Property {
		return &models.Property{Name: "title", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &on, IndexRangeFilters: &rangeable}
	}
	requireLoadMatches := func(t *testing.T, f *viewFixture) {
		f.shard.closeViews() // waits for the retire of a replaced folder
		refreshed := viewShape(f.shard)
		f.reload()
		require.Equal(t, refreshed, viewShape(f.shard))
	}

	for _, tc := range []struct {
		name   string
		prop   *models.Property
		update func(p *models.Property)
	}{
		{name: "filterable turned on", prop: text(false, true), update: func(p *models.Property) { p.IndexFilterable = &on }},
		{name: "searchable turned on", prop: text(true, false), update: func(p *models.Property) { p.IndexSearchable = &on }},
		{name: "the first index turned on", prop: text(false, false), update: func(p *models.Property) { p.IndexFilterable = &on }},
		{name: "rangeable turned on", prop: number(false), update: func(p *models.Property) { p.IndexRangeFilters = &on }},
		{name: "filterable turned off", prop: text(true, true), update: func(p *models.Property) { p.IndexFilterable = &off }},
	} {
		t.Run("ungoverned "+tc.name, func(t *testing.T) {
			f := newViewFixture(t, "ViewTest", tc.prop)
			f.editTitle(tc.update)
			require.NoError(t, f.shard.refreshView(context.Background()))
			requireLoadMatches(t, f)
		})
	}

	const started, finished, cancelled = distributedtask.TaskStatusStarted, distributedtask.TaskStatusFinished, distributedtask.TaskStatusCancelled
	phases := []struct {
		name               string
		status             distributedtask.TaskStatus
		switched, unitDone bool // unitDone also stands for a completed unit, which has the same flags
	}{
		{"unstarted", started, false, false},
		{"started", started, false, true},
		{"switched", started, true, true},
		{"finished", finished, true, true},
		{"cancelled", cancelled, false, true},
	}
	for _, mt := range []struct {
		mt   ReindexMigrationType
		prop *models.Property
	}{
		{ReindexTypeChangeTokenization, text(true, true)},
		{ReindexTypeChangeTokenizationFilterable, text(true, true)},
		{ReindexTypeChangeTokenizationSearchable, text(false, true)},
		{ReindexTypeRepairFilterable, text(true, true)},
		{ReindexTypeRebuildSearchable, text(true, true)},
		{ReindexTypeChangeAlgorithm, text(true, true)},
		{ReindexTypeEnableFilterable, text(false, true)},
		{ReindexTypeEnableSearchable, text(true, false)},
		{ReindexTypeEnableRangeable, number(false)},
		{ReindexTypeRepairRangeable, number(true)},
	} {
		for _, ph := range phases {
			t.Run(string(mt.mt)+" "+ph.name, func(t *testing.T) {
				f := newViewFixture(t, "ViewTest", mt.prop)
				state := func(status distributedtask.TaskStatus, switched, unitDone bool) distributedtask.ShardTaskState {
					st := viewTaskState("run", 1, mt.mt, status, switched, true)
					st.LocalUnitStarted = unitDone
					return st
				}
				f.refreshTo(state(started, false, false))
				f.refreshTo(state(ph.status, ph.switched, ph.unitDone))
				requireLoadMatches(t, f)
			})
		}
	}
}

// genModel is what a tenant must hold: each object's latest value, and every value ever written.
type genModel struct {
	mu      sync.Mutex
	live    map[strfmt.UUID]string
	written []string
}

func TestReindexViewWrites_Stress(t *testing.T) {
	c := newGenCluster(t, genDefaultOpts(), 1)
	n := c.nodes[0]
	tenants := []string{"t1", "t2", "t3", "t4"}
	c.addTenants(tenants...)
	held := map[string]*genModel{}
	for _, tenant := range tenants {
		held[tenant] = &genModel{live: map[strfmt.UUID]string{}}
	}
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			own := map[string][]strfmt.UUID{}
			for i := 0; ctx.Err() == nil; i++ {
				tenant := tenants[i%len(tenants)]
				if err := genWrite(n, rng, held[tenant], own, tenant, fmt.Sprintf("w%dv%d", w, i)); err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
			}
		}, n.db.logger)
	}
	c.waitFor("every tenant to hold objects", func() bool {
		for _, m := range held {
			m.mu.Lock()
			size := len(m.live)
			m.mu.Unlock()
			if size < 50 {
				return false
			}
		}
		return true
	})
	id, err := c.submit(ReindexTypeChangeTokenization, models.PropertyTokenizationField)
	require.NoError(t, err)
	c.waitGone(id)
	for _, tenant := range tenants {
		c.waitServed(tenant, genProp, 1, indexTypeFilterable, indexTypeSearchable)
	}
	stop()
	wg.Wait()

	for _, tenant := range tenants {
		m := held[tenant]
		live := map[string]bool{}
		for _, v := range m.live {
			live[v] = true
		}
		lost, stray := 0, 0
		for _, v := range m.written {
			got := n.count(tenant, n.filter(genProp, v, schema.DataTypeText, filters.OperatorEqual))
			switch {
			case live[v] && got != 1:
				lost++
			case !live[v] && got != 0:
				stray++
			}
		}
		require.Equal(t, [2]int{0, 0}, [2]int{lost, stray}, "%s: lost and stray of %d values", tenant, len(m.written))
	}
}

func genWrite(n *genNode, rng *rand.Rand, m *genModel, own map[string][]strfmt.UUID, tenant, value string) error {
	s := n.shard(tenant)
	ids := own[tenant]
	op := rng.Intn(3)
	if len(ids) == 0 {
		op = 0
	}
	var id strfmt.UUID
	switch op {
	case 0:
		obj := genObject(n.c.class, tenant, value, 0)
		if err := s.PutObject(context.Background(), obj); err != nil {
			return err
		}
		id, own[tenant] = obj.ID(), append(ids, obj.ID())
	case 1:
		id = ids[rng.Intn(len(ids))]
		obj := genObject(n.c.class, tenant, value, 0)
		obj.Object.ID = id
		if err := s.PutObject(context.Background(), obj); err != nil {
			return err
		}
	default:
		i := rng.Intn(len(ids))
		id = ids[i]
		if err := s.DeleteObject(context.Background(), id, time.Now()); err != nil {
			return err
		}
		own[tenant] = append(ids[:i], ids[i+1:]...)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if op == 2 {
		delete(m.live, id)
		return nil
	}
	m.live[id] = value
	m.written = append(m.written, value)
	return nil
}
