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
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/aggregation"
	"github.com/weaviate/weaviate/entities/filters"
	entinverted "github.com/weaviate/weaviate/entities/inverted"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func propTask(id, prop string, mt ReindexMigrationType, switched bool) distributedtask.ShardTaskState {
	st := viewTaskState(id, 1, mt, distributedtask.TaskStatusStarted, switched, true)
	h := st.Header.(ReindexTaskHeader)
	h.Properties = []string{prop}
	st.Header = h
	return st
}

func (f *viewFixture) putRow(title string, count, score int64) {
	obj := testObject(f.class.Class)
	obj.Object.Properties = map[string]any{"title": title, "count": count, "score": score}
	require.NoError(f.t, f.shard.PutObject(context.Background(), obj))
}

// newSwitchFixture writes two objects before staging and three after, so the builds hold only three.
func newSwitchFixture(t *testing.T) (f *viewFixture, held *shardView) {
	on, off := true, false
	f = newViewFixture(t, "ViewTest",
		&models.Property{Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace},
		&models.Property{Name: "count", DataType: schema.DataTypeInt.PropString(), IndexRangeFilters: &off},
		&models.Property{Name: "score", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &on})
	f.idx.Config.QueryBatchedContainsEnabled = runtime.NewDynamicValue(true)
	tasks := func(switched bool) []distributedtask.ShardTaskState {
		return []distributedtask.ShardTaskState{
			propTask("tok", "title", ReindexTypeChangeTokenization, switched),
			propTask("range", "count", ReindexTypeEnableRangeable, switched),
			propTask("rebuild", "score", ReindexTypeRepairFilterable, switched),
		}
	}
	f.putRow("hello world", 10, 1)
	f.putRow("hello there", 20, 2)
	f.tasks.set(tasks(false)...)
	require.NoError(t, f.shard.refreshView(context.Background()))
	f.putRow("hello world", 30, 3)
	f.putRow("hello world", 40, 4)
	f.putRow("other", 50, 5)
	// the sort planner counts objects on disk only
	require.NoError(t, f.shard.store.Bucket(helpers.ObjectsBucketLSM).FlushAndSwitch())

	held = f.shard.acquireView()
	t.Cleanup(held.release)
	f.tasks.set(tasks(true)...)
	return f, held
}

func textFilter(op filters.Operator, value any, prop string, dt schema.DataType) *filters.LocalFilter {
	return &filters.LocalFilter{Root: &filters.Clause{
		Operator: op, On: &filters.Path{Class: "ViewTest", Property: schema.PropertyName(prop)},
		Value: &filters.Value{Value: value, Type: dt},
	}}
}

func viewCount(s *Shard, filter *filters.LocalFilter) string {
	v := s.acquireView()
	defer v.release()
	list, err := s.buildAllowList(context.Background(), v, filter, additional.Properties{})
	if err != nil {
		return "error: " + err.Error()
	}
	defer list.Close()
	return fmt.Sprint(list.Len())
}

// Before v1.35.20 a property could be named like another property's index folder.
func TestReindexShardViewLegacySuffixNames(t *testing.T) {
	off := false
	text := func(name string) *models.Property {
		return &models.Property{Name: name, DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace}
	}
	number := func(name string) *models.Property {
		return &models.Property{Name: name, DataType: schema.DataTypeInt.PropString(), IndexRangeFilters: &off}
	}
	noSearchable := text("cat")
	noSearchable.IndexSearchable = &off
	tests := []struct {
		name       string
		off, owner *models.Property
		tasks      []distributedtask.ShardTaskState
		shared     string
	}{
		{name: "searchable off", off: noSearchable, owner: text("cat_searchable"), shared: "property_cat_searchable"},
		{name: "an int has no searchable index", off: number("x"), owner: text("x_searchable"), shared: "property_x_searchable"},
		{name: "rangeable off", off: number("y"), owner: text("y_rangeable"), shared: "property_y_rangeable"},
		{
			name: "rangeable off, both properties under a run", off: number("y"), owner: text("y_rangeable"),
			tasks: []distributedtask.ShardTaskState{
				propTask("range", "y", ReindexTypeEnableRangeable, false),
				propTask("repair", "y_rangeable", ReindexTypeRepairFilterable, false),
			},
			shared: "property_y_rangeable",
		},
		{name: "no shared name", off: number("z"), owner: text("w"), shared: "property_w"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newViewFixture(t, "ViewTest", tc.off, tc.owner)
			f.refreshTo(tc.tasks...)
			stored, offValue, offType := any(int64(1)), any(1), schema.DataTypeInt
			if tc.off.DataType[0] == schema.DataTypeText.String() {
				stored, offValue, offType = "hello", "hello", schema.DataTypeText
			}
			for range 5 {
				obj := testObject(f.class.Class)
				obj.Object.Properties = map[string]any{tc.off.Name: stored, tc.owner.Name: "hello"}
				require.NoError(t, f.shard.PutObject(context.Background(), obj))
			}
			reads := func(msg string) {
				require.Equal(t, "5", viewCount(f.shard, textFilter(filters.OperatorEqual, "hello", tc.owner.Name, schema.DataTypeText)), msg)
				require.Equal(t, "5", viewCount(f.shard, textFilter(filters.OperatorEqual, offValue, tc.off.Name, offType)), msg)
			}
			reads("before a reload")
			f.reload()
			require.NoError(t, f.shard.refreshView(context.Background()))
			reads("after a reload and a refresh")
			require.DirExists(t, filepath.Join(f.shard.pathLSM(), tc.shared))
		})
	}
}

func TestReindexViewReads(t *testing.T) {
	ctx := context.Background()
	matches := func(filter *filters.LocalFilter) func(s *Shard, v *shardView) string {
		return func(s *Shard, v *shardView) string {
			list, err := s.buildAllowList(ctx, v, filter, additional.Properties{})
			if err != nil {
				return "error: " + err.Error()
			}
			defer list.Close()
			return fmt.Sprint(list.Len())
		}
	}
	tests := []struct {
		name     string
		query    func(s *Shard, v *shardView) string
		old, new string
	}{
		{
			name:  "ContainsAny with 3 values",
			query: matches(textFilter(filters.ContainsAny, []string{"hello world", "nope", "zilch"}, "title", schema.DataTypeText)),
			old:   "3", new: "2",
		},
		{
			name:  "Equal on a property with both indexes",
			query: matches(textFilter(filters.OperatorEqual, "hello world", "title", schema.DataTypeText)),
			old:   "3", new: "2",
		},
		{
			name:  "Like on a property with both indexes",
			query: matches(textFilter(filters.OperatorLike, "hello w*", "title", schema.DataTypeText)),
			old:   "3", new: "2",
		},
		{
			name:  "GreaterThan across an enable-rangeable switch",
			query: matches(textFilter(filters.OperatorGreaterThan, 15, "count", schema.DataTypeInt)),
			old:   "4", new: "3",
		},
		{
			name: "sort on the property",
			query: func(s *Shard, v *shardView) string {
				qctx := helpers.InitSlowQueryDetails(ctx)
				// limit 1 makes the planner pick the filterable index.
				ids, err := s.sortedObjectList(qctx, v, 1, []filters.Sort{{Path: []string{"score"}, Order: "asc"}}, "ViewTest")
				if err != nil {
					return "error: " + err.Error()
				}
				if notes := fmt.Sprint(helpers.ExtractSlowQueryDetails(qctx)["sort_query_planner"]); strings.Contains(notes, "falling back") {
					return "the planner fell back: " + notes
				}
				return fmt.Sprint(ids)
			},
			old: "[0]", new: "[2]",
		},
		{
			name: "unfiltered aggregation of an int property",
			query: func(s *Shard, v *shardView) string {
				res, err := s.aggregate(ctx, v, aggregation.Params{ClassName: "ViewTest", Properties: []aggregation.ParamProperty{{
					Name: "score", Aggregators: []aggregation.Aggregator{aggregation.SumAggregator},
				}}}, nil)
				if err != nil {
					return "error: " + err.Error()
				}
				return fmt.Sprint(res.Groups[0].Properties["score"].NumericalAggregations["sum"])
			},
			old: "15", new: "12",
		},
		{
			name: "BM25",
			query: func(s *Shard, v *shardView) string {
				objs, _, err := inverted.NewBM25Searcher(s.index.GetInvertedIndexConfig().BM25, v, s.index.getSchema.ReadOnlyClass,
					s.index.classSearcher, s.index.getStopwordProvider(), s.GetPropertyLengthTracker(), s.index.logger,
					s.versioner.Version()).
					BM25F(ctx, nil, "ViewTest", 10, searchparams.KeywordRanking{Query: "hello world", Properties: []string{"title"}},
						additional.Properties{})
				if err != nil {
					return "error: " + err.Error()
				}
				return fmt.Sprint(len(objs))
			},
			old: "4", new: "2",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f, held := newSwitchFixture(t)
			published := make(chan error, 1)
			go func() { published <- f.shard.refreshView(ctx) }()
			require.Equal(t, tc.old, tc.query(f.shard, held), "a query holding the old view")
			require.NoError(t, <-published)
			require.Equal(t, tc.old, tc.query(f.shard, held), "the old view after the switch published")

			fresh := f.shard.acquireView()
			defer fresh.release()
			require.Equal(t, tc.new, tc.query(f.shard, fresh), "a query on the new view")
		})
	}
}

func TestReindexViewReadsFlagsFromView(t *testing.T) {
	filter := func(s *Shard) string {
		return viewCount(s, textFilter(filters.OperatorEqual, "hello", "title", schema.DataTypeText))
	}
	bm25 := func(s *Shard) string {
		objs, _, err := s.ObjectSearch(context.Background(), 10, nil,
			&searchparams.KeywordRanking{Type: "bm25", Query: "hello", Properties: []string{"title"}}, nil, nil,
			additional.Properties{}, nil)
		if err != nil {
			return "error: " + err.Error()
		}
		return fmt.Sprint(len(objs))
	}
	on, off := true, false
	for _, tc := range []struct {
		mt      ReindexMigrationType
		enable  func(p *models.Property)
		query   func(s *Shard) string
		missing error
	}{
		{
			ReindexTypeEnableFilterable, func(p *models.Property) { p.IndexFilterable = &on }, filter,
			entinverted.NewMissingFilterableIndexError("title"),
		},
		{
			ReindexTypeEnableSearchable, func(p *models.Property) { p.IndexSearchable = &on }, bm25,
			entinverted.NewMissingSearchableIndexError("title"),
		},
	} {
		t.Run(string(tc.mt), func(t *testing.T) {
			f := newViewFixture(t, "ViewTest", &models.Property{
				Name: "title", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace,
				IndexFilterable: &off, IndexSearchable: &off,
			})
			f.refreshTo(viewTaskState("en", 1, tc.mt, distributedtask.TaskStatusStarted, false, true))
			for range 3 {
				f.putTitle(testObject(f.class.Class), "hello")
			}
			// The flip lands before this shard's view has seen the switch.
			types, _ := ReindexIndexTypes(tc.mt)
			f.editTitle(tc.enable)
			f.setLive(map[string]uint64{types[0]: 1})
			require.Contains(t, tc.query(f.shard), tc.missing.Error())

			f.refreshTo()
			require.Equal(t, "3", tc.query(f.shard))
		})
	}
}
