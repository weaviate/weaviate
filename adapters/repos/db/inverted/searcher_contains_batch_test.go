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

package inverted

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"

	entsInverted "github.com/weaviate/weaviate/entities/inverted"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted/stopwords"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/bloomhash"
	"github.com/weaviate/weaviate/adapters/repos/db/roaringset"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/tokenizer"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

const containsBatchTestClass = "ContainsBatchGateTest"

// containsBatchGateFixture wires one Searcher/Store against a class carrying
// one property per gate branch under test, each with a matching (or
// deliberately mismatching) LSM bucket.
type containsBatchGateFixture struct {
	searcher *Searcher
	class    *models.Class
	fallback bool // read by the Searcher's isFallbackToSearchable closure
}

func newContainsBatchGateFixture(t testing.TB) *containsBatchGateFixture {
	t.Helper()
	dir := t.TempDir()
	logger := logrus.New()

	store, err := lsmkv.New(dir, dir, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop(),
		cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Shutdown(context.Background())) })

	vTrue, vFalse := true, false
	class := &models.Class{
		Class: containsBatchTestClass,
		// the length guards in readFromBucket and the classifier both read it
		InvertedIndexConfig: &models.InvertedIndexConfig{IndexPropertyLength: true},
		Properties: []*models.Property{
			{Name: "prop-uuid", DataType: schema.DataTypeUUID.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-text-field", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationField, IndexFilterable: &vTrue},
			{Name: "prop-int", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-number", DataType: schema.DataTypeNumber.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-bool", DataType: schema.DataTypeBoolean.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-date", DataType: schema.DataTypeDate.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-text-word", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord, IndexFilterable: &vTrue},
			{Name: "prop-text-whitespace", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWhitespace, IndexFilterable: &vTrue},
			{Name: "prop-fallback", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationField, IndexFilterable: &vTrue, IndexSearchable: &vTrue},
			{Name: "prop-not-filterable", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &vFalse, IndexSearchable: &vTrue},
			{Name: "prop-nonroaringset", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-no-bucket", DataType: schema.DataTypeInt.PropString(), IndexFilterable: &vTrue},
			// a name only a restore or startup load can introduce, since class
			// creation rejects the reserved suffix
			{Name: "prop-restored" + filters.InternalPropertyLength, DataType: schema.DataTypeInt.PropString(), IndexFilterable: &vTrue},
			{Name: "prop-ref", DataType: []string{"SomeOtherClass"}},
			{Name: "prop-geo", DataType: schema.DataTypeGeoCoordinates.PropString()},
			{Name: "prop-nested", DataType: schema.DataTypeObject.PropString()},
		},
	}

	ctx := context.Background()
	roaringProps := []string{
		"prop-uuid", "prop-text-field", "prop-int", "prop-number", "prop-bool",
		"prop-date", "prop-text-word", "prop-text-whitespace", "prop-fallback",
		"prop-not-filterable", "prop-code",
		// a bucket of its own, so the suffix guard is what declines it rather
		// than the bucket probe one check later
		"prop-restored" + filters.InternalPropertyLength,
	}
	for _, propName := range roaringProps {
		require.NoError(t, store.CreateOrLoadBucket(ctx, helpers.BucketFromPropNameLSM(propName),
			lsmkv.WithStrategy(lsmkv.StrategyRoaringSet),
			lsmkv.WithBitmapBufPool(roaringset.NewBitmapBufPoolNoop())))
	}
	// deliberately not roaringset: simulates a filterable index backed by a
	// different (e.g. not-yet-migrated) bucket strategy
	require.NoError(t, store.CreateOrLoadBucket(ctx, helpers.BucketFromPropNameLSM("prop-nonroaringset"),
		lsmkv.WithStrategy(lsmkv.StrategyMapCollection)))
	// "prop-no-bucket" deliberately has no backing bucket at all

	f := &containsBatchGateFixture{class: class}
	f.searcher = &Searcher{
		store:  store,
		logger: logger,
		// production's Searcher always has one — NewSearcher dereferences it at
		// construction — so a fixture without one is a shape only a test can make
		bitmapFactory: roaringset.NewBitmapFactory(
			roaringset.NewBitmapBufPoolNoop(), func() uint64 { return 300_000 }),
		getClass:               func(name string) *models.Class { return f.class },
		isFallbackToSearchable: func() bool { return f.fallback },
		stopwordProvider:       stopwords.NewProvider(fakeStopwordDetector{}, nil),
	}
	return f
}

func containsPath(propName string) *filters.Path {
	return &filters.Path{Property: schema.PropertyName(propName)}
}

func containsValue(propType schema.DataType, value interface{}) *filters.Value {
	return &filters.Value{Type: propType, Value: value}
}

func TestExtractContainsBatch_EligibleFamilies(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	ctx := context.Background()

	uuidValues := []string{
		"11111111-1111-1111-1111-111111111111",
		"22222222-2222-2222-2222-222222222222",
		"33333333-3333-3333-3333-333333333333",
	}
	uuidKey := func(t *testing.T, i int) []byte {
		want, err := s.extractUUIDValue(uuidValues[i])
		require.NoError(t, err)
		return want
	}
	textValues := []string{"alpha", "beta", "gamma"}
	textKey := func(t *testing.T, i int) []byte {
		prepared := tokenizer.NewPreparedAnalyzer(nil)
		result := tokenizer.Analyze(textValues[i], models.PropertyTokenizationField, f.class.Class, prepared, nil)
		return []byte(result.Query[0])
	}
	intValues := []int{1, 2, 3}
	intKey := func(t *testing.T, i int) []byte {
		want, err := s.extractIntValue(intValues[i])
		require.NoError(t, err)
		return want
	}
	numberValues := []float64{1.5, 2.5, 3.5}
	numberKey := func(t *testing.T, i int) []byte {
		want, err := s.extractNumberValue(numberValues[i])
		require.NoError(t, err)
		return want
	}
	boolValues := []bool{true, false}
	boolKey := func(t *testing.T, i int) []byte {
		want, err := s.extractBoolValue(boolValues[i])
		require.NoError(t, err)
		return want
	}
	// Value lists that repeat, so wantKey is asked for every value the filter
	// named and the expectation has to be compacted like the builders do.
	boolDupValues := []bool{true, false, true, false}
	boolDupKey := func(t *testing.T, i int) []byte {
		want, err := s.extractBoolValue(boolDupValues[i])
		require.NoError(t, err)
		return want
	}
	intDupValues := []int{2, 2, 2}
	intDupKey := func(t *testing.T, i int) []byte {
		want, err := s.extractIntValue(intDupValues[i])
		require.NoError(t, err)
		return want
	}
	dateValues := []string{"2021-01-01T00:00:00Z", "2022-02-02T00:00:00Z", "2023-03-03T00:00:00Z"}
	dateKey := func(t *testing.T, i int) []byte {
		want, err := s.extractDateValue(dateValues[i])
		require.NoError(t, err)
		return want
	}

	tests := []struct {
		name     string
		prop     string
		propType schema.DataType
		operator filters.Operator
		// value is what the filter layer hands over: typed slices from
		// internal callers, []interface{} from the GraphQL/gRPC layer
		value interface{}
		// numKeys is how many values wantKey can be asked for; the distinct
		// count is derived from the keys it returns, since the builders drop
		// duplicates.
		numKeys int
		wantKey func(t *testing.T, i int) []byte
	}{
		{"uuid", "prop-uuid", schema.DataTypeText, filters.ContainsAny, uuidValues, 3, uuidKey},
		{"uuid []interface{}", "prop-uuid", schema.DataTypeText, filters.ContainsAny, []interface{}{uuidValues[0], uuidValues[1], uuidValues[2]}, 3, uuidKey},
		{"text FIELD", "prop-text-field", schema.DataTypeText, filters.ContainsAll, textValues, 3, textKey},
		{"text FIELD []interface{}", "prop-text-field", schema.DataTypeText, filters.ContainsAll, []interface{}{"alpha", "beta", "gamma"}, 3, textKey},
		{"int", "prop-int", schema.DataTypeInt, filters.ContainsAny, intValues, 3, intKey},
		// the fixture indexes lengths, so the suffix guard lets this name batch
		{"int, name carries the length suffix", "prop-restored" + filters.InternalPropertyLength, schema.DataTypeInt, filters.ContainsAny, intValues, 3, intKey},
		{"int ContainsNone", "prop-int", schema.DataTypeInt, filters.ContainsNone, intValues, 3, intKey},
		{"text FIELD ContainsNone", "prop-text-field", schema.DataTypeText, filters.ContainsNone, textValues, 3, textKey},
		// the API layers unmarshal numeric values as float64
		{"int []interface{}", "prop-int", schema.DataTypeInt, filters.ContainsAny, []interface{}{float64(1), float64(2), float64(3)}, 3, intKey},
		{"number", "prop-number", schema.DataTypeNumber, filters.ContainsAny, numberValues, 3, numberKey},
		{"number []interface{}", "prop-number", schema.DataTypeNumber, filters.ContainsAny, []interface{}{1.5, 2.5, 3.5}, 3, numberKey},
		{"bool", "prop-bool", schema.DataTypeBoolean, filters.ContainsAny, boolValues, 2, boolKey},
		{"bool []interface{}", "prop-bool", schema.DataTypeBoolean, filters.ContainsAny, []interface{}{true, false}, 2, boolKey},
		{"date", "prop-date", schema.DataTypeDate, filters.ContainsAny, dateValues, 3, dateKey},
		{"date []interface{}", "prop-date", schema.DataTypeDate, filters.ContainsAny, []interface{}{dateValues[0], dateValues[1], dateValues[2]}, 3, dateKey},
		// Four values, two distinct keys. Every other row has one key per
		// value, so without this the gate's >= 2 values and the leaf's >= 1 key
		// are never seen to disagree.
		{"bool, values repeated", "prop-bool", schema.DataTypeBoolean, filters.ContainsAny, boolDupValues, len(boolDupValues), boolDupKey},
		{"int, values repeated", "prop-int", schema.DataTypeInt, filters.ContainsAny, intDupValues, len(intDupValues), intDupKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := helpers.InitSlowQueryDetails(ctx)
			value := containsValue(tt.propType, tt.value)
			(&filters.LocalFilter{Root: &filters.Clause{Value: value}}).ShareContainsHashes()
			pv, err := s.extractContains(ctx, containsPath(tt.prop), value, tt.operator, f.class)
			require.NoError(t, err)
			require.NotNil(t, pv)
			require.Nil(t, pv.children, "eligible shape must resolve batched, not desugared")
			require.Empty(t, extractContainsDesugaredReason(t, ctx),
				"an eligible shape must not annotate a desugar reason")
			require.Equal(t, tt.operator, pv.operator)
			require.Equal(t, tt.prop, pv.prop)
			require.True(t, pv.hasFilterableIndex)
			// The keys come back ascending, not in the order the filter listed
			// them, and duplicates are gone — so the expectation is built from
			// every value and then ordered and compacted the same way. The bool
			// rows are where the two orders differ.
			want := make([][]byte, tt.numKeys)
			for i := range want {
				want[i] = tt.wantKey(t, i)
			}
			slices.SortFunc(want, bytes.Compare)
			want = slices.CompactFunc(want, bytes.Equal)
			require.Equal(t, len(want), pv.containsKeys.Len(),
				"one key per distinct value")
			require.Equal(t, want, collectKeys(pv.containsKeys))
			wantHashes := tt.operator != filters.ContainsAll
			for i := range want {
				h, ok := pv.containsKeys.HashAt(i)
				require.Equalf(t, wantHashes, ok, "key %d's hash presence", i)
				if wantHashes {
					require.Equalf(t, bloomhash.Sum(want[i]), h, "key %d's hash", i)
				}
			}
		})
	}
}

// A value no fan-out marked has to come back without hashes, whatever its operator.
func TestExtractContainsBatch_UnsharedValueGetsNoHashes(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	for _, operator := range []filters.Operator{filters.ContainsAny, filters.ContainsNone, filters.ContainsAll} {
		t.Run(operator.Name(), func(t *testing.T) {
			pv, err := f.searcher.extractContains(context.Background(), containsPath("prop-int"),
				containsValue(schema.DataTypeInt, []interface{}{float64(1), float64(2)}), operator, f.class)
			require.NoError(t, err)
			require.Equal(t, 2, pv.containsKeys.Len())
			_, ok := pv.containsKeys.HashAt(0)
			require.False(t, ok, "only a marked value may carry hashes")
		})
	}
}

// A shared table must stay within 64 MiB of 32-byte hashes, however many values a filter lists.
func TestSharesContainsHashes(t *testing.T) {
	const maxKeys = 2_097_152
	tests := []struct {
		operator filters.Operator
		numKeys  int
		want     bool
	}{
		{filters.ContainsAny, 2, true},
		{filters.ContainsAny, maxKeys, true},
		{filters.ContainsAny, maxKeys + 1, false},
		{filters.ContainsNone, maxKeys, true},
		{filters.ContainsNone, maxKeys + 1, false},
		{filters.ContainsAll, 2, false},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/%d", tt.operator.Name(), tt.numKeys), func(t *testing.T) {
			require.Equal(t, tt.want, sharesContainsHashes(tt.operator, tt.numKeys))
		})
	}
}

func TestExtractContainsBatch_Ineligible(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	ctx := context.Background()

	// Every row must NOT resolve through the batched path and must surface
	// its decline reason in the slow-query details. Rows with wantErr expect
	// the desugared continuation to fail on its own terms (which also proves
	// the gate declined: a wrongly-accepted shape would have succeeded with
	// containsKeys instead of erroring); the annotation is written before
	// the failure, so the reason is asserted on those rows too.
	tests := []struct {
		name       string
		path       *filters.Path
		propType   schema.DataType
		value      interface{}
		operator   filters.Operator
		setup      func(t *testing.T)
		wantErr    bool
		wantReason string
	}{
		{
			name:     "nested path",
			path:     &filters.Path{Property: "addresses", Child: &filters.Path{Property: "city"}},
			propType: schema.DataTypeText, value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true, // fixture class has no "addresses" property
			wantReason: containsDeclineMultiSegmentPath,
		},
		{
			name: "internal prop",
			path: containsPath(filters.InternalPropID), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantReason: containsDeclineInternalProperty,
		},
		{
			name: "property length meta-filter, suffix spelling",
			path: containsPath("prop-int" + filters.InternalPropertyLength), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantErr: true, // the per-value path finds no property by this name
			// the suffix spelling is not a schema property name, so the
			// classifier declines it one check later than len()
			wantReason: containsDeclinePropertyNotFound,
		},
		{
			name: "property length meta-filter, len() spelling",
			path: containsPath("len(prop-int)"), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantReason: containsDeclineLengthFilter,
		},
		{
			name: "property whose name carries the length suffix",
			path: containsPath("prop-restored" + filters.InternalPropertyLength), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			setup: func(t *testing.T) {
				f.class.InvertedIndexConfig.IndexPropertyLength = false
				t.Cleanup(func() { f.class.InvertedIndexConfig.IndexPropertyLength = true })
			},
			wantReason: containsDeclineLengthNotIndexed,
		},
		{
			name: "property not found",
			path: containsPath("prop-does-not-exist"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true,
			wantReason: containsDeclinePropertyNotFound,
		},
		{
			name: "nested object property",
			path: containsPath("prop-nested"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true, // nested filtering preview gate is off in tests
			wantReason: ContainsDeclineNestedObjectProperty,
		},
		{
			name: "ref prop",
			path: containsPath("prop-ref"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true, // desugared leaf rejects text values on a reference
			wantReason: ContainsDeclineReferenceProperty,
		},
		{
			name: "geo prop",
			path: containsPath("prop-geo"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true, // desugared leaf rejects text values on a geo prop
			wantReason: ContainsDeclineGeoProperty,
		},
		{
			name: "non-FIELD tokenization WORD",
			path: containsPath("prop-text-word"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantReason: ContainsDeclineTokenizationNotField,
		},
		{
			name: "non-FIELD tokenization WHITESPACE",
			path: containsPath("prop-text-whitespace"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantReason: ContainsDeclineTokenizationNotField,
		},
		{
			name: "fallback to searchable",
			path: containsPath("prop-fallback"), propType: schema.DataTypeText,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			setup: func(t *testing.T) {
				f.fallback = true
				t.Cleanup(func() { f.fallback = false })
			},
			wantReason: containsDeclineFallbackToSearchable,
		},
		{
			name: "IndexFilterable false",
			path: containsPath("prop-not-filterable"), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantErr:    true, // int props have no searchable fallback; the leaf demands the filterable index
			wantReason: ContainsDeclineNoFilterableIndex,
		},
		{
			name: "bucket strategy not roaringset",
			path: containsPath("prop-nonroaringset"), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantReason: containsDeclineNoRoaringSetBucket,
		},
		{
			name: "bucket not created",
			path: containsPath("prop-no-bucket"), propType: schema.DataTypeInt,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantReason: containsDeclineNoRoaringSetBucket,
		},
		{
			name: "N=0 values",
			path: containsPath("prop-int"), propType: schema.DataTypeInt,
			value: []int{}, operator: filters.ContainsAny,
			wantErr:    true, // the desugared path rejects an empty value set
			wantReason: containsDeclineFewerThanTwoValues,
		},
		{
			name: "N=1 value",
			path: containsPath("prop-int"), propType: schema.DataTypeInt,
			value: []int{1}, operator: filters.ContainsAny,
			wantReason: containsDeclineFewerThanTwoValues,
		},
		// array value types must decline: the desugared per-value leaf
		// extractors error on them, so accepting them in the gate would
		// succeed where the fallback path errors
		{
			name: "array value type text",
			path: containsPath("prop-text-field"), propType: schema.DataTypeTextArray,
			value: []string{"a", "b"}, operator: filters.ContainsAny,
			wantErr:    true,
			wantReason: containsDeclineValueTypeMismatch,
		},
		{
			name: "array value type int",
			path: containsPath("prop-int"), propType: schema.DataTypeIntArray,
			value: []int{1, 2}, operator: filters.ContainsAny,
			wantErr:    true,
			wantReason: containsDeclineValueTypeMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setup != nil {
				tt.setup(t)
			}
			ctx := helpers.InitSlowQueryDetails(ctx)
			pv, err := s.extractContains(ctx, tt.path,
				containsValue(tt.propType, tt.value), tt.operator, f.class)
			require.Equal(t, tt.wantReason, extractContainsDesugaredReason(t, ctx),
				"decline reason must be surfaced in the slow-query details")
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, pv)
			require.Zero(t, pv.containsKeys.Len(), "shape must not resolve through the batched path")
		})
	}
}

// TestExtractContainsBatch_IneligibleWithTheGateOff pins a shape that declines on its own still reporting not-enabled while QUERY_BATCHED_CONTAINS_ENABLED is off.
func TestExtractContainsBatch_IneligibleWithTheGateOff(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	s.batchedContainsEnabled = runtime.NewDynamicValue(false)

	// the switch is read before any shape check, so a ref prop, which fails on its own, still reports not-enabled;
	// the eligible shape is TestExtractContainsBatch_DefaultOnGate's
	ctx := helpers.InitSlowQueryDetails(context.Background())
	_, err := s.extractContains(ctx, containsPath("prop-ref"),
		containsValue(schema.DataTypeText, []string{"a", "b"}), filters.ContainsAny, f.class)
	require.Equal(t, containsDeclineNotEnabled, extractContainsDesugaredReason(t, ctx))
	require.Error(t, err)
}

// extractContainsDesugaredReason returns the reason of the single
// "contains_desugared" slow-query annotation in ctx, or "" if none was
// written.
func extractContainsDesugaredReason(t *testing.T, ctx context.Context) string {
	t.Helper()
	details := helpers.ExtractSlowQueryDetails(ctx)
	entry, ok := details["contains_desugared"]
	if !ok {
		return ""
	}
	entries, ok := entry.([]map[string]any)
	require.True(t, ok, "contains_desugared must hold []map[string]any, got %T", entry)
	require.Len(t, entries, 1)
	require.Equal(t, 1, entries[0]["count"])
	reason, ok := entries[0]["reason"].(string)
	require.True(t, ok)
	return reason
}

// Clauses sharing a property, operator and reason merge into one entry, and any difference keeps its own.
func TestDesugaredContains_SlowLogMergesEntries(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	ctx := helpers.InitSlowQueryDetails(context.Background())
	extract := func(prop string, dataType schema.DataType, value any, operator filters.Operator) {
		_, err := f.searcher.extractContains(ctx, containsPath(prop),
			containsValue(dataType, value), operator, f.class)
		require.NoError(t, err)
	}
	extract("prop-text-word", schema.DataTypeText, []string{"a", "b", "c"}, filters.ContainsAny)
	extract("prop-text-whitespace", schema.DataTypeText, []string{"a", "b"}, filters.ContainsAny)
	extract("prop-text-word", schema.DataTypeText, []string{"a", "b"}, filters.ContainsAll)
	extract("prop-int", schema.DataTypeInt, []int{1}, filters.ContainsAny)
	for range 50 {
		extract("prop-text-word", schema.DataTypeText, []string{"a", "b"}, filters.ContainsAny)
	}

	summary := helpers.ExtractSlowQueryDetails(ctx)["contains_desugared"]
	got, err := json.Marshal(summary)
	require.NoError(t, err)
	require.Equal(t, summary, helpers.ExtractSlowQueryDetails(ctx)["contains_desugared"],
		"a query that logs and reports a profile extracts twice")
	require.JSONEq(t, `[
		{"prop": "prop-text-word", "operator": "ContainsAny", "reason": "tokenization-not-field", "num_values": 103, "count": 51},
		{"prop": "prop-text-whitespace", "operator": "ContainsAny", "reason": "tokenization-not-field", "num_values": 2, "count": 1},
		{"prop": "prop-text-word", "operator": "ContainsAll", "reason": "tokenization-not-field", "num_values": 2, "count": 1},
		{"prop": "prop-int", "operator": "ContainsAny", "reason": "fewer-than-two-values", "num_values": 1, "count": 1}
	]`, string(got))
	require.Contains(t, fmt.Sprint(summary), "prop:prop-text-whitespace",
		"logrus's text formatter prints this value with fmt.Sprint and must keep the field names")

	require.Len(t, reduceContainsDesugared([]containsDesugaredEntry{
		{prop: "p", operator: "ContainsAny", reason: containsDeclineNotEnabled},
		{prop: "p", operator: "ContainsAny", reason: containsDeclineFewerThanTwoValues},
	}), 2, "every distinct reason must stay visible")
}

func docBitmapSlowLogEntries(ctx context.Context) ([]map[string]any, bool) {
	summary, ok := helpers.ExtractSlowQueryDetails(ctx)[docBitmapSlowLogKey].(helpers.SlowestEntries)
	return summary.Slowest, ok
}

func TestExtractContainsBatch_EncodingErrorIsEligibleButFails(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	ctx := context.Background()

	values := []string{
		"11111111-1111-1111-1111-111111111111",
		"not-a-valid-uuid",
	}
	pv, err := s.extractContains(ctx, containsPath("prop-uuid"),
		containsValue(schema.DataTypeText, values), filters.ContainsAny, f.class)
	require.Error(t, err)
	require.ErrorContains(t, err, "parse uuid filter value",
		"the matched shape must fail in the gate, not fall through to desugar")
	require.Nil(t, pv)
}

// TestExtractContains_FallsThroughToPerValuePath proves that once the gate
// declines a shape, extractContains's existing per-value dispatch still
// runs unchanged, producing children (not containsKeys).
func TestExtractContains_FallsThroughToPerValuePath(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	ctx := context.Background()

	path := &filters.Path{Property: "prop-text-word"}
	pv, err := s.extractContains(ctx, path, containsValue(schema.DataTypeText, []string{"hello world", "goodbye"}),
		filters.ContainsAny, f.class)
	require.NoError(t, err)
	require.Zero(t, pv.containsKeys.Len())
	require.NotEmpty(t, pv.children)
}

// TestExtractContains_UsesBatchedPathWhenEligible proves the interception at
// the top of extractContains actually wires extractContainsBatch's result
// through, rather than always falling back to the desugared body.
func TestExtractContains_UsesBatchedPathWhenEligible(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher
	ctx := context.Background()

	pv, err := s.extractContains(ctx, containsPath("prop-int"),
		containsValue(schema.DataTypeInt, []int{1, 2, 3}), filters.ContainsAny, f.class)
	require.NoError(t, err)
	require.NotNil(t, pv)
	require.Nil(t, pv.children)
	require.Equal(t, 3, pv.containsKeys.Len())
}

// Shards searching with one filter value at once must all reuse one key build.
func TestExtractContains_SharesKeysAcrossShards(t *testing.T) {
	const numShards = 4
	value := containsValue(schema.DataTypeInt, []interface{}{float64(3), float64(1), float64(2)})
	pvs := make([]*propValuePair, numShards)
	errs := make([]error, numShards)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range numShards {
		f := newContainsBatchGateFixture(t)
		wg.Go(func() {
			<-start
			pvs[i], errs[i] = f.searcher.extractContains(context.Background(), containsPath("prop-int"),
				value, filters.ContainsAny, f.class)
		})
	}
	close(start)
	wg.Wait()

	for i, pv := range pvs {
		require.NoError(t, errs[i])
		require.Equal(t, 3, pv.containsKeys.Len())
		require.Same(t, &pvs[0].containsKeys.At(0)[0], &pv.containsKeys.At(0)[0],
			"shard %d must reuse the first shard's keys", i)
	}
}

// One filter value reaching classes that encode prop-code differently must not
// hand one class's cached keys or error to another.
func TestExtractContains_ValueSharedAcrossClasses(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	ctx := context.Background()
	vTrue := true
	codeClass := func(name string, dataType schema.DataType, analyzer *models.TextAnalyzerConfig) *models.Class {
		prop := &models.Property{
			Name: "prop-code", DataType: dataType.PropString(),
			IndexFilterable: &vTrue, TextAnalyzer: analyzer,
		}
		if dataType == schema.DataTypeText {
			prop.Tokenization = models.PropertyTokenizationField
		}
		return &models.Class{Class: name, Properties: []*models.Property{prop}}
	}
	uuidClass := codeClass("CodeUUID", schema.DataTypeUUID, nil)
	otherUUIDClass := codeClass("CodeUUIDOther", schema.DataTypeUUID, nil)
	// Text classes share a name unless the name is what the row varies.
	textClass := codeClass("CodeText", schema.DataTypeText, nil)
	otherTextClass := codeClass("CodeTextOther", schema.DataTypeText, nil)
	emptyAnalyzerClass := codeClass("CodeText", schema.DataTypeText, &models.TextAnalyzerConfig{})
	foldClass := codeClass("CodeText", schema.DataTypeText, &models.TextAnalyzerConfig{ASCIIFold: true})
	foldCopyClass := codeClass("CodeText", schema.DataTypeText, &models.TextAnalyzerConfig{ASCIIFold: true})
	ignoreClass := codeClass("CodeText", schema.DataTypeText,
		&models.TextAnalyzerConfig{ASCIIFold: true, ASCIIFoldIgnore: []string{"é"}})

	uuids := []string{"11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"}
	accented := []string{"école", "café"}
	resolve := func(t *testing.T, value *filters.Value, operator filters.Operator, class *models.Class) (entsInverted.SortedKeys, error) {
		pv, err := f.searcher.extractContains(ctx, containsPath("prop-code"), value, operator, class)
		if err != nil {
			return entsInverted.SortedKeys{}, err
		}
		require.Nil(t, pv.children, "must resolve batched")
		return pv.containsKeys, nil
	}
	sharedValue := func(values []string) *filters.Value {
		value := containsValue(schema.DataTypeText, values)
		(&filters.LocalFilter{Root: &filters.Clause{Value: value}}).ShareContainsHashes()
		return value
	}

	type step struct {
		class   *models.Class
		wantErr bool
		// wantKeys, when set, are the step's keys in ascending order.
		wantKeys []string
	}
	folded := []string{"cafe", "ecole"}
	unfolded := []string{"café", "école"}
	tests := []struct {
		name          string
		values        []string
		first, second step
		// wantSameBuild means the second class reuses the first class's build.
		wantSameBuild bool
	}{
		{name: "uuid then text", values: uuids, first: step{class: uuidClass}, second: step{class: textClass}},
		{name: "text then uuid", values: uuids, first: step{class: textClass}, second: step{class: uuidClass}},
		{name: "uuid build errors, text resolves", values: accented, first: step{class: uuidClass, wantErr: true}, second: step{class: textClass}},
		{name: "text resolves, uuid build errors", values: accented, first: step{class: textClass}, second: step{class: uuidClass, wantErr: true}},
		{
			name: "asciiFold off then on", values: accented,
			first:  step{class: textClass, wantKeys: unfolded},
			second: step{class: foldClass, wantKeys: folded},
		},
		{
			name: "asciiFold on then off", values: accented,
			first:  step{class: foldClass, wantKeys: folded},
			second: step{class: textClass, wantKeys: unfolded},
		},
		{
			name: "asciiFold ignore lists differ", values: accented,
			first:  step{class: foldClass, wantKeys: folded},
			second: step{class: ignoreClass, wantKeys: unfolded},
		},
		{name: "uuid on two classes", values: uuids, first: step{class: uuidClass}, second: step{class: otherUUIDClass}, wantSameBuild: true},
		{name: "text keys by class name", values: accented, first: step{class: textClass}, second: step{class: otherTextClass}},
		{name: "equal analyzer configs", values: accented, first: step{class: foldClass}, second: step{class: foldCopyClass}, wantSameBuild: true},
		{name: "nil and empty analyzer", values: accented, first: step{class: textClass}, second: step{class: emptyAnalyzerClass}, wantSameBuild: true},
	}
	for _, tt := range tests {
		for _, operator := range []filters.Operator{filters.ContainsAny, filters.ContainsAll, filters.ContainsNone} {
			t.Run(tt.name+"/"+operator.Name(), func(t *testing.T) {
				value := sharedValue(tt.values)
				var got [2]entsInverted.SortedKeys
				for i, s := range []step{tt.first, tt.second} {
					keys, err := resolve(t, value, operator, s.class)
					if s.wantErr {
						require.Error(t, err, "step %d", i)
						continue
					}
					require.NoError(t, err, "step %d", i)
					want, err := resolve(t, sharedValue(tt.values), operator, s.class)
					require.NoError(t, err)
					require.Equal(t, collectKeys(want), collectKeys(keys), "step %d keys", i)
					for k, wantKey := range s.wantKeys {
						require.Equal(t, wantKey, string(keys.At(k)), "step %d key %d", i, k)
					}
					for k := range want.Len() {
						wantHash, wantOK := want.HashAt(k)
						gotHash, gotOK := keys.HashAt(k)
						require.Equal(t, wantOK, gotOK, "step %d key %d hash presence", i, k)
						require.Equal(t, wantHash, gotHash, "step %d key %d hash", i, k)
					}
					got[i] = keys
				}
				if tt.wantSameBuild {
					require.Same(t, &got[0].At(0)[0], &got[1].At(0)[0], "the second class must reuse the first build")
				} else if !tt.first.wantErr && !tt.second.wantErr {
					require.NotSame(t, &got[0].At(0)[0], &got[1].At(0)[0], "the second class must build its own keys")
				}
			})
		}
	}
}

// BenchmarkExtractContains_SharedKeys measures one query's key build across a
// node's shards. The per-shard arms give each shard its own filter value, and
// the shared arms pass one value to all, as Index.localShardSearch does.
func BenchmarkExtractContains_SharedKeys(b *testing.B) {
	const numValues = 100_000
	typed := make([]int, numValues)
	remote := make([]interface{}, numValues)
	for i := range typed {
		typed[i] = (i * 7919) % (numValues * 10)
		remote[i] = float64(typed[i])
	}
	shapes := []struct {
		name  string
		value interface{}
	}{{"typed", typed}, {"remote", remote}}

	for _, numShards := range []int{1, 6} {
		shards := make([]*containsBatchGateFixture, numShards)
		for i := range shards {
			shards[i] = newContainsBatchGateFixture(b)
		}
		for _, shape := range shapes {
			for _, shared := range []bool{false, true} {
				name := fmt.Sprintf("shards=%d/%s/shared=%t", numShards, shape.name, shared)
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					ctx := context.Background()
					for b.Loop() {
						value := containsValue(schema.DataTypeInt, shape.value)
						for _, f := range shards {
							if !shared {
								value = containsValue(schema.DataTypeInt, shape.value)
							}
							if _, err := f.searcher.extractContains(ctx, containsPath("prop-int"),
								value, filters.ContainsAny, f.class); err != nil {
								b.Fatal(err)
							}
						}
					}
				})
			}
		}
	}
}

// TestNewBatchedContainsPair_RejectsNoKeys pins the invariant resolveDocIDs
// routes on: a key count, not a presence test, since a key list's zero value
// is itself an empty list. A leaf built with none would route as if it were
// not batched at all, reaching the children dispatch with none to resolve.
//
// One key is accepted: dedup can legitimately shrink a filter — a repeated
// value, or any boolean filter — down to one distinct key.
func TestNewBatchedContainsPair_RejectsNoKeys(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	prop := &models.Property{Name: "prop-int"}

	_, err := newBatchedContainsPair(prop, filters.ContainsAny, f.class, entsInverted.SortedKeys{})
	require.ErrorContains(t, err, "no keys")

	for _, tc := range []struct {
		name string
		keys entsInverted.SortedKeys
	}{
		{name: "one key", keys: keysFrom(t, []byte("a"))},
		{name: "two keys", keys: keysFrom(t, []byte("a"), []byte("b"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pv, err := newBatchedContainsPair(prop, filters.ContainsAny, f.class, tc.keys)
			require.NoError(t, err)
			require.Equal(t, tc.keys.Len(), pv.containsKeys.Len())
		})
	}
}

// TestExtractContainsBatch_DefaultOnGate pins that the batched resolution is
// on unless something turns it off: an unwired (nil) gate batches an eligible
// shape, only a gate holding false routes it through the per-value desugared
// path, and either value set at runtime takes effect without a searcher
// rebuild.
func TestExtractContainsBatch_DefaultOnGate(t *testing.T) {
	// every operator, so a gate bypass for one of them fails here
	for _, operator := range []filters.Operator{
		filters.ContainsAny, filters.ContainsNone, filters.ContainsAll,
	} {
		t.Run(operator.Name(), func(t *testing.T) {
			testExtractContainsBatchDefaultOnGate(t, operator)
		})
	}
}

func testExtractContainsBatchDefaultOnGate(t *testing.T, operator filters.Operator) {
	f := newContainsBatchGateFixture(t)
	s := f.searcher

	extract := func(ctx context.Context) (*propValuePair, error) {
		return s.extractContains(ctx, containsPath("prop-int"),
			containsValue(schema.DataTypeInt, []int{1, 2, 3}), operator, f.class)
	}

	t.Run("nil gate batches", func(t *testing.T) {
		s.batchedContainsEnabled = nil
		pv, err := extract(context.Background())
		require.NoError(t, err)
		require.Equal(t, 3, pv.containsKeys.Len(), "an unwired gate must not cost the fast path")
		require.Empty(t, pv.children, "with the gate unwired, Contains must not desugar")
	})

	t.Run("runtime toggle", func(t *testing.T) {
		gate := runtime.NewDynamicValue(false)
		s.batchedContainsEnabled = gate

		ctx := helpers.InitSlowQueryDetails(context.Background())
		pv, err := extract(ctx)
		require.NoError(t, err)
		require.Zero(t, pv.containsKeys.Len())
		require.NotEmpty(t, pv.children, "with the gate off, Contains must desugar per value")
		require.Equal(t, containsDeclineNotEnabled, extractContainsDesugaredReason(t, ctx))

		require.NoError(t, gate.SetValue(true))
		pv, err = extract(context.Background())
		require.NoError(t, err)
		require.Equal(t, 3, pv.containsKeys.Len(), "gate flipped on at runtime must batch")

		require.NoError(t, gate.SetValue(false))
		ctx = helpers.InitSlowQueryDetails(context.Background())
		pv, err = extract(ctx)
		require.NoError(t, err)
		require.Zero(t, pv.containsKeys.Len(), "gate flipped off at runtime must desugar again")
		require.Equal(t, containsDeclineNotEnabled, extractContainsDesugaredReason(t, ctx))
	})
}

// TestNewSearcher_WithBatchedContainsEnabled pins that the option reaches the
// searcher, which no other gate test covers because they assign the field.
func TestNewSearcher_WithBatchedContainsEnabled(t *testing.T) {
	f := newContainsBatchGateFixture(t)

	s := NewSearcher(f.searcher.logger, f.searcher.store, f.searcher.getClass,
		nil, nil, f.searcher.stopwordProvider, 0, f.searcher.isFallbackToSearchable,
		nil, "", 0, f.searcher.bitmapFactory).
		WithBatchedContainsEnabled(runtime.NewDynamicValue(false))

	ctx := helpers.InitSlowQueryDetails(context.Background())
	pv, err := s.extractContains(ctx, containsPath("prop-int"),
		containsValue(schema.DataTypeInt, []int{1, 2, 3}), filters.ContainsAny, f.class)
	require.NoError(t, err)
	require.Zero(t, pv.containsKeys.Len())
	require.NotEmpty(t, pv.children, "the gate must reach the searcher through the option")
	require.Equal(t, containsDeclineNotEnabled, extractContainsDesugaredReason(t, ctx))
}

// TestFetchContainsBatch_EmptyKeySet pins that a batch with no keys is rejected
// rather than answered. Extraction never produces one — it batches only at two
// or more values, and every path errors rather than dropping a value — so an
// empty batch is a caller bug, and inventing a result for it would mean picking
// semantics per operator with nothing to validate them against.
func TestFetchContainsBatch_EmptyKeySet(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	ctx := context.Background()

	for _, op := range []filters.Operator{filters.ContainsAny, filters.ContainsAll, filters.ContainsNone} {
		t.Run(op.Name(), func(t *testing.T) {
			pv := &propValuePair{
				prop:               "prop-int",
				operator:           op,
				containsKeys:       keysFrom(t),
				hasFilterableIndex: true,
				Class:              f.class,
			}

			dbm, err := pv.fetchContainsBatch(ctx, f.searcher)
			require.ErrorContains(t, err, "carries no keys")
			require.ErrorContains(t, err, `"prop-int"`, "the error must name the property")
			require.Nil(t, dbm)
		})
	}
}

// TestFetchContainsBatch_BucketErrors pins the two failure paths that precede
// any read: a property with no bucket at all, and one whose bucket is not a
// roaringset (so no batch reader can be opened for it).
func TestFetchContainsBatch_BucketErrors(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	ctx := context.Background()

	tests := []struct {
		name    string
		prop    string
		wantErr string
		// wantPlanLogged is whether the failure happens after the fold planned.
		// The bucket lookup fails before the slow query entry is registered at
		// all; the strategy check fails at the first reader, by which point
		// there is a plan and no reader counters to report beside it.
		wantPlanLogged bool
	}{
		{"no bucket", "prop-no-bucket", "not found", false},
		{"non-roaringset bucket", "prop-nonroaringset", "expected, got", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pv := &propValuePair{
				prop:               tc.prop,
				operator:           filters.ContainsAny,
				containsKeys:       keysFrom(t, []byte("a")),
				hasFilterableIndex: true,
				Class:              f.class,
			}

			ctx := helpers.InitSlowQueryDetails(ctx)
			dbm, err := pv.fetchContainsBatch(ctx, f.searcher)
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, dbm)

			entries, _ := docBitmapSlowLogEntries(ctx)
			if !tc.wantPlanLogged {
				require.Empty(t, entries, "a filter rejected before it planned is not timed")
				return
			}
			require.Len(t, entries, 1)
			require.True(t, entries[0]["failed"].(bool))
			require.EqualValues(t, 1, entries[0]["fold_workers"],
				"a fold that planned must report the plan even when no reader opened")
			require.Equal(t, "union-incremental", entries[0]["fold_strategy"])
			require.NotContains(t, entries[0], "window_fills",
				"reader counters have nothing to report when no reader was opened")
		})
	}
}

// writeContainsRows writes rows into propName's roaringset bucket and flushes
// them to a segment, so the batch reader below reads real disk layers.
func writeContainsRows(t *testing.T, f *containsBatchGateFixture, propName string, rows map[string][]uint64) {
	t.Helper()
	writeContainsRowsUnflushed(t, f, propName, rows)
	b := f.searcher.store.Bucket(helpers.BucketFromPropNameLSM(propName))
	require.NoError(t, b.FlushAndSwitch())
}

// writeContainsRowsUnflushed leaves the rows in the active memtable, which is
// the only state in which the reader's window read runs at all: a flushed bucket
// has an empty active memtable and the reader drops it from the view.
func writeContainsRowsUnflushed(t *testing.T, f *containsBatchGateFixture, propName string, rows map[string][]uint64) {
	t.Helper()
	b := f.searcher.store.Bucket(helpers.BucketFromPropNameLSM(propName))
	require.NotNil(t, b)
	for key, docIDs := range rows {
		require.NoError(t, b.RoaringSetAddList([]byte(key), docIDs))
	}
}

// TestFetchContainsBatch_ReadsRows pins the wiring between key extraction and
// the fold: the bucket getBucketName resolves, the reader opened on it, and the
// folded result handed back. Fold semantics — which keys are read, absent keys,
// intersection versus union, multi-segment layouts — are pinned at the fold
// level, where the spy can observe the reads, so this covers only what the two
// layers exchange.
func TestFetchContainsBatch_ReadsRows(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	ctx := context.Background()
	writeContainsRows(t, f, "prop-int", map[string][]uint64{
		"a": {1, 2, 3},
		"b": {3, 4},
	})

	tests := []struct {
		name         string
		operator     filters.Operator
		keys         entsInverted.SortedKeys
		wantDocIDs   []uint64
		wantDenyList bool
	}{
		{"ContainsAny reaches the rows", filters.ContainsAny, keysFrom(t, []byte("a"), []byte("b")), []uint64{1, 2, 3, 4}, false},
		// ContainsNone additionally proves the fold's deny flag reaches the caller
		{"ContainsNone denies", filters.ContainsNone, keysFrom(t, []byte("a"), []byte("b")), []uint64{1, 2, 3, 4}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pv := &propValuePair{
				prop:               "prop-int",
				operator:           tc.operator,
				containsKeys:       tc.keys,
				hasFilterableIndex: true,
				Class:              f.class,
			}

			dbm, err := pv.fetchContainsBatch(ctx, f.searcher)
			require.NoError(t, err)
			defer dbm.release()

			require.Equal(t, tc.wantDocIDs, dbm.docIDs.ToArray())
			require.Equal(t, tc.wantDenyList, dbm.IsDenyList())
		})
	}
}

// readerAnnotationFields are the slow-query fields only a reader can fill,
// named once so both halves of the present/absent guard below use the same set.
var readerAnnotationFields = []string{
	"window_fills", "window_narrowed_fills", "batch_keys_served",
	"window_bytes_peak", "window_bytes_copied", "memtable_reads", "memtables",
}

// TestFetchContainsBatch_AnnotatesSlowQueryLog pins the slow-query annotation
// for a batched read — that it fires and carries the fields an operator reads —
// and that an empty key set, which does no work, logs nothing. Where the timing
// window starts is not observable from here. The view's release is, but only as
// a consequence: a leaked view keeps a segment referenced and this test's bucket
// then hangs on Shutdown.
func TestFetchContainsBatch_AnnotatesSlowQueryLog(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	writeContainsRows(t, f, "prop-int", map[string][]uint64{"a": {1, 2}, "b": {2, 3}})

	newPV := func(keys entsInverted.SortedKeys) *propValuePair {
		return &propValuePair{
			prop:               "prop-int",
			operator:           filters.ContainsAny,
			containsKeys:       keys,
			hasFilterableIndex: true,
			Class:              f.class,
		}
	}

	t.Run("a batched read is annotated", func(t *testing.T) {
		ctx := helpers.InitSlowQueryDetails(context.Background())
		dbm, err := newPV(keysFrom(t, []byte("a"), []byte("b"))).fetchContainsBatch(ctx, f.searcher)
		require.NoError(t, err)
		defer dbm.release()

		entries, ok := docBitmapSlowLogEntries(ctx)
		require.True(t, ok, "batched contains must annotate the slow query log")
		require.Len(t, entries, 1)

		require.Equal(t, "prop-int", entries[0]["prop"])
		require.Equal(t, filters.ContainsAny.Name(), entries[0]["operator"])
		require.Equal(t, 3, entries[0]["count"])
		require.Equal(t, false, entries[0]["failed"])
		require.Equal(t, lsmkv.StrategyRoaringSet, entries[0]["strategy"])
		require.Equal(t, 2, entries[0]["batched_keys"])
		require.Contains(t, entries[0], "took")
		require.Contains(t, entries[0], "took_string")
	})

	// Own fixture, unflushed: the shared one flushes, and a reader over a
	// flushed bucket drops the active memtable, reading all memtable fields as zero.
	t.Run("the annotation carries the reader's work", func(t *testing.T) {
		g := newContainsBatchGateFixture(t)
		writeContainsRowsUnflushed(t, g, "prop-int", map[string][]uint64{"a": {1, 2}, "b": {2, 3}})

		ctx := helpers.InitSlowQueryDetails(context.Background())
		pv := &propValuePair{
			prop:               "prop-int",
			operator:           filters.ContainsAny,
			containsKeys:       keysFrom(t, []byte("a"), []byte("b")),
			hasFilterableIndex: true,
			Class:              g.class,
		}
		dbm, err := pv.fetchContainsBatch(ctx, g.searcher)
		require.NoError(t, err)
		defer dbm.release()

		entries, ok := docBitmapSlowLogEntries(ctx)
		require.True(t, ok)
		require.Len(t, entries, 1)

		require.Equal(t, 1, entries[0]["memtable_reads"], "one fill of the one active memtable")
		require.Equal(t, 2, entries[0]["batch_keys_served"], "both keys were folded")
		// Just wired through, not pinned to a value; window-fill counting is
		// TestBatchReaderStatsReportTheWork's job.
		require.GreaterOrEqual(t, entries[0]["window_fills"], 1)
		require.Greater(t, entries[0]["window_bytes_peak"], 0)
		require.Greater(t, entries[0]["window_bytes_copied"], 0)
		// Nothing here reaches the byte budget, so the only right answer is zero
		// — and every other stat is non-zero, so this also catches the field
		// being wired to one of them.
		require.Equal(t, 0, entries[0]["window_narrowed_fills"], "no window ended on the budget")
	})

	// Wide enough to take several fills, so a wiring that reported one
	// acquisition per batch shows up. window_fills and memtable_reads cannot
	// diverge here: that takes a second memtable, which this package cannot
	// reach.
	t.Run("the annotation counts memtable acquisitions", func(t *testing.T) {
		g := newContainsBatchGateFixture(t)

		const n = 2*1024 + 50
		rows := make(map[string][]uint64, n)
		names := make([][]byte, n)
		for i := range names {
			names[i] = []byte(fmt.Sprintf("k%06d", i))
			rows[string(names[i])] = []uint64{uint64(i)}
		}
		writeContainsRowsUnflushed(t, g, "prop-int", rows)

		// A batch this wide takes the Accumulator fold, which the gate fixture's
		// searcher has no factory for.
		g.searcher.bitmapFactory = roaringset.NewBitmapFactory(
			roaringset.NewBitmapBufPoolTrackingForTests(), func() uint64 { return 300_000 })

		ctx := helpers.InitSlowQueryDetails(context.Background())
		pv := &propValuePair{
			prop:               "prop-int",
			operator:           filters.ContainsAny,
			containsKeys:       keysFrom(t, names...),
			hasFilterableIndex: true,
			Class:              g.class,
		}
		dbm, err := pv.fetchContainsBatch(ctx, g.searcher)
		require.NoError(t, err)
		defer dbm.release()

		entries, ok := docBitmapSlowLogEntries(ctx)
		require.True(t, ok)
		require.Len(t, entries, 1)

		fills, ok := entries[0]["window_fills"].(int)
		require.True(t, ok)
		require.Greater(t, fills, 1, "the batch must span windows, or this proves nothing")
		require.Equal(t, fills, entries[0]["memtable_reads"],
			"the one memtable is read once per fill, not once per batch")
		// Asserted here rather than beside a single-fill batch, where it would
		// equal the fill count and could not be told from it.
		require.Equal(t, 1, entries[0]["memtables"], "one memtable, and nothing flushing behind it")
	})

	// The annotation counts keys, not the values the filter named, and the two
	// stop agreeing the moment a filter repeats a value. Asserted on a shape
	// where they differ, since a fixture with distinct values reports the same
	// number either way and would not notice the field changing meaning.
	t.Run("the annotation counts distinct keys, not values", func(t *testing.T) {
		ctx := helpers.InitSlowQueryDetails(context.Background())
		keys, err := encodeBoolKeys([]bool{true, false, true, false})
		require.NoError(t, err)
		require.Equal(t, 2, keys.Len(), "four values, two distinct boolean keys")

		pv := newPV(keys)
		pv.prop = "prop-bool"
		writeContainsRows(t, f, "prop-bool", map[string][]uint64{"\x00": {1}, "\x01": {2}})
		dbm, err := pv.fetchContainsBatch(ctx, f.searcher)
		require.NoError(t, err)
		defer dbm.release()

		entries, _ := docBitmapSlowLogEntries(ctx)
		require.Equal(t, 2, entries[0]["batched_keys"], "four values must report two keys")
	})

	t.Run("a bucket rejected at open is still annotated", func(t *testing.T) {
		ctx := helpers.InitSlowQueryDetails(context.Background())
		pv := &propValuePair{
			prop:               "prop-nonroaringset",
			operator:           filters.ContainsAny,
			containsKeys:       keysFrom(t, []byte("a"), []byte("b")),
			hasFilterableIndex: true,
			Class:              f.class,
		}

		_, err := pv.fetchContainsBatch(ctx, f.searcher)
		require.Error(t, err)

		entries, ok := docBitmapSlowLogEntries(ctx)
		require.True(t, ok, "a filter rejected while opening the reader must still be timed")
		require.Len(t, entries, 1)
		require.Equal(t, "prop-nonroaringset", entries[0]["prop"])
		require.Equal(t, 0, entries[0]["count"])
		require.Equal(t, true, entries[0]["failed"],
			"a zero count means nothing without this: an empty result looks identical")
		// No reader was built, so these fields must be absent, not present-and-zero.
		for _, k := range readerAnnotationFields {
			require.NotContains(t, entries[0], k,
				"a filter that never opened a reader must not report the reader's work")
		}
	})

	t.Run("a fold that fails after the reader opened is still annotated", func(t *testing.T) {
		// distinct from the case above: there the strategy check rejects the
		// bucket before a view is ever taken, so nothing has been timed yet
		ctx, cancel := context.WithCancel(helpers.InitSlowQueryDetails(context.Background()))
		cancel()

		_, err := newPV(keysFrom(t, []byte("a"), []byte("b"))).fetchContainsBatch(ctx, f.searcher)
		require.ErrorIs(t, err, context.Canceled)

		entries, ok := docBitmapSlowLogEntries(ctx)
		require.True(t, ok, "a filter that opens the reader and then fails must still be timed")
		require.Len(t, entries, 1)
		require.Equal(t, "prop-int", entries[0]["prop"])
		require.Equal(t, 0, entries[0]["count"])
		require.Equal(t, true, entries[0]["failed"])
		// The reader was opened, so these fields must be present (values
		// unasserted; this fixture flushes, so what the reader found doesn't matter).
		for _, k := range readerAnnotationFields {
			require.Contains(t, entries[0], k,
				"a fold that opened a reader must report its work even when it failed")
		}
	})

	// Both returns that precede the timer: nothing has been done, so there is no
	// duration worth logging.
	for _, tc := range []struct {
		name string
		prop string
		keys entsInverted.SortedKeys
	}{
		{name: "an empty key set is not annotated", prop: "prop-int"},
		{name: "a missing bucket is not annotated", prop: "prop-no-bucket", keys: keysFrom(t, []byte("a"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := helpers.InitSlowQueryDetails(context.Background())
			pv := &propValuePair{
				prop:               tc.prop,
				operator:           filters.ContainsAny,
				containsKeys:       tc.keys,
				hasFilterableIndex: true,
				Class:              f.class,
			}

			_, err := pv.fetchContainsBatch(ctx, f.searcher)
			require.Error(t, err)
			require.NotContains(t, helpers.ExtractSlowQueryDetails(ctx), docBitmapSlowLogKey)
		})
	}
}

// recordingPool grants every resize, a grow up to growCap if set, and records
// what it was asked and whether docIDs had finished resolving by then.
type recordingPool struct {
	calls   [][2]int
	stages  []string
	ctx     context.Context
	growCap int
}

func (p *recordingPool) Resize(held, n int) int {
	p.calls = append(p.calls, [2]int{held, n})
	if p.growCap > 0 && n > held {
		n = min(n, p.growCap)
	}
	details := helpers.ExtractSlowQueryDetails(p.ctx)
	stage := "during resolve"
	if _, ok := details["build_allow_list_resolve_took"]; ok {
		stage = "after resolve"
	}
	p.stages = append(p.stages, stage)
	return n
}

// A batched Contains fold runs on a shrunk budget, restored before a ContainsNone
// result is inverted.
func TestDocIDs_ShrinksBudgetForContainsFold(t *testing.T) {
	f := newContainsBatchGateFixture(t)
	writeContainsRows(t, f, "prop-int", map[string][]uint64{"a": {1}})

	const grant = 10
	// 64 keys split into shares of containsMinKeysPerWorker
	values := make([]int, 64)
	for i := range values {
		values[i] = i
	}
	foldBudget := containsFoldMergeFactor * min(64/containsMinKeysPerWorker, concurrency.GOMAXPROCS)
	var wantCalls [][2]int
	var wantStages []string
	var wantAnnotation map[string]int
	// nothing to give back under DISABLE_SROAR_MERGE_BUDGET, or with no unit to spare
	if !concurrency.BudgetCapDisabled() && foldBudget < grant {
		wantCalls = [][2]int{{grant, foldBudget}, {foldBudget, grant}}
		wantStages = []string{"during resolve", "during resolve"}
		wantAnnotation = map[string]int{"held": grant, "shrunk": foldBudget, "restored": grant}
	}

	for _, op := range []filters.Operator{filters.ContainsAny, filters.ContainsNone} {
		t.Run(op.Name(), func(t *testing.T) {
			root := filters.Clause{
				Operator: op,
				On:       containsPath("prop-int"),
				Value:    containsValue(schema.DataTypeInt, values),
			}
			pool := &recordingPool{}
			ctx := concurrency.CtxWithResizableBudget(helpers.InitSlowQueryDetails(context.Background()),
				concurrency.NewBudget(pool, grant))
			pool.ctx = ctx

			allow, err := f.searcher.DocIDs(ctx, &filters.LocalFilter{Root: &root},
				additional.Properties{}, containsBatchTestClass)
			require.NoError(t, err)
			allow.Close()

			require.Equal(t, wantCalls, pool.calls)
			require.Equal(t, wantStages, pool.stages)
			require.Equal(t, grant, concurrency.BudgetFromCtx(ctx, -1))
			annotation, _ := helpers.ExtractSlowQueryDetails(ctx)["build_allow_list_budget"].(map[string]int)
			require.Equal(t, wantAnnotation, annotation)
		})
	}
}

// TestShrinkBudgetForContainsFold pins the cases that give nothing back, and a
// restore that gets back less than was given.
func TestShrinkBudgetForContainsFold(t *testing.T) {
	oneWorker := containsFoldPlan{workers: 1}
	pooled := func(grant int) func(concurrency.Pool) context.Context {
		return func(p concurrency.Pool) context.Context {
			return concurrency.CtxWithResizableBudget(context.Background(), concurrency.NewBudget(p, grant))
		}
	}

	need := containsFoldMergeFactor
	var partialCalls [][2]int
	partialSize := 10
	var partialAnnotation map[string]int
	if !concurrency.BudgetCapDisabled() {
		partialCalls = [][2]int{{10, need}, {need, 10}}
		partialSize = 5
		partialAnnotation = map[string]int{"held": 10, "shrunk": need, "restored": 5}
	}

	tests := []struct {
		name           string
		ctx            func(concurrency.Pool) context.Context
		growCap        int
		wantCalls      [][2]int
		wantSize       int
		wantAnnotation map[string]int
	}{
		{
			name:     "grant at the fold's need",
			ctx:      pooled(need),
			wantSize: need,
		},
		{
			name:     "grant below the fold's need",
			ctx:      pooled(1),
			wantSize: 1,
		},
		{
			name:     "fixed budget",
			ctx:      func(concurrency.Pool) context.Context { return concurrency.CtxWithBudget(context.Background(), 10) },
			wantSize: 10,
		},
		{
			name:           "restore gets back only what is free",
			ctx:            pooled(10),
			growCap:        5,
			wantCalls:      partialCalls,
			wantSize:       partialSize,
			wantAnnotation: partialAnnotation,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := &recordingPool{growCap: tt.growCap}
			ctx := helpers.InitSlowQueryDetails(tt.ctx(pool))
			pool.ctx = ctx

			shrinkBudgetForContainsFold(ctx, oneWorker)()

			require.Equal(t, tt.wantCalls, pool.calls)
			require.Equal(t, tt.wantSize, concurrency.BudgetFromCtx(ctx, -1))
			annotation, _ := helpers.ExtractSlowQueryDetails(ctx)["build_allow_list_budget"].(map[string]int)
			require.Equal(t, tt.wantAnnotation, annotation)
		})
	}
}

// The kill switch is read at init, so the check runs in a child process with it set.
func TestShrinkBudgetForContainsFold_KillSwitch(t *testing.T) {
	if !concurrency.BudgetCapDisabled() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestShrinkBudgetForContainsFold_KillSwitch$",
			"-test.count=1", "-test.v", "-test.timeout=60s")
		cmd.Env = append(os.Environ(), "DISABLE_SROAR_MERGE_BUDGET=true")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		require.Contains(t, string(out), "--- PASS: TestShrinkBudgetForContainsFold_KillSwitch")
		return
	}

	pool := &recordingPool{ctx: context.Background()}
	ctx := concurrency.CtxWithResizableBudget(context.Background(), concurrency.NewBudget(pool, 10))

	shrinkBudgetForContainsFold(ctx, containsFoldPlan{workers: 1})()

	require.Empty(t, pool.calls)
	require.Equal(t, 10, concurrency.BudgetFromCtx(ctx, -1))
}
