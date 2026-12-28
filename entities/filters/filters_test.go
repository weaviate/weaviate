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

package filters

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/inverted"
)

func TestOperators(t *testing.T) {
	type test struct {
		op              Operator
		expectedName    string
		expectedOnValue bool
	}

	tests := []test{
		{op: OperatorEqual, expectedName: "Equal", expectedOnValue: true},
		{op: OperatorNotEqual, expectedName: "NotEqual", expectedOnValue: true},
		{op: OperatorGreaterThan, expectedName: "GreaterThan", expectedOnValue: true},
		{op: OperatorGreaterThanEqual, expectedName: "GreaterThanEqual", expectedOnValue: true},
		{op: OperatorLessThanEqual, expectedName: "LessThanEqual", expectedOnValue: true},
		{op: OperatorLessThan, expectedName: "LessThan", expectedOnValue: true},
		{op: OperatorWithinGeoRange, expectedName: "WithinGeoRange", expectedOnValue: true},
		{op: OperatorLike, expectedName: "Like", expectedOnValue: true},
		{op: OperatorAnd, expectedName: "And", expectedOnValue: false},
		{op: OperatorOr, expectedName: "Or", expectedOnValue: false},
		{op: ContainsAny, expectedName: "ContainsAny", expectedOnValue: true},
		{op: ContainsAll, expectedName: "ContainsAll", expectedOnValue: true},
		{op: ContainsNone, expectedName: "ContainsNone", expectedOnValue: true},
		{op: OperatorNot, expectedName: "Not", expectedOnValue: false},
		{op: Operator(999), expectedName: "Unknown(999)", expectedOnValue: false},
	}

	for _, test := range tests {
		t.Run(test.expectedName, func(t *testing.T) {
			assert.Equal(t, test.expectedName, test.op.Name(), "name must match")
			assert.Equal(t, test.expectedOnValue, test.op.OnValue(), "onValue must match")
		})
	}
}

type testEncoding string

func (e testEncoding) Equal(other ContainsEncoding) bool { return e == other }

func TestValueContainsKeys(t *testing.T) {
	for _, tt := range []struct {
		name      string
		encodings []testEncoding
	}{
		{"concurrent callers share one build", []testEncoding{"a"}},
		{"concurrent encodings keep their own builds", []testEncoding{"a", "b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			testConcurrentContainsKeys(t, tt.encodings)
		})
	}

	t.Run("an error is cached and returned to every caller", func(t *testing.T) {
		v := &Value{}
		wantErr := errors.New("malformed")
		var calls atomic.Int32
		build := func() (inverted.SortedKeys, error) {
			calls.Add(1)
			return inverted.SortedKeys{}, wantErr
		}
		for range 3 {
			_, err := v.ContainsKeys(testEncoding("x"), build)
			require.ErrorIs(t, err, wantErr)
		}
		require.Equal(t, int32(1), calls.Load())
	})

	t.Run("each encoding keeps its own build", func(t *testing.T) {
		v := &Value{}
		var calls atomic.Int32
		build := func() (inverted.SortedKeys, error) {
			calls.Add(1)
			kb := inverted.NewFixedKeyBuilder(1, 1)
			kb.AppendBuf()[0] = 'x'
			return kb.Build()
		}
		var got [4]inverted.SortedKeys
		for i, encoding := range []testEncoding{"a", "b", "a", "b"} {
			keys, err := v.ContainsKeys(encoding, build)
			require.NoError(t, err)
			got[i] = keys
		}
		require.Equal(t, int32(2), calls.Load())
		require.Same(t, &got[0].At(0)[0], &got[2].At(0)[0], "a must reuse its first build")
		require.Same(t, &got[1].At(0)[0], &got[3].At(0)[0], "b must reuse its first build")
	})
}

// testConcurrentContainsKeys holds every build until all callers have arrived,
// so lookups overlap the other encodings' builds in flight.
func testConcurrentContainsKeys(t *testing.T, encodings []testEncoding) {
	const callersPerEncoding, gateTimeout = 8, 5 * time.Second
	numCallers := callersPerEncoding * len(encodings)
	v := &Value{}
	calls := map[testEncoding]*atomic.Int32{}
	for _, enc := range encodings {
		calls[enc] = &atomic.Int32{}
	}
	started := make(chan struct{}, numCallers)
	release := make(chan struct{})
	build := func(enc testEncoding) func() (inverted.SortedKeys, error) {
		return func() (inverted.SortedKeys, error) {
			calls[enc].Add(1)
			started <- struct{}{}
			select {
			case <-release:
			case <-time.After(gateTimeout):
				return inverted.SortedKeys{}, errors.New("build never released")
			}
			kb := inverted.NewFixedKeyBuilder(1, 1)
			kb.AppendBuf()[0] = enc[0]
			return kb.Build()
		}
	}

	got := make([]inverted.SortedKeys, numCallers)
	errs := make([]error, numCallers)
	start := make(chan struct{})
	var arrived, done sync.WaitGroup
	for i := range numCallers {
		enc := encodings[i%len(encodings)]
		arrived.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			<-start
			arrived.Done()
			got[i], errs[i] = v.ContainsKeys(enc, build(enc))
		}()
	}
	close(start)
	arrived.Wait()
	for range encodings {
		select {
		case <-started:
		case <-time.After(gateTimeout):
			t.Error("an encoding's build never started")
		}
	}
	close(release)
	done.Wait()

	for _, enc := range encodings {
		require.Equal(t, int32(1), calls[enc].Load(), "encoding %q must build once", enc)
	}
	for i := range got {
		enc := encodings[i%len(encodings)]
		require.NoError(t, errs[i], "caller %d", i)
		require.Equal(t, enc[0], got[i].At(0)[0], "caller %d must get encoding %q's keys", i, enc)
		require.Same(t, &got[i%len(encodings)].At(0)[0], &got[i].At(0)[0], "caller %d must reuse its encoding's build", i)
	}
}

func TestLocalFilter_ShareContainsHashes(t *testing.T) {
	top, nested, deep := &Value{}, &Value{}, &Value{}
	filter := &LocalFilter{Root: &Clause{
		Operator: OperatorAnd,
		Operands: []Clause{
			{Operator: ContainsAny, Value: top},
			{Operator: OperatorOr, Operands: []Clause{
				{Operator: ContainsNone, Value: nested},
				{Operator: OperatorAnd, Operands: []Clause{{Operator: ContainsAny, Value: deep}}},
			}},
		},
	}}

	require.False(t, top.ContainsHashesShared())
	filter.ShareContainsHashes()
	for _, v := range []*Value{top, nested, deep} {
		require.True(t, v.ContainsHashesShared())
	}

	require.NotPanics(t, func() {
		(*LocalFilter)(nil).ShareContainsHashes()
		(&LocalFilter{}).ShareContainsHashes()
	})
}
