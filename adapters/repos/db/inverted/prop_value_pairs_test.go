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
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/sroar"

	"github.com/weaviate/weaviate/entities/concurrency"
	"github.com/weaviate/weaviate/entities/filters"
)

// Pins a merge panic returning an empty result as success and blocking the senders of the bitmaps after it.
func TestStartMerge_PanicFailsMergeAndKeepsReceiving(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	logger, _ := test.NewNullLogger()
	const maxN = 32
	dbmCh := make(chan *docBitmap, maxN)
	wait := startMerge(maxN, filters.OperatorOr, dbmCh, 1, logger)

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		first := newDocBitmap()
		dbmCh <- &first
		dbmCh <- &docBitmap{docIDs: sroar.NewBitmap()} // nil release panics the merge
		for range 4 * maxN {
			dbm := newDocBitmap()
			dbmCh <- &dbm
		}
		close(dbmCh)
	}()

	select {
	case <-sent:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "sender blocked on dbmCh after the merge panicked")
	}

	result, err := wait(nil)
	require.ErrorContains(t, err, "panic")
	assert.Nil(t, result)
}

// Pins a failed nested AND/OR returning the merged bitmap unreleased, or the merge panic instead of its error.
func TestStartMerge_WaitJoinsResolveError(t *testing.T) {
	t.Setenv("DISABLE_RECOVERY_ON_PANIC", "false") // the integration job disables recovery
	logger, _ := test.NewNullLogger()
	resolveErr := errors.New("child failed")

	testCases := []struct {
		name         string
		mergePanics  bool
		resolveErr   error
		wantErr      string
		wantReleased bool
	}{
		{name: "both succeed", wantReleased: false},
		{name: "resolve error releases the merged bitmap", resolveErr: resolveErr, wantErr: "child failed", wantReleased: true},
		{name: "resolve error outranks a merge panic", mergePanics: true, resolveErr: resolveErr, wantErr: "child failed"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbmCh := make(chan *docBitmap, 2)
			wait := startMerge(32, filters.OperatorOr, dbmCh, 1, logger)

			released := false
			dbmCh <- &docBitmap{docIDs: sroar.NewBitmap(), release: func() { released = true }}
			if tc.mergePanics {
				dbmCh <- &docBitmap{docIDs: sroar.NewBitmap()} // nil release panics the merge
			}
			close(dbmCh)

			result, err := wait(tc.resolveErr)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, result)
			}
			if !tc.mergePanics {
				assert.Equal(t, tc.wantReleased, released)
			}
		})
	}
}

// Pins a child panicking on the resolving goroutine leaking the merge goroutine.
func TestResolveDocIDsAndOr_ChildPanicEndsMerge(t *testing.T) {
	logger, _ := test.NewNullLogger()
	s := &Searcher{logger: logger}
	pv := &propValuePair{
		operator: filters.OperatorOr,
		children: []*propValuePair{{operator: filters.OperatorEqual, prop: "name", hasFilterableIndex: true}}, // nil store: panics
	}
	ctx := concurrency.CtxWithBudget(context.Background(), 1) // children resolve on the calling goroutine

	require.Panics(t, func() { _, _ = pv.resolveDocIDsAndOr(ctx, s) })

	require.Eventually(t, func() bool { return !goroutineRunning("inverted.processDocIDs") },
		5*time.Second, 10*time.Millisecond, "merge goroutine still running after the child panicked")
}

// Pins a failing child of a nested AND/OR returning the partial merge as success.
func TestResolveDocIDsAndOr_ChildErrorFailsFilter(t *testing.T) {
	logger, _ := test.NewNullLogger()
	errChild := &propValuePair{operator: filters.OperatorAnd} // no children, so resolving it errors
	pv := &propValuePair{operator: filters.OperatorOr, children: []*propValuePair{errChild, errChild}}
	ctx := concurrency.CtxWithBudget(context.Background(), 1)

	result, err := pv.resolveDocIDsAndOr(ctx, &Searcher{logger: logger})
	require.ErrorContains(t, err, "no children")
	assert.Nil(t, result)
}

func goroutineRunning(funcName string) bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), funcName)
}
