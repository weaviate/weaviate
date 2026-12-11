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
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	ent "github.com/weaviate/weaviate/entities/vectorindex/postingedge"
)

// When an index comes to rest having doubled, whoever settles it and what
// runs in the background may both find a pass over the vectors due, and the
// one that comes second waits for the turn of the first. Once it has it, the
// pass is not due any more, and it does not run it again. A second pass would
// write every vector again for nothing (28.6 GiB at 10M × 768d) and remove
// the files of the first, which whoever read them by name a moment before no
// longer finds (the 10M run t10-a of 5 December).
//
// The test takes the turn of the passes itself, lets the second find the pass
// due and wait for that turn, and then runs the pass of the first under the
// locks of the index, as the end of one does, before it lets the turn go.
//
// Not parallel: waitForMutex looks for the frame of the second among the
// goroutines of the whole process, and a maintain or a Settle of another
// test's index waiting for a mutex would pass for it.
func TestPersistentLaysOutOnceWhenTwoFindItDue(t *testing.T) {
	const base = doublingBase
	const total = 2*base + 10
	tests := []struct {
		name string
		// second is the one that waits for the turn.
		second func(ctx context.Context, p *Persistent) error
		// frame is a frame of its stack while it waits.
		frame string
	}{
		{
			name:   "the background waits",
			second: func(ctx context.Context, p *Persistent) error { return p.maintain(ctx, false) },
			frame:  "(*Persistent).maintain(",
		},
		{
			name:   "whoever settles it waits",
			second: func(ctx context.Context, p *Persistent) error { return p.Settle(ctx) },
			frame:  "(*Persistent).Settle(",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var clock atomic.Int64
			clock.Store(time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC).UnixNano())
			f := newDoublingFixture(t, total, ent.CacheModeRouting, func(cfg *PersistentConfig) {
				cfg.noBackground = true
				cfg.layoutQuiet = 0
				cfg.now = func() time.Time { return time.Unix(0, clock.Load()) }
			})
			ctx := persistentCtx()
			f.add(t, 0, total)
			// A minute with no insert: the rule of an index at rest, for both.
			clock.Add(int64(DefaultLayoutQuiet))
			f.index.mu.RLock()
			due := f.index.layoutDue(false) && f.index.layoutDue(true)
			f.index.mu.RUnlock()
			require.True(t, due, "the index has doubled and is at rest")
			require.Zero(t, f.index.layouts.Load())

			f.index.passMu.Lock()
			held := true
			// Registered after the fixture's, so that it runs before the
			// index is closed.
			t.Cleanup(func() {
				if held {
					f.index.passMu.Unlock()
				}
			})
			eg := enterrors.NewErrorGroupWrapper(testLogger())
			eg.Go(func() error { return tt.second(ctx, f.index) })
			waitForMutex(t, tt.frame)

			// The pass of the first, with the turn held: every vector written
			// again in the order of its posting.
			f.index.writeMu.Lock()
			f.index.mu.Lock()
			err := f.index.g.layOut()
			f.index.mu.Unlock()
			f.index.writeMu.Unlock()
			require.NoError(t, err)
			held = false
			f.index.passMu.Unlock()
			require.NoError(t, eg.Wait())

			assert.Zero(t, f.index.layouts.Load(), "the one that waited found the pass not due any more")
			f.index.mu.RLock()
			gen, laidOut := f.index.g.meta.VectorGen, f.index.g.meta.VectorsLaidOut
			f.index.mu.RUnlock()
			assert.Equal(t, 2, gen, "the base, and one pass")
			assert.Equal(t, total, laidOut)
			assert.Equal(t, []string{"slots-2.u32", "vectors-2.f32"}, generationFiles(t, f.index.g.dir))
			f.covered(t, "laid out")
			f.vectorsIntact(t, "laid out")
		})
	}
}

// waitForMutex waits until a goroutine whose stack has the given frame waits
// for a sync.Mutex. If none does, it says where those with the frame are.
func waitForMutex(t *testing.T, frame string) {
	t.Helper()
	buf := make([]byte, 1<<22)
	var seen []string
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		n := runtime.Stack(buf, true)
		seen = seen[:0]
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.Contains(stack, frame) {
				continue
			}
			header, _, _ := strings.Cut(stack, "\n")
			if strings.Contains(header, "[sync.Mutex.Lock") {
				return
			}
			seen = append(seen, stack)
		}
	}
	t.Fatalf("no goroutine in %s waits for a mutex; those in it:\n%s", frame, strings.Join(seen, "\n\n"))
}
