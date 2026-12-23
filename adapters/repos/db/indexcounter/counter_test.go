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

package indexcounter

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

func TestCounterAfterClose(t *testing.T) {
	tests := []struct {
		name   string
		assert func(t *testing.T, c *Counter, dir string)
	}{
		{
			name: "GetAndInc fails rather than hand out an unpersisted doc ID",
			assert: func(t *testing.T, c *Counter, dir string) {
				_, err := c.GetAndInc()
				require.ErrorIs(t, err, os.ErrClosed)
			},
		},
		{
			name: "Drop removes the counter file",
			assert: func(t *testing.T, c *Counter, dir string) {
				require.NoError(t, c.Drop())
				_, err := os.Stat(filepath.Join(dir, "indexcount"))
				require.ErrorIs(t, err, os.ErrNotExist)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			c, err := New(dir)
			require.NoError(t, err)
			_, err = c.GetAndInc()
			require.NoError(t, err)

			require.NoError(t, c.Close())
			tc.assert(t, c, dir)
		})
	}
}

func TestReadOnDisk(t *testing.T) {
	t.Run("missing counter file reads as 0", func(t *testing.T) {
		count, err := Read(t.TempDir())
		require.NoError(t, err)
		require.Equal(t, uint64(0), count)
	})

	t.Run("does not create the counter file", func(t *testing.T) {
		dir := t.TempDir()
		_, err := Read(dir)
		require.NoError(t, err)
		_, statErr := os.Stat(filepath.Join(dir, "indexcount"))
		require.True(t, os.IsNotExist(statErr), "ReadOnDisk must not create the counter file")
	})

	t.Run("empty counter file reads as 0", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "indexcount"), nil, 0o644))
		count, err := Read(dir)
		require.NoError(t, err)
		require.Equal(t, uint64(0), count)
	})

	t.Run("returns the persisted value", func(t *testing.T) {
		dir := t.TempDir()
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], 42)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "indexcount"), buf[:], 0o644))
		count, err := Read(dir)
		require.NoError(t, err)
		require.Equal(t, uint64(42), count)
	})

	t.Run("is past every handed-out ID while open and exact after a clean close", func(t *testing.T) {
		dir := t.TempDir()
		c, err := New(dir)
		require.NoError(t, err)
		for range 3 {
			_, err := c.GetAndInc()
			require.NoError(t, err)
		}
		count, err := Read(dir)
		require.NoError(t, err)
		require.GreaterOrEqual(t, count, c.Get())

		require.NoError(t, c.Close())
		count, err = Read(dir)
		require.NoError(t, err)
		require.Equal(t, uint64(3), count)
	})
}

func TestCounterReopen(t *testing.T) {
	tests := []struct {
		name  string
		close bool
		next  uint64
	}{
		{name: "after a clean close it goes on from the exact count", close: true, next: 3},
		{name: "after a process crash it goes on past the reservation", close: false, next: minReservation},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			c, err := New(dir)
			require.NoError(t, err)
			for range 3 {
				_, err := c.GetAndInc()
				require.NoError(t, err)
			}
			if tc.close {
				require.NoError(t, c.Close())
			}
			reopened, err := New(dir)
			require.NoError(t, err)
			t.Cleanup(func() { reopened.Close() })
			id, err := reopened.GetAndInc()
			require.NoError(t, err)
			require.Equal(t, tc.next, id)
		})
	}
}

// crashFile keeps what a power loss would: the bytes as of the last Sync, and
// the file at all only once its directory entry was synced.
type crashFile struct {
	written, synced []byte
	entrySynced     bool
	syncErr         error
	onSync          func()
}

func (f *crashFile) WriteAt(p []byte, off int64) (int, error) {
	if end := int(off) + len(p); end > len(f.written) {
		f.written = append(f.written, make([]byte, end-len(f.written))...)
	}
	return copy(f.written[off:], p), nil
}

func (f *crashFile) Sync() error {
	if f.onSync != nil {
		f.onSync()
	}
	if f.syncErr != nil {
		return f.syncErr
	}
	f.synced = slices.Clone(f.written)
	return nil
}

func (f *crashFile) Close() error { return nil }

func (f *crashFile) Name() string { return "indexcount" }

func newCrashCounter(t *testing.T, f *crashFile) *Counter {
	count, err := decodeCount(f.written)
	require.NoError(t, err)
	return newCounter(f, count, func() error {
		f.entrySynced = true
		return nil
	})
}

// crash reopens the counter from what f kept.
func (f *crashFile) crash(t *testing.T) (*Counter, *crashFile) {
	kept := &crashFile{entrySynced: f.entrySynced}
	if f.entrySynced {
		kept.written, kept.synced = slices.Clone(f.synced), slices.Clone(f.synced)
	}
	return newCrashCounter(t, kept), kept
}

// restart reopens the counter after a clean exit, which loses nothing written.
func (f *crashFile) restart(t *testing.T) (*Counter, *crashFile) {
	kept := &crashFile{entrySynced: f.entrySynced, written: slices.Clone(f.written), synced: slices.Clone(f.synced)}
	return newCrashCounter(t, kept), kept
}

func TestCounterNeverReusesAnIDAfterAPowerLoss(t *testing.T) {
	type round struct {
		ids   int  // handed out before the round ends
		clean bool // a clean close and restart ends it, else a crash
	}
	tests := []struct {
		name   string
		rounds []round
	}{
		{name: "a crash after the first ID", rounds: []round{{ids: 1}}},
		{name: "a crash at the end of the first reservation", rounds: []round{{ids: minReservation}}},
		{name: "a crash past several reservations", rounds: []round{{ids: 1000}}},
		{name: "a crash past the largest reservation", rounds: []round{{ids: 3 * maxReservation}}},
		{name: "crashes in a row", rounds: []round{{ids: 100}, {ids: 1}, {ids: 300}}},
		{name: "a crash after a clean close", rounds: []round{{ids: 100, clean: true}, {ids: 0}}},
		{name: "a crash after a clean restart and writes", rounds: []round{{ids: 100, clean: true}, {ids: 10}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &crashFile{}
			c := newCrashCounter(t, f)
			handedOut := map[uint64]bool{}
			sinceCrash := 0
			for _, r := range tc.rounds {
				sinceCrash += r.ids
				for range r.ids {
					id, err := c.GetAndInc()
					require.NoError(t, err)
					require.False(t, handedOut[id], "ID %d handed out twice", id)
					handedOut[id] = true
				}
				next := c.Get()
				if r.clean {
					require.NoError(t, c.Close())
					c, f = f.restart(t)
					require.Equal(t, next, c.Get(), "a clean restart skips no ID")
					continue
				}
				c, f = f.crash(t)
				require.GreaterOrEqual(t, c.Get(), next)
				require.LessOrEqual(t, c.Get()-next, uint64(min(sinceCrash+minReservation, maxReservation)),
					"a crash skips no more IDs than were handed out since the last one")
				sinceCrash = 0
			}
			id, err := c.GetAndInc()
			require.NoError(t, err)
			require.False(t, handedOut[id], "ID %d handed out twice", id)
		})
	}
}

func TestCounterHandsOutNoIDItCouldNotSync(t *testing.T) {
	f := &crashFile{syncErr: errors.New("disk failed")}
	c := newCrashCounter(t, f)
	_, err := c.GetAndInc()
	require.ErrorIs(t, err, f.syncErr)

	f.syncErr = nil
	id, err := c.GetAndInc()
	require.NoError(t, err)
	require.Equal(t, uint64(0), id, "the failed reservation took no ID")
}

func TestCounterGetDoesNotWaitForAReservation(t *testing.T) {
	entered, unblock := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(release)
	f := &crashFile{onSync: func() {
		close(entered)
		<-unblock
	}}
	c := newCrashCounter(t, f)
	logger, _ := test.NewNullLogger()
	done := make(chan error, 1)
	enterrors.GoWrapper(func() {
		_, err := c.GetAndInc()
		done <- err
	}, logger)
	<-entered

	got := make(chan uint64, 2)
	enterrors.GoWrapper(func() { got <- c.Get(); got <- c.PreviewNext() }, logger)
	for range 2 {
		select {
		case count := <-got:
			require.Equal(t, uint64(0), count)
		case <-time.After(5 * time.Second):
			t.Fatal("reading the count waited for a reservation's sync, as filters would")
		}
	}
	release()
	require.NoError(t, <-done)
	require.Equal(t, uint64(1), c.Get())
}
