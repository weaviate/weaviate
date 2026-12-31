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

	t.Run("agrees with the counter after increments", func(t *testing.T) {
		dir := t.TempDir()
		c, err := New(dir)
		require.NoError(t, err)
		for range 3 {
			_, err := c.GetAndInc()
			require.NoError(t, err)
		}
		live, err := Read(dir)
		require.NoError(t, err)
		require.GreaterOrEqual(t, live, c.Get())

		require.NoError(t, c.Close())
		count, err := Read(dir)
		require.NoError(t, err)
		require.Equal(t, c.Get(), count)
		require.Equal(t, uint64(3), count)
	})
}

// powerLoss keeps what a power loss would: the counter file as of its last
// sync, and no file until its directory entry was synced.
type powerLoss struct {
	dir         string
	synced      []byte
	entrySynced bool
}

func (p *powerLoss) open(t *testing.T) *Counter {
	c, err := New(p.dir)
	require.NoError(t, err)
	c.syncFile = func() error {
		b, err := os.ReadFile(c.FileName())
		p.synced = b
		return err
	}
	c.syncDir = func() error {
		p.entrySynced = true
		return nil
	}
	return c
}

func (p *powerLoss) crash(t *testing.T, c *Counter) *Counter {
	require.NoError(t, c.f.Close())
	path := filepath.Join(p.dir, "indexcount")
	if p.entrySynced {
		require.NoError(t, os.WriteFile(path, p.synced, 0o644))
	} else {
		require.NoError(t, os.Remove(path))
	}
	return p.open(t)
}

func TestCounterNeverReusesAnIDAfterAPowerLoss(t *testing.T) {
	type round struct {
		ids          int
		cleanRestart bool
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
		{name: "a crash after a clean close", rounds: []round{{ids: 100, cleanRestart: true}, {ids: 0}}},
		{name: "a crash after a clean restart and writes", rounds: []round{{ids: 100, cleanRestart: true}, {ids: 10}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := &powerLoss{dir: t.TempDir()}
			c := p.open(t)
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
				if r.cleanRestart {
					require.NoError(t, c.Close())
					c = p.open(t)
					require.Equal(t, next, c.Get())
					continue
				}
				c = p.crash(t, c)
				require.GreaterOrEqual(t, c.Get(), next)
				require.LessOrEqual(t, c.Get()-next, uint64(min(sinceCrash+minReservation, maxReservation)))
				sinceCrash = 0
			}
			id, err := c.GetAndInc()
			require.NoError(t, err)
			require.False(t, handedOut[id], "ID %d handed out twice", id)
			require.NoError(t, c.Close())
		})
	}
}

func TestCounterHandsOutNoIDItCouldNotSync(t *testing.T) {
	tests := []struct {
		name string
		sync func(c *Counter) *func() error
	}{
		{name: "file", sync: func(c *Counter) *func() error { return &c.syncFile }},
		{name: "directory", sync: func(c *Counter) *func() error { return &c.syncDir }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { c.Close() })
			sync := tc.sync(c)
			working, failed := *sync, errors.New("disk failed")
			*sync = func() error { return failed }
			_, err = c.GetAndInc()
			require.ErrorIs(t, err, failed)

			*sync = working
			id, err := c.GetAndInc()
			require.NoError(t, err)
			require.Equal(t, uint64(0), id)
		})
	}
}

func TestCounterGetDoesNotWaitForAReservation(t *testing.T) {
	c, err := New(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	entered, unblock := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(release)
	c.syncFile = func() error {
		close(entered)
		<-unblock
		return nil
	}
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
			t.Fatal("Get waited for a reservation's sync")
		}
	}
	release()
	require.NoError(t, <-done)
	require.Equal(t, uint64(1), c.Get())
}
