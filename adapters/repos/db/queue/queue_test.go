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

package queue

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewDiskQueue(t *testing.T) {
	tempDir := t.TempDir()

	s := makeScheduler(t)

	q, err := NewDiskQueue(DiskQueueOptions{
		ID:        "test_queue",
		Scheduler: s,
		Logger:    newTestLogger(), Dir: tempDir,
		TaskDecoder: &mockTaskDecoder{},
	})
	require.NoError(t, err)
	require.NotNil(t, q)
	require.Equal(t, "test_queue", q.ID())
}

func TestShardQueueIDsOfDifferentNamesDiffer(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b [3]string // collection, shard, vector index
	}{
		{name: "same tenant in two collections", a: [3]string{"Docs", "t0", "main"}, b: [3]string{"Notes", "t0", "main"}},
		{name: "underscore moved from tenant to vector", a: [3]string{"Docs", "acme", "body_title"}, b: [3]string{"Docs", "acme_body", "title"}},
		{name: "underscore moved from collection to tenant", a: [3]string{"Foo_bar", "x", "main"}, b: [3]string{"Foo", "bar_x", "main"}},
		{name: "namespaced collections", a: [3]string{"ns-a:Docs", "t0", "main"}, b: [3]string{"ns-b:Docs", "t0", "main"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotEqual(t,
				ShardQueueID("kind", tc.a[0], tc.a[1], tc.a[2]),
				ShardQueueID("kind", tc.b[0], tc.b[1], tc.b[2]))
		})
	}
}

func TestQueuePush(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	t.Run("a few tasks", func(t *testing.T) {
		q := makeQueue(t, s, discardExecutor())
		pushMany(t, q, 1, 100, 200, 300)
		require.Equal(t, int64(3), q.Size())
		q.Close(t.Context())
	})

	t.Run("push when closed", func(t *testing.T) {
		q := makeQueue(t, s, discardExecutor())

		err := q.Close(t.Context())
		require.NoError(t, err)

		err = q.Push(makeRecord(1, 100))
		require.Error(t, err)
	})

	t.Run("lazily creates chunk", func(t *testing.T) {
		q := makeQueue(t, s, discardExecutor())

		entries, err := os.ReadDir(q.dir)
		require.NoError(t, err)

		require.Len(t, entries, 0)

		err = q.Push(makeRecord(1, 100))
		require.NoError(t, err)

		entries, err = os.ReadDir(q.dir)
		require.NoError(t, err)

		require.Len(t, entries, 1)
	})

	t.Run("re-open", func(t *testing.T) {
		dir := t.TempDir()
		decoder := &mockTaskDecoder{}
		q, err := NewDiskQueue(DiskQueueOptions{
			ID:           "test_queue",
			Scheduler:    s,
			Logger:       newTestLogger(),
			Dir:          dir,
			TaskDecoder:  decoder,
			StaleTimeout: 500 * time.Millisecond,
			ChunkSize:    50,
		})
		require.NoError(t, err)
		err = q.Init()
		require.NoError(t, err)

		pushMany(t, q, 1, 100, 200, 300)

		err = q.Close(t.Context())
		require.NoError(t, err)

		q, err = NewDiskQueue(DiskQueueOptions{
			ID:           "test_queue",
			Scheduler:    s,
			Logger:       newTestLogger(),
			Dir:          dir,
			TaskDecoder:  decoder,
			StaleTimeout: 500 * time.Millisecond,
			ChunkSize:    50,
		})
		require.NoError(t, err)
		err = q.Init()
		require.NoError(t, err)

		require.Equal(t, int64(3), q.Size())

		err = q.Push(makeRecord(1, 100))
		require.NoError(t, err)

		require.Equal(t, int64(4), q.Size())
	})

	t.Run("keeps track of last push time", func(t *testing.T) {
		q := makeQueue(t, s, discardExecutor())

		lpt := q.lastPushTime
		require.NotNil(t, lpt)

		pushMany(t, q, 1, 100, 200, 300)

		lpt = q.lastPushTime
		require.NotNil(t, lpt)

		pushMany(t, q, 1, 400, 500, 600)

		lpt2 := q.lastPushTime
		require.NotEqual(t, lpt, lpt2)
	})

	t.Run("persistence", func(t *testing.T) {
		q := makeQueueSize(t, s, discardExecutor(), 1000)

		// ensure the queue doesn't get processed
		q.Pause(t.Context())

		for i := 0; i < 100; i++ {
			pushMany(t, q, 1, 100, 200, 300)
		}

		err := q.Flush()
		require.NoError(t, err)

		entries, err := os.ReadDir(q.dir)
		require.NoError(t, err)
		require.Len(t, entries, 4)

		// first 3 are full
		for i := 0; i < 3; i++ {
			stat, err := os.Stat(filepath.Join(q.dir, entries[i].Name()))
			require.NoError(t, err)
			require.EqualValues(t, 1001, stat.Size())
		}

		// last one is partial
		stat, err := os.Stat(filepath.Join(q.dir, entries[3].Name()))
		require.NoError(t, err)
		require.EqualValues(t, 949, stat.Size())

		// ensure the last chunk is stale
		time.Sleep(q.staleTimeout)

		// dequeue all tasks
		for i := 0; i < 4; i++ {
			batch, err := q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, batch)

			batch.Done()
		}

		// ensure all chunks are removed
		entries, err = os.ReadDir(q.dir)
		require.NoError(t, err)

		require.Len(t, entries, 0)

		// ensure the queue reports the correct size
		require.EqualValues(t, 0, q.Size())
		require.EqualValues(t, 0, q.diskUsage)
	})
}

func TestQueueDecodeTask(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	t.Run("a few tasks", func(t *testing.T) {
		exec := discardExecutor()
		q := makeQueueSize(t, s, exec, 50)
		// the test dequeues by hand: keep the running scheduler off the queue
		q.Pause(t.Context())

		pushMany(t, q, 1, 100, 200, 300, 400, 500, 600)
		s.Schedule(t.Context())

		entries, err := os.ReadDir(q.dir)
		require.NoError(t, err)
		require.Len(t, entries, 2)

		f, err := os.Open(filepath.Join(q.dir, entries[0].Name()))
		require.NoError(t, err)
		defer f.Close()

		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		require.NotNil(t, batch)
		require.Len(t, batch.Tasks, 3)

		for i := 0; i < 3; i++ {
			task := batch.Tasks[i]
			require.NotNil(t, task)
			require.Equal(t, uint8(1), task.Op())
			require.Equal(t, uint64(100*(i+1)), task.Key())
		}

		require.Equal(t, int64(6), q.Size())
		batch.Done()
		require.Equal(t, int64(3), q.Size())

		// the remaining tasks are in the partial chunk, which is not read
		batch, err = q.DequeueBatch()
		require.NoError(t, err)
		require.Nil(t, batch)

		err = q.Close(t.Context())
		require.NoError(t, err)
	})

	t.Run("many tasks", func(t *testing.T) {
		exec := discardExecutor()
		q := makeQueueSize(t, s, exec, 660)
		q.Pause(t.Context())

		// encode 120 records
		for i := 0; i < 120; i++ {
			err := q.Push(makeRecord(uint8(i), uint64(i+1)))
			require.NoError(t, err)
		}

		// check the number of files
		entries, err := os.ReadDir(q.dir)
		require.NoError(t, err)
		require.Len(t, entries, 3)
		// check if the entry name matches the regex pattern
		require.Regexp(t, `chunk-\d+\.bin`, entries[0].Name())
		require.Regexp(t, `chunk-\d+\.bin`, entries[1].Name())
		require.Regexp(t, `chunk-\d+\.bin`, entries[2].Name())

		// check the content of the files
		checkContent := func(fName string, size int, start, end int) {
			f, err := os.Open(filepath.Join(q.dir, fName))
			require.NoError(t, err)
			defer f.Close()

			gotSize, err := readChunkHeader(f)
			if size == 0 {
				require.ErrorIs(t, err, io.EOF)
				return
			}
			require.NoError(t, err)
			if gotSize != 0 {
				require.Equal(t, size, int(gotSize))
			}

			buf := bufio.NewReader(f)

			for i := start; i < end; i++ {
				// read the record length
				var rsizeBuf [4]byte
				_, err := io.ReadFull(buf, rsizeBuf[:])
				require.NoError(t, err)
				rSize := binary.BigEndian.Uint32(rsizeBuf[:])
				require.Equal(t, uint32(9), rSize)

				// read the record
				var recordBuf [9]byte
				_, err = io.ReadFull(buf, recordBuf[:])
				require.NoError(t, err)
				op := recordBuf[0]
				key := binary.BigEndian.Uint64(recordBuf[1:])
				require.Equal(t, uint8(i), op)
				require.Equal(t, uint64(i+1), key)
			}
		}

		checkContent(entries[0].Name(), 50, 0, 49)
		checkContent(entries[1].Name(), 50, 50, 99)

		// partial file should have 0 records because it was not flushed
		checkContent(entries[2].Name(), 0, 100, 119)

		// flush the queue
		err = q.Flush()
		require.NoError(t, err)

		// check the content of the partial file
		checkContent(entries[2].Name(), 20, 100, 119)

		// check the queue size
		size := q.Size()
		require.EqualValues(t, 120, size)

		// promote the partial file
		err = q.w.Promote()
		require.NoError(t, err)

		// check the number of files
		entries, err = os.ReadDir(q.dir)
		require.NoError(t, err)

		require.Len(t, entries, 3)
		require.Regexp(t, `chunk-\d+\.bin`, entries[0].Name())
		require.Regexp(t, `chunk-\d+\.bin`, entries[1].Name())
		require.Regexp(t, `chunk-\d+\.bin`, entries[2].Name())

		// check the content of the 3rd file
		checkContent(entries[2].Name(), 20, 100, 119)

		// check the queue size again
		size = q.Size()
		require.EqualValues(t, 120, size)

		// promote again, no-op
		err = q.w.Promote()
		require.NoError(t, err)
	})

	t.Run("restart", func(t *testing.T) {
		exec := discardExecutor()
		q := makeQueueSize(t, s, exec, 50)
		// the test dequeues by hand: keep the running scheduler off the queue
		q.Pause(t.Context())

		pushMany(t, q, 1, 100, 200, 300, 400, 500, 600)
		s.Schedule(t.Context())

		entries, err := os.ReadDir(q.dir)
		require.NoError(t, err)
		require.Len(t, entries, 2)

		err = q.Close(t.Context())
		require.NoError(t, err)

		q, err = NewDiskQueue(DiskQueueOptions{
			ID:           "test_queue",
			Scheduler:    s,
			Logger:       newTestLogger(),
			Dir:          q.dir,
			TaskDecoder:  &mockTaskDecoder{},
			StaleTimeout: 500 * time.Millisecond,
			ChunkSize:    50,
		})
		require.NoError(t, err)

		err = q.Init()
		require.NoError(t, err)

		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		require.NotNil(t, batch)
		require.Len(t, batch.Tasks, 3)

		for i := 0; i < 3; i++ {
			task := batch.Tasks[i]
			require.NotNil(t, task)
			require.Equal(t, uint8(1), task.Op())
			require.Equal(t, uint64(100*(i+1)), task.Key())
		}

		require.Equal(t, int64(6), q.Size())
		batch.Done()
		require.Equal(t, int64(3), q.Size())

		// the remaining tasks are in the partial chunk, which is not read
		batch, err = q.DequeueBatch()
		require.NoError(t, err)
		require.Nil(t, batch)

		err = q.Close(t.Context())
		require.NoError(t, err)
	})
}

func newTestLogger() logrus.FieldLogger {
	logger := logrus.New()
	logger.SetLevel(logrus.DebugLevel)
	return logger
}

func BenchmarkQueuePush(b *testing.B) {
	rec := make([]byte, 10*1024)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d, err := NewDiskQueue(DiskQueueOptions{
			Dir:         filepath.Join(b.TempDir(), "test_queue"),
			ID:          "test_queue",
			Scheduler:   makeScheduler(b),
			TaskDecoder: &mockTaskDecoder{},
		})
		require.NoError(b, err)
		b.StartTimer()

		for j := 0; j < 20_000; j++ {
			d.Push(rec)
		}
	}
}

func TestPartialChunkRecovery(t *testing.T) {
	tests := []struct {
		name     string
		truncate int64
		records  int
	}{
		{"truncate full record", -10, 4},
		{"truncate mid record", -2, 4},
		{"truncate record length", -11, 4},
		{"truncate after header", 13, 0},
		{"empty file", 0, 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := makeScheduler(t, 1)
			s.Start()

			tmpDir := t.TempDir()

			_, e := streamExecutor()
			q := makeQueueWith(t, s, e, 500, tmpDir)

			// write 5 records
			for i := 0; i < 5; i++ {
				err := q.Push(bytes.Repeat([]byte{1}, 10))
				require.NoError(t, err)
			}

			// close the queue to ensure all records are flushed
			err := q.Close(t.Context())
			require.NoError(t, err)

			// ensure there is a chunk file
			entries, err := os.ReadDir(tmpDir)
			require.NoError(t, err)
			require.Len(t, entries, 1)

			stat, err := os.Stat(filepath.Join(tmpDir, entries[0].Name()))
			require.NoError(t, err)
			size := stat.Size()

			// manually corrupt the file
			chunkFile := filepath.Join(tmpDir, entries[0].Name())
			if test.truncate < 0 {
				// truncate the file from the end
				err = os.Truncate(chunkFile, int64(size+test.truncate))
			} else {
				// truncate the file from the beginning
				err = os.Truncate(chunkFile, test.truncate)
			}
			require.NoError(t, err)

			// open the queue again
			// this should not return an error
			q = makeQueueWith(t, s, e, 500, tmpDir)

			err = q.Pause(t.Context())
			require.NoError(t, err)

			// manually promote a partial chunk to a full chunk, holding the
			// queue lock like every production caller of Promote does
			q.m.Lock()
			err = q.w.Promote()
			q.m.Unlock()
			require.NoError(t, err)

			batch, err := q.DequeueBatch()
			require.NoError(t, err)
			if test.records == 0 {
				require.Nil(t, batch)
			} else {
				require.NotNil(t, batch)
				require.Len(t, batch.Tasks, test.records)
			}
		})
	}
}

// chunkHeader builds a chunk file header with the given version and record count.
func chunkHeader(version byte, count uint64) []byte {
	buf := make([]byte, chunkHeaderSize)
	copy(buf, magicHeader)
	buf[len(magicHeader)] = version
	binary.BigEndian.PutUint64(buf[len(magicHeader)+1:], count)
	return buf
}

// A crash (power loss, disk full during chunk creation) can leave a chunk file
// with a truncated or garbage header. Such a file must not prevent the queue
// from starting: a file too short to contain a full header provably holds no
// records and should be removed, while a full-size file with unreadable framing
// should be quarantined as .corrupt for forensics. Only a well-formed header
// with an unknown version (likely written by a newer weaviate) should keep
// failing Init, since discarding that data would be wrong.
func TestCorruptChunkHeaderRecovery(t *testing.T) {
	// chunk files created during the test are named chunk-<unixmicro>.bin with
	// a 16-digit timestamp starting with 1. sortsBefore/sortsAfter place the
	// corrupt file on either side of the valid chunk in directory order: the
	// "after" position additionally guards chunkWriter.Open, which adopts the
	// last file in the directory as its write target.
	const (
		sortsBefore = "chunk-1.bin"
		sortsAfter  = "chunk-9999999999999999.bin"
	)

	badMagic := append(bytes.Repeat([]byte("X"), len(magicHeader)), chunkHeader(1, 3)[len(magicHeader):]...)
	badMagic = append(badMagic, 0xDE, 0xAD, 0xBE, 0xEF)

	tests := []struct {
		name            string
		file            string
		content         []byte
		wantInitErr     bool
		wantQuarantined bool
	}{
		{name: "empty file", file: sortsBefore, content: nil},
		{name: "torn header", file: sortsBefore, content: chunkHeader(1, 0)[:2]},
		{name: "torn header almost complete", file: sortsBefore, content: chunkHeader(1, 0)[:12]},
		{name: "torn header sorts last", file: sortsAfter, content: chunkHeader(1, 0)[:5]},
		{name: "bad magic", file: sortsBefore, content: badMagic, wantQuarantined: true},
		{name: "bad magic sorts last", file: sortsAfter, content: badMagic, wantQuarantined: true},
		{name: "unknown version", file: sortsBefore, content: chunkHeader(2, 3), wantInitErr: true},
	}

	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			decoder := discardExecutor()

			// write one sealed chunk with 3 records
			q := makeQueueWith(t, s, decoder, 50, tmpDir)
			q.Pause(t.Context())
			pushMany(t, q, 1, 100, 200, 300)
			err := q.w.Promote()
			require.NoError(t, err)
			err = q.Close(t.Context())
			require.NoError(t, err)

			entries, err := os.ReadDir(tmpDir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			validChunk := filepath.Join(tmpDir, entries[0].Name())

			// simulate a crash that left a chunk file with an unreadable header
			corruptFile := filepath.Join(tmpDir, test.file)
			err = os.WriteFile(corruptFile, test.content, 0o644)
			require.NoError(t, err)

			// reopen the queue
			q, err = NewDiskQueue(DiskQueueOptions{
				ID:           "test_queue",
				Scheduler:    s,
				Logger:       newTestLogger(),
				Dir:          tmpDir,
				TaskDecoder:  decoder,
				StaleTimeout: 500 * time.Millisecond,
				ChunkSize:    50,
			})
			require.NoError(t, err)

			err = q.Init()
			if test.wantInitErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err, "a chunk file with an unreadable header must not prevent the queue from starting")

			// the valid chunk must be untouched and its records still counted
			_, err = os.Stat(validChunk)
			require.NoError(t, err)
			require.EqualValues(t, 3, q.Size())

			if test.wantQuarantined {
				// the corrupt file is set aside for forensics, not deleted
				_, err = os.Stat(corruptFile + ".corrupt")
				require.NoError(t, err, "corrupt chunk should be quarantined as .corrupt")

				// backups must not pick it up
				files, err := q.ListFiles(t.Context(), tmpDir)
				require.NoError(t, err)
				require.Contains(t, files, filepath.Base(validChunk))
				for _, f := range files {
					require.False(t, strings.HasSuffix(f, ".corrupt"), "quarantined chunk should not appear in backup list")
				}
			}

			// either way, the corrupt file no longer blocks the queue's path
			_, err = os.Stat(corruptFile)
			require.ErrorIs(t, err, os.ErrNotExist)

			// the valid records must still be dequeueable
			batch, err := q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, batch)
			require.Len(t, batch.Tasks, 3)
			batch.Done()

			// the queue must accept new pushes
			err = q.Push(makeRecord(1, 400))
			require.NoError(t, err)

			err = q.Close(t.Context())
			require.NoError(t, err)

			// a restart must not trip over what recovery left behind, in
			// particular the writer must not adopt a .corrupt file as its
			// write target
			q, err = NewDiskQueue(DiskQueueOptions{
				ID:           "test_queue",
				Scheduler:    s,
				Logger:       newTestLogger(),
				Dir:          tmpDir,
				TaskDecoder:  decoder,
				StaleTimeout: 500 * time.Millisecond,
				ChunkSize:    50,
			})
			require.NoError(t, err)
			err = q.Init()
			require.NoError(t, err, "restart after recovery must succeed")
			require.EqualValues(t, 1, q.Size())
			err = q.Close(t.Context())
			require.NoError(t, err)
		})
	}
}

// An error opening or reading a chunk file (e.g. permissions, I/O) is not
// evidence of corruption: quarantining or removing the chunk in that case
// could silently drop valid tasks, so initialization must fail fast and leave
// the file untouched.
func TestCorruptChunkHeaderRecoveryUnreadableFile(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission errors are not enforced for root")
	}

	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	tmpDir := t.TempDir()
	decoder := discardExecutor()

	// write one sealed chunk with 3 records
	q := makeQueueWith(t, s, decoder, 50, tmpDir)
	q.Pause(t.Context())
	pushMany(t, q, 1, 100, 200, 300)
	err := q.w.Promote()
	require.NoError(t, err)
	err = q.Close(t.Context())
	require.NoError(t, err)

	entries, err := os.ReadDir(tmpDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	validChunk := filepath.Join(tmpDir, entries[0].Name())

	// make the chunk unreadable: opening it fails with a permission error
	err = os.Chmod(validChunk, 0o000)
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chmod(validChunk, 0o644) })

	q, err = NewDiskQueue(DiskQueueOptions{
		ID:           "test_queue",
		Scheduler:    s,
		Logger:       newTestLogger(),
		Dir:          tmpDir,
		TaskDecoder:  decoder,
		StaleTimeout: 500 * time.Millisecond,
		ChunkSize:    50,
	})
	require.NoError(t, err)

	// the queue must fail fast instead of discarding a chunk it cannot read
	err = q.Init()
	require.Error(t, err, "an unreadable chunk file must fail initialization, not be salvaged")

	// the chunk file must be left untouched
	_, err = os.Stat(validChunk)
	require.NoError(t, err)
	_, err = os.Stat(validChunk + ".corrupt")
	require.ErrorIs(t, err, os.ErrNotExist, "an unreadable chunk file must not be quarantined")
}

// writeSealedChunk creates a queue with a single sealed chunk containing
// 3 records and returns the chunk file path.
func writeSealedChunk(t *testing.T, s *Scheduler, dir string) string {
	t.Helper()

	q := makeQueueWith(t, s, discardExecutor(), 50, dir)
	q.Pause(t.Context())
	pushMany(t, q, 1, 100, 200, 300)
	err := q.w.Promote()
	require.NoError(t, err)
	err = q.Close(t.Context())
	require.NoError(t, err)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	return filepath.Join(dir, entries[0].Name())
}

func patchFile(t *testing.T, path string, off int64, data []byte) {
	t.Helper()

	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	require.NoError(t, err)
	defer f.Close()

	_, err = f.WriteAt(data, off)
	require.NoError(t, err)
}

// The record count in a chunk header and the per-record length prefixes are
// read from disk and may be corrupt. DequeueBatch must not size allocations
// from them unvalidated: a corrupt count panics the scheduler goroutine,
// which is never restarted, silently halting async indexing for every queue
// on the node, and a corrupt length can allocate up to 4GB.
func TestDequeueBatchCorruptChunk(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	newQueue := func(t *testing.T, dir string) *DiskQueue {
		q, err := NewDiskQueue(DiskQueueOptions{
			ID:           "test_queue",
			Scheduler:    s,
			Logger:       newTestLogger(),
			Dir:          dir,
			TaskDecoder:  discardExecutor(),
			StaleTimeout: 500 * time.Millisecond,
			ChunkSize:    50,
		})
		require.NoError(t, err)
		err = q.Init()
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = q.Close(context.Background())
		})
		return q
	}

	t.Run("corrupt record count", func(t *testing.T) {
		tmpDir := t.TempDir()
		chunkFile := writeSealedChunk(t, s, tmpDir)

		// corrupt the header's record count with an absurdly large value
		var countBuf [8]byte
		binary.BigEndian.PutUint64(countBuf[:], math.MaxUint64)
		patchFile(t, chunkFile, int64(len(magicHeader)+1), countBuf[:])

		q := newQueue(t, tmpDir)

		// the corrupt count must not be trusted to size allocations,
		// and the valid records must still be returned
		var batch *Batch
		var err error
		require.NotPanics(t, func() {
			batch, err = q.DequeueBatch()
		})
		require.NoError(t, err)
		require.NotNil(t, batch)
		require.Len(t, batch.Tasks, 3)
		batch.Done()
		require.EqualValues(t, 0, q.Size())
	})

	t.Run("corrupt record length", func(t *testing.T) {
		tmpDir := t.TempDir()
		chunkFile := writeSealedChunk(t, s, tmpDir)

		// corrupt the first record's length prefix, located right after the header
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], 1<<31)
		patchFile(t, chunkFile, int64(len(magicHeader)+1+8), lenBuf[:])

		q := newQueue(t, tmpDir)

		// the corrupt length must be quarantined before any allocation
		// so the queue does not get stuck on a bad sealed chunk.
		var batch *Batch
		var err error
		require.NotPanics(t, func() {
			batch, err = q.DequeueBatch()
		})
		require.NoError(t, err)
		require.Nil(t, batch)
		_, err = os.Stat(chunkFile + ".corrupt")
		require.NoError(t, err, "corrupt chunk should be quarantined as .corrupt")
		_, err = os.Stat(chunkFile)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.EqualValues(t, 0, q.Size())

		batch, err = q.DequeueBatch()
		require.NoError(t, err)
		require.Nil(t, batch)
	})
}

// A sealed chunk can be torn mid-file by a crash (e.g. power loss before its
// tail reached disk). The records before the tear are still valid and must be
// salvaged, and the file must be quarantined: otherwise the chunk is never
// removed and its records stay counted, so the queue never drains and the
// shard reports INDEXING forever.
func TestDequeueBatchTornChunk(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	truncateBy := func(t *testing.T, path string, delta int64) {
		t.Helper()

		fi, err := os.Stat(path)
		require.NoError(t, err)
		err = os.Truncate(path, fi.Size()+delta)
		require.NoError(t, err)
	}

	// each record is 4 bytes of length prefix + 9 bytes of payload
	tests := []struct {
		name    string
		corrupt func(t *testing.T, path string)
		tasks   int
	}{
		{
			name: "torn mid record",
			corrupt: func(t *testing.T, path string) {
				truncateBy(t, path, -2)
			},
			tasks: 2,
		},
		{
			name: "torn mid length prefix",
			corrupt: func(t *testing.T, path string) {
				truncateBy(t, path, -11)
			},
			tasks: 2,
		},
		{
			name: "torn before first record",
			corrupt: func(t *testing.T, path string) {
				fi, err := os.Stat(path)
				require.NoError(t, err)
				err = os.Truncate(path, fi.Size()-3*13+1)
				require.NoError(t, err)
			},
			tasks: 0,
		},
		{
			name: "zero record length",
			corrupt: func(t *testing.T, path string) {
				// zero out the third record's length prefix
				f, err := os.OpenFile(path, os.O_RDWR, 0o644)
				require.NoError(t, err)
				defer f.Close()
				_, err = f.WriteAt(make([]byte, 4), int64(chunkHeaderSize+2*13))
				require.NoError(t, err)
			},
			tasks: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			decoder := discardExecutor()

			// write one sealed chunk with 3 records
			q := makeQueueWith(t, s, decoder, 50, tmpDir)
			q.Pause(t.Context())
			pushMany(t, q, 1, 100, 200, 300)
			err := q.w.Promote()
			require.NoError(t, err)
			err = q.Close(t.Context())
			require.NoError(t, err)

			entries, err := os.ReadDir(tmpDir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			chunkFile := filepath.Join(tmpDir, entries[0].Name())

			test.corrupt(t, chunkFile)

			// reopen the queue: the header is intact, so the chunk is listed
			// with its full record count
			q, err = NewDiskQueue(DiskQueueOptions{
				ID:           "test_queue",
				Scheduler:    s,
				Logger:       newTestLogger(),
				Dir:          tmpDir,
				TaskDecoder:  decoder,
				StaleTimeout: 500 * time.Millisecond,
				ChunkSize:    50,
			})
			require.NoError(t, err)
			err = q.Init()
			require.NoError(t, err)
			require.EqualValues(t, 3, q.Size())

			// the records before the tear must be salvaged
			batch, err := q.DequeueBatch()
			require.NoError(t, err, "a torn chunk must be salvaged, not fail the dequeue")
			if test.tasks == 0 {
				require.Nil(t, batch)
			} else {
				require.NotNil(t, batch)
				require.Len(t, batch.Tasks, test.tasks)

				// a canceled batch is replayed, salvaged records included
				batch.Cancel()
				batch, err = q.DequeueBatch()
				require.NoError(t, err)
				require.NotNil(t, batch)
				require.Len(t, batch.Tasks, test.tasks)
				batch.Done()
			}

			// the torn chunk must be quarantined so it is no longer scheduled
			_, err = os.Stat(chunkFile + ".corrupt")
			require.NoError(t, err, "torn chunk should be quarantined as .corrupt")
			_, err = os.Stat(chunkFile)
			require.ErrorIs(t, err, os.ErrNotExist)

			// its records must no longer be counted, so the queue can drain
			require.EqualValues(t, 0, q.Size())

			batch, err = q.DequeueBatch()
			require.NoError(t, err)
			require.Nil(t, batch)
		})
	}
}

// writeBufferHeld reports whether the queue currently holds a bufio.Writer.
// It takes the queue lock because the scheduler may be promoting a chunk.
func writeBufferHeld(q *DiskQueue) bool {
	q.m.RLock()
	defer q.m.RUnlock()
	return q.w.w.w != nil
}

// recvWithin returns the next executed task key, failing the test instead of
// hanging until the package timeout if the scheduler never dispatches.
func recvWithin(t *testing.T, ch <-chan uint64, d time.Duration) uint64 {
	t.Helper()
	select {
	case key := <-ch:
		return key
	case <-time.After(d):
		t.Fatalf("no task executed within %s", d)
		return 0
	}
}

func TestQueueReleasesWriteBuffer(t *testing.T) {
	t.Parallel()

	t.Run("buffer is returned to the pool once the scheduler drains the queue", func(t *testing.T) {
		t.Parallel()

		s := makeScheduler(t)
		s.Start()
		defer s.Close(t.Context())

		ch, e := streamExecutor()
		q := makeQueue(t, s, e)

		pushMany(t, q, 1, 100, 200, 300)
		require.True(t, writeBufferHeld(q))

		// let the scheduler promote the stale partial chunk and run the tasks
		for i := 0; i < 3; i++ {
			recvWithin(t, ch, 5*time.Second)
		}
		require.Eventually(t, func() bool { return q.Size() == 0 }, 5*time.Second, 10*time.Millisecond)

		// an idle queue must not keep its 256 KiB buffer
		require.Eventually(t, func() bool { return !writeBufferHeld(q) }, 5*time.Second, 10*time.Millisecond)

		// the queue keeps working after the release
		pushMany(t, q, 1, 400)
		require.True(t, writeBufferHeld(q))
		require.Equal(t, uint64(400), recvWithin(t, ch, 5*time.Second))
		require.Eventually(t, func() bool { return q.Size() == 0 }, 5*time.Second, 10*time.Millisecond)
		require.Eventually(t, func() bool { return !writeBufferHeld(q) }, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("buffer is returned to the pool on close", func(t *testing.T) {
		t.Parallel()

		s := makeScheduler(t)
		s.Start()
		defer s.Close(t.Context())

		q := makeQueue(t, s, discardExecutor())
		q.Pause(t.Context()) // keep the scheduler away so the buffer stays allocated
		pushMany(t, q, 1, 100)
		require.True(t, writeBufferHeld(q))

		require.NoError(t, q.Close(t.Context()))
		require.False(t, writeBufferHeld(q))
	})
}

func TestQueueListFiles(t *testing.T) {
	ctx := t.Context()
	s := makeScheduler(t, 1)
	s.Start()

	tmpDir := t.TempDir()

	_, e := streamExecutor()
	q := makeQueueWith(t, s, e, 100, tmpDir)

	// ListFiles on empty queue
	files, err := q.ListFiles(ctx, tmpDir)
	require.NoError(t, err)
	require.Len(t, files, 0)

	// write 50 records
	for i := 0; i < 50; i++ {
		err := q.Push(bytes.Repeat([]byte{1}, 10))
		require.NoError(t, err)
	}

	// close the queue to ensure all records are flushed
	err = q.Close(t.Context())
	require.NoError(t, err)

	// ensure there is a chunk file
	entries, err := os.ReadDir(tmpDir)
	require.NoError(t, err)
	require.Len(t, entries, 8)

	// ListFiles on non-empty queue
	files, err = q.ListFiles(ctx, tmpDir)
	require.NoError(t, err)
	require.Len(t, files, 8)

	// check that returned file names are relative to basePath
	for i, f := range files {
		require.Equal(t, entries[i].Name(), f)
	}

	// use a different basePath
	p := strings.Split(tmpDir, string(os.PathSeparator))
	base, tail := p[:3], p[3:]
	basePath := strings.Join(base, string(os.PathSeparator))
	files, err = q.ListFiles(ctx, basePath)
	require.NoError(t, err)
	require.Len(t, files, 8)

	// check that returned file names are relative to new basePath
	for i, f := range files {
		expected := strings.Join(append(tail, entries[i].Name()), string(os.PathSeparator))
		require.Equal(t, expected, f)
	}
}

func TestEnableMaintenanceMode(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	q := makeQueueSize(t, s, discardExecutor(), 50)
	q.Pause(t.Context())

	pushMany(t, q, 1, 100, 200, 300)
	err := q.Flush()
	require.NoError(t, err)

	// ensure the partial chunk is promoted
	time.Sleep(q.staleTimeout)
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)

	// record the chunk file path before Done
	entries, err := os.ReadDir(q.dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	chunkFile := filepath.Join(q.dir, entries[0].Name())

	initialCount := q.recordCount
	initialUsage := q.diskUsage

	// enable maintenance mode and mark batch done
	q.EnableMaintenanceMode()
	batch.Done()

	// chunk file must still exist on disk
	_, err = os.Stat(chunkFile)
	require.NoError(t, err, "chunk file should still exist when in maintenance mode")

	// tombstone must exist
	tombstonePath := chunkFile + ".processed"
	_, err = os.Stat(tombstonePath)
	require.NoError(t, err, "tombstone file should exist")

	// counters must be decremented
	require.Less(t, q.recordCount, initialCount)
	require.Less(t, q.diskUsage, initialUsage)
}

func TestDisableMaintenanceMode(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	q := makeQueueSize(t, s, discardExecutor(), 50)
	q.Pause(t.Context())

	pushMany(t, q, 1, 100, 200, 300)
	err := q.Flush()
	require.NoError(t, err)

	time.Sleep(q.staleTimeout)
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)

	entries, err := os.ReadDir(q.dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	chunkFile := filepath.Join(q.dir, entries[0].Name())
	tombstonePath := chunkFile + ".processed"

	q.EnableMaintenanceMode()
	batch.Done()

	// both files exist after maintenance mode+Done
	_, err = os.Stat(chunkFile)
	require.NoError(t, err)
	_, err = os.Stat(tombstonePath)
	require.NoError(t, err)

	// disable maintenance mode: both files must be gone
	err = q.DisableMaintenanceMode()
	require.NoError(t, err)

	_, err = os.Stat(chunkFile)
	require.ErrorIs(t, err, os.ErrNotExist, "chunk file should be deleted after disabling maintenance mode")

	_, err = os.Stat(tombstonePath)
	require.ErrorIs(t, err, os.ErrNotExist, "tombstone should be deleted after disabling maintenance mode")
}

func TestEnableMaintenanceModeCrashRecovery(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	tmpDir := t.TempDir()
	decoder := &mockTaskDecoder{}
	q := makeQueueWith(t, s, decoder, 50, tmpDir)
	q.Pause(t.Context())

	// push 6 tasks → 2 full chunks (3 each at chunkSize=50)
	pushMany(t, q, 1, 100, 200, 300, 400, 500, 600)
	err := q.Flush()
	require.NoError(t, err)

	err = q.Close(t.Context())
	require.NoError(t, err)

	entries, err := os.ReadDir(tmpDir)
	require.NoError(t, err)
	require.Len(t, entries, 2)

	// simulate crash: manually create a tombstone for the first chunk
	// (as if it was processed during maintenance mode but the process crashed before cleanup)
	firstChunk := filepath.Join(tmpDir, entries[0].Name())
	tombstonePath := firstChunk + ".processed"
	err = os.WriteFile(tombstonePath, []byte{}, 0o644)
	require.NoError(t, err)

	// reopen the queue — Init() should clean up the tombstoned chunk
	q2 := makeQueueWith(t, s, decoder, 50, tmpDir)
	q2.Pause(t.Context())
	require.Equal(t, int64(3), q2.Size()) // only the second chunk remains

	// tombstoned chunk and its tombstone are gone
	_, err = os.Stat(firstChunk)
	require.ErrorIs(t, err, os.ErrNotExist, "tombstoned chunk should be deleted on init")
	_, err = os.Stat(tombstonePath)
	require.ErrorIs(t, err, os.ErrNotExist, "tombstone should be deleted on init")

	// remaining chunk can be dequeued normally
	time.Sleep(q2.staleTimeout)
	batch, err := q2.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Len(t, batch.Tasks, 3)
}

func TestListFilesExcludesTombstoned(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	tmpDir := t.TempDir()
	_, e := streamExecutor()
	q := makeQueueWith(t, s, e, 50, tmpDir)
	q.Pause(t.Context())

	// push 6 tasks → 2 full chunks
	pushMany(t, q, 1, 100, 200, 300, 400, 500, 600)
	err := q.Flush()
	require.NoError(t, err)

	// dequeue and process the first chunk in maintenance mode
	time.Sleep(q.staleTimeout)
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)

	q.EnableMaintenanceMode()
	batch.Done()

	// tombstone must exist, chunk file must still be present
	entries, err := os.ReadDir(tmpDir)
	require.NoError(t, err)
	var tombstoneCount, chunkCount int
	for _, e := range entries {
		if processedChunkFilePattern.MatchString(e.Name()) {
			tombstoneCount++
		} else if chunkFilePattern.Match([]byte(e.Name())) {
			chunkCount++
		}
	}
	require.Equal(t, 1, tombstoneCount, "one tombstone should exist")
	require.Equal(t, 2, chunkCount, "both chunk files should still exist on disk")

	// ListFiles must exclude the tombstoned chunk
	files, err := q.ListFiles(t.Context(), tmpDir)
	require.NoError(t, err)
	require.Len(t, files, 1, "only the unprocessed chunk should appear in backup list")

	for _, f := range files {
		require.False(t, strings.HasSuffix(f, ".processed"), "tombstone should not appear in list")
	}
}

func TestPrepareForBackupReturnsWaitError(t *testing.T) {
	s := makeScheduler(t)
	s.Start()
	defer s.Close(t.Context())

	taskStarted := make(chan struct{})
	releaseTask := make(chan struct{})
	defer close(releaseTask)

	q := makeQueue(t, s, &mockTaskDecoder{
		execFn: func(ctx context.Context, t *mockTask) error {
			close(taskStarted)
			<-releaseTask
			return nil
		},
	})

	err := q.Push(makeRecord(1, 100))
	require.NoError(t, err)
	require.NoError(t, q.Flush())

	<-taskStarted

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err = q.PrepareForBackup(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestQueueForceSwitch(t *testing.T) {
	ctx := t.Context()
	s := makeScheduler(t, 1)
	s.Start()

	tmpDir := t.TempDir()

	_, e := streamExecutor()
	q := makeQueueWith(t, s, e, 100, tmpDir)
	// pause before pushing: a chunk dispatched to the unread stream would
	// keep Pause waiting forever
	q.Pause(t.Context())
	require.NoError(t, q.Wait(ctx))

	// ListFiles on empty queue
	files, err := q.ListFiles(ctx, tmpDir)
	require.NoError(t, err)
	require.Len(t, files, 0)

	// write 50 records
	for i := 0; i < 50; i++ {
		err := q.Push(bytes.Repeat([]byte{1}, 10))
		require.NoError(t, err)
	}

	s.Schedule(ctx)

	// ensure there is a chunk file
	entries, err := os.ReadDir(tmpDir)
	require.NoError(t, err)
	require.Len(t, entries, 8)

	// call ForceSwitch to promote the last chunk
	got, err := q.ForceSwitch(ctx, q.dir)
	require.NoError(t, err)

	// compare
	for i, f := range got {
		require.Equal(t, entries[i].Name(), f)
	}

	// write something
	err = q.Push(bytes.Repeat([]byte{1}, 10))
	require.NoError(t, err)

	// ListFiles
	files, err = q.ListFiles(ctx, tmpDir)
	require.NoError(t, err)
	require.Len(t, files, 9)
}

// TestDequeueBatchFlushesBeforeChunkRemoval ensures that the OnBatchProcessed
// hook (used by the vector index queue to flush the HNSW commit log) runs
// BEFORE the processed chunk file is removed from disk. If the chunk were
// removed first, a crash between removal and flush would lose applied but
// unflushed operations that the queue no longer holds.
func TestDequeueBatchFlushesBeforeChunkRemoval(t *testing.T) {
	s := makeScheduler(t)

	dir := t.TempDir()

	countChunks := func() int {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)

		var n int
		for _, e := range entries {
			if chunkFilePattern.MatchString(e.Name()) {
				n++
			}
		}
		return n
	}

	var flushCalls int
	var chunksAtFlush int

	q, err := NewDiskQueue(DiskQueueOptions{
		ID:           "test_queue",
		Scheduler:    s,
		Logger:       newTestLogger(),
		Dir:          dir,
		TaskDecoder:  discardExecutor(),
		StaleTimeout: 100 * time.Millisecond,
		OnBatchProcessed: func() error {
			flushCalls++
			chunksAtFlush = countChunks()
			return nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, q.Init())

	pushMany(t, q, 1, 100, 200, 300)

	// let the partial chunk become stale so DequeueBatch schedules it
	time.Sleep(q.staleTimeout)

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Len(t, batch.Tasks, 3)

	// the chunk is still on disk while the batch is in flight
	require.Equal(t, 1, countChunks())

	batch.Done()

	require.Equal(t, 1, flushCalls)
	// the flush hook must have observed the processed chunk still on disk
	require.Equal(t, 1, chunksAtFlush, "chunk was removed before OnBatchProcessed ran")
	// once the batch is done, the chunk is removed
	require.Equal(t, 0, countChunks())
}

// TestDequeueBatchKeepsChunkWhenFlushFails ensures that a failed
// OnBatchProcessed hook (a failed index flush) does not remove the processed
// chunk: the chunk is the only durable copy of its ops until a flush succeeds,
// so it must survive and be replayed on a later DequeueBatch — and replayed
// BEFORE any later chunk. Replay is idempotent under re-application, not under
// re-ordering: if a later chunk carries newer ops for the same key, replaying
// the failed chunk after it would re-apply stale ops on top of newer ones.
func TestDequeueBatchKeepsChunkWhenFlushFails(t *testing.T) {
	s := makeScheduler(t)

	dir := t.TempDir()

	countChunks := func() int {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)

		var n int
		for _, e := range entries {
			if chunkFilePattern.MatchString(e.Name()) {
				n++
			}
		}
		return n
	}

	var flushCalls int
	var flushErr error

	q, err := NewDiskQueue(DiskQueueOptions{
		ID:          "test_queue",
		Scheduler:   s,
		Logger:      newTestLogger(),
		Dir:         dir,
		TaskDecoder: discardExecutor(),
		// header (13 bytes) + three 13-byte records fill a chunk, so the
		// fourth push rolls over into a new one
		ChunkSize:    40,
		StaleTimeout: 100 * time.Millisecond,
		OnBatchProcessed: func() error {
			flushCalls++
			return flushErr
		},
	})
	require.NoError(t, err)
	require.NoError(t, q.Init())

	keysOf := func(batch *Batch) []uint64 {
		keys := make([]uint64, 0, len(batch.Tasks))
		for _, task := range batch.Tasks {
			keys = append(keys, task.Key())
		}
		return keys
	}

	// two full chunks scheduled behind each other, plus a partial third
	pushMany(t, q, 1, 100, 200, 300, 400, 500, 600, 700)
	require.Len(t, q.r.chunkList, 2, "expected exactly two full chunks pending")
	require.Equal(t, int64(7), q.Size())

	flushErr = errors.New("flush failed")

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Equal(t, []uint64{100, 200, 300}, keysOf(batch))

	batch.Done()

	require.Equal(t, 1, flushCalls)
	// the failed flush must keep the chunk on disk and in the accounting
	require.Equal(t, 3, countChunks(), "chunk was removed despite the failed flush")
	require.Equal(t, int64(7), q.Size())

	// the failed chunk must be replayed BEFORE the second chunk, or its stale
	// ops would be re-applied on top of the second chunk's newer ones
	flushErr = nil

	batch, err = q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch, "chunk was not rescheduled after the failed flush")
	require.Equal(t, []uint64{100, 200, 300}, keysOf(batch),
		"the failed chunk must be replayed before any later chunk")

	batch.Done()

	require.Equal(t, 2, flushCalls)
	require.Equal(t, int64(4), q.Size())

	// the second chunk follows, untouched by the requeue
	batch, err = q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Equal(t, []uint64{400, 500, 600}, keysOf(batch))

	batch.Done()

	require.Equal(t, 3, flushCalls)
	require.Equal(t, int64(1), q.Size())

	// the partial third chunk drains once it goes stale
	time.Sleep(q.staleTimeout)

	batch, err = q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.Equal(t, []uint64{700}, keysOf(batch))

	batch.Done()

	require.Equal(t, 4, flushCalls)
	require.Equal(t, int64(0), q.Size())
	require.Equal(t, 0, countChunks())
}

// A torn chunk is quarantined only once its salvaged records are flushed:
// until then it is the only copy of them and must be replayed.
func TestDequeueBatchKeepsTornChunkWhenFlushFails(t *testing.T) {
	s := makeScheduler(t)
	dir := t.TempDir()
	path := writeSealedChunk(t, s, dir)
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, fi.Size()-2))

	flushErr := errors.New("flush failed")
	q, err := NewDiskQueue(DiskQueueOptions{
		ID:          "test_queue",
		Scheduler:   s,
		Logger:      newTestLogger(),
		Dir:         dir,
		TaskDecoder: discardExecutor(),
		OnBatchProcessed: func() error {
			return flushErr
		},
	})
	require.NoError(t, err)
	require.NoError(t, q.Init())

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.Len(t, batch.Tasks, 2)
	batch.Done()

	_, err = os.Stat(path)
	require.NoError(t, err, "the chunk was quarantined despite the failed flush")
	require.EqualValues(t, 3, q.Size())

	flushErr = nil
	batch, err = q.DequeueBatch()
	require.NoError(t, err)
	require.Len(t, batch.Tasks, 2)
	batch.Done()

	_, err = os.Stat(path + ".corrupt")
	require.NoError(t, err)
	require.EqualValues(t, 0, q.Size())
}

// TestChunkWriterCreateSameMicrosecond ensures that chunk files, which are
// named after their creation time in microseconds, are created exclusively.
// Without O_EXCL, a second Create in the same microsecond silently reopens the
// existing chunk file and later header writes clobber it.
func TestChunkWriterCreateSameMicrosecond(t *testing.T) {
	stubChunkTime := func(t *testing.T, ts int64) {
		t.Helper()
		prev := chunkTimeNow
		chunkTimeNow = func() int64 { return ts }
		t.Cleanup(func() { chunkTimeNow = prev })
	}

	t.Run("two creates in the same microsecond get distinct files", func(t *testing.T) {
		dir := t.TempDir()
		stubChunkTime(t, 12345)

		w1 := &chunkWriter{dir: dir, logger: newTestLogger(), maxSize: defaultChunkSize}
		require.NoError(t, w1.Create())

		w2 := &chunkWriter{dir: dir, logger: newTestLogger(), maxSize: defaultChunkSize}
		require.NoError(t, w2.Create())

		require.NotEqual(t, w1.f.Name(), w2.f.Name(),
			"second Create reused the first writer's chunk file")

		require.NoError(t, w1.Close())
		require.NoError(t, w2.Close())

		// both chunk files must coexist, each with an intact header
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Len(t, entries, 2)

		for _, e := range entries {
			f, err := os.Open(filepath.Join(dir, e.Name()))
			require.NoError(t, err)
			_, err = readChunkHeader(f)
			require.NoError(t, err, "chunk %s has a corrupt header", e.Name())
			require.NoError(t, f.Close())
		}
	})

	t.Run("existing file at the target name is never reused", func(t *testing.T) {
		dir := t.TempDir()
		stubChunkTime(t, 12345)

		existing := filepath.Join(dir, fmt.Sprintf(chunkFileFmt, int64(12345)))
		content := []byte("pre-existing chunk data that must not be clobbered")
		require.NoError(t, os.WriteFile(existing, content, 0o644))

		w := &chunkWriter{dir: dir, logger: newTestLogger(), maxSize: defaultChunkSize}
		require.NoError(t, w.Create())
		require.NotEqual(t, existing, w.f.Name(),
			"Create reused an existing chunk file")
		require.NoError(t, w.Close())

		got, err := os.ReadFile(existing)
		require.NoError(t, err)
		require.Equal(t, content, got, "existing chunk file was clobbered")
	})
}

// A deployment that ships a smaller per-queue chunk size restarts with the
// old, larger chunks still on disk (sealed and partial). Those legacy
// chunks must drain correctly: a sealed one is dispatched as one (large)
// batch, the adopted partial is sealed and dispatched as-is, and only new
// writes land in chunks of the new size. Nothing may be lost or duplicated.
func TestChunkSizeChangeAcrossRestart(t *testing.T) {
	s := makeScheduler(t)
	dir := t.TempDir()

	// "old" queue: 13-byte header + 13 bytes per record on disk, so 1313
	// bytes seals a chunk at 100 records. 150 records leave one sealed
	// 100-record chunk plus a 50-record partial tail.
	oldQ := makeQueueWith(t, s, discardExecutor(), 1313, dir)
	pushed := make([]uint64, 0, 180)
	for i := uint64(1); i <= 150; i++ {
		require.NoError(t, oldQ.Push(makeRecord(1, i)))
		pushed = append(pushed, i)
	}
	require.NoError(t, oldQ.Flush())
	require.NoError(t, oldQ.Close(context.Background()))

	// restart with ~10-record chunks
	newQ := makeQueueWith(t, s, discardExecutor(), 143, dir)
	t.Cleanup(func() { _ = newQ.Close(context.Background()) })
	require.EqualValues(t, 150, newQ.Size(), "all legacy records must be recovered")

	for i := uint64(151); i <= 180; i++ {
		require.NoError(t, newQ.Push(makeRecord(1, i)))
		pushed = append(pushed, i)
	}
	require.NoError(t, newQ.Flush())
	// let the partial tail become stale so DequeueBatch picks it up
	// (makeQueueWith uses a 500ms stale timeout)
	time.Sleep(600 * time.Millisecond)

	seen := make(map[uint64]int)
	var legacyBatch bool
	for {
		b, err := newQ.DequeueBatch()
		require.NoError(t, err)
		if b == nil {
			break
		}
		if len(b.Tasks) == 100 {
			// the sealed legacy chunk comes through as one large batch
			legacyBatch = true
		}
		var hasPostRestartID bool
		for _, task := range b.Tasks {
			key := task.(*mockTask).key
			if key > 150 {
				hasPostRestartID = true
			}
			seen[key]++
		}
		// records pushed after the restart must land in chunks of the new
		// size: only legacy chunks may exceed it
		if hasPostRestartID {
			require.LessOrEqual(t, len(b.Tasks), 10,
				"post-restart records must be dispatched in new-size chunks")
		}
		b.Done()
	}

	require.True(t, legacyBatch, "the sealed legacy chunk should drain as one batch")
	require.Len(t, seen, 180)
	for _, id := range pushed {
		require.Equal(t, 1, seen[id], "record %d must drain exactly once", id)
	}
	require.EqualValues(t, 0, newQ.Size())
}

// A canceled batch is replayed: its chunk must be read again, before any
// newer chunk.
func TestDiskQueueCanceledBatchIsReadAgain(t *testing.T) {
	keys := func(t *testing.T, b *Batch) []uint64 {
		t.Helper()
		require.NotNil(t, b)
		var res []uint64
		for _, task := range b.Tasks {
			res = append(res, task.Key())
		}
		return res
	}

	tests := []struct {
		name    string
		cancels int
	}{
		{name: "once", cancels: 1},
		// a chunk failing on every turn must not grow the reader's list
		{name: "repeatedly", cancels: 1000},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := makeScheduler(t)
			s.Start()
			defer s.Close(t.Context())

			q := makeQueue(t, s, discardExecutor())
			defer q.Close(t.Context())
			require.NoError(t, q.Pause(t.Context()))

			pushMany(t, q, 1, 1, 2)
			sealChunk(t, q)
			pushMany(t, q, 1, 3, 4)
			sealChunk(t, q)

			for range test.cancels {
				b, err := q.DequeueBatch()
				require.NoError(t, err)
				require.Equal(t, []uint64{1, 2}, keys(t, b))
				b.Cancel()
			}
			require.Len(t, q.r.chunkList, 2)
			require.EqualValues(t, 4, q.Size())

			for _, want := range [][]uint64{{1, 2}, {3, 4}} {
				b, err := q.DequeueBatch()
				require.NoError(t, err)
				require.Equal(t, want, keys(t, b))
				b.Done()
			}

			b, err := q.DequeueBatch()
			require.NoError(t, err)
			require.Nil(t, b)
			require.Zero(t, q.Size())
			require.Empty(t, q.r.chunkList)

			entries, err := os.ReadDir(q.dir)
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

func sealChunk(t *testing.T, q *DiskQueue) {
	t.Helper()

	q.m.Lock()
	defer q.m.Unlock()
	require.NoError(t, q.w.Promote())
}

// A chunk that fails to open must not leave its file open.
func TestChunkOpenFailureClosesFile(t *testing.T) {
	writeBadHeader := func(t *testing.T) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), fmt.Sprintf(chunkFileFmt, 1))
		require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{0xff}, 2*chunkHeaderSize), 0o644))
		return path
	}

	t.Run("cached file", func(t *testing.T) {
		f, err := os.Open(writeBadHeader(t))
		require.NoError(t, err)

		_, err = chunkFromFile(f)
		require.Error(t, err)
		_, err = f.Stat()
		require.ErrorIs(t, err, os.ErrClosed)
	})

	t.Run("file opened by path", func(t *testing.T) {
		path := writeBadHeader(t)
		// a leaked file is only closed when garbage collected
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		// new files get the lowest free descriptor, so leaked ones push it up
		nextFd := func() uintptr {
			f, err := os.Open(path)
			require.NoError(t, err)
			defer f.Close()
			return f.Fd()
		}

		before := nextFd()
		for range 50 {
			_, err := openChunk(path)
			require.Error(t, err)
		}
		require.Less(t, nextFd()-before, uintptr(25), "failed opens leave their file open")
	})
}

// A record that cannot be decoded must not cost the other records of its
// chunk, nor leave the chunk counted after the others are processed.
func TestDequeueBatchUndecodableRecord(t *testing.T) {
	tests := []struct {
		name   string
		panics bool
	}{
		{name: "decoding error"},
		// a decoder may panic on a malformed record instead of failing
		{name: "decoder panic", panics: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := makeScheduler(t)
			s.Start()
			defer s.Close(t.Context())

			q := makeQueueWith(t, s, &undecodableKeyDecoder{key: 2, panics: test.panics}, 0, t.TempDir())
			defer q.Close(t.Context())
			require.NoError(t, q.Pause(t.Context()))

			pushMany(t, q, 1, 1, 2, 3)
			sealChunk(t, q)
			entries, err := os.ReadDir(q.dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			chunkFile := filepath.Join(q.dir, entries[0].Name())

			b, err := q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, b)
			var keys []uint64
			for _, task := range b.Tasks {
				keys = append(keys, task.Key())
			}
			require.Equal(t, []uint64{1, 3}, keys)
			b.Done()

			// the file is kept for inspection, but no longer counted
			_, err = os.Stat(chunkFile + ".corrupt")
			require.NoError(t, err)
			require.Zero(t, q.Size())

			b, err = q.DequeueBatch()
			require.NoError(t, err)
			require.Nil(t, b)
		})
	}
}

// Pending has to see what the workers will get, in the order they get it, on chunks in
// every state a restart can leave them, and it has to leave them there.
func TestPending(t *testing.T) {
	const undecodable = 99
	secondRecord := int64(chunkHeaderSize) + 4 + 9

	truncate := func(cut int64) func(t *testing.T, path string) {
		return func(t *testing.T, path string) {
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(path, info.Size()-cut))
		}
	}

	tests := []struct {
		name   string
		fill   func(t *testing.T, q *DiskQueue)
		damage func(t *testing.T, oldestChunk string)
		panics bool
		stopAt uint64
		want   []uint64
	}{
		{name: "empty queue"},
		{
			name: "partial chunk",
			fill: func(t *testing.T, q *DiskQueue) { pushMany(t, q, 1, 1, 2) },
			want: []uint64{1, 2},
		},
		{
			name: "sealed chunk",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				sealChunk(t, q)
			},
			want: []uint64{1, 2},
		},
		{
			name: "sealed chunks before the partial chunk",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1)
				sealChunk(t, q)
				pushMany(t, q, 1, 2)
				sealChunk(t, q)
				pushMany(t, q, 1, 3)
			},
			want: []uint64{1, 2, 3},
		},
		{
			name: "stops in the first chunk",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				sealChunk(t, q)
				pushMany(t, q, 1, 3)
			},
			stopAt: 1,
			want:   []uint64{1},
		},
		{
			name: "stops in a later chunk",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1)
				sealChunk(t, q)
				pushMany(t, q, 1, 2, 3)
			},
			stopAt: 2,
			want:   []uint64{1, 2},
		},
		{
			name: "passes over a record it can't decode",
			fill: func(t *testing.T, q *DiskQueue) { pushMany(t, q, 1, undecodable, 1) },
			want: []uint64{1},
		},
		{
			name:   "passes over a record the decoder panics on",
			fill:   func(t *testing.T, q *DiskQueue) { pushMany(t, q, 1, undecodable, 1) },
			panics: true,
			want:   []uint64{1},
		},
		{
			name:   "partial chunk torn by a crash",
			fill:   func(t *testing.T, q *DiskQueue) { pushMany(t, q, 1, 1, 2) },
			damage: truncate(2),
			want:   []uint64{1},
		},
		{
			name: "goes on after a sealed chunk that ends early",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				sealChunk(t, q)
				pushMany(t, q, 1, 3)
			},
			damage: truncate(2),
			want:   []uint64{1, 3},
		},
		{
			name: "goes on after a sealed chunk with a corrupt record length",
			fill: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				sealChunk(t, q)
				pushMany(t, q, 1, 3)
			},
			damage: func(t *testing.T, path string) { patchFile(t, path, secondRecord, make([]byte, 4)) },
			want:   []uint64{1, 3},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := makeScheduler(t)
			dir := t.TempDir()
			decoder := &undecodableKeyDecoder{key: undecodable, panics: test.panics}

			q := makeQueueWith(t, s, decoder, 10_000, dir)
			if test.fill != nil {
				test.fill(t, q)
			}
			require.NoError(t, q.Close(t.Context()))

			if test.damage != nil {
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				test.damage(t, filepath.Join(dir, entries[0].Name()))
			}

			q = makeQueueWith(t, s, decoder, 10_000, dir)
			t.Cleanup(func() { require.NoError(t, q.Close(context.Background())) })

			read := func() []uint64 {
				var seen []uint64
				require.NoError(t, q.Pending(func(task Task) bool {
					seen = append(seen, task.Key())
					return task.Key() != test.stopAt
				}))
				return seen
			}

			size := q.Size()
			require.Equal(t, test.want, read())
			require.Equal(t, test.want, read(), "the tasks have to stay in the queue")
			require.Equal(t, size, q.Size())
		})
	}
}

// A damaged chunk has to say what is wrong with it. The record count would give most of
// these away, but only the length check stands between a corrupt length and an
// allocation of that size.
func TestDecodeChunkNamesTheDamage(t *testing.T) {
	const recordSize = 4 + 9
	secondRecord := int64(chunkHeaderSize) + recordSize

	truncate := func(cut int64) func(t *testing.T, path string) {
		return func(t *testing.T, path string) {
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(path, info.Size()-cut))
		}
	}
	setLength := func(length []byte) func(t *testing.T, path string) {
		return func(t *testing.T, path string) { patchFile(t, path, secondRecord, length) }
	}

	tests := []struct {
		name   string
		damage func(t *testing.T, path string)
		want   string
	}{
		{"ends inside a record", truncate(2), "chunk ends mid-record"},
		{"ends inside a record length", truncate(recordSize - 2), "chunk ends mid-record"},
		{"record length of zero", setLength(make([]byte, 4)), "invalid record length"},
		{"record length beyond the payload", setLength([]byte{0xff, 0xff, 0xff, 0xff}), "chunk payload is only"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := makeScheduler(t)
			path := writeSealedChunk(t, s, t.TempDir())
			test.damage(t, path)

			c, err := openChunk(path)
			require.NoError(t, err)
			defer c.Close()

			q := makeQueueWith(t, s, discardExecutor(), 50, t.TempDir())
			t.Cleanup(func() { require.NoError(t, q.Close(context.Background())) })

			tasks, corrupt, err := q.decodeChunk(c)
			require.NoError(t, err)
			require.NotEmpty(t, tasks, "what comes before the damage is still good")
			require.ErrorContains(t, corrupt, test.want)
		})
	}
}

type undecodableKeyDecoder struct {
	mockTaskDecoder
	key    uint64
	panics bool
}

func (d *undecodableKeyDecoder) DecodeTask(data []byte) (Task, error) {
	if binary.BigEndian.Uint64(data[1:]) == d.key {
		if d.panics {
			panic("simulated decoder panic")
		}
		return nil, errors.New("simulated decoding error")
	}
	return d.mockTaskDecoder.DecodeTask(data)
}

// A chunk that cannot be read anymore after startup must be taken out of the
// queue, or its records stay counted and the queue never drains.
func TestDequeueBatchChunkBecameUnreadable(t *testing.T) {
	tests := []struct {
		name   string
		damage func(t *testing.T, path string)
		// read the chunk through the file the reader kept open since it was
		// sealed, rather than reopening it from its path
		keepOpen   bool
		quarantine bool
	}{
		{
			name: "corrupt header",
			damage: func(t *testing.T, path string) {
				patchFile(t, path, 0, bytes.Repeat([]byte{'X'}, len(magicHeader)))
			},
			quarantine: true,
		},
		{
			name: "file removed",
			damage: func(t *testing.T, path string) {
				require.NoError(t, os.Remove(path))
			},
		},
		{
			name: "truncated to zero",
			damage: func(t *testing.T, path string) {
				require.NoError(t, os.Truncate(path, 0))
			},
		},
		{
			name: "truncated to zero while open",
			damage: func(t *testing.T, path string) {
				require.NoError(t, os.Truncate(path, 0))
			},
			keepOpen: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			dir := t.TempDir()

			q := makeQueueWith(t, s, discardExecutor(), 0, dir)
			pushMany(t, q, 1, 1, 2)
			sealChunk(t, q)
			pushMany(t, q, 1, 3, 4)
			sealChunk(t, q)
			if !test.keepOpen {
				require.NoError(t, q.Close(t.Context()))
				q = makeQueueWith(t, s, discardExecutor(), 0, dir)
			}
			defer q.Close(t.Context())
			require.EqualValues(t, 4, q.Size())

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			first := filepath.Join(dir, entries[0].Name())
			test.damage(t, first)

			b, err := q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, b)
			require.Len(t, b.Tasks, 2)
			require.EqualValues(t, 3, b.Tasks[0].Key())
			b.Done()
			require.Zero(t, q.Size())

			b, err = q.DequeueBatch()
			require.NoError(t, err)
			require.Nil(t, b)

			_, err = os.Stat(first)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = os.Stat(first + ".corrupt")
			if test.quarantine {
				require.NoError(t, err, "the chunk is kept for inspection")
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

// An I/O error may be temporary: the chunk stays in the queue to be read
// again, rather than being skipped with its records still counted.
func TestDequeueBatchIOErrorKeepsChunk(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not apply to root")
	}

	// not started: the test dequeues itself
	s := makeScheduler(t)
	dir := t.TempDir()

	q := makeQueueWith(t, s, discardExecutor(), 0, dir)
	pushMany(t, q, 1, 1, 2)
	sealChunk(t, q)
	pushMany(t, q, 1, 3, 4)
	sealChunk(t, q)
	require.NoError(t, q.Close(t.Context()))

	// reopen, so the chunks are read from their path
	q = makeQueueWith(t, s, discardExecutor(), 0, dir)
	defer q.Close(t.Context())

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	first := filepath.Join(dir, entries[0].Name())
	require.NoError(t, os.Chmod(first, 0o000))

	_, err = q.DequeueBatch()
	require.ErrorIs(t, err, os.ErrPermission)
	require.EqualValues(t, 4, q.Size())

	require.NoError(t, os.Chmod(first, 0o644))
	for _, want := range []uint64{1, 3} {
		b, err := q.DequeueBatch()
		require.NoError(t, err)
		require.NotNil(t, b)
		require.EqualValues(t, want, b.Tasks[0].Key())
		b.Done()
	}
	require.Zero(t, q.Size())
}

// A corrupt chunk that cannot be quarantined, e.g. because its directory is
// read-only, must stay in the queue and be quarantined once that succeeds.
func TestDequeueBatchQuarantineFailureKeepsChunk(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not apply to root")
	}

	tests := []struct {
		name    string
		corrupt func(t *testing.T, path string)
	}{
		{
			name: "corrupt header",
			corrupt: func(t *testing.T, path string) {
				patchFile(t, path, 0, bytes.Repeat([]byte{'X'}, len(magicHeader)))
			},
		},
		{
			name: "torn before first record",
			corrupt: func(t *testing.T, path string) {
				require.NoError(t, os.Truncate(path, int64(chunkHeaderSize)+1))
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			dir := t.TempDir()

			q := makeQueueWith(t, s, discardExecutor(), 0, dir)
			pushMany(t, q, 1, 1, 2)
			sealChunk(t, q)
			pushMany(t, q, 1, 3, 4)
			sealChunk(t, q)
			require.NoError(t, q.Close(t.Context()))

			// reopen, so the chunks are read from their path
			q = makeQueueWith(t, s, discardExecutor(), 0, dir)
			defer q.Close(t.Context())

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			first := filepath.Join(dir, entries[0].Name())
			test.corrupt(t, first)

			require.NoError(t, os.Chmod(dir, 0o555))
			t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

			_, err = q.DequeueBatch()
			require.ErrorIs(t, err, os.ErrPermission)
			require.EqualValues(t, 4, q.Size())

			require.NoError(t, os.Chmod(dir, 0o755))
			// a chunk with nothing to salvage is quarantined without a batch
			b, err := q.DequeueBatch()
			require.NoError(t, err)
			if b == nil {
				b, err = q.DequeueBatch()
				require.NoError(t, err)
			}
			require.NotNil(t, b)
			require.EqualValues(t, 3, b.Tasks[0].Key())
			b.Done()
			require.Zero(t, q.Size())

			_, err = os.Stat(first + ".corrupt")
			require.NoError(t, err)
		})
	}
}

// A processed chunk that cannot be removed or quarantined, e.g. because its
// directory is read-only, must stay counted until that succeeds, without its
// records being processed again.
func TestBatchDoneRemovalFailureKeepsChunk(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not apply to root")
	}

	tests := []struct {
		name       string
		corrupt    func(t *testing.T, path string)
		keys       []uint64
		quarantine bool
	}{
		{
			name: "removal",
			keys: []uint64{1, 2},
		},
		{
			name: "quarantine",
			corrupt: func(t *testing.T, path string) {
				fi, err := os.Stat(path)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(path, fi.Size()-2))
			},
			keys:       []uint64{1},
			quarantine: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			dir := t.TempDir()

			q := makeQueueWith(t, s, discardExecutor(), 0, dir)
			pushMany(t, q, 1, 1, 2)
			sealChunk(t, q)
			pushMany(t, q, 1, 3, 4)
			sealChunk(t, q)
			require.NoError(t, q.Close(t.Context()))

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			first := filepath.Join(dir, entries[0].Name())
			if test.corrupt != nil {
				test.corrupt(t, first)
			}

			// reopen, so the chunks are read from their path
			q = makeQueueWith(t, s, discardExecutor(), 0, dir)
			defer q.Close(t.Context())

			b, err := q.DequeueBatch()
			require.NoError(t, err)
			var keys []uint64
			for _, task := range b.Tasks {
				keys = append(keys, task.Key())
			}
			require.Equal(t, test.keys, keys)

			require.NoError(t, os.Chmod(dir, 0o555))
			t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
			b.Done()
			require.EqualValues(t, 4, q.Size())

			// the processed chunk is not read again while it cannot be removed
			_, err = q.DequeueBatch()
			require.ErrorIs(t, err, os.ErrPermission)
			require.EqualValues(t, 4, q.Size())

			require.NoError(t, os.Chmod(dir, 0o755))
			b, err = q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, b)
			require.EqualValues(t, 3, b.Tasks[0].Key())
			b.Done()
			require.Zero(t, q.Size())

			_, err = os.Stat(first)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = os.Stat(first + ".corrupt")
			if test.quarantine {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

// A corrupt chunk whose file disappears before its salvaged records are done
// has nothing left to quarantine: it must leave the queue rather than block
// every later chunk.
func TestBatchDoneMissingCorruptChunk(t *testing.T) {
	// not started: the test dequeues itself
	s := makeScheduler(t)
	dir := t.TempDir()

	q := makeQueueWith(t, s, discardExecutor(), 0, dir)
	pushMany(t, q, 1, 1, 2)
	sealChunk(t, q)
	pushMany(t, q, 1, 3, 4)
	sealChunk(t, q)
	require.NoError(t, q.Close(t.Context()))

	// tear the first chunk mid-record: its first record is salvaged
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	first := filepath.Join(dir, entries[0].Name())
	fi, err := os.Stat(first)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(first, fi.Size()-2))

	// reopen, so the chunks are read from their path
	q = makeQueueWith(t, s, discardExecutor(), 0, dir)
	defer q.Close(t.Context())

	b, err := q.DequeueBatch()
	require.NoError(t, err)
	require.Len(t, b.Tasks, 1)

	require.NoError(t, os.Remove(first))
	b.Done()
	require.EqualValues(t, 2, q.Size())

	b, err = q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, b)
	require.EqualValues(t, 3, b.Tasks[0].Key())
	b.Done()
	require.Zero(t, q.Size())
}

// A chunk cut at a record boundary after startup still has a readable header,
// so nothing fails while reading it. It holds fewer records than its header
// says, so it must be quarantined like a torn chunk, and taking it out of the
// queue must remove exactly what was counted for it.
func TestDequeueBatchChunkTruncatedAtRecordBoundary(t *testing.T) {
	// not started: the test dequeues itself
	s := makeScheduler(t)
	dir := t.TempDir()

	q := makeQueueWith(t, s, discardExecutor(), 0, dir)
	pushMany(t, q, 1, 1, 2)
	sealChunk(t, q)
	pushMany(t, q, 1, 3, 4)
	sealChunk(t, q)
	require.NoError(t, q.Close(t.Context()))

	// reopen, so the chunks are read from their path
	q = makeQueueWith(t, s, discardExecutor(), 0, dir)
	defer q.Close(t.Context())

	// drop the last record: 4 bytes of length prefix + 9 bytes of payload
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	first := filepath.Join(dir, entries[0].Name())
	fi, err := os.Stat(first)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(first, fi.Size()-13))

	for _, want := range [][]uint64{{1}, {3, 4}} {
		b, err := q.DequeueBatch()
		require.NoError(t, err)
		require.NotNil(t, b)
		var keys []uint64
		for _, task := range b.Tasks {
			keys = append(keys, task.Key())
		}
		require.Equal(t, want, keys)
		b.Done()
	}

	_, err = os.Stat(first + ".corrupt")
	require.NoError(t, err, "the cut chunk is kept for inspection")
	require.Zero(t, q.Size())
	q.m.RLock()
	defer q.m.RUnlock()
	// only the writer's new, empty chunk is left
	require.Equal(t, int64(q.w.size), q.diskUsage)
}

// A backup copies the chunk files listed when it starts, while the queue keeps
// processing: a chunk taken out of the queue during the backup must stay on
// disk until the backup completes, even when it is quarantined.
func TestChunkTakenOutDuringBackupStaysOnDisk(t *testing.T) {
	tornChunk := func(t *testing.T, path string) {
		fi, err := os.Stat(path)
		require.NoError(t, err)
		require.NoError(t, os.Truncate(path, fi.Size()-2))
	}

	tests := []struct {
		name        string
		damage      func(t *testing.T, path string)
		noHardLinks bool
		quarantine  bool
	}{
		{
			name:       "torn chunk",
			damage:     tornChunk,
			quarantine: true,
		},
		{
			// the queue moves on, without keeping a quarantined copy
			name:        "torn chunk without hard links",
			damage:      tornChunk,
			noHardLinks: true,
		},
		{
			name: "empty chunk",
			damage: func(t *testing.T, path string) {
				require.NoError(t, os.Truncate(path, 0))
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			dir := t.TempDir()

			q := makeQueueWith(t, s, discardExecutor(), 0, dir)
			pushMany(t, q, 1, 1, 2)
			sealChunk(t, q)
			pushMany(t, q, 1, 3, 4)
			sealChunk(t, q)
			require.NoError(t, q.Close(t.Context()))

			// reopen, so the chunks are read from their path
			q = makeQueueWith(t, s, discardExecutor(), 0, dir)
			defer q.Close(t.Context())

			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			first := filepath.Join(dir, entries[0].Name())
			test.damage(t, first)
			if test.noHardLinks {
				prev := hardLink
				hardLink = func(string, string) error { return errors.ErrUnsupported }
				t.Cleanup(func() { hardLink = prev })
			}

			q.EnableMaintenanceMode()
			for {
				b, err := q.DequeueBatch()
				require.NoError(t, err)
				if b == nil {
					break
				}
				b.Done()
			}
			require.Zero(t, q.Size())

			_, err = os.Stat(first)
			require.NoError(t, err, "a backup may be copying the chunk")
			_, err = os.Stat(first + ".corrupt")
			if test.quarantine {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}

			require.NoError(t, q.DisableMaintenanceMode())
			_, err = os.Stat(first)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = os.Stat(first + ".corrupt")
			if test.quarantine {
				require.NoError(t, err, "the quarantined chunk outlives the backup")
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

// When no record of an intact chunk can be decoded, the decoder is more
// likely broken than the data: the chunk must stay in the queue for a fixed
// binary, not be quarantined with all its records. A single record tells
// nothing about the decoder, so a chunk holding one is quarantined.
func TestDequeueBatchNoDecodableRecord(t *testing.T) {
	tests := []struct {
		name   string
		keys   []uint64
		panics bool
		kept   bool
	}{
		{name: "decoding errors", keys: []uint64{1, 2, 3}, kept: true},
		{name: "decoder panics", keys: []uint64{1, 2, 3}, panics: true, kept: true},
		{name: "single record", keys: []uint64{1}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			q := makeQueueWith(t, s, &brokenDecoder{panics: test.panics}, 0, t.TempDir())
			defer q.Close(t.Context())

			pushMany(t, q, 1, test.keys...)
			sealChunk(t, q)
			entries, err := os.ReadDir(q.dir)
			require.NoError(t, err)
			chunkFile := filepath.Join(q.dir, entries[0].Name())

			b, err := q.DequeueBatch()
			require.Nil(t, b)
			if !test.kept {
				require.NoError(t, err)
				require.Zero(t, q.Size())
				_, err = os.Stat(chunkFile + ".corrupt")
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.EqualValues(t, len(test.keys), q.Size())

			// a fixed decoder processes the chunk
			q.taskDecoder = discardExecutor()
			b, err = q.DequeueBatch()
			require.NoError(t, err)
			require.NotNil(t, b)
			require.Len(t, b.Tasks, len(test.keys))
			b.Done()
			require.Zero(t, q.Size())

			entries, err = os.ReadDir(q.dir)
			require.NoError(t, err)
			require.Empty(t, entries, "nothing is quarantined")
		})
	}
}

type brokenDecoder struct {
	panics bool
}

func (d *brokenDecoder) DecodeTask([]byte) (Task, error) {
	if d.panics {
		panic("simulated decoder panic")
	}
	return nil, errors.New("simulated decoding error")
}

// The chunk the writer resumes after a restart must be counted with the size
// it has once the writer opened it: the writer cuts a torn last record off a
// partial chunk, and starts a new chunk, with its header, after a sealed one.
func TestDiskUsageAcrossRestart(t *testing.T) {
	tests := []struct {
		name   string
		before func(t *testing.T, q *DiskQueue)
	}{
		{
			name: "partial chunk with a torn last record",
			before: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				path := q.w.f.Name()
				require.NoError(t, q.Close(t.Context()))
				fi, err := os.Stat(path)
				require.NoError(t, err)
				require.NoError(t, os.Truncate(path, fi.Size()-2))
			},
		},
		{
			name: "sealed last chunk",
			before: func(t *testing.T, q *DiskQueue) {
				pushMany(t, q, 1, 1, 2)
				sealChunk(t, q)
				require.NoError(t, q.Close(t.Context()))
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// not started: the test dequeues itself
			s := makeScheduler(t)
			dir := t.TempDir()

			test.before(t, makeQueueWith(t, s, discardExecutor(), 0, dir))

			q := makeQueueWith(t, s, discardExecutor(), 0, dir)
			defer q.Close(t.Context())
			pushMany(t, q, 1, 3)
			sealChunk(t, q)

			for {
				b, err := q.DequeueBatch()
				require.NoError(t, err)
				if b == nil {
					break
				}
				b.Done()
			}

			require.Zero(t, q.Size())
			q.m.RLock()
			defer q.m.RUnlock()
			require.Zero(t, q.diskUsage)
		})
	}
}

// A backup seals the writer's chunk even when it holds no record. If the
// queue restarts before reading it, that chunk is not the last one, so the
// writer does not resume it: it must not be left on disk forever.
func TestStartupRemovesStrayEmptyChunk(t *testing.T) {
	// not started: the test dequeues itself
	s := makeScheduler(t)
	dir := t.TempDir()

	q := makeQueueWith(t, s, discardExecutor(), 0, dir)
	pushMany(t, q, 1, 1, 2)
	sealChunk(t, q)
	require.NoError(t, q.Close(t.Context()))

	// after the restart, the writer starts an empty chunk, sealed as is
	q = makeQueueWith(t, s, discardExecutor(), 0, dir)
	empty := q.w.f.Name()
	sealChunk(t, q)
	pushMany(t, q, 1, 3)
	require.NoError(t, q.Close(t.Context()))

	q = makeQueueWith(t, s, discardExecutor(), 0, dir)
	defer q.Close(t.Context())
	_, err := os.Stat(empty)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.EqualValues(t, 3, q.Size())

	sealChunk(t, q)
	for {
		b, err := q.DequeueBatch()
		require.NoError(t, err)
		if b == nil {
			break
		}
		b.Done()
	}
	require.Zero(t, q.Size())
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// chunksOf returns the chunk files in q's directory, oldest first, and
// whether each carries a .processed tombstone.
func chunksOf(t *testing.T, q *DiskQueue) (chunks []string, tombstoned map[string]bool) {
	t.Helper()
	entries, err := os.ReadDir(q.dir)
	require.NoError(t, err)
	tombstoned = map[string]bool{}
	for _, e := range entries {
		switch {
		case chunkFilePattern.MatchString(e.Name()):
			chunks = append(chunks, filepath.Join(q.dir, e.Name()))
		case processedChunkFilePattern.MatchString(e.Name()):
			tombstoned[filepath.Join(q.dir, strings.TrimSuffix(e.Name(), ".processed"))] = true
		}
	}
	return chunks, tombstoned
}

// retainedStart is the path of the first chunk q's retention keeps.
func retainedStart(q *DiskQueue) string {
	return chunkPath(q.dir, q.retainedFrom)
}

// processNext dequeues the next batch and marks it done.
func processNext(t *testing.T, q *DiskQueue) {
	t.Helper()
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.NotNil(t, batch)
	batch.Done()
}

// A retention keeps every processed chunk from where it started, while the
// consumer moves past it, and its release deletes them.
func TestRetention_KeepsProcessedChunksUntilReleased(t *testing.T) {
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	// three chunks of three records, the last one still being written
	pushMany(t, q, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9)
	chunks, _ := chunksOf(t, q)
	require.Len(t, chunks, 3)

	err := q.Retain()
	require.NoError(t, err)
	assert.Equal(t, chunks[0], retainedStart(q))

	processNext(t, q)
	processNext(t, q)
	kept, tombstoned := chunksOf(t, q)
	assert.Equal(t, chunks, kept, "processed chunks stay on disk")
	assert.True(t, tombstoned[chunks[0]])
	assert.True(t, tombstoned[chunks[1]])
	assert.False(t, tombstoned[chunks[2]])
	assert.EqualValues(t, 3, q.Size(), "the consumer moved past the kept chunks")

	require.NoError(t, q.ReleaseRetention())
	kept, tombstoned = chunksOf(t, q)
	assert.Equal(t, chunks[2:], kept)
	assert.Empty(t, tombstoned)
	require.NoError(t, q.ReleaseRetention(), "a second release is a no-op")

	// without a retention a processed chunk goes at once
	time.Sleep(q.staleTimeout)
	processNext(t, q)
	kept, _ = chunksOf(t, q)
	assert.Empty(t, kept)
}

// A backup and a retention each keep processed chunks; the end of either
// deletes them only once the other is done too.
func TestRetention_AndBackupKeepChunksIndependently(t *testing.T) {
	setup := func(t *testing.T) (*DiskQueue, string) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		pushMany(t, q, 1, 1, 2, 3, 4)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 2)
		err := q.Retain()
		require.NoError(t, err)
		q.EnableMaintenanceMode()
		processNext(t, q)
		return q, chunks[0]
	}
	exists := func(path string) bool {
		_, err := os.Stat(path)
		return err == nil
	}

	t.Run("backup ends first", func(t *testing.T) {
		q, processed := setup(t)
		require.NoError(t, q.DisableMaintenanceMode())
		assert.True(t, exists(processed), "the retention still keeps it")
		require.NoError(t, q.ReleaseRetention())
		assert.False(t, exists(processed))
		assert.False(t, exists(processed+".processed"))
	})

	t.Run("retention ends first", func(t *testing.T) {
		q, processed := setup(t)
		require.NoError(t, q.ReleaseRetention())
		assert.True(t, exists(processed), "the backup still keeps it")
		require.NoError(t, q.DisableMaintenanceMode())
		assert.False(t, exists(processed))
		assert.False(t, exists(processed+".processed"))
	})
}

// A retention starts at the oldest chunk not processed yet, or
// the next chunk the queue creates.
func TestRetention_Start(t *testing.T) {
	t.Run("the oldest chunk not processed yet", func(t *testing.T) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		pushMany(t, q, 1, 1, 2, 3, 4, 5, 6, 7)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 3)
		processNext(t, q)

		err := q.Retain()
		require.NoError(t, err)
		assert.Equal(t, chunks[1], retainedStart(q))
	})

	t.Run("the chunk being written", func(t *testing.T) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		pushMany(t, q, 1, 1)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 1)

		err := q.Retain()
		require.NoError(t, err)
		assert.Equal(t, chunks[0], retainedStart(q))
	})

	t.Run("an empty queue starts at the next chunk name", func(t *testing.T) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		pushMany(t, q, 1, 1, 2, 3, 4)
		processNext(t, q)
		time.Sleep(q.staleTimeout)
		processNext(t, q)
		chunks, _ := chunksOf(t, q)
		require.Empty(t, chunks)

		err := q.Retain()
		require.NoError(t, err)
		pushMany(t, q, 1, 5, 6, 7, 8)
		chunks, _ = chunksOf(t, q)
		require.Len(t, chunks, 2)
		assert.LessOrEqual(t, filepath.Base(retainedStart(q)), filepath.Base(chunks[0]),
			"every chunk created after Retain replays")
	})

	t.Run("a chunk a backup kept from before is not replayed", func(t *testing.T) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		q.EnableMaintenanceMode()
		pushMany(t, q, 1, 1, 2, 3, 4)
		processNext(t, q)
		time.Sleep(q.staleTimeout)
		processNext(t, q)
		kept, tombstoned := chunksOf(t, q)
		require.Len(t, kept, 2)
		require.Len(t, tombstoned, 2, "precondition: the queue is empty but a backup keeps its chunks")

		err := q.Retain()
		require.NoError(t, err)
		pushMany(t, q, 1, 5)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 3)
		for _, c := range kept {
			assert.Less(t, filepath.Base(c), filepath.Base(retainedStart(q)), "a chunk processed before Retain")
		}
		assert.LessOrEqual(t, filepath.Base(retainedStart(q)), filepath.Base(chunks[2]), "a chunk created after Retain")
	})

	t.Run("one retention at a time", func(t *testing.T) {
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		err := q.Retain()
		require.NoError(t, err)
		err = q.Retain()
		require.ErrorContains(t, err, "already retained")
		require.NoError(t, q.ReleaseRetention())
		err = q.Retain()
		require.NoError(t, err)
	})
}

// A chunk a retention keeps stays when its tombstone cannot be created, and
// is kept once it can.
func TestRetention_KeepsAChunkWhoseTombstoneFails(t *testing.T) {
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	// one sealed chunk and no partial one, so nothing turns stale meanwhile
	pushMany(t, q, 1, 1, 2, 3)
	q.m.Lock()
	require.NoError(t, q.w.Promote())
	q.m.Unlock()
	chunks, _ := chunksOf(t, q)
	require.Len(t, chunks, 1)
	err := q.Retain()
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.ReleaseRetention() })

	// a directory where the tombstone goes makes its creation fail
	blocker := chunks[0] + ".processed"
	require.NoError(t, os.Mkdir(blocker, 0o755))
	processNext(t, q)
	assert.FileExists(t, chunks[0], "the retention still needs it")

	require.NoError(t, os.Remove(blocker))
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	require.Nil(t, batch, "the retried removal tombstones the chunk without reading it again")
	kept, tombstoned := chunksOf(t, q)
	assert.Contains(t, kept, chunks[0])
	assert.True(t, tombstoned[chunks[0]])
}

// Chunk names only grow when the clock steps back: replay follows name order,
// and a retention's start is a number in that order.
func TestChunkNamesGrowWhenTheClockStepsBack(t *testing.T) {
	stubChunkTime := func(t *testing.T, ts int64) {
		t.Helper()
		prev := chunkTimeNow
		chunkTimeNow = func() int64 { return ts }
		t.Cleanup(func() { chunkTimeNow = prev })
	}
	seqOf := func(t *testing.T, path string) int64 {
		t.Helper()
		seq, ok := chunkSeq(path)
		require.True(t, ok)
		return seq
	}

	t.Run("after an empty queue's retention start", func(t *testing.T) {
		stubChunkTime(t, 2_000_000)
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		err := q.Retain()
		require.NoError(t, err)
		t.Cleanup(func() { _ = q.ReleaseRetention() })

		stubChunkTime(t, 1_000_000)
		pushMany(t, q, 1, 1)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 1)
		assert.Greater(t, seqOf(t, chunks[0]), seqOf(t, retainedStart(q)))
	})

	t.Run("within a queue", func(t *testing.T) {
		stubChunkTime(t, 2_000_000)
		s := makeScheduler(t)
		q := makeQueueSize(t, s, discardExecutor(), 50)
		pushMany(t, q, 1, 1, 2, 3)
		stubChunkTime(t, 1_000_000)
		pushMany(t, q, 1, 4)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 2)
		assert.Equal(t, int64(2_000_000), seqOf(t, chunks[0]))
		assert.Greater(t, seqOf(t, chunks[1]), seqOf(t, chunks[0]))
	})

	t.Run("across a restart", func(t *testing.T) {
		stubChunkTime(t, 2_000_000)
		s := makeScheduler(t)
		dir := t.TempDir()
		q := makeQueueWith(t, s, discardExecutor(), 50, dir)
		pushMany(t, q, 1, 1, 2, 3)
		require.NoError(t, q.Close(t.Context()))

		stubChunkTime(t, 1_000_000)
		q = makeQueueWith(t, s, discardExecutor(), 50, dir)
		pushMany(t, q, 1, 4)
		chunks, _ := chunksOf(t, q)
		require.Len(t, chunks, 2)
		assert.Equal(t, int64(2_000_000), seqOf(t, chunks[0]))
		assert.Greater(t, seqOf(t, chunks[1]), seqOf(t, chunks[0]))
	})
}

// A release whose cleanup fails stays retained, so retrying it deletes the
// kept chunks.
func TestRetention_ReleaseCanBeRetried(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission errors are not enforced for root")
	}
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	pushMany(t, q, 1, 1, 2, 3, 4)
	chunks, _ := chunksOf(t, q)
	err := q.Retain()
	require.NoError(t, err)
	processNext(t, q)

	// an unreadable directory fails the cleanup
	require.NoError(t, os.Chmod(q.dir, 0o300))
	t.Cleanup(func() { _ = os.Chmod(q.dir, 0o755) })
	require.Error(t, q.ReleaseRetention())
	require.NoError(t, os.Chmod(q.dir, 0o755))
	assert.FileExists(t, chunks[0])

	require.NoError(t, q.ReleaseRetention())
	assert.NoFileExists(t, chunks[0], "the retry deletes the kept chunk")
	assert.NoFileExists(t, chunks[0]+".processed")
}

// The end of a backup during a retention deletes the chunks the backup kept
// from before the retention, and keeps the ones the retention needs.
func TestRetention_BackupEndDeletesChunksBeforeTheMark(t *testing.T) {
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	q.EnableMaintenanceMode()
	pushMany(t, q, 1, 1, 2, 3, 4, 5, 6, 7)
	chunks, _ := chunksOf(t, q)
	require.Len(t, chunks, 3)
	processNext(t, q) // kept by the backup only

	err := q.Retain()
	require.NoError(t, err)
	require.Equal(t, chunks[1], retainedStart(q))
	processNext(t, q) // kept by both

	require.NoError(t, q.DisableMaintenanceMode())
	kept, tombstoned := chunksOf(t, q)
	assert.Equal(t, chunks[1:], kept)
	assert.False(t, tombstoned[chunks[0]])
	assert.True(t, tombstoned[chunks[1]])
	assert.NoFileExists(t, chunks[0]+".processed")
}

// A processed chunk that cannot be removed keeps its tombstone: without one
// it would be processed again after a restart.
func TestCleanupKeepsTheTombstoneOfAChunkItCannotRemove(t *testing.T) {
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	q.EnableMaintenanceMode()

	// a non-empty directory under a chunk's name cannot be removed
	stuck := chunkPath(q.dir, 1)
	require.NoError(t, os.Mkdir(stuck, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stuck, "f"), nil, 0o644))
	require.NoError(t, os.WriteFile(stuck+".processed", nil, 0o644))

	require.NoError(t, q.DisableMaintenanceMode(), "a backup's end logs a file it cannot remove")
	assert.FileExists(t, stuck+".processed")
}

// A release that cannot remove a kept chunk fails and stays retained, so a
// retry removes it.
func TestRetention_ReleaseFailsOnAChunkItCannotRemove(t *testing.T) {
	s := makeScheduler(t)
	q := makeQueueSize(t, s, discardExecutor(), 50)
	err := q.Retain()
	require.NoError(t, err)

	stuck := chunkPath(q.dir, 1)
	require.NoError(t, os.Mkdir(stuck, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stuck, "f"), nil, 0o644))
	require.NoError(t, os.WriteFile(stuck+".processed", nil, 0o644))

	require.Error(t, q.ReleaseRetention())
	assert.FileExists(t, stuck+".processed")

	require.NoError(t, os.RemoveAll(stuck))
	require.NoError(t, q.ReleaseRetention())
	assert.NoFileExists(t, stuck+".processed", "the retry finishes the cleanup")
}

// taskIDs lists the record IDs of a batch's tasks.
func taskIDs(t *testing.T, batch *Batch) []uint64 {
	t.Helper()
	require.NotNil(t, batch)
	ids := make([]uint64, 0, len(batch.Tasks))
	for _, task := range batch.Tasks {
		ids = append(ids, task.Key())
	}
	return ids
}

// startedScheduler is a running scheduler, which Rewind needs to tell the
// queue is paused.
func startedScheduler(t *testing.T) *Scheduler {
	t.Helper()
	s := makeScheduler(t)
	s.Start()
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// sealedQueue is a paused queue holding the records 1 to 9 in three sealed
// chunks.
func sealedQueue(t *testing.T, s *Scheduler, dir string) *DiskQueue {
	t.Helper()
	q := makeQueueWith(t, s, discardExecutor(), 50, dir)
	require.NoError(t, q.Pause(t.Context()))
	pushMany(t, q, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9)
	q.m.Lock()
	require.NoError(t, q.w.Promote())
	q.m.Unlock()
	return q
}

// Rewind serves everything kept since Retain again, in order and ahead of
// what is still queued.
func TestRewind_ServesKeptChunksAgain(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.Len(t, chunks, 3)
	usage := q.diskUsage

	require.NoError(t, q.Retain())
	processNext(t, q)
	processNext(t, q)
	require.EqualValues(t, 3, q.Size())

	require.NoError(t, q.Rewind())
	_, tombstoned := chunksOf(t, q)
	assert.Empty(t, tombstoned)
	assert.EqualValues(t, 9, q.Size())
	assert.Equal(t, usage, q.diskUsage)

	require.NoError(t, q.ReleaseRetention())
	kept, _ := chunksOf(t, q)
	assert.Equal(t, chunks, kept, "the release leaves what is queued again")

	for _, want := range [][]uint64{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}} {
		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		assert.Equal(t, want, taskIDs(t, batch))
		batch.Done()
	}
	kept, _ = chunksOf(t, q)
	assert.Empty(t, kept, "served chunks are deleted as usual once released")
	assert.Zero(t, q.Size())
	assert.Zero(t, q.diskUsage)
}

// A chunk whose tombstone failed is listed as processed; Rewind makes it
// readable again instead of leaving it to be skipped.
func TestRewind_ServesAChunkWhoseTombstoneFailed(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.NoError(t, q.Retain())

	blocker := chunks[0] + ".processed"
	require.NoError(t, os.Mkdir(blocker, 0o755))
	processNext(t, q)
	require.NoError(t, os.Remove(blocker))

	require.NoError(t, q.Rewind())
	require.NoError(t, q.ReleaseRetention())
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2, 3}, taskIDs(t, batch))
}

// A chunk both listed and tombstoned is queued once. An empty directory as the
// tombstone stands in for a tombstone that failed halfway.
func TestRewind_QueuesAChunkStillListedOnce(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.NoError(t, q.Retain())

	require.NoError(t, os.Mkdir(chunks[0]+".processed", 0o755))
	processNext(t, q)

	require.NoError(t, q.Rewind())
	require.NoError(t, q.ReleaseRetention())
	assert.EqualValues(t, 9, q.Size())
	for _, want := range [][]uint64{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}} {
		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		assert.Equal(t, want, taskIDs(t, batch))
		batch.Done()
	}
	assert.Zero(t, q.Size())
}

// A rewind that cannot list the folder leaves the reader as it was, so the
// queue resumes where it stood rather than serving one kept chunk early.
func TestRewind_ChangesNothingWhenItCannotListTheFolder(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("file permissions do not apply to root")
	}
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.NoError(t, q.Retain())
	// a failed tombstone leaves the first chunk listed as processed
	blocker := chunks[0] + ".processed"
	require.NoError(t, os.Mkdir(blocker, 0o755))
	processNext(t, q)
	require.NoError(t, os.Remove(blocker))

	require.NoError(t, os.Chmod(q.dir, 0o300))
	t.Cleanup(func() { _ = os.Chmod(q.dir, 0o755) })
	require.Error(t, q.Rewind())
	require.NoError(t, os.Chmod(q.dir, 0o755))

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	assert.Equal(t, []uint64{4, 5, 6}, taskIDs(t, batch))
}

// A kept chunk whose header no longer reads is quarantined, and the rest is
// served.
func TestRewind_QuarantinesAKeptChunkWithAnUnreadableHeader(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.NoError(t, q.Retain())
	processNext(t, q)
	processNext(t, q)
	patchFile(t, chunks[0], 0, []byte("XXXX"))

	require.NoError(t, q.Rewind())
	assert.FileExists(t, chunks[0]+".corrupt")
	assert.NoFileExists(t, chunks[0]+".processed")
	assert.EqualValues(t, 6, q.Size())
	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	assert.Equal(t, []uint64{4, 5, 6}, taskIDs(t, batch))
}

// A kept chunk quarantined under a retention has a hard link as its quarantined
// copy. Renaming a file onto its own hard link does nothing, so without
// removing the link the chunk would stay, and as the newest chunk its unreadable
// header would fail the next Init.
func TestRewind_QuarantinesAChunkAlreadyLinked(t *testing.T) {
	setup := func(t *testing.T, s *Scheduler, dir string) (*DiskQueue, string) {
		t.Helper()
		q := sealedQueue(t, s, dir)
		chunks, _ := chunksOf(t, q)
		require.NoError(t, q.Retain())
		processNext(t, q)
		processNext(t, q)
		newest := chunks[2]
		patchFile(t, newest, 0, []byte("XXXX"))
		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		require.Nil(t, batch)
		require.FileExists(t, newest)
		require.FileExists(t, newest+".processed")
		require.FileExists(t, newest+".corrupt")
		return q, newest
	}

	t.Run("on a running queue", func(t *testing.T) {
		s := startedScheduler(t)
		q, newest := setup(t, s, t.TempDir())

		require.NoError(t, q.Rewind())
		assert.NoFileExists(t, newest)
		assert.FileExists(t, newest+".corrupt")
		assert.EqualValues(t, 6, q.Size())
	})

	t.Run("before Init", func(t *testing.T) {
		s := startedScheduler(t)
		dir := t.TempDir()
		q, newest := setup(t, s, dir)
		require.NoError(t, q.Close(t.Context()))

		require.NoError(t, RewindDir(dir))
		q, err := NewDiskQueue(DiskQueueOptions{
			ID:          fmt.Sprintf("test_queue_%d", queueIDCounter.Add(1)),
			Scheduler:   s,
			Logger:      newTestLogger(),
			Dir:         dir,
			TaskDecoder: discardExecutor(),
			ChunkSize:   50,
		})
		require.NoError(t, err)
		require.NoError(t, q.Init())
		assert.NoFileExists(t, newest)
		assert.FileExists(t, newest+".corrupt")
		assert.EqualValues(t, 6, q.Size())
	})
}

// RewindDir saves the kept chunks of a folder no queue opened yet from Init,
// which would delete them. A crash in between repeats it safely.
func TestRewindDir_ResumesAfterARestart(t *testing.T) {
	newQueue := func(t *testing.T, s *Scheduler, dir string) *DiskQueue {
		t.Helper()
		q, err := NewDiskQueue(DiskQueueOptions{
			ID:          fmt.Sprintf("test_queue_%d", queueIDCounter.Add(1)),
			Scheduler:   s,
			Logger:      newTestLogger(),
			Dir:         dir,
			TaskDecoder: discardExecutor(),
			ChunkSize:   50,
		})
		require.NoError(t, err)
		return q
	}
	setup := func(t *testing.T, s *Scheduler) string {
		t.Helper()
		dir := t.TempDir()
		q := sealedQueue(t, s, dir)
		require.NoError(t, q.Retain())
		processNext(t, q)
		require.NoError(t, q.Close(t.Context()))
		return dir
	}

	t.Run("rewound, every chunk is served", func(t *testing.T) {
		s := startedScheduler(t)
		dir := setup(t, s)

		require.NoError(t, RewindDir(dir))
		require.NoError(t, RewindDir(dir), "a crash before the queue opens repeats it")
		q := newQueue(t, s, dir)
		require.NoError(t, q.Init())
		assert.EqualValues(t, 9, q.Size())
		batch, err := q.DequeueBatch()
		require.NoError(t, err)
		assert.Equal(t, []uint64{1, 2, 3}, taskIDs(t, batch))
	})

	t.Run("not rewound, the kept chunk is deleted", func(t *testing.T) {
		s := startedScheduler(t)
		dir := setup(t, s)

		q := newQueue(t, s, dir)
		require.NoError(t, q.Init())
		assert.EqualValues(t, 6, q.Size())
	})

	t.Run("no folder, nothing to rewind", func(t *testing.T) {
		require.NoError(t, RewindDir(filepath.Join(t.TempDir(), "absent")))
	})
}

// A queue not initialized yet is rewound through its folder.
func TestRewind_RefusesAQueueNotInitialized(t *testing.T) {
	q, err := NewDiskQueue(DiskQueueOptions{
		ID:          fmt.Sprintf("test_queue_%d", queueIDCounter.Add(1)),
		Scheduler:   startedScheduler(t),
		Logger:      newTestLogger(),
		Dir:         t.TempDir(),
		TaskDecoder: discardExecutor(),
		ChunkSize:   50,
	})
	require.NoError(t, err)
	require.ErrorContains(t, q.Rewind(), "use RewindDir")
}

// A running queue only rewinds what a retention kept: the tombstones of a
// backup are not its to take.
func TestRewind_RefusesAQueueNotRetained(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	q.EnableMaintenanceMode()
	processNext(t, q)

	require.ErrorContains(t, q.Rewind(), "not retained")
	_, tombstoned := chunksOf(t, q)
	assert.Len(t, tombstoned, 1)
}

// A batch finishing after a rewind would tombstone its chunk out of the
// replay, so a running queue must be paused.
func TestRewind_RefusesAQueueNotPaused(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	require.NoError(t, q.Retain())
	processNext(t, q)
	q.Resume()

	require.ErrorContains(t, q.Rewind(), "not paused")
	_, tombstoned := chunksOf(t, q)
	assert.NotEmpty(t, tombstoned, "the refusal changes nothing")
}

// holdRemovals blocks every removeFile until the returned release is called.
// held receives once per removal reached.
func holdRemovals(t *testing.T) (held <-chan struct{}, release func()) {
	t.Helper()
	reached := make(chan struct{}, 1024)
	done := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(done) }) }
	prev := removeFile
	removeFile = func(path string) error {
		reached <- struct{}{}
		<-done
		return os.Remove(path)
	}
	t.Cleanup(func() {
		release()
		removeFile = prev
	})
	return reached, release
}

// Size is what the scheduler's single loop calls for every queue, and Push
// is every write: neither waits for Rewind's disk work.
func TestRewind_DoesNotBlockSizeOrPush(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	require.NoError(t, q.Retain())
	processNext(t, q)

	held, release := holdRemovals(t)
	rewound := make(chan error, 1)
	go func() { rewound <- q.Rewind() }()
	<-held

	unblocked := make(chan struct{})
	go func() {
		defer close(unblocked)
		_ = q.Size()
		_ = q.Push(makeRecord(1, 10))
	}()
	select {
	case <-unblocked:
	case <-time.After(10 * time.Second):
		t.Fatal("Size or Push waited for Rewind's disk work")
	}

	release()
	require.NoError(t, <-rewound)
	assert.EqualValues(t, 10, q.Size())
}

// A worker finishing a batch of this queue needs rmLock, and workers are
// shared: a release deleting kept chunks must not hold it. What the batch
// tombstones meanwhile goes with the release.
func TestRetention_ReleaseDoesNotBlockAFinishingBatch(t *testing.T) {
	s := makeScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	require.NoError(t, q.Retain())
	processNext(t, q)

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	held, release := holdRemovals(t)
	released := make(chan error, 1)
	go func() { released <- q.ReleaseRetention() }()
	<-held

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		batch.Done()
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the batch waited for the release's deletes")
	}

	release()
	require.NoError(t, <-released)
	assert.NoFileExists(t, chunks[0])
	assert.NoFileExists(t, chunks[1], "tombstoned during the release")
	assert.NoFileExists(t, chunks[1]+".processed")
	assert.FileExists(t, chunks[2])
}

// As for a release: a batch finishing while a backup ends does not wait for
// the deletes.
func TestDisableMaintenanceMode_DoesNotBlockAFinishingBatch(t *testing.T) {
	s := makeScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	chunks, _ := chunksOf(t, q)
	q.EnableMaintenanceMode()
	processNext(t, q)

	batch, err := q.DequeueBatch()
	require.NoError(t, err)
	held, release := holdRemovals(t)
	ended := make(chan error, 1)
	go func() { ended <- q.DisableMaintenanceMode() }()
	<-held

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		batch.Done()
	}()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the batch waited for the backup's deletes")
	}

	release()
	require.NoError(t, <-ended)
	assert.NoFileExists(t, chunks[0])
	assert.NoFileExists(t, chunks[1], "deleted at once: the backup is over")
	assert.NoFileExists(t, chunks[1]+".processed")
}

// A backup may be copying what Rewind would move or re-queue.
func TestRewind_RefusesAQueueInMaintenanceMode(t *testing.T) {
	s := startedScheduler(t)
	q := sealedQueue(t, s, t.TempDir())
	require.NoError(t, q.Retain())
	q.EnableMaintenanceMode()
	processNext(t, q)

	require.ErrorContains(t, q.Rewind(), "maintenance mode")
	_, tombstoned := chunksOf(t, q)
	assert.Len(t, tombstoned, 1, "the refusal changes nothing")

	require.NoError(t, q.DisableMaintenanceMode())
	require.NoError(t, q.Rewind())
	assert.EqualValues(t, 9, q.Size())
}

// A pause that did not wait leaves a batch running, which would tombstone its
// chunk out of the replay.
func TestRewind_RefusesAQueueWithABatchRunning(t *testing.T) {
	started := make(chan struct{}, 16)
	unblock := make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(unblock) }) }
	decoder := &mockTaskDecoder{execFn: func(context.Context, *mockTask) error {
		started <- struct{}{}
		<-unblock
		return nil
	}}

	s := startedScheduler(t)
	// runs before the scheduler's close, which waits for the batch
	t.Cleanup(finish)
	q := makeQueueSize(t, s, decoder, 50)
	require.NoError(t, q.Pause(t.Context()))
	require.NoError(t, q.Retain())
	pushMany(t, q, 1, 1, 2, 3, 4)
	q.Resume()
	<-started

	require.NoError(t, q.Pause(t.Context(), true))
	require.True(t, s.IsQueuePaused(q.id))
	require.ErrorContains(t, q.Rewind(), "still running")

	finish()
	require.NoError(t, q.Wait(t.Context()))
	require.NoError(t, q.Rewind())
}
