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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/noop"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
)

func TestVectorIndexQueueDeleteUsesDeleteMultiForSyncMultivectorIndex(t *testing.T) {
	index := newRecordingMultiVectorIndex()
	queue := &VectorIndexQueue{vectorIndex: index}

	err := queue.Delete(10, 11)

	require.NoError(t, err)
	require.Empty(t, index.deleteCalls)
	require.Equal(t, [][]uint64{{10, 11}}, index.deleteMultiCalls)
}

func TestVectorIndexQueueMultiDeleteTaskUsesDeleteMulti(t *testing.T) {
	index := newRecordingMultiVectorIndex()
	task := &Task[[][]float32]{
		op:  vectorIndexQueueMultiDeleteOp,
		id:  12,
		idx: index,
	}

	err := task.Execute(context.Background())

	require.NoError(t, err)
	require.Empty(t, index.deleteCalls)
	require.Equal(t, [][]uint64{{12}}, index.deleteMultiCalls)
}

func TestVectorIndexQueueMultiDeleteTaskGroupUsesDeleteMulti(t *testing.T) {
	index := newRecordingMultiVectorIndex()
	taskGroup := &TaskGroup[[][]float32]{
		op:  vectorIndexQueueMultiDeleteOp,
		ids: []uint64{13, 14},
		idx: index,
	}

	err := taskGroup.Execute(context.Background())

	require.NoError(t, err)
	require.Empty(t, index.deleteCalls)
	require.Equal(t, [][]uint64{{13, 14}}, index.deleteMultiCalls)
}

type recordingMultiVectorIndex struct {
	*noop.Index

	deleteCalls      [][]uint64
	deleteMultiCalls [][]uint64
}

func newRecordingMultiVectorIndex() *recordingMultiVectorIndex {
	return &recordingMultiVectorIndex{Index: noop.NewIndex()}
}

func (r *recordingMultiVectorIndex) Delete(ids ...uint64) error {
	r.deleteCalls = append(r.deleteCalls, append([]uint64(nil), ids...))
	return nil
}

func (r *recordingMultiVectorIndex) DeleteMulti(ids ...uint64) error {
	r.deleteMultiCalls = append(r.deleteMultiCalls, append([]uint64(nil), ids...))
	return nil
}

func (r *recordingMultiVectorIndex) Multivector() bool {
	return true
}

// The index keeps part of its data in the shard's buckets (e.g. multivector
// mappings), so the hook writes their logs out before flushing the index, and
// before the queue removes the chunk.
func TestVectorIndexQueueOnBatchProcessedWritesLSMLogs(t *testing.T) {
	store := testinghelpers.NewDummyStore(t)
	require.NoError(t, store.CreateOrLoadBucket(t.Context(), "mappings", lsmkv.WithStrategy(lsmkv.StrategyReplace)))
	bucket := store.Bucket("mappings")
	// small enough to stay in the log's buffer
	require.NoError(t, bucket.Put([]byte("node"), []byte("doc")))
	before := walSize(t, bucket.GetDir())

	var atFlush int64
	index := &flushRecordingIndex{Index: noop.NewIndex(), onFlush: func() {
		atFlush = walSize(t, bucket.GetDir())
	}}
	queue := &VectorIndexQueue{shard: &Shard{store: store}, vectorIndex: index}

	require.NoError(t, queue.OnBatchProcessed())
	require.Greater(t, atFlush, before, "the bucket log was not written out before the index flush")
}

type flushRecordingIndex struct {
	*noop.Index

	onFlush func()
}

func (f *flushRecordingIndex) Flush() error {
	f.onFlush()
	return nil
}

// walSize returns the size on disk of the write-ahead logs in a bucket dir.
func walSize(t *testing.T, dir string) int64 {
	t.Helper()

	paths, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	require.NoError(t, err)

	var size int64
	for _, p := range paths {
		fi, err := os.Stat(p)
		require.NoError(t, err)
		size += fi.Size()
	}
	return size
}

// A vector index queue whose ID is taken fails to open and closes its files.
func TestNewVectorIndexQueueWhoseIDIsTaken(t *testing.T) {
	ctx := testCtx()
	class := &models.Class{Class: "QueueIDTaken"}
	shd, _ := testShardWithSettings(t, ctx, class, hnsw.NewDefaultUserConfig(), false, true, true)
	shard := underlyingShard(t, shd)
	index, ok := shard.GetVectorIndex("")
	require.True(t, ok)

	objs := createRandomObjects(getRandomSeed(), class.Class, 1, 8)
	require.NoError(t, shard.PutObject(ctx, objs[0]))
	chunks, err := filepath.Glob(filepath.Join(shard.path(), "*.queue.d", "chunk-*.bin"))
	require.NoError(t, err)
	require.NotEmpty(t, chunks)
	openBefore := openDescriptorCount(t, chunks[len(chunks)-1])

	_, err = NewVectorIndexQueue(shard, "", index)
	require.Error(t, err)
	require.Equal(t, openBefore, openDescriptorCount(t, chunks[len(chunks)-1]), "the refused queue left its chunk open")
}

func TestVectorIndexQueueMultiVectorRecordKeepsEveryToken(t *testing.T) {
	tokens := func(n int) [][]float32 {
		out := make([][]float32, n)
		for i := range out {
			out[i] = []float32{float32(i), 0.5}
		}
		return out
	}
	decoder := &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}

	for _, n := range []int{1, 2, math.MaxUint16, math.MaxUint16 + 1, math.MaxUint16 + 2} {
		t.Run(fmt.Sprintf("%d tokens", n), func(t *testing.T) {
			want := tokens(n)
			buf, err := encodeVector(nil, &common.Vector[[][]float32]{ID: 42, Vector: want})
			require.NoError(t, err)

			got, err := decoder.DecodeTask(buf)
			require.NoError(t, err)
			task := got.(*Task[[][]float32])
			require.Equal(t, vectorIndexQueueMultiInsertOp, task.Op())
			require.Equal(t, uint64(42), task.Key())
			require.Len(t, task.vector, n)
			require.Equal(t, want, task.vector)
		})
	}
}

// Records queued before the token count went to 4 bytes must still decode.
func TestVectorIndexQueueDecodesMultiVectorRecordWithTwoByteTokenCount(t *testing.T) {
	buf := []byte{
		vectorIndexQueueLegacyMultiInsertOp,
		0, 0, 0, 0, 0, 0, 0, 42, // doc ID
		0, 2, // token count
		0, 2, 0x3F, 0, 0, 0, 0x3F, 0x80, 0, 0, // token 1: 2 dimensions, 0.5 and 1.0
		0, 2, 0x3F, 0x80, 0, 0, 0x3F, 0, 0, 0, // token 2: 1.0 and 0.5
	}
	decoder := &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}

	got, err := decoder.DecodeTask(buf)

	require.NoError(t, err)
	task := got.(*Task[[][]float32])
	require.Equal(t, vectorIndexQueueMultiInsertOp, task.Op())
	require.Equal(t, uint64(42), task.Key())
	require.Equal(t, [][]float32{{0.5, 1}, {1, 0.5}}, task.vector)
}

// A corrupt token count must fail the record, not size a huge allocation.
func TestVectorIndexQueueRefusesMultiVectorRecordCountingMoreTokensThanItHolds(t *testing.T) {
	buf := []byte{
		vectorIndexQueueMultiInsertOp,
		0, 0, 0, 0, 0, 0, 0, 42, // doc ID
		0xFF, 0xFF, 0xFF, 0xFF, // token count
		0, 1, 0x3F, 0, 0, 0, // a single token: 1 dimension, 0.5
	}
	decoder := &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}

	_, err := decoder.DecodeTask(buf)

	require.ErrorContains(t, err, "4294967295 tokens")
}

// legacyMultiVectorRecord writes a record the way the 2-byte encoder did,
// with count as the token count.
func legacyMultiVectorRecord(id uint64, tokens [][]float32, count uint16) []byte {
	buf := []byte{vectorIndexQueueLegacyMultiInsertOp}
	buf = binary.BigEndian.AppendUint64(buf, id)
	buf = binary.BigEndian.AppendUint16(buf, count)
	for _, token := range tokens {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(token)))
		for _, f := range token {
			buf = binary.BigEndian.AppendUint32(buf, math.Float32bits(f))
		}
	}
	return buf
}

// Records queued before the upgrade hold every token, but the 2-byte count
// wrapped past 65,535: the tokens themselves give the real count.
func TestVectorIndexQueueDecodesLegacyMultiVectorRecordWithWrappedTokenCount(t *testing.T) {
	decoder := &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}

	for _, n := range []int{math.MaxUint16 + 1, math.MaxUint16 + 2} {
		t.Run(fmt.Sprintf("%d tokens", n), func(t *testing.T) {
			want := make([][]float32, n)
			for i := range want {
				want[i] = []float32{float32(i), 0.5}
			}

			got, err := decoder.DecodeTask(legacyMultiVectorRecord(42, want, uint16(n)))

			require.NoError(t, err)
			task := got.(*Task[[][]float32])
			require.Len(t, task.vector, n)
			require.Equal(t, want, task.vector)
		})
	}
}

func TestVectorIndexQueueRefusesLegacyMultiVectorRecordThatDisagreesWithItsCount(t *testing.T) {
	tokens := [][]float32{{0.5, 1}, {1, 0.5}}
	decoder := &vectorIndexQueueDecoder{q: &VectorIndexQueue{}}

	for name, buf := range map[string][]byte{
		"count above the tokens": legacyMultiVectorRecord(42, tokens, 3),
		"count below the tokens": legacyMultiVectorRecord(42, tokens, 1),
		"token cut short":        legacyMultiVectorRecord(42, tokens, 2)[:9+2+2+4+2+4],
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decoder.DecodeTask(buf)
			require.Error(t, err)
		})
	}
}
