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
	stderrors "errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/adapters/repos/db/queue"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/entities/dto"
)

// The op codes are stored in queue records: never renumber them.
const (
	vectorIndexQueueInsertOp uint8 = 1
	vectorIndexQueueDeleteOp uint8 = 2
	// vectorIndexQueueLegacyMultiInsertOp records count tokens on 2 bytes, which
	// wraps at 65,536. They are only read, for records queued before op 5.
	vectorIndexQueueLegacyMultiInsertOp uint8 = 3
	vectorIndexQueueMultiDeleteOp       uint8 = 4
	// vectorIndexQueueMultiInsertOp records count tokens on 4 bytes. Records
	// of both multi-insert ops decode to tasks of this op.
	vectorIndexQueueMultiInsertOp uint8 = 5
)

type VectorIndexQueue struct {
	*queue.DiskQueue

	asyncEnabled bool
	shard        *Shard
	scheduler    *queue.Scheduler
	metrics      *VectorIndexQueueMetrics

	// tracks the dimensions of the vectors in the queue
	dims atomic.Int32

	vectorIndex VectorIndex
}

// geoQueueChunkSize bounds how much work one geo queue batch hands to a
// worker, like the HFresh task queues do. A batch is one chunk file, and a
// geo record is ~23 bytes on disk, so the default 10MB chunk holds ~450k
// points, which the scheduler compresses into a single AddBatch call that
// can occupy a worker for minutes (and with one worker, starve every other
// index queue on the node, weaviate/0-weaviate-issues#670). 24KB ≈ 1000
// points per batch.
const geoQueueChunkSize = 24 * 1024

func NewVectorIndexQueue(
	shard *Shard,
	targetVector string,
	index VectorIndex,
) (*VectorIndexQueue, error) {
	return newVectorIndexQueueWithID(shard, shard.vectorIndexID(targetVector), targetVector, index, 0)
}

// NewGeoIndexQueue creates a VectorIndexQueue for a geo property index.
// It uses a geo-specific ID to avoid the misleading "vectors_" prefix.
func NewGeoIndexQueue(
	shard *Shard,
	propName string,
	index VectorIndex,
) (*VectorIndexQueue, error) {
	return newVectorIndexQueueWithID(shard, geoPropID(propName), "geo_"+propName, index, geoQueueChunkSize)
}

// newVectorIndexQueueWithID builds the queue draining into index. chunkSize
// overrides the DiskQueue's default (10MB) chunk size (0 = default) to bound
// how long one batch occupies a worker.
func newVectorIndexQueueWithID(
	shard *Shard,
	indexID string,
	logLabel string,
	index VectorIndex,
	chunkSize uint64,
) (*VectorIndexQueue, error) {
	viq := VectorIndexQueue{
		shard:        shard,
		scheduler:    shard.scheduler,
		asyncEnabled: shard.index.AsyncIndexingEnabled,
	}
	viq.vectorIndex = index

	logger := shard.index.logger.WithField("component", "vector_index_queue").
		WithField("shard_id", shard.ID()).
		WithField("target_vector", logLabel)

	staleTimeout, _ := time.ParseDuration(os.Getenv("ASYNC_INDEXING_STALE_TIMEOUT"))

	viq.metrics = NewVectorIndexQueueMetrics(logger, shard.promMetrics, shard.index.Config.ClassName.String(), shard.Name(), logLabel)

	q, err := queue.NewDiskQueue(
		queue.DiskQueueOptions{
			ID:        queue.ShardQueueID("vector_index_queue", shard.index.Config.ClassName.String(), shard.Name(), indexID),
			Logger:    logger,
			Scheduler: shard.scheduler,
			Dir:       filepath.Join(shard.path(), fmt.Sprintf("%s.queue.d", indexID)),
			TaskDecoder: &vectorIndexQueueDecoder{
				q: &viq,
			},
			OnBatchProcessed: viq.OnBatchProcessed,
			StaleTimeout:     staleTimeout,
			Metrics:          viq.metrics.QueueMetrics(),
			ChunkSize:        chunkSize,
		},
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create vector index queue")
	}
	viq.DiskQueue = q

	if viq.asyncEnabled {
		err = q.Init()
		if err != nil {
			return nil, errors.Wrap(err, "failed to initialize vector index queue")
		}

		err = shard.scheduler.RegisterQueue(&viq)
		if err != nil {
			err = stderrors.Join(err, q.Close(context.Background()))
			return nil, errors.Wrap(err, "failed to register vector index queue")
		}
	}

	return &viq, nil
}

func (iq *VectorIndexQueue) Close(ctx context.Context) error {
	if iq == nil {
		// the queue is nil when the shard is not fully initialized
		return nil
	}

	return iq.DiskQueue.Close(ctx)
}

func (iq *VectorIndexQueue) Insert(ctx context.Context, vectors ...common.VectorRecord) error {
	if !iq.asyncEnabled {
		return common.AddVectorsToIndex(ctx, vectors, iq.vectorIndex)
	}

	start := time.Now()
	defer iq.metrics.Insert(start, len(vectors))

	var buf []byte
	var err error

	for _, v := range vectors {
		// validate vector
		if err := v.Validate(iq.vectorIndex); err != nil {
			return errors.Wrap(err, "failed to validate")
		}

		// if the index is still empty, ensure the first batch is consistent
		// by keeping track of the dimensions of the vectors.
		if !iq.dims.CompareAndSwap(0, int32(v.Len())) {
			if iq.dims.Load() != int32(v.Len()) {
				return errors.Errorf("inconsistent vector lengths: %d != %d", v.Len(), iq.dims.Load())
			}
		}

		// encode vector
		buf = buf[:0]
		buf, err = encodeVector(buf, v)
		if err != nil {
			return errors.Wrap(err, "failed to encode record")
		}

		err = iq.DiskQueue.Push(buf)
		if err != nil {
			return errors.Wrap(err, "failed to push record to queue")
		}
	}

	return nil
}

func (iq *VectorIndexQueue) Delete(ids ...uint64) error {
	if !iq.asyncEnabled {
		if iq.vectorIndex.Multivector() {
			return iq.vectorIndex.(VectorIndexMulti).DeleteMulti(ids...)
		}
		return iq.vectorIndex.Delete(ids...)
	}

	if iq.vectorIndex.Multivector() {
		return iq.delete(vectorIndexQueueMultiDeleteOp, ids...)
	}
	return iq.delete(vectorIndexQueueDeleteOp, ids...)
}

func (iq *VectorIndexQueue) delete(deleteOperation uint8, ids ...uint64) error {
	start := time.Now()
	defer iq.metrics.Delete(start, len(ids))

	var buf []byte

	for _, id := range ids {
		buf = buf[:0]
		// write the operation
		buf = append(buf, deleteOperation)
		// write the id
		buf = binary.BigEndian.AppendUint64(buf, id)

		err := iq.DiskQueue.Push(buf)
		if err != nil {
			return errors.Wrap(err, "failed to push record to queue")
		}
	}

	return nil
}

func (iq *VectorIndexQueue) Flush() error {
	if iq == nil {
		// the queue is nil when the shard is not fully initialized
		return nil
	}

	if !iq.asyncEnabled {
		return iq.vectorIndex.Flush()
	}

	return iq.DiskQueue.Flush()
}

func (iq *VectorIndexQueue) BeforeSchedule() (skip bool) {
	return iq.checkCompressionSettings()
}

// Flush the vector index after a batch is processed. A non-nil error keeps
// the processed chunk on disk so the queue replays it on a later cycle.
func (iq *VectorIndexQueue) OnBatchProcessed() error {
	// the index keeps part of its data in the shard's buckets (e.g. multivector
	// mappings, compressed vectors, HFresh postings), and its commit log must
	// not reach the file before them
	if store := iq.shard.Store(); store != nil {
		err := store.WriteWALs()
		if err != nil {
			return err
		}
	}

	return iq.vectorIndex.Flush()
}

type upgradableIndexer interface {
	Upgraded() bool
	Upgrade(callback func()) error
	ShouldUpgrade() (bool, int)
	AlreadyIndexed() uint64
	UpgradeInProgress() bool
}

// triggers compression if the index is ready to be upgraded
func (iq *VectorIndexQueue) checkCompressionSettings() (skip bool) {
	ci, ok := iq.vectorIndex.(upgradableIndexer)
	if !ok {
		return false
	}

	shouldUpgrade, shouldUpgradeAt := ci.ShouldUpgrade()
	if !shouldUpgrade || ci.Upgraded() {
		return false
	}

	if ci.AlreadyIndexed() > uint64(shouldUpgradeAt) {
		if iq.shard.AnyActiveMovement() {
			return false
		}

		// Use the scheduler directly instead of DiskQueue.Pause/Resume to avoid
		// deadlocking: this runs inside BeforeSchedule on the scheduler goroutine,
		// and DiskQueue.Pause would call scheduler.Wait which blocks on itself.
		// Safety: the scheduler already checked activeTasks == 0 before calling
		// BeforeSchedule, so no in-flight tasks need to be waited on.
		iq.scheduler.PauseQueue(iq.DiskQueue.ID())

		err := ci.Upgrade(func() {
			iq.scheduler.ResumeQueue(iq.DiskQueue.ID())
		})
		if err != nil {
			iq.DiskQueue.Logger.WithError(err).Error("failed to upgrade vector index")
			// Upgrade can fail without guaranteeing its callback ran; resume here
			// so the pause never leaks (idempotent if it already did).
			iq.scheduler.ResumeQueue(iq.DiskQueue.ID())
		}

		return true
	}

	return false
}

// ResetWith resets the queue with the given vector index.
// The queue must be paused before calling this method.
func (iq *VectorIndexQueue) ResetWith(vidx VectorIndex) {
	iq.vectorIndex = vidx
}

type vectorIndexQueueDecoder struct {
	q *VectorIndexQueue
}

func (v *vectorIndexQueueDecoder) DecodeTask(data []byte) (queue.Task, error) {
	op := data[0]
	data = data[1:]

	switch op {
	case vectorIndexQueueInsertOp:
		// decode id
		id := binary.BigEndian.Uint64(data)
		data = data[8:]

		// decode array size on 2 bytes
		alen := binary.BigEndian.Uint16(data)
		data = data[2:]

		// decode vector
		vec := make([]float32, alen)
		for i := 0; i < int(alen); i++ {
			bits := binary.BigEndian.Uint32(data)
			vec[i] = math.Float32frombits(bits)
			data = data[4:]
		}

		return &Task[[]float32]{
			op:     op,
			id:     uint64(id),
			vector: vec,
			idx:    v.q.vectorIndex,
		}, nil
	case vectorIndexQueueDeleteOp:
		// decode id
		id := binary.BigEndian.Uint64(data)

		return &Task[[]float32]{
			op:  op,
			id:  uint64(id),
			idx: v.q.vectorIndex,
		}, nil
	case vectorIndexQueueLegacyMultiInsertOp, vectorIndexQueueMultiInsertOp:
		// decode id
		id := binary.BigEndian.Uint64(data)
		data = data[8:]

		var count int
		if op == vectorIndexQueueLegacyMultiInsertOp {
			count = int(binary.BigEndian.Uint16(data))
			data = data[2:]
		} else {
			count = int(binary.BigEndian.Uint32(data))
			data = data[4:]
		}
		alen, err := countMultiVectorTokens(data)
		if err != nil {
			return nil, errors.Wrapf(err, "multi-vector record of doc %d", id)
		}
		// a legacy count wrapped past 65,535 tokens, but the record holds them all
		if op == vectorIndexQueueLegacyMultiInsertOp && uint16(alen) == uint16(count) {
			count = alen
		}
		if alen != count {
			return nil, errors.Errorf("multi-vector record of doc %d counts %d tokens but holds %d", id, count, alen)
		}

		// decode vector
		multiVec := make([][]float32, alen)
		for i := 0; i < alen; i++ {
			alenvec := binary.BigEndian.Uint16(data)
			data = data[2:]
			vec := make([]float32, int(alenvec))
			for j := 0; j < int(alenvec); j++ {
				bits := binary.BigEndian.Uint32(data)
				vec[j] = math.Float32frombits(bits)
				data = data[4:]
			}
			multiVec[i] = vec
		}

		return &Task[[][]float32]{
			op:     vectorIndexQueueMultiInsertOp,
			id:     uint64(id),
			vector: multiVec,
			idx:    v.q.vectorIndex,
		}, nil
	case vectorIndexQueueMultiDeleteOp:
		// decode id
		id := binary.BigEndian.Uint64(data)

		return &Task[[][]float32]{
			op:  op,
			id:  uint64(id),
			idx: v.q.vectorIndex,
		}, nil
	}

	return nil, errors.Errorf("unknown operation: %d", op)
}

// countMultiVectorTokens counts the tokens of a multi-vector record's
// payload, each a 2-byte dimension count followed by its floats.
func countMultiVectorTokens(data []byte) (int, error) {
	var n int
	for len(data) > 0 {
		if len(data) < 2 {
			return 0, errors.Errorf("token %d cut short", n)
		}
		size := 2 + 4*int(binary.BigEndian.Uint16(data))
		if len(data) < size {
			return 0, errors.Errorf("token %d cut short", n)
		}
		data = data[size:]
		n++
	}
	return n, nil
}

type Task[T dto.Embedding] struct {
	op     uint8
	id     uint64
	vector T
	idx    VectorIndex
}

func (t *Task[T]) Op() uint8 {
	return t.op
}

func (t *Task[T]) Key() uint64 {
	return t.id
}

func (t *Task[T]) Execute(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	switch t.op {
	case vectorIndexQueueInsertOp:
		return t.idx.Add(ctx, t.id, any(t.vector).([]float32))
	case vectorIndexQueueMultiInsertOp:
		return t.idx.(VectorIndexMulti).AddMulti(ctx, t.id, any(t.vector).([][]float32))
	case vectorIndexQueueDeleteOp:
		return t.idx.Delete(t.id)
	case vectorIndexQueueMultiDeleteOp:
		return t.idx.(VectorIndexMulti).DeleteMulti(t.id)
	}

	return errors.Errorf("unknown operation: %d", t.Op())
}

func (t *Task[T]) NewGroup(op uint8, tasks ...queue.Task) queue.Task {
	ids := make([]uint64, len(tasks))
	vectors := make([]T, len(tasks))

	for i, task := range tasks {
		t := task.(*Task[T])
		ids[i] = t.id
		vectors[i] = t.vector
	}

	return &TaskGroup[T]{
		op:      op,
		ids:     ids,
		vectors: vectors,
		idx:     t.idx,
	}
}

type TaskGroup[T dto.Embedding] struct {
	op      uint8
	ids     []uint64
	vectors []T
	idx     VectorIndex
}

func (t *TaskGroup[T]) Op() uint8 {
	return t.op
}

func (t *TaskGroup[T]) Key() uint64 {
	return t.ids[0]
}

func (t *TaskGroup[T]) Execute(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	switch t.op {
	case vectorIndexQueueInsertOp:
		return t.idx.AddBatch(ctx, t.ids, any(t.vectors).([][]float32))
	case vectorIndexQueueMultiInsertOp:
		return t.idx.(VectorIndexMulti).AddMultiBatch(ctx, t.ids, any(t.vectors).([][][]float32))
	case vectorIndexQueueDeleteOp:
		return t.idx.Delete(t.ids...)
	case vectorIndexQueueMultiDeleteOp:
		return t.idx.(VectorIndexMulti).DeleteMulti(t.ids...)
	}

	return errors.Errorf("unknown operation: %d", t.Op())
}

func encodeVector(buf []byte, vectorRec common.VectorRecord) ([]byte, error) {
	switch v := vectorRec.(type) {
	case *common.Vector[[]float32]:
		// write the operation first
		buf = append(buf, vectorIndexQueueInsertOp)
		// put multi or normal vector operation header!
		buf = binary.BigEndian.AppendUint64(buf, v.ID)
		// write the vector
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(v.Vector)))
		for _, v := range v.Vector {
			buf = binary.BigEndian.AppendUint32(buf, math.Float32bits(v))
		}
		return buf, nil
	case *common.Vector[[][]float32]:
		// write the operation first
		buf = append(buf, vectorIndexQueueMultiInsertOp)
		// put multi or normal vector operation header!
		buf = binary.BigEndian.AppendUint64(buf, v.ID)
		// write the vector
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(v.Vector)))
		for _, v := range v.Vector {
			buf = binary.BigEndian.AppendUint16(buf, uint16(len(v)))
			for _, v := range v {
				buf = binary.BigEndian.AppendUint32(buf, math.Float32bits(v))
			}
		}
		return buf, nil
	default:
		return nil, errors.Errorf("unrecognized vector type: %T", vectorRec)
	}
}

// compile time check for TaskGrouper interface
var (
	_ = queue.TaskGrouper(new(Task[[]float32]))
	_ = queue.TaskGrouper(new(Task[[][]float32]))
)
