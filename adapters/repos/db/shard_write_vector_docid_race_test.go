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

//go:build integrationTest

package db

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/geo"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/common"
	"github.com/weaviate/weaviate/entities/vectorindex/dynamic"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

const (
	vecRaceClass  = "VecDocIDRace"
	vecRaceTarget = "named"
	vecRaceGeo    = "location"
	vecRaceDim    = 4
)

type vecRaceKind struct {
	name  string
	multi bool
	// legacy kinds index Object.Vector in the shard's unnamed index.
	legacy    bool
	asyncOnly bool
	config    func() schemaConfig.VectorIndexConfig
}

func (k vecRaceKind) target() string {
	if k.legacy {
		return ""
	}
	return vecRaceTarget
}

var vecRaceKinds = []vecRaceKind{
	{name: "flat", config: func() schemaConfig.VectorIndexConfig {
		c := flatent.NewDefaultUserConfig()
		c.Distance = common.DistanceL2Squared
		return c
	}},
	{name: "hnsw", config: func() schemaConfig.VectorIndexConfig {
		c := enthnsw.NewDefaultUserConfig()
		c.Distance = common.DistanceL2Squared
		return c
	}},
	{name: "multi-vector hnsw", multi: true, config: func() schemaConfig.VectorIndexConfig {
		return enthnsw.NewDefaultMultiVectorUserConfig()
	}},
}

// vecRaceExtraKinds only run in the deterministic test.
var vecRaceExtraKinds = []vecRaceKind{
	{name: "legacy flat", legacy: true, config: func() schemaConfig.VectorIndexConfig {
		c := flatent.NewDefaultUserConfig()
		c.Distance = common.DistanceL2Squared
		return c
	}},
	{name: "multi-vector hnsw muvera", multi: true, config: func() schemaConfig.VectorIndexConfig {
		c := enthnsw.NewDefaultMultiVectorUserConfig()
		c.Multivector.MuveraConfig = enthnsw.MuveraConfig{
			Enabled:      true,
			KSim:         enthnsw.DefaultMultivectorKSim,
			DProjections: enthnsw.DefaultMultivectorDProjections,
			Repetitions:  enthnsw.DefaultMultivectorRepetitions,
		}
		return c
	}},
	{name: "dynamic", asyncOnly: true, config: func() schemaConfig.VectorIndexConfig {
		c := dynamic.NewDefaultUserConfig()
		c.Distance = common.DistanceL2Squared
		return c
	}},
}

func newVecRaceShard(t *testing.T, ctx context.Context, kind vecRaceKind, async bool) *Shard {
	t.Helper()
	if async {
		t.Setenv("ASYNC_INDEXING_STALE_TIMEOUT", "10ms")
	}
	class := &models.Class{
		Class:               vecRaceClass,
		InvertedIndexConfig: invertedConfig(),
		Properties: []*models.Property{
			{
				Name: "text", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord,
				IndexFilterable: boolPtr(true),
			},
			{Name: vecRaceGeo, DataType: schema.DataTypeGeoCoordinates.PropString()},
		},
	}
	var vic schemaConfig.VectorIndexConfig = enthnsw.UserConfig{Skip: true}
	var opts []func(*Index)
	if kind.legacy {
		vic = kind.config()
	} else {
		opts = append(opts, func(i *Index) {
			i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{vecRaceTarget: kind.config()}
		})
	}
	shardLike, _ := testShardWithSettings(t, ctx, class, vic, false, async, async, opts...)
	t.Cleanup(func() { _ = shardLike.Shutdown(context.Background()) })
	return concreteShard(t, shardLike)
}

type vecRacePayload struct {
	vector []float32
	multi  [][]float32
	geo    *models.GeoCoordinates
}

func vecRaceRandomVector(r *rand.Rand) []float32 {
	v := make([]float32, vecRaceDim)
	for i := range v {
		v[i] = r.Float32()
	}
	return v
}

func vecRaceRandomPayload(kind vecRaceKind, r *rand.Rand) vecRacePayload {
	p := vecRacePayload{geo: &models.GeoCoordinates{
		Latitude:  ptFloat32(r.Float32()*160 - 80),
		Longitude: ptFloat32(r.Float32()*340 - 170),
	}}
	if kind.multi {
		p.multi = [][]float32{vecRaceRandomVector(r), vecRaceRandomVector(r)}
	} else {
		p.vector = vecRaceRandomVector(r)
	}
	return p
}

func vecRaceObject(kind vecRaceKind, id strfmt.UUID, r *rand.Rand, p vecRacePayload) *storobj.Object {
	obj := &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID: id, Class: vecRaceClass, LastUpdateTimeUnix: time.Now().UnixMilli(),
			Properties: map[string]interface{}{
				"text":     fmt.Sprintf("word%d", r.Intn(8)),
				vecRaceGeo: p.geo,
			},
		},
	}
	switch {
	case p.multi != nil:
		obj.MultiVectors = map[string][][]float32{vecRaceTarget: p.multi}
	case kind.legacy:
		obj.Vector = p.vector
	default:
		obj.Vectors = map[string][]float32{vecRaceTarget: p.vector}
	}
	return obj
}

func vecRaceMergeDoc(kind vecRaceKind, id strfmt.UUID, r *rand.Rand, p vecRacePayload) objects.MergeDocument {
	doc := objects.MergeDocument{
		Class:           vecRaceClass,
		ID:              id,
		UpdateTime:      time.Now().UnixMilli(),
		PrimitiveSchema: map[string]interface{}{"text": fmt.Sprintf("word%d", r.Intn(8))},
	}
	switch {
	case p.multi != nil:
		doc.Vectors = models.Vectors{vecRaceTarget: p.multi}
	case kind.legacy:
		doc.Vector = p.vector
	default:
		doc.Vectors = models.Vectors{vecRaceTarget: p.vector}
	}
	return doc
}

// vecRaceTombstoneCleaner is an index whose deletes leave tombstones.
type vecRaceTombstoneCleaner interface {
	CleanUpTombstonedNodes(shouldAbort cyclemanager.ShouldAbortCallback) error
}

// vecRaceCleaners returns the shard's indexes that clean up tombstones: a
// late insert into those is only stale if a cleanup ran after the delete.
func vecRaceCleaners(t *testing.T, s *Shard, kind vecRaceKind) []vecRaceTombstoneCleaner {
	t.Helper()
	var out []vecRaceTombstoneCleaner
	idx, ok := s.GetVectorIndex(kind.target())
	require.True(t, ok)
	if c, ok := idx.(vecRaceTombstoneCleaner); ok {
		out = append(out, c)
	}
	require.NoError(t, s.ForEachGeoIndex(func(_ string, gi *geo.Index) error {
		c, ok := gi.UnderlyingVectorIndex().(vecRaceTombstoneCleaner)
		require.True(t, ok)
		out = append(out, c)
		return nil
	}))
	return out
}

func vecRaceCleanUp(t *testing.T, cleaners []vecRaceTombstoneCleaner) {
	t.Helper()
	for _, c := range cleaners {
		require.NoError(t, c.CleanUpTombstonedNodes(func() bool { return false }))
	}
}

func vecRaceWaitForQueues(t *testing.T, s *Shard, kind vecRaceKind) {
	t.Helper()
	if !s.index.AsyncIndexingEnabled {
		return
	}
	_, vq := getVectorIndexAndQueue(t, s, kind.target())
	_, gq := geoIndexAndQueue(t, s, vecRaceGeo)
	for _, q := range []*VectorIndexQueue{vq, gq} {
		require.Eventually(t, func() bool { return q.Size() == 0 }, 5*time.Minute, 50*time.Millisecond,
			"queue %s still holds %d tasks", q.ID(), q.Size())
		require.NoError(t, q.Wait(t.Context()))
	}
}

func vecRaceIterate(idx VectorIndex) []uint64 {
	var ids []uint64
	idx.Iterate(func(id uint64) bool {
		ids = append(ids, id)
		return true
	})
	slices.Sort(ids)
	return ids
}

// vecRaceAssertIndexes checks that the vector and geo indexes hold exactly the
// live docIDs and, for single vectors, that each holds the row's vector.
func vecRaceAssertIndexes(t *testing.T, s *Shard, kind vecRaceKind) {
	t.Helper()
	vecRaceWaitForQueues(t, s, kind)

	live := docIDRaceLiveDocIDs(t, s)
	require.NotEmpty(t, live)

	idx, ok := s.GetVectorIndex(kind.target())
	require.True(t, ok)
	docIDRaceAssertSame(t, live, vecRaceIterate(idx), "vector index")

	require.NoError(t, s.ForEachGeoIndex(func(_ string, gi *geo.Index) error {
		underlying, ok := gi.UnderlyingVectorIndex().(VectorIndex)
		require.True(t, ok)
		docIDRaceAssertSame(t, live, vecRaceIterate(underlying), "geo index")
		return nil
	}))

	if kind.multi {
		return
	}
	var wrong int
	for _, o := range vecRaceLiveRows(t, s) {
		vec := o.Vector
		if !kind.legacy {
			vec = o.Vectors[vecRaceTarget]
		}
		distancer := idx.QueryVectorDistancer(vec)
		dist, err := distancer.DistanceToNode(o.DocID)
		if !assert.NoError(t, err, "docID %d", o.DocID) {
			continue
		}
		if math.Abs(float64(dist)) > 1e-5 {
			wrong++
		}
	}
	assert.Zero(t, wrong, "live objects whose indexed vector differs from the row's vector")
}

func vecRaceLiveRows(t *testing.T, s *Shard) []*storobj.Object {
	t.Helper()
	var out []*storobj.Object
	c := s.store.Bucket(helpers.ObjectsBucketLSM).Cursor()
	defer c.Close()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		obj, err := storobj.FromBinaryDisk(v, vecRaceClass)
		require.NoError(t, err)
		out = append(out, obj)
	}
	return out
}

// TestShardWriteLateVectorInsert replays the interleaving deterministically:
// a write stores its row, a second write moves or deletes the object and
// deletes the first write's docID from the indexes, tombstones are cleaned up,
// and only then does the first write insert into the indexes.
func TestShardWriteLateVectorInsert(t *testing.T) {
	type lateWrite struct {
		// store writes the row and returns the call that inserts into the indexes.
		store func(t *testing.T, ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, idBytes []byte, r *rand.Rand,
			p vecRacePayload) (insert func() error)
	}
	writes := map[string]lateWrite{
		"put": {store: func(t *testing.T, ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, idBytes []byte, r *rand.Rand,
			p vecRacePayload,
		) func() error {
			obj := vecRaceObject(kind, id, r, p)
			status, err := s.putObjectLSM(ctx, obj, idBytes)
			require.NoError(t, err)
			require.True(t, status.docIDChanged)
			return func() error { return s.putObjectIndexes(ctx, idBytes, obj, status) }
		}},
		"merge": {store: func(t *testing.T, ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, idBytes []byte, r *rand.Rand,
			p vecRacePayload,
		) func() error {
			class := s.index.getClass()
			obj, status, err := s.mergeObjectInStorage(ctx, vecRaceMergeDoc(kind, id, r, p), idBytes, class)
			require.NoError(t, err)
			require.True(t, status.docIDChanged)
			return func() error { return s.mergeObjectIndexes(ctx, idBytes, obj, status, class) }
		}},
		"batch": {store: func(t *testing.T, ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, _ []byte, r *rand.Rand,
			p vecRacePayload,
		) func() error {
			obj := vecRaceObject(kind, id, r, p)
			logger, _ := test.NewNullLogger()
			ob := newObjectsBatcher(s, logger)
			ob.init([]*storobj.Object{obj})
			ob.storeInObjectStore(ctx)
			require.NoError(t, ob.errs[0])
			require.True(t, ob.statuses[id].docIDChanged)
			ob.markDeletedInVectorStorage(ctx)
			require.NoError(t, ob.errs[0])
			return func() error {
				if s.index.AsyncIndexingEnabled {
					ob.storeAdditionalStorageWithAsyncQueue(ctx)
				} else {
					ob.storeSingleObjectInAdditionalStorage(ctx, obj, ob.statuses[id], 0)
				}
				return ob.errs[0]
			}
		}},
	}
	movers := map[string]func(ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, r *rand.Rand, p vecRacePayload) error{
		"put": func(ctx context.Context, s *Shard, kind vecRaceKind, id strfmt.UUID, r *rand.Rand, p vecRacePayload) error {
			return s.PutObject(ctx, vecRaceObject(kind, id, r, p))
		},
		"delete": func(ctx context.Context, s *Shard, _ vecRaceKind, id strfmt.UUID, _ *rand.Rand, _ vecRacePayload) error {
			return s.DeleteObject(ctx, id, time.Time{})
		},
	}

	for _, kind := range append(slices.Clone(vecRaceKinds), vecRaceExtraKinds...) {
		for _, async := range []bool{false, true} {
			if kind.asyncOnly && !async {
				continue
			}
			for _, writeName := range []string{"put", "merge", "batch"} {
				for _, moverName := range []string{"put", "delete"} {
					name := fmt.Sprintf("%s/async=%t/%s overtaken by %s", kind.name, async, writeName, moverName)
					t.Run(name, func(t *testing.T) {
						ctx := testCtx()
						s := newVecRaceShard(t, ctx, kind, async)
						r := rand.New(rand.NewSource(1))

						// a second object keeps the indexes non-empty after a delete
						require.NoError(t, s.PutObject(ctx, vecRaceObject(kind, strfmt.UUID(uuid.NewString()), r,
							vecRaceRandomPayload(kind, r))))
						uid := uuid.New()
						id := strfmt.UUID(uid.String())
						require.NoError(t, s.PutObject(ctx, vecRaceObject(kind, id, r, vecRaceRandomPayload(kind, r))))
						vecRaceWaitForQueues(t, s, kind)

						insert := writes[writeName].store(t, ctx, s, kind, id, uid[:], r, vecRaceRandomPayload(kind, r))
						require.NoError(t, movers[moverName](ctx, s, kind, id, r, vecRaceRandomPayload(kind, r)))
						vecRaceWaitForQueues(t, s, kind)
						vecRaceCleanUp(t, vecRaceCleaners(t, s, kind))

						require.NoError(t, insert())
						vecRaceAssertIndexes(t, s, kind)
					})
				}
			}
		}
	}
}

type vecRaceWriter func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error

// TestShardWriteVectorDocIDRace races writers of the same objects against real
// vector and geo indexes, with tombstone cleanups running alongside, and checks
// that the indexes end up holding exactly the live docIDs.
func TestShardWriteVectorDocIDRace(t *testing.T) {
	const (
		workers = 16
		uuids   = 10
		rounds  = 6
	)

	type fixture struct {
		kind vecRaceKind
		ids  []strfmt.UUID
		// fixed holds two payloads per uuid, sharing the geo value.
		fixed map[strfmt.UUID][2]vecRacePayload
	}
	put := func(f *fixture) vecRaceWriter {
		return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error {
			return s.PutObject(ctx, vecRaceObject(f.kind, id, r, vecRaceRandomPayload(f.kind, r)))
		}
	}
	tests := []struct {
		name string
		// keepsVector writers re-send one of two fixed payloads, so most writes
		// keep the docID and leave the vector index untouched.
		writer func(f *fixture) vecRaceWriter
	}{
		{name: "concurrent put", writer: put},
		{name: "put racing delete", writer: func(f *fixture) vecRaceWriter {
			return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error {
				if r.Intn(3) == 0 {
					return s.DeleteObject(ctx, id, time.Time{})
				}
				return put(f)(ctx, s, r, id)
			}
		}},
		{name: "merge racing put and delete", writer: func(f *fixture) vecRaceWriter {
			return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error {
				switch r.Intn(5) {
				case 0:
					return s.DeleteObject(ctx, id, time.Time{})
				case 1:
					return put(f)(ctx, s, r, id)
				}
				err := s.MergeObject(ctx, vecRaceMergeDoc(f.kind, id, r, vecRaceRandomPayload(f.kind, r)))
				if err != nil && !docIDRaceNotFound(err) {
					return err
				}
				return nil
			}
		}},
		{name: "object batch racing put", writer: func(f *fixture) vecRaceWriter {
			return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error {
				if r.Intn(2) == 0 {
					return put(f)(ctx, s, r, id)
				}
				batch := []*storobj.Object{vecRaceObject(f.kind, id, r, vecRaceRandomPayload(f.kind, r))}
				for _, i := range r.Perm(len(f.ids))[:2] {
					if f.ids[i] != id {
						batch = append(batch, vecRaceObject(f.kind, f.ids[i], r, vecRaceRandomPayload(f.kind, r)))
					}
				}
				return errors.Join(s.PutObjectBatch(ctx, batch)...)
			}
		}},
		{name: "put of one of two fixed vectors", writer: func(f *fixture) vecRaceWriter {
			return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID) error {
				return s.PutObject(ctx, vecRaceObject(f.kind, id, r, f.fixed[id][r.Intn(2)]))
			}
		}},
	}

	for _, kind := range vecRaceKinds {
		for _, async := range []bool{false, true} {
			for _, tt := range tests {
				t.Run(fmt.Sprintf("%s/async=%t/%s", kind.name, async, tt.name), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
					defer cancel()
					s := newVecRaceShard(t, ctx, kind, async)

					seed := rand.New(rand.NewSource(1))
					f := &fixture{kind: kind, fixed: map[strfmt.UUID][2]vecRacePayload{}}
					for range uuids {
						id := strfmt.UUID(uuid.NewString())
						f.ids = append(f.ids, id)
						a, b := vecRaceRandomPayload(kind, seed), vecRaceRandomPayload(kind, seed)
						b.geo = a.geo
						f.fixed[id] = [2]vecRacePayload{a, b}
						require.NoError(t, s.PutObject(ctx, vecRaceObject(kind, id, seed, a)))
					}
					write := tt.writer(f)

					logger, _ := test.NewNullLogger()
					cleaners := vecRaceCleaners(t, s, kind)
					var writing atomic.Bool
					writing.Store(true)
					cleanerDone := make(chan error, 1)
					enterrors.GoWrapper(func() {
						var err error
						for err == nil && writing.Load() {
							for _, c := range cleaners {
								if err = c.CleanUpTombstonedNodes(func() bool { return false }); err != nil {
									break
								}
							}
							time.Sleep(time.Millisecond)
						}
						cleanerDone <- err
					}, logger)

					eg := enterrors.NewErrorGroupWrapper(logger)
					for w := range workers {
						r := rand.New(rand.NewSource(int64(w) + 100))
						eg.Go(func() error {
							for range rounds {
								for _, i := range r.Perm(len(f.ids)) {
									if err := write(ctx, s, r, f.ids[i]); err != nil {
										return err
									}
								}
							}
							return nil
						})
					}
					err := eg.Wait()
					writing.Store(false)
					require.NoError(t, err)
					require.NoError(t, <-cleanerDone)

					vecRaceAssertIndexes(t, s, kind)
				})
			}
		}
	}
}
