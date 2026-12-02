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
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

const (
	docIDRaceClass   = "DocIDRace"
	docIDRaceVecDim  = 4
	docIDRaceNamed   = "named"
	docIDRaceWorkers = 16
)

type docIDRaceWriter func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error

func docIDRaceVector(r *rand.Rand) []float32 {
	v := make([]float32, docIDRaceVecDim)
	for i := range v {
		v[i] = r.Float32()
	}
	return v
}

func docIDRaceProps(r *rand.Rand) map[string]interface{} {
	return map[string]interface{}{
		"text": fmt.Sprintf("word%d", r.Intn(1000)),
		"num":  int64(r.Intn(1000)),
	}
}

func docIDRacePut(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	obj := &storobj.Object{
		MarshallerVersion: 1,
		Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: docIDRaceProps(r)},
	}
	if target == "" {
		obj.Vector = docIDRaceVector(r)
	} else {
		obj.Vectors = map[string][]float32{target: docIDRaceVector(r)}
	}
	return s.PutObject(ctx, obj)
}

func docIDRaceMerge(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	doc := objects.MergeDocument{
		Class:           docIDRaceClass,
		ID:              id,
		UpdateTime:      time.Now().UnixMilli(),
		PrimitiveSchema: docIDRaceProps(r),
	}
	if target == "" {
		doc.Vector = docIDRaceVector(r)
	} else {
		doc.Vectors = models.Vectors{target: docIDRaceVector(r)}
	}
	return s.MergeObject(ctx, doc)
}

func docIDRacePutOrDelete(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	if r.Intn(3) == 0 {
		return s.DeleteObject(ctx, id, time.Time{})
	}
	return docIDRacePut(ctx, s, r, id, target)
}

func docIDRacePutOrRef(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	if r.Intn(2) == 0 {
		return docIDRacePut(ctx, s, r, id, target)
	}
	to := strfmt.UUID(uuid.NewString())
	errs := s.AddReferencesBatch(ctx, objects.BatchReferences{{
		From: &crossref.RefSource{
			Local:    true,
			PeerName: "localhost",
			Class:    schema.ClassName(docIDRaceClass),
			Property: "ref",
			TargetID: id,
		},
		To:         &crossref.Ref{Local: true, PeerName: "localhost", Class: docIDRaceClass, TargetID: to},
		UpdateTime: time.Now().UnixMilli(),
	}})
	return errors.Join(errs...)
}

func docIDRaceLiveDocIDs(t *testing.T, s *Shard) []uint64 {
	t.Helper()
	var live []uint64
	c := s.store.Bucket(helpers.ObjectsBucketLSM).Cursor()
	defer c.Close()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		docID, _, err := storobj.DocIDAndTimeFromBinary(v)
		require.NoError(t, err)
		live = append(live, docID)
	}
	slices.Sort(live)
	return live
}

func docIDRaceBucketDocIDs(t *testing.T, s *Shard, bucket string) []uint64 {
	t.Helper()
	b := s.store.Bucket(bucket)
	require.NotNil(t, b)
	require.Equal(t, lsmkv.StrategyRoaringSet, b.Strategy())
	set := map[uint64]struct{}{}
	c := b.CursorRoaringSet()
	defer c.Close()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		for _, id := range v.ToArray() {
			set[id] = struct{}{}
		}
	}
	out := make([]uint64, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func docIDRaceAssertSame(t *testing.T, live, indexed []uint64, where string) {
	t.Helper()
	var stale, missing []uint64
	for _, id := range indexed {
		if _, ok := slices.BinarySearch(live, id); !ok {
			stale = append(stale, id)
		}
	}
	for _, id := range live {
		if _, ok := slices.BinarySearch(indexed, id); !ok {
			missing = append(missing, id)
		}
	}
	assert.Empty(t, missing, "%s: live docIDs missing (live=%d indexed=%d)", where, len(live), len(indexed))
	assert.Empty(t, stale, "%s: docIDs indexed but owned by no live object (live=%d indexed=%d stale=%d)",
		where, len(live), len(indexed), len(stale))
}

func TestShardWriteDocIDRace(t *testing.T) {
	tests := []struct {
		name   string
		target string
		write  docIDRaceWriter
		seed   bool
		refs   bool
		uuids  int
		rounds int
	}{
		{name: "concurrent put, legacy vector", write: docIDRacePut, uuids: 20, rounds: 30},
		{name: "concurrent put, named vector", target: docIDRaceNamed, write: docIDRacePut, uuids: 20, rounds: 30},
		{name: "concurrent merge, legacy vector", write: docIDRaceMerge, seed: true, uuids: 20, rounds: 30},
		{name: "concurrent merge, named vector", target: docIDRaceNamed, write: docIDRaceMerge, seed: true, uuids: 20, rounds: 30},
		{name: "put racing delete, legacy vector", write: docIDRacePutOrDelete, uuids: 20, rounds: 30},
		{name: "put racing delete, named vector", target: docIDRaceNamed, write: docIDRacePutOrDelete, uuids: 20, rounds: 30},
		{name: "batch references racing put, legacy vector", write: docIDRacePutOrRef, seed: true, refs: true, uuids: 6, rounds: 100},
		{name: "batch references racing put, named vector", target: docIDRaceNamed, write: docIDRacePutOrRef, seed: true, refs: true, uuids: 6, rounds: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			class := &models.Class{
				Class:               docIDRaceClass,
				InvertedIndexConfig: invertedConfig(),
				Properties: []*models.Property{
					{Name: "text", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord},
					{Name: "num", DataType: schema.DataTypeInt.PropString()},
					{Name: "ref", DataType: []string{docIDRaceClass}},
				},
			}
			shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false,
				func(i *Index) {
					i.Config.TrackVectorDimensions = true
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						docIDRaceNamed: enthnsw.UserConfig{Skip: true},
					}
				})
			s := concreteShard(t, shardLike)

			ids := make([]strfmt.UUID, tt.uuids)
			for i := range ids {
				ids[i] = strfmt.UUID(uuid.NewString())
			}
			if tt.seed {
				r := rand.New(rand.NewSource(1))
				for _, id := range ids {
					require.NoError(t, docIDRacePut(ctx, s, r, id, tt.target))
				}
			}

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			for w := 0; w < docIDRaceWorkers; w++ {
				r := rand.New(rand.NewSource(int64(w) + 100))
				eg.Go(func() error {
					for round := 0; round < tt.rounds; round++ {
						for _, i := range r.Perm(len(ids)) {
							if err := tt.write(ctx, s, r, ids[i], tt.target); err != nil {
								return err
							}
						}
					}
					return nil
				})
			}
			require.NoError(t, eg.Wait())

			live := docIDRaceLiveDocIDs(t, s)
			require.NotEmpty(t, live)

			dims, err := s.Dimensions(ctx, tt.target)
			require.NoError(t, err)
			assert.Equal(t, len(live)*docIDRaceVecDim, dims, "tracked dimensions vs live objects x vector dim")

			docIDRaceAssertSame(t, live, docIDRaceBucketDocIDs(t, s, helpers.DimensionsBucketLSM), "dimensions bucket")
			for _, prop := range []string{"text", "num"} {
				docIDRaceAssertSame(t, live, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM(prop)),
					fmt.Sprintf("%q filterable bucket", prop))
			}
			if tt.refs {
				for _, bucket := range []string{
					helpers.BucketFromPropNameLSM("ref"),
					helpers.BucketFromPropNameMetaCountLSM("ref"),
				} {
					if s.store.Bucket(bucket) == nil {
						continue
					}
					var stale []uint64
					for _, id := range docIDRaceBucketDocIDs(t, s, bucket) {
						if _, ok := slices.BinarySearch(live, id); !ok {
							stale = append(stale, id)
						}
					}
					assert.Empty(t, stale, "bucket %s: docIDs owned by no live object (live=%d stale=%d)", bucket, len(live), len(stale))
				}
			}
		})
	}
}
