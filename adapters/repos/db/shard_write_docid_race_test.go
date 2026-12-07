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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math/bits"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/inverted"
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

// docIDRaceVocab keeps terms few so that many objects share each posting list.
const docIDRaceVocab = 8

func docIDRaceProps(r *rand.Rand) map[string]interface{} {
	return map[string]interface{}{
		"text": fmt.Sprintf("word%d", r.Intn(docIDRaceVocab)),
		"num":  int64(r.Intn(docIDRaceVocab)),
	}
}

func docIDRaceFixedVector(id strfmt.UUID) []float32 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return docIDRaceVector(rand.New(rand.NewSource(int64(h.Sum64()))))
}

func docIDRaceClassDef() *models.Class {
	return &models.Class{
		Class:               docIDRaceClass,
		InvertedIndexConfig: invertedConfig(),
		Properties: []*models.Property{
			{
				Name: "text", DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord,
				IndexFilterable: boolPtr(true), IndexSearchable: boolPtr(true),
			},
			{Name: "num", DataType: schema.DataTypeInt.PropString(), IndexRangeFilters: boolPtr(true)},
			{Name: "ref", DataType: []string{docIDRaceClass}},
		},
	}
}

func newDocIDRaceShard(t *testing.T, ctx context.Context, blockmax bool) *Shard {
	t.Helper()
	class := docIDRaceClassDef()
	class.InvertedIndexConfig.UsingBlockMaxWAND = blockmax
	shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false,
		func(i *Index) {
			i.Config.TrackVectorDimensions = true
			i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
				docIDRaceNamed: enthnsw.UserConfig{Skip: true},
			}
		})
	t.Cleanup(func() { _ = shardLike.Shutdown(context.Background()) })
	return concreteShard(t, shardLike)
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

func docIDRacePutFixedVector(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	obj := &storobj.Object{
		MarshallerVersion: 1,
		Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: docIDRaceProps(r)},
	}
	if target == "" {
		obj.Vector = docIDRaceFixedVector(id)
	} else {
		obj.Vectors = map[string][]float32{target: docIDRaceFixedVector(id)}
	}
	return s.PutObject(ctx, obj)
}

func docIDRaceMergeProps(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, _ string) error {
	return s.MergeObject(ctx, objects.MergeDocument{
		Class:           docIDRaceClass,
		ID:              id,
		UpdateTime:      time.Now().UnixMilli(),
		PrimitiveSchema: docIDRaceProps(r),
	})
}

func docIDRacePutOrMergeProps(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	if r.Intn(2) == 0 {
		return docIDRacePutFixedVector(ctx, s, r, id, target)
	}
	return docIDRaceMergeProps(ctx, s, r, id, target)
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
	return docIDRaceAddRef(ctx, s, id)
}

var docIDRaceMissingObject = regexp.MustCompile(`object with id [0-9a-f-]{36} not found$`)

// docIDRaceNotFound matches errObjectNotFound, which MergeObject returns for a
// missing object, and the "object with id ... not found" a batch reference returns.
func docIDRaceNotFound(err error) bool {
	return errors.Is(err, errObjectNotFound) || docIDRaceMissingObject.MatchString(err.Error())
}

func docIDRaceMergeOrDelete(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	switch r.Intn(5) {
	case 0:
		return s.DeleteObject(ctx, id, time.Time{})
	case 1:
		return docIDRacePut(ctx, s, r, id, target)
	}
	if err := docIDRaceMerge(ctx, s, r, id, target); err != nil && !docIDRaceNotFound(err) {
		return err
	}
	return nil
}

func docIDRaceAddRef(ctx context.Context, s *Shard, id strfmt.UUID) error {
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

func docIDRaceRefOrDelete(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
	switch r.Intn(5) {
	case 0:
		return s.DeleteObject(ctx, id, time.Time{})
	case 1:
		return docIDRacePut(ctx, s, r, id, target)
	}
	if err := docIDRaceAddRef(ctx, s, id); err != nil && !docIDRaceNotFound(err) {
		return err
	}
	return nil
}

// docIDRaceBatchPutOrPut returns a writer whose batches overlap the uuids that
// concurrent single puts and other batches write.
func docIDRaceBatchPutOrPut(all []strfmt.UUID) docIDRaceWriter {
	return func(ctx context.Context, s *Shard, r *rand.Rand, id strfmt.UUID, target string) error {
		if r.Intn(2) == 0 {
			return docIDRacePut(ctx, s, r, id, target)
		}
		batchIDs := []strfmt.UUID{id}
		for _, i := range r.Perm(len(all)) {
			if len(batchIDs) == 3 {
				break
			}
			if all[i] != id {
				batchIDs = append(batchIDs, all[i])
			}
		}
		batch := make([]*storobj.Object, len(batchIDs))
		for i, bid := range batchIDs {
			obj := &storobj.Object{
				MarshallerVersion: 1,
				Object:            models.Object{ID: bid, Class: docIDRaceClass, Properties: docIDRaceProps(r)},
			}
			if target == "" {
				obj.Vector = docIDRaceVector(r)
			} else {
				obj.Vectors = map[string][]float32{target: docIDRaceVector(r)}
			}
			batch[i] = obj
		}
		return errors.Join(s.PutObjectBatch(ctx, batch)...)
	}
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

type docIDRaceLiveObject struct {
	id    string
	docID uint64
	text  string
	num   int64
	refs  int
}

func docIDRaceLiveObjects(t *testing.T, s *Shard) []docIDRaceLiveObject {
	t.Helper()
	var live []docIDRaceLiveObject
	c := s.store.Bucket(helpers.ObjectsBucketLSM).Cursor()
	defer c.Close()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		obj, err := storobj.FromBinaryDisk(v, docIDRaceClass)
		require.NoError(t, err)
		props, ok := obj.Properties().(map[string]interface{})
		require.True(t, ok)
		o := docIDRaceLiveObject{id: obj.ID().String(), docID: obj.DocID}
		switch refs := props["ref"].(type) {
		case nil:
		case models.MultipleRef:
			o.refs = len(refs)
		case []interface{}:
			o.refs = len(refs)
		default:
			require.Failf(t, "unexpected ref type", "%T", refs)
		}
		o.text, ok = props["text"].(string)
		require.True(t, ok, "text property of %s", obj.ID())
		switch n := props["num"].(type) {
		case float64:
			o.num = int64(n)
		case int64:
			o.num = n
		default:
			require.Failf(t, "unexpected num type", "%T", n)
		}
		live = append(live, o)
	}
	return live
}

func docIDRaceExpectedTerms(t *testing.T, live []docIDRaceLiveObject) (text, num map[string][]uint64) {
	t.Helper()
	text, num = map[string][]uint64{}, map[string][]uint64{}
	for _, o := range live {
		text[o.text] = append(text[o.text], o.docID)
		key, err := inverted.LexicographicallySortableInt64(o.num)
		require.NoError(t, err)
		num[string(key)] = append(num[string(key)], o.docID)
	}
	for _, m := range []map[string][]uint64{text, num} {
		for _, ids := range m {
			slices.Sort(ids)
		}
	}
	return text, num
}

type docIDRaceMetaTerms struct {
	refCount, nullText, nullNum, nullRef, lengthText, lengthRef map[string][]uint64
}

func docIDRaceExpectedMeta(t *testing.T, live []docIDRaceLiveObject) docIDRaceMetaTerms {
	t.Helper()
	m := docIDRaceMetaTerms{
		refCount: map[string][]uint64{}, nullText: map[string][]uint64{}, nullNum: map[string][]uint64{},
		nullRef: map[string][]uint64{}, lengthText: map[string][]uint64{}, lengthRef: map[string][]uint64{},
	}
	for _, o := range live {
		count, err := inverted.LexicographicallySortableUint64(uint64(o.refs))
		require.NoError(t, err)
		m.refCount[string(count)] = append(m.refCount[string(count)], o.docID)

		notNull, err := bucketKeyPropertyNull(false)
		require.NoError(t, err)
		m.nullText[string(notNull)] = append(m.nullText[string(notNull)], o.docID)
		m.nullNum[string(notNull)] = append(m.nullNum[string(notNull)], o.docID)

		refNull, err := bucketKeyPropertyNull(o.refs == 0)
		require.NoError(t, err)
		m.nullRef[string(refNull)] = append(m.nullRef[string(refNull)], o.docID)

		textLen, err := bucketKeyPropertyLength(utf8.RuneCountInString(o.text))
		require.NoError(t, err)
		m.lengthText[string(textLen)] = append(m.lengthText[string(textLen)], o.docID)

		refLen, err := bucketKeyPropertyLength(o.refs)
		require.NoError(t, err)
		m.lengthRef[string(refLen)] = append(m.lengthRef[string(refLen)], o.docID)
	}
	for _, mm := range []map[string][]uint64{m.refCount, m.nullText, m.nullNum, m.nullRef, m.lengthText, m.lengthRef} {
		for _, ids := range mm {
			slices.Sort(ids)
		}
	}
	return m
}

func docIDRaceFilterableTerms(t *testing.T, s *Shard, bucket string) map[string][]uint64 {
	t.Helper()
	b := s.store.Bucket(bucket)
	require.NotNil(t, b)
	require.Equal(t, lsmkv.StrategyRoaringSet, b.Strategy())
	out := map[string][]uint64{}
	c := b.CursorRoaringSet()
	defer c.Close()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if ids := v.ToArray(); len(ids) > 0 {
			out[string(k)] = ids
		}
	}
	return out
}

// docIDRaceSearchableTerms reads live postings: MapCursor merges segments and
// drops tombstoned pairs for both the MapCollection and Inverted strategies.
func docIDRaceSearchableTerms(t *testing.T, s *Shard, bucket string) map[string][]uint64 {
	t.Helper()
	b := s.store.Bucket(bucket)
	require.NotNil(t, b)
	require.Contains(t, []string{lsmkv.StrategyMapCollection, lsmkv.StrategyInverted}, b.Strategy())
	ctx := context.Background()
	out := map[string][]uint64{}
	c, err := b.MapCursor()
	require.NoError(t, err)
	defer c.Close()
	for k, pairs := c.First(ctx); k != nil; k, pairs = c.Next(ctx) {
		ids := make([]uint64, 0, len(pairs))
		for _, p := range pairs {
			id := binary.BigEndian.Uint64(p.Key)
			if s.versioner.Version() < 2 {
				id = bits.ReverseBytes64(id)
			}
			ids = append(ids, id)
		}
		if len(ids) > 0 {
			slices.Sort(ids)
			out[string(k)] = ids
		}
	}
	return out
}

func docIDRaceAssertTerms(t *testing.T, want, got map[string][]uint64, where string) {
	t.Helper()
	var differ, unexpected int
	for term, ids := range want {
		if !assert.Equal(t, ids, got[term], "%s: postings of term %q", where, term) {
			differ++
		}
	}
	for term, ids := range got {
		if _, ok := want[term]; !ok {
			unexpected++
			assert.Failf(t, "unexpected term", "%s: term %q holds docIDs %v but no live object has it", where, term, ids)
		}
	}
	if differ+unexpected > 0 {
		t.Logf("%s: %d of %d wanted terms differ, %d unexpected terms", where, differ, len(want), unexpected)
	}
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
		seed   docIDRaceWriter
		// writeFor builds write once the uuids are known.
		writeFor   func(ids []strfmt.UUID) docIDRaceWriter
		keepsDocID bool
		uuids      int
		rounds     int
	}{
		{name: "concurrent put, legacy vector", write: docIDRacePut, uuids: 20, rounds: 30},
		{name: "concurrent put, named vector", target: docIDRaceNamed, write: docIDRacePut, uuids: 20, rounds: 30},
		{name: "concurrent merge, legacy vector", write: docIDRaceMerge, seed: docIDRacePut, uuids: 20, rounds: 30},
		{name: "concurrent merge, named vector", target: docIDRaceNamed, write: docIDRaceMerge, seed: docIDRacePut, uuids: 20, rounds: 30},
		{name: "put racing delete, legacy vector", write: docIDRacePutOrDelete, uuids: 20, rounds: 30},
		{name: "put racing delete, named vector", target: docIDRaceNamed, write: docIDRacePutOrDelete, uuids: 20, rounds: 30},
		{name: "batch references racing put, legacy vector", write: docIDRacePutOrRef, seed: docIDRacePut, uuids: 6, rounds: 100},
		{name: "batch references racing put, named vector", target: docIDRaceNamed, write: docIDRacePutOrRef, seed: docIDRacePut, uuids: 6, rounds: 100},
		{name: "concurrent put, fixed legacy vector", write: docIDRacePutFixedVector, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "concurrent put, fixed named vector", target: docIDRaceNamed, write: docIDRacePutFixedVector, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "concurrent property-only merge, legacy vector", write: docIDRaceMergeProps, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "concurrent property-only merge, named vector", target: docIDRaceNamed, write: docIDRaceMergeProps, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "fixed-vector put racing property-only merge, legacy vector", write: docIDRacePutOrMergeProps, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "fixed-vector put racing property-only merge, named vector", target: docIDRaceNamed, write: docIDRacePutOrMergeProps, seed: docIDRacePutFixedVector, keepsDocID: true, uuids: 20, rounds: 30},
		{name: "merge racing delete, legacy vector", write: docIDRaceMergeOrDelete, seed: docIDRacePut, uuids: 20, rounds: 30},
		{name: "merge racing delete, named vector", target: docIDRaceNamed, write: docIDRaceMergeOrDelete, seed: docIDRacePut, uuids: 20, rounds: 30},
		{name: "batch references racing delete, legacy vector", write: docIDRaceRefOrDelete, seed: docIDRacePut, uuids: 8, rounds: 100},
		{name: "batch references racing delete, named vector", target: docIDRaceNamed, write: docIDRaceRefOrDelete, seed: docIDRacePut, uuids: 8, rounds: 100},
		{name: "object batch racing put, legacy vector", writeFor: docIDRaceBatchPutOrPut, uuids: 20, rounds: 30},
		{name: "object batch racing put, named vector", target: docIDRaceNamed, writeFor: docIDRaceBatchPutOrPut, uuids: 20, rounds: 30},
	}

	for _, blockmax := range []bool{false, true} {
		strategy := "map searchable"
		if blockmax {
			strategy = "blockmax searchable"
		}
		for _, tt := range tests {
			t.Run(strategy+"/"+tt.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				t.Cleanup(cancel)
				s := newDocIDRaceShard(t, ctx, blockmax)

				ids := make([]strfmt.UUID, tt.uuids)
				for i := range ids {
					ids[i] = strfmt.UUID(uuid.NewString())
				}
				write := tt.write
				if tt.writeFor != nil {
					write = tt.writeFor(ids)
				}
				if tt.seed != nil {
					r := rand.New(rand.NewSource(1))
					for _, id := range ids {
						require.NoError(t, tt.seed(ctx, s, r, id, tt.target))
					}
				}
				seededDocIDs := map[string]uint64{}
				for _, o := range docIDRaceLiveObjects(t, s) {
					seededDocIDs[o.id] = o.docID
				}

				logger, _ := test.NewNullLogger()
				eg := enterrors.NewErrorGroupWrapper(logger)
				for w := 0; w < docIDRaceWorkers; w++ {
					r := rand.New(rand.NewSource(int64(w) + 100))
					eg.Go(func() error {
						for round := 0; round < tt.rounds; round++ {
							for _, i := range r.Perm(len(ids)) {
								if err := write(ctx, s, r, ids[i], tt.target); err != nil {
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
				liveObjects := docIDRaceLiveObjects(t, s)

				if tt.keepsDocID {
					require.Len(t, liveObjects, len(seededDocIDs))
					for _, o := range liveObjects {
						assert.Equal(t, seededDocIDs[o.id], o.docID, "object %s must keep its docID", o.id)
					}
				}

				dims, err := s.Dimensions(ctx, tt.target)
				require.NoError(t, err)
				assert.Equal(t, len(live)*docIDRaceVecDim, dims, "tracked dimensions vs live objects x vector dim")

				docIDRaceAssertSame(t, live, docIDRaceBucketDocIDs(t, s, helpers.DimensionsBucketLSM), "dimensions bucket")
				for _, prop := range []string{"text", "num"} {
					docIDRaceAssertSame(t, live, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM(prop)),
						fmt.Sprintf("%q filterable bucket", prop))
				}

				wantText, wantNum := docIDRaceExpectedTerms(t, liveObjects)
				docIDRaceAssertTerms(t, wantText,
					docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameLSM("text")), "text filterable terms")
				docIDRaceAssertTerms(t, wantNum,
					docIDRaceFilterableTerms(t, s, helpers.BucketFromPropNameLSM("num")), "num filterable terms")
				rangeable := s.store.Bucket(helpers.BucketRangeableFromPropNameLSM("num"))
				require.NotNil(t, rangeable, "num rangeable bucket")
				wantRange := map[string][]uint64{}
				for _, o := range liveObjects {
					k := strconv.FormatInt(o.num, 10)
					wantRange[k] = append(wantRange[k], o.docID)
				}
				for _, ids := range wantRange {
					slices.Sort(ids)
				}
				docIDRaceAssertTerms(t, wantRange, rangeableDocIDs(t, rangeable, docIDRaceVocab), "num rangeable values")

				searchable := docIDRaceSearchableTerms(t, s, helpers.BucketSearchableFromPropNameLSM("text"))
				var searchableIDs []uint64
				for _, ids := range searchable {
					searchableIDs = append(searchableIDs, ids...)
				}
				slices.Sort(searchableIDs)
				docIDRaceAssertSame(t, live, slices.Compact(searchableIDs), "text searchable bucket")
				docIDRaceAssertTerms(t, wantText, searchable, "text searchable terms")

				meta := docIDRaceExpectedMeta(t, liveObjects)
				type metaCheck struct {
					bucket string
					want   map[string][]uint64
				}
				checks := []metaCheck{
					{helpers.BucketFromPropNameMetaCountLSM("ref"), meta.refCount},
					{helpers.BucketFromPropNameNullLSM("text"), meta.nullText},
					{helpers.BucketFromPropNameNullLSM("num"), meta.nullNum},
					{helpers.BucketFromPropNameLengthLSM("text"), meta.lengthText},
					{helpers.BucketFromPropNameNullLSM("ref"), meta.nullRef},
					{helpers.BucketFromPropNameLengthLSM("ref"), meta.lengthRef},
				}
				for _, c := range checks {
					require.NotNil(t, s.store.Bucket(c.bucket), "bucket %s must exist", c.bucket)
					docIDRaceAssertSame(t, live, docIDRaceBucketDocIDs(t, s, c.bucket), c.bucket)
					docIDRaceAssertTerms(t, c.want, docIDRaceFilterableTerms(t, s, c.bucket), c.bucket)
				}

				require.NotNil(t, s.store.Bucket(helpers.BucketFromPropNameLSM("ref")), "ref value bucket")
				var stale []uint64
				for _, id := range docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM("ref")) {
					if _, ok := slices.BinarySearch(live, id); !ok {
						stale = append(stale, id)
					}
				}
				assert.Empty(t, stale, "ref value bucket: docIDs owned by no live object (live=%d stale=%d)", len(live), len(stale))
			})
		}
	}
}

// rangeableDocIDs reads the docIDs of every int value in [0, n) from a
// RoaringSetRange bucket, keyed by the value's decimal form.
func rangeableDocIDs(t *testing.T, b *lsmkv.Bucket, n int) map[string][]uint64 {
	t.Helper()
	out := map[string][]uint64{}
	if b == nil {
		return out
	}
	reader := b.ReaderRoaringSetRange()
	defer reader.Close()
	for v := int64(0); v < int64(n); v++ {
		lex, err := inverted.LexicographicallySortableInt64(v)
		require.NoError(t, err)
		bm, release, err := reader.Read(context.Background(), binary.BigEndian.Uint64(lex), filters.OperatorEqual)
		require.NoError(t, err)
		if bm != nil && !bm.IsEmpty() {
			out[strconv.FormatInt(v, 10)] = bm.ToArray()
		}
		if release != nil {
			release()
		}
	}
	return out
}
