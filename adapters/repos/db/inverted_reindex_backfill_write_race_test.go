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
	"bytes"
	"context"
	"encoding/binary"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/filters"
	entinverted "github.com/weaviate/weaviate/entities/inverted"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
)

type backfillRaceMigration struct {
	name     string
	prop     string
	newClass func(className string) *models.Class
	corpus   func(t *testing.T, className string) []*storobj.Object
	newTask  func(t *testing.T, shard *Shard, idx *Index, className string) *ShardReindexTaskGeneric
	// bucket is the canonical bucket the swap installs.
	bucket      string
	oldValue    any
	newValue    any
	fingerprint func(t *testing.T, b *lsmkv.Bucket) map[string][]uint64
	targetTerms func(value any) []string
}

// backfillRaceMigrations covers each target bucket strategy: RoaringSet,
// RoaringSetRange, MapCollection and Inverted.
func backfillRaceMigrations() []backfillRaceMigration {
	const textProp = "title"
	wordTerms := func(v any) []string { return strings.Fields(v.(string)) }
	fieldTerms := func(v any) []string { return []string{v.(string)} }
	textCorpus := func(t *testing.T, c string) []*storobj.Object { return makeConvergenceTestObjects(t, 10, c) }
	roaringSet := fingerprintRoaringSetBucket
	invertedFp := fingerprintInvertedBucket
	const oldText, newText = "oldalpha oldbeta", "newgamma newdelta"
	const oldInt, newInt = int64(1), int64(3)

	return []backfillRaceMigration{
		{
			name: "filterable retokenize word to field", prop: textProp,
			newClass: func(c string) *models.Class { return newTestClassWithProps(c, []string{textProp}) },
			corpus:   textCorpus,
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				task, _ := newFilterableRetokenizeTask(t, idx, c, textProp, models.PropertyTokenizationField, shard.migrationUnit())
				return task
			},
			bucket: helpers.BucketFromPropNameLSM(textProp), oldValue: oldText, newValue: newText,
			fingerprint: roaringSet, targetTerms: fieldTerms,
		},
		{
			name: "enable filterable", prop: textProp,
			newClass: func(c string) *models.Class { return newEnableFilterableTestClass(c, textProp) },
			corpus:   textCorpus,
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				task, _ := newEnableFilterableTask(t, idx, c, shard.migrationUnit(), textProp)
				return task
			},
			bucket: helpers.BucketFromPropNameLSM(textProp), oldValue: oldText, newValue: newText,
			fingerprint: roaringSet, targetTerms: wordTerms,
		},
		{
			name: "filterable to rangeable", prop: filterableToRangeablePropName,
			newClass: newFilterableToRangeableTestClass,
			corpus: func(t *testing.T, c string) []*storobj.Object {
				return makeFilterableToRangeableTestObjects(t, 10, c)
			},
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				task, _ := newFilterableToRangeableTask(t, idx, c, filterableToRangeablePropName, shard.migrationUnit())
				return task
			},
			bucket:   helpers.BucketRangeableFromPropNameLSM(filterableToRangeablePropName),
			oldValue: oldInt, newValue: newInt,
			fingerprint: func(t *testing.T, b *lsmkv.Bucket) map[string][]uint64 {
				return rangeableDocIDs(t, b, filterableToRangeableNumDistinctValues)
			},
			targetTerms: func(v any) []string { return []string{strconv.FormatInt(v.(int64), 10)} },
		},
		{
			name: "searchable retokenize word to field (map collection)", prop: textProp,
			newClass: func(c string) *models.Class { return newTestClassWithProps(c, []string{textProp}) },
			corpus:   textCorpus,
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				strategy := shard.store.Bucket(helpers.BucketSearchableFromPropNameLSM(textProp)).Strategy()
				require.Equal(t, lsmkv.StrategyMapCollection, strategy)
				task, _ := newSearchableRetokenizeTask(t, idx, c, textProp, models.PropertyTokenizationField, strategy, shard.migrationUnit())
				return task
			},
			bucket: helpers.BucketSearchableFromPropNameLSM(textProp), oldValue: oldText, newValue: newText,
			fingerprint: invertedFp, targetTerms: fieldTerms,
		},
		{
			name: "enable searchable (inverted)", prop: textProp,
			newClass: func(c string) *models.Class { return newEnableSearchableTestClass(c, []string{textProp}) },
			corpus:   textCorpus,
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				task, _ := newEnableSearchableTask(t, idx, c, textProp, models.PropertyTokenizationWord, shard.migrationUnit())
				return task
			},
			bucket: helpers.BucketSearchableFromPropNameLSM(textProp), oldValue: oldText, newValue: newText,
			fingerprint: invertedFp, targetTerms: wordTerms,
		},
		{
			name: "rebuild searchable (inverted)", prop: textProp,
			newClass: func(c string) *models.Class { return newRebuildSearchableTestClass(c, []string{textProp}) },
			corpus:   textCorpus,
			newTask: func(t *testing.T, shard *Shard, idx *Index, c string) *ShardReindexTaskGeneric {
				task, _ := newRebuildSearchableTask(t, idx, c, textProp, shard.migrationUnit())
				return task
			},
			bucket: helpers.BucketSearchableFromPropNameLSM(textProp), oldValue: oldText, newValue: newText,
			fingerprint: invertedFp, targetTerms: wordTerms,
		},
	}
}

// The backfill writes a row's postings without the object's lock, so a write
// to that row can land between the backfill's read and its write. The rebuilt
// bucket must still hold only live docIDs and the row's current postings.
func TestReindex_WriteBetweenBackfillReadAndWrite(t *testing.T) {
	migrations := backfillRaceMigrations()

	type mutation struct {
		name string
		// value picks the row's value afterwards from (old, new); nil means the row is gone.
		value        func(oldValue, newValue any) any
		docIDChanges bool
		apply        func(ctx context.Context, shard *Shard, className, prop string, id strfmt.UUID, value any) error
	}

	nowMs := func() int64 { return time.Now().UnixMilli() }
	newVector := []float32{1, 2, 3}
	keepOld := func(o, _ any) any { return o }
	takeNew := func(_, n any) any { return n }
	put := func(withVector bool) func(context.Context, *Shard, string, string, strfmt.UUID, any) error {
		return func(ctx context.Context, shard *Shard, className, prop string, id strfmt.UUID, value any) error {
			obj := backfillRaceObject(className, prop, id, value)
			if withVector {
				obj.Vector = newVector
			}
			obj.Object.LastUpdateTimeUnix = nowMs()
			return shard.PutObject(ctx, obj)
		}
	}
	merge := func(withVector bool) func(context.Context, *Shard, string, string, strfmt.UUID, any) error {
		return func(ctx context.Context, shard *Shard, className, prop string, id strfmt.UUID, value any) error {
			doc := objects.MergeDocument{
				Class: className, ID: id, UpdateTime: nowMs(),
				PrimitiveSchema: map[string]interface{}{prop: value},
			}
			if withVector {
				doc.Vector = newVector
			}
			return shard.MergeObject(ctx, doc)
		}
	}

	mutations := []mutation{
		{name: "replace new docID same value", value: keepOld, docIDChanges: true, apply: put(true)},
		{name: "replace new docID new value", value: takeNew, docIDChanges: true, apply: put(true)},
		{name: "replace same docID new value", value: takeNew, apply: put(false)},
		{
			name: "delete", docIDChanges: true,
			apply: func(ctx context.Context, shard *Shard, _, _ string, id strfmt.UUID, _ any) error {
				return shard.DeleteObject(ctx, id, time.Now())
			},
		},
		{name: "merge new docID new value", value: takeNew, docIDChanges: true, apply: merge(true)},
		{name: "merge same docID new value", value: takeNew, apply: merge(false)},
	}

	for _, mig := range migrations {
		for _, mut := range mutations {
			t.Run(mig.name+"/"+mut.name, func(t *testing.T) {
				ctx := testCtx()
				className := "BackfillRace_" + uuid.NewString()[:8]
				shd, idx := testShardWithSettings(t, ctx, mig.newClass(className), enthnsw.UserConfig{Skip: true},
					false, false, false)
				shard := shd.(*Shard)
				t.Cleanup(func() { shard.Shutdown(ctx) })

				for _, obj := range mig.corpus(t, className) {
					require.NoError(t, shard.PutObject(ctx, obj))
				}
				xID := strfmt.UUID(uuid.NewString())
				x := backfillRaceObject(className, mig.prop, xID, mig.oldValue)
				x.Object.LastUpdateTimeUnix = nowMs() - 1000
				require.NoError(t, shard.PutObject(ctx, x))
				oldDocID := liveDocIDs(t, shard)[xID]

				var finalValue any
				if mut.value != nil {
					finalValue = mut.value(mig.oldValue, mig.newValue)
				}

				xKey, err := uuid.MustParse(string(xID)).MarshalBinary()
				require.NoError(t, err)

				task := mig.newTask(t, shard, idx, className)
				var (
					backfillReadDocID uint64
					backfillReadProps int
					mutated           bool
					mutateErr         error
				)
				scan := task.objectsIteratorAsync
				task.objectsIteratorAsync = func(logger logrus.FieldLogger, s ShardLike, lastKey indexKey,
					keyParse func([]byte) indexKey, pe *storobj.PropertyExtraction, cutoff time.Time,
					breakCh <-chan bool, overlay map[string]inverted.PropertyOverlay,
				) (time.Time, <-chan *migrationData) {
					started, in := scan(logger, s, lastKey, keyParse, pe, cutoff, breakCh, overlay)
					out := make(chan *migrationData)
					enterrors.GoWrapper(func() {
						defer close(out)
						for md := range in {
							// The scan has read X; write it before the backfill writes X's postings.
							if md != nil && md.err == nil && bytes.Equal(md.key.Bytes(), xKey) {
								backfillReadDocID, backfillReadProps = md.docID, len(md.props)
								mutateErr = mut.apply(ctx, shard, className, mig.prop, xID, finalValue)
								mutated = true
							}
							out <- md
						}
					}, logger)
					return started, out
				}

				require.NoError(t, task.RunReindexOnlyOnShard(ctx, shard))
				require.True(t, mutated, "the backfill never read X")
				require.NoError(t, mutateErr)
				require.Equal(t, oldDocID, backfillReadDocID, "the backfill must have read X before the write")
				require.Positive(t, backfillReadProps, "the backfill must write X's pre-write postings")

				require.NoError(t, task.RunPrepareOnShard(ctx, shard))
				require.NoError(t, task.RunSwapOnShard(ctx, shard))

				live := liveDocIDs(t, shard)
				liveSet := map[uint64]struct{}{}
				for _, d := range live {
					liveSet[d] = struct{}{}
				}
				newDocID, xAlive := live[xID]
				require.Equal(t, finalValue != nil, xAlive)
				if mut.docIDChanges && xAlive {
					require.NotEqual(t, oldDocID, newDocID, "the write must have moved X to a new docID")
				} else if xAlive {
					require.Equal(t, oldDocID, newDocID)
				}

				fp := mig.fingerprint(t, shard.store.Bucket(mig.bucket))
				require.NotEmpty(t, fp, "positive control: the rebuilt bucket holds the corpus")

				for term, ids := range fp {
					for _, id := range ids {
						_, ok := liveSet[id]
						assert.Truef(t, ok, "term %q holds docID %d, which no object maps to", term, id)
					}
				}

				currentTerms := map[string]struct{}{}
				if xAlive {
					for _, term := range mig.targetTerms(finalValue) {
						currentTerms[term] = struct{}{}
						assert.Containsf(t, fp[term], newDocID, "X's current value is missing under term %q", term)
					}
				}
				for _, term := range mig.targetTerms(mig.oldValue) {
					if _, current := currentTerms[term]; current {
						continue
					}
					if xAlive {
						assert.NotContainsf(t, fp[term], newDocID, "X still matches its overwritten value under term %q", term)
					}
					assert.NotContainsf(t, fp[term], oldDocID, "X's old docID survives under term %q", term)
				}
			})
		}
	}
}

func backfillRaceObject(className, prop string, id strfmt.UUID, value any) *storobj.Object {
	return &storobj.Object{
		MarshallerVersion: 1,
		Object: models.Object{
			ID:         id,
			Class:      className,
			Properties: map[string]interface{}{prop: value},
		},
	}
}

// liveDocIDs maps every object in the shard's objects bucket to its docID.
func liveDocIDs(t *testing.T, shard *Shard) map[strfmt.UUID]uint64 {
	t.Helper()
	b := shard.store.Bucket(helpers.ObjectsBucketLSM)
	require.NotNil(t, b)
	c := b.Cursor()
	defer c.Close()
	out := map[strfmt.UUID]uint64{}
	for k, v := c.First(); k != nil; k, v = c.Next() {
		docID, err := storobj.DocIDFromBinary(v)
		require.NoError(t, err)
		id, err := uuid.FromBytes(k)
		require.NoError(t, err)
		out[strfmt.UUID(id.String())] = docID
	}
	return out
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
		lex, err := entinverted.LexicographicallySortableInt64(v)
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
