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
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/storobj"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/objects"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

const schemaRaceClass = "SchemaRace"

func schemaRaceTextProp(name string) *models.Property {
	return &models.Property{
		Name: name, DataType: schema.DataTypeText.PropString(), Tokenization: models.PropertyTokenizationWord,
		IndexFilterable: boolPtr(true), IndexSearchable: boolPtr(true),
	}
}

// liveClassGetter serves a class that can be swapped atomically, as the
// schema manager does, so a swap does not race with in-flight readers.
type liveClassGetter struct {
	schemaUC.SchemaGetter
	class atomic.Pointer[models.Class]
	// afterAnalysis runs once, right after the next read made by analyzeWrite.
	afterAnalysis atomic.Pointer[func()]
}

func (g *liveClassGetter) ReadOnlyClass(string) *models.Class {
	c := g.class.Load()
	if f := g.afterAnalysis.Load(); f != nil && calledFrom("Shard).analyzeWrite") && g.afterAnalysis.CompareAndSwap(f, nil) {
		defer (*f)()
	}
	return c
}

func calledFrom(fn string) bool {
	pcs := make([]uintptr, 16)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

func newSchemaRaceShard(t *testing.T, ctx context.Context) (*Shard, *liveClassGetter) {
	t.Helper()
	return newSchemaRaceShardWithProps(t, ctx, schemaRaceTextProp("text"))
}

func newSchemaRaceShardWithProps(t *testing.T, ctx context.Context, props ...*models.Property) (*Shard, *liveClassGetter) {
	t.Helper()
	class := &models.Class{
		Class:               schemaRaceClass,
		InvertedIndexConfig: invertedConfig(),
		Properties:          props,
	}
	live := &liveClassGetter{}
	live.class.Store(class)
	shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false,
		func(i *Index) {
			i.Config.TrackVectorDimensions = true
			i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{}
			live.SchemaGetter = i.getSchema
			i.getSchema = live
		})
	t.Cleanup(func() { _ = shardLike.Shutdown(context.Background()) })
	return concreteShard(t, shardLike), live
}

func schemaRaceAddProperty(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter, prop *models.Property) {
	t.Helper()
	next := *live.class.Load()
	next.Properties = append(append([]*models.Property(nil), next.Properties...), prop)
	live.class.Store(&next)
	logger, _ := test.NewNullLogger()
	eg := enterrors.NewErrorGroupWrapper(logger)
	s.initPropertyBuckets(ctx, eg, false, prop)
	require.NoError(t, eg.Wait())
}

func schemaRaceDropFilterable(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter, name string) {
	t.Helper()
	schemaRaceDropIndex(t, ctx, s, live, name, func(p *models.Property) { p.IndexFilterable = boolPtr(false) })
}

func schemaRaceDropSearchable(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter, name string) {
	t.Helper()
	schemaRaceDropIndex(t, ctx, s, live, name, func(p *models.Property) { p.IndexSearchable = boolPtr(false) })
}

func schemaRaceDropIndex(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter, name string,
	turnOff func(*models.Property),
) {
	t.Helper()
	next := *live.class.Load()
	next.Properties = nil
	var updated *models.Property
	for _, p := range live.class.Load().Properties {
		cp := *p
		if cp.Name == name {
			turnOff(&cp)
			updated = &cp
		}
		next.Properties = append(next.Properties, &cp)
	}
	require.NotNil(t, updated)
	live.class.Store(&next)
	logger, _ := test.NewNullLogger()
	eg := enterrors.NewErrorGroupWrapper(logger)
	var counts migrationSweepCounts
	s.updatePropertyBuckets(ctx, eg, updated, &counts)
	require.NoError(t, eg.Wait())
}

type schemaRaceCase struct {
	name     string
	parkedIn string
	seeded   bool
	change   func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter)
	write    func(ctx context.Context, s *Shard, id strfmt.UUID) error
	verify   func(t *testing.T, s *Shard, docID uint64)
}

var schemaRaceVec = []float32{1, 0, 0, 0}

func schemaRaceWriteCases() []schemaRaceCase {
	vec := schemaRaceVec

	putText := func(text string, extra map[string]interface{}) func(ctx context.Context, s *Shard, id strfmt.UUID) error {
		return func(ctx context.Context, s *Shard, id strfmt.UUID) error {
			props := map[string]interface{}{"text": text}
			for k, v := range extra {
				props[k] = v
			}
			return s.PutObject(ctx, &storobj.Object{
				MarshallerVersion: 1,
				Object:            models.Object{ID: id, Class: schemaRaceClass, Properties: props},
				Vector:            vec,
			})
		}
	}
	mergeProps := func(props map[string]interface{}) func(ctx context.Context, s *Shard, id strfmt.UUID) error {
		return func(ctx context.Context, s *Shard, id strfmt.UUID) error {
			return s.MergeObject(ctx, objects.MergeDocument{
				Class:           schemaRaceClass,
				ID:              id,
				UpdateTime:      time.Now().UnixMilli(),
				PrimitiveSchema: props,
			})
		}
	}

	mergePropsAndVector := func(props map[string]interface{}) func(ctx context.Context, s *Shard, id strfmt.UUID) error {
		return func(ctx context.Context, s *Shard, id strfmt.UUID) error {
			return s.MergeObject(ctx, objects.MergeDocument{
				Class:           schemaRaceClass,
				ID:              id,
				UpdateTime:      time.Now().UnixMilli(),
				PrimitiveSchema: props,
				Vector:          []float32{0, 1, 0, 0},
			})
		}
	}

	extraProp := schemaRaceTextProp("extra")
	addExtra := func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
		schemaRaceAddProperty(t, ctx, s, live, extraProp)
	}
	dropTextFilterable := func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
		schemaRaceDropFilterable(t, ctx, s, live, "text")
	}

	return []schemaRaceCase{
		{
			name:     "put with a value for a property added while waiting",
			parkedIn: "putObjectLSM",
			change:   addExtra,
			write:    putText("fresh", map[string]interface{}{"extra": "hello"}),
			verify:   verifyAddedPropertyPostings(true),
		},
		{
			name:     "put without a value for a property added while waiting",
			parkedIn: "putObjectLSM",
			change:   addExtra,
			write:    putText("fresh", nil),
			verify:   verifyAddedPropertyPostings(false),
		},
		{
			name:     "put replacing an object with a property added while waiting",
			parkedIn: "putObjectLSM",
			seeded:   true,
			change:   addExtra,
			write:    putText("replaced", map[string]interface{}{"extra": "hello"}),
			verify:   verifyAddedPropertyPostings(true),
		},
		{
			name:     "merge with a value for a property added while waiting",
			parkedIn: "mergeObjectInStorage",
			seeded:   true,
			change:   addExtra,
			write:    mergeProps(map[string]interface{}{"extra": "hello"}),
			verify:   verifyAddedPropertyPostings(true),
		},
		{
			name:     "vector-changing merge with a value for a property added while waiting",
			parkedIn: "mergeObjectInStorage",
			seeded:   true,
			change:   addExtra,
			write:    mergePropsAndVector(map[string]interface{}{"extra": "hello"}),
			verify:   verifyAddedPropertyPostings(true),
		},
		{
			name:     "vector-changing merge without a value for a property added while waiting",
			parkedIn: "mergeObjectInStorage",
			seeded:   true,
			change:   addExtra,
			write:    mergePropsAndVector(map[string]interface{}{"text": "merged"}),
			verify:   verifyAddedPropertyPostings(false),
		},
		{
			name:     "put of a new object while a filterable index is removed",
			parkedIn: "putObjectLSM",
			change:   dropTextFilterable,
			write:    putText("fresh", nil),
			verify:   verifyFilterableDropped,
		},
		{
			name:     "put replacing an object while a filterable index is removed",
			parkedIn: "putObjectLSM",
			seeded:   true,
			change:   dropTextFilterable,
			write:    putText("replaced", nil),
			verify:   verifyFilterableDropped,
		},
		{
			name:     "merge while a filterable index is removed",
			parkedIn: "mergeObjectInStorage",
			seeded:   true,
			change:   dropTextFilterable,
			write:    mergeProps(map[string]interface{}{"text": "merged"}),
			verify:   verifyFilterableDropped,
		},
	}
}

func TestShardWriteSchemaChangedWhileWaitingForLock(t *testing.T) {
	vec := schemaRaceVec
	tests := schemaRaceWriteCases()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, live := newSchemaRaceShard(t, ctx)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			if tt.seeded {
				require.NoError(t, putSchemaRaceSeed(ctx, s, id, vec))
			}

			lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]
			lock.Lock()
			locked := true
			defer func() {
				if locked {
					lock.Unlock()
				}
			}()

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			eg.Go(func() error { return tt.write(ctx, s, id) })

			require.Eventually(t, func() bool { return snapshotRaceParkedOn(tt.parkedIn) },
				10*time.Second, time.Millisecond, "writer never parked on the object lock")

			tt.change(t, ctx, s, live)

			lock.Unlock()
			locked = false
			require.NoError(t, eg.Wait())

			tt.verify(t, s, snapshotRaceStoredDocID(t, s, idBytes))
		})
	}
}

func TestShardWriteSchemaChangedAfterAnalysisWithoutContention(t *testing.T) {
	for _, tt := range schemaRaceWriteCases() {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, live := newSchemaRaceShard(t, ctx)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			if tt.seeded {
				require.NoError(t, putSchemaRaceSeed(ctx, s, id, schemaRaceVec))
			}

			// The change lands after the pre-lock analysis and before the lock
			// is taken, which nobody holds.
			change := func() { tt.change(t, ctx, s, live) }
			live.afterAnalysis.Store(&change)

			require.NoError(t, tt.write(ctx, s, id))
			require.Nil(t, live.afterAnalysis.Load(), "the schema change never ran after the pre-lock analysis")

			tt.verify(t, s, snapshotRaceStoredDocID(t, s, idBytes))
		})
	}
}

func TestShardWriteAnalysisFailureLeavesStorageUnchanged(t *testing.T) {
	tests := []struct {
		name   string
		seeded bool
		write  func(ctx context.Context, s *Shard, id strfmt.UUID) error
	}{
		{
			name: "put of a new object",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object: models.Object{
						ID: id, Class: schemaRaceClass, Properties: map[string]interface{}{"text": "fresh"},
					},
					Vector: schemaRaceVec,
				})
			},
		},
		{
			name:   "put replacing an object",
			seeded: true,
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object: models.Object{
						ID: id, Class: schemaRaceClass, Properties: map[string]interface{}{"text": "replaced"},
					},
					Vector: []float32{0, 1, 0, 0},
				})
			},
		},
		{
			name:   "vector-changing merge",
			seeded: true,
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class:           schemaRaceClass,
					ID:              id,
					UpdateTime:      time.Now().UnixMilli(),
					PrimitiveSchema: map[string]interface{}{"text": "merged"},
					Vector:          []float32{0, 1, 0, 0},
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, live := newSchemaRaceShard(t, ctx)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)
			if tt.seeded {
				require.NoError(t, putSchemaRaceSeed(ctx, s, id, schemaRaceVec))
			}

			objectsBucket := s.store.Bucket(helpers.ObjectsBucketLSM)
			rowBefore, err := objectsBucket.Get(idBytes)
			require.NoError(t, err)
			lengthBucket := helpers.BucketFromPropNameLengthLSM("text")
			lengthBefore := docIDRaceBucketDocIDs(t, s, lengthBucket)

			// The class vanishes after the pre-lock analysis, so the analysis
			// under the lock fails.
			vanish := func() { live.class.Store(nil) }
			live.afterAnalysis.Store(&vanish)
			err = tt.write(ctx, s, id)
			require.ErrorContains(t, err, "could not find class")

			rowAfter, err := objectsBucket.Get(idBytes)
			require.NoError(t, err)
			assert.Equal(t, rowBefore, rowAfter, "object row")
			assert.Equal(t, lengthBefore, docIDRaceBucketDocIDs(t, s, lengthBucket), "property-length postings")
		})
	}
}

func putSchemaRaceSeed(ctx context.Context, s *Shard, id strfmt.UUID, vec []float32) error {
	return s.PutObject(ctx, &storobj.Object{
		MarshallerVersion: 1,
		Object:            models.Object{ID: id, Class: schemaRaceClass, Properties: map[string]interface{}{"text": "seed"}},
		Vector:            vec,
	})
}

func verifyAddedPropertyPostings(withValue bool) func(t *testing.T, s *Shard, docID uint64) {
	return func(t *testing.T, s *Shard, docID uint64) {
		t.Helper()
		if withValue {
			assert.Contains(t, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLSM("extra")), docID,
				"filterable posting of the added property")
			assert.Contains(t, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("extra")), docID,
				"property-length posting of the added property")
			return
		}
		assert.Contains(t, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameNullLSM("extra")), docID,
			"null-state posting of the added property")
	}
}

func verifyFilterableDropped(t *testing.T, s *Shard, _ uint64) {
	t.Helper()
	assert.Nil(t, s.store.Bucket(helpers.BucketFromPropNameLSM("text")), "filterable bucket must be gone")
}

func TestShardBatchReferencesSchemaChangedWhileWaitingForLock(t *testing.T) {
	refProp := &models.Property{Name: "ref", DataType: []string{schemaRaceClass}}
	vec := []float32{1, 0, 0, 0}

	addRef := func(ctx context.Context, s *Shard, id strfmt.UUID) error {
		errs := s.AddReferencesBatch(ctx, objects.BatchReferences{{
			From: &crossref.RefSource{
				Local: true, PeerName: "localhost", Class: schema.ClassName(schemaRaceClass),
				Property: "ref", TargetID: id,
			},
			To: &crossref.Ref{
				Local: true, PeerName: "localhost", Class: schemaRaceClass,
				TargetID: strfmt.UUID(uuid.NewString()),
			},
			UpdateTime: time.Now().UnixMilli(),
		}})
		return errors.Join(errs...)
	}

	tests := []struct {
		name       string
		seededRefs int
		change     func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter)
	}{
		{
			name:       "first reference while the filterable index is removed",
			seededRefs: 0,
			change: func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
				schemaRaceDropFilterable(t, ctx, s, live, "ref")
			},
		},
		{
			name:       "further reference while the filterable index is removed",
			seededRefs: 1,
			change: func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
				schemaRaceDropFilterable(t, ctx, s, live, "ref")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, live := newSchemaRaceShardWithProps(t, ctx, schemaRaceTextProp("text"), refProp)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			require.NoError(t, putSchemaRaceSeed(ctx, s, id, vec))
			for range tt.seededRefs {
				require.NoError(t, addRef(ctx, s, id))
			}

			metaCount := helpers.BucketFromPropNameMetaCountLSM("ref")
			seededCounts := docIDRaceFilterableTerms(t, s, metaCount)

			lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]
			lock.Lock()
			locked := true
			defer func() {
				if locked {
					lock.Unlock()
				}
			}()

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			eg.Go(func() error { return addRef(ctx, s, id) })

			require.Eventually(t, func() bool { return snapshotRaceParkedOn("mutableMergeObjectLSMThen") },
				10*time.Second, time.Millisecond, "writer never parked on the object lock")

			tt.change(t, ctx, s, live)

			lock.Unlock()
			locked = false
			require.NoError(t, eg.Wait())

			assert.Nil(t, s.store.Bucket(helpers.BucketFromPropNameLSM("ref")), "filterable bucket must be gone")
			assert.Equal(t, seededCounts, docIDRaceFilterableTerms(t, s, metaCount),
				"no ref count posting is written for a property without an inverted index")
		})
	}
}

func TestShardWriteIndexDroppedAfterAnalysis(t *testing.T) {
	vec := []float32{1, 0, 0, 0}
	const prevDocID, nextDocID = uint64(6), uint64(7)

	dropFilterable := func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
		schemaRaceDropFilterable(t, ctx, s, live, "text")
	}
	dropSearchable := func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
		schemaRaceDropSearchable(t, ctx, s, live, "text")
	}
	removeBucketOnly := func(name string) func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter) {
		return func(t *testing.T, ctx context.Context, s *Shard, _ *liveClassGetter) {
			require.NoError(t, s.removeBucket(ctx, name))
		}
	}

	tests := []struct {
		name    string
		replace bool
		change  func(t *testing.T, ctx context.Context, s *Shard, live *liveClassGetter)
		wantErr string
	}{
		{name: "new object, filterable index removed", change: dropFilterable},
		{name: "new object, searchable index removed", change: dropSearchable},
		{name: "replacing object, filterable index removed", replace: true, change: dropFilterable},
		{name: "replacing object, searchable index removed", replace: true, change: dropSearchable},
		{
			name:    "new object, filterable bucket missing while the schema keeps the index",
			change:  removeBucketOnly(helpers.BucketFromPropNameLSM("text")),
			wantErr: "no bucket for prop 'text' found",
		},
		{
			name:    "new object, searchable bucket missing while the schema keeps the index",
			change:  removeBucketOnly(helpers.BucketSearchableFromPropNameLSM("text")),
			wantErr: "no bucket searchable for prop 'text' found",
		},
		{
			name:    "replacing object, filterable bucket missing while the schema keeps the index",
			replace: true,
			change:  removeBucketOnly(helpers.BucketFromPropNameLSM("text")),
			wantErr: "no bucket for prop 'text' found",
		},
	}

	newObj := func(text string) *storobj.Object {
		return &storobj.Object{
			MarshallerVersion: 1,
			Object: models.Object{
				ID: strfmt.UUID(uuid.NewString()), Class: schemaRaceClass,
				Properties: map[string]interface{}{"text": text},
			},
			Vector: vec,
		}
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s, live := newSchemaRaceShard(t, ctx)

			next := newObj("fresh")
			var prev *storobj.Object
			status := objectInsertStatus{docID: nextDocID}
			if tt.replace {
				prev = newObj("seed")
				status.docIDChanged, status.oldDocID = true, prevDocID
				st := s.loadPropValueIndexState()
				prevAnalysis, err := s.analyzeWrite(prev, nil)
				require.NoError(t, err)
				require.NoError(t, s.updateInvertedIndexLSM(st, prev, prevAnalysis.next,
					objectInsertStatus{docID: prevDocID}, nil, objectAnalysis{}))
			}

			st := s.loadPropValueIndexState()
			analyses, err := s.analyzeWrite(next, prev)
			require.NoError(t, err)

			tt.change(t, ctx, s, live)

			err = s.updateInvertedIndexLSM(st, next, analyses.next, status, prev, analyses.prev)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Contains(t, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("text")), nextDocID,
				"property-length posting is still written")
			if tt.replace {
				assert.NotContains(t, docIDRaceBucketDocIDs(t, s, helpers.BucketFromPropNameLengthLSM("text")), prevDocID,
					"previous docID is still removed from the remaining indexes")
			}
		})
	}
}
