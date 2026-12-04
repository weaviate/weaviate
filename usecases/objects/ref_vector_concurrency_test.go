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

package objects

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/versioned"
	modcentroid "github.com/weaviate/weaviate/modules/ref2vec-centroid"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modules"
)

const refVecArticleID = strfmt.UUID("e1a60252-c38c-496d-8e54-306e1cedc5c4")

var refVecParagraphs = []struct {
	id     strfmt.UUID
	vector []float32
}{
	{"494a2fe5-3e4c-4e9a-a47e-afcd9814f5e0", []float32{2, 4, 6}},
	{"494a2fe5-3e4c-4e9a-a47e-afcd9814f5e1", []float32{4, 6, 8}},
	{"494a2fe5-3e4c-4e9a-a47e-afcd9814f5e2", []float32{6, 8, 10}},
}

// memRepo is an in-memory VectorRepo whose writes are atomic per object, as a
// shard's are. Its hook runs a concurrent write right after a read of the
// article, once at least hookAfterWrites writes have landed, so a test can
// place that write between a read and the write that follows it.
type memRepo struct {
	VectorRepo
	mu              sync.Mutex
	objects         map[string]*models.Object
	droppedVectors  []string
	hook            func()
	hookAfterWrites int
	writes          int
	// afterVectorMerge runs once after the first merge limited to named vectors.
	afterVectorMerge func()
	// ignoreVectorsToUpdate merges like a node that predates VectorsToUpdate.
	ignoreVectorsToUpdate bool
	// vectorMergeErr fails every merge that writes only vectors.
	vectorMergeErr error
}

func newMemRepo() *memRepo {
	return &memRepo{objects: map[string]*models.Object{}}
}

func memKey(class string, id strfmt.UUID, tenant string) string {
	return tenant + "/" + class + "/" + id.String()
}

func copyObject(o *models.Object) *models.Object {
	props := map[string]interface{}{}
	if p, ok := o.Properties.(map[string]interface{}); ok {
		for k, v := range p {
			if refs, ok := v.(models.MultipleRef); ok {
				v = slices.Clone(refs)
			}
			props[k] = v
		}
	}
	return &models.Object{
		Class: o.Class, ID: o.ID, Tenant: o.Tenant, Properties: props,
		Vector: slices.Clone(o.Vector), Vectors: maps.Clone(o.Vectors),
	}
}

func (r *memRepo) put(o *models.Object) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.objects[memKey(o.Class, o.ID, o.Tenant)] = copyObject(o)
}

func (r *memRepo) get(class string, id strfmt.UUID, tenant string) *models.Object {
	r.mu.Lock()
	defer r.mu.Unlock()
	if o, ok := r.objects[memKey(class, id, tenant)]; ok {
		return copyObject(o)
	}
	return nil
}

func (r *memRepo) Object(ctx context.Context, class string, id strfmt.UUID, _ search.SelectProperties,
	_ additional.Properties, _ *additional.ReplicationProperties, tenant string,
) (*search.Result, error) {
	r.mu.Lock()
	var res *search.Result
	if o, ok := r.objects[memKey(class, id, tenant)]; ok {
		c := copyObject(o)
		res = &search.Result{
			ClassName: c.Class, ID: c.ID, Tenant: c.Tenant, Schema: c.Properties,
			Vector: c.Vector, Vectors: c.Vectors,
		}
	}
	var hook func()
	if class == "Article" && r.hook != nil && r.writes >= r.hookAfterWrites {
		hook, r.hook = r.hook, nil
	}
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return res, nil
}

func (r *memRepo) delete(class string, id strfmt.UUID, tenant string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.objects, memKey(class, id, tenant))
}

func (r *memRepo) setHook(hook func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hook = hook
}

func (r *memRepo) Exists(ctx context.Context, class string, id strfmt.UUID,
	_ *additional.ReplicationProperties, tenant string,
) (bool, error) {
	return r.get(class, id, tenant) != nil, nil
}

func (r *memRepo) rejectDropped(vectors models.Vectors) error {
	for _, name := range r.droppedVectors {
		if _, ok := vectors[name]; ok {
			return fmt.Errorf("vector index not found for %s", name)
		}
	}
	return nil
}

func (r *memRepo) PutObject(ctx context.Context, o *models.Object, vector []float32,
	vectors map[string][]float32, multiVectors map[string][][]float32,
	_ *additional.ReplicationProperties, _ uint64,
) error {
	stored := copyObject(o)
	stored.Vector = vector
	stored.Vectors = models.Vectors{}
	for k, v := range vectors {
		stored.Vectors[k] = v
	}
	for k, v := range multiVectors {
		stored.Vectors[k] = v
	}
	if err := r.rejectDropped(stored.Vectors); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes++
	r.objects[memKey(o.Class, o.ID, o.Tenant)] = stored
	return nil
}

func (r *memRepo) AddReference(ctx context.Context, source *crossref.RefSource, target *crossref.Ref,
	_ *additional.ReplicationProperties, tenant string, _ uint64,
) error {
	return r.Merge(ctx, MergeDocument{
		Class: source.Class.String(), ID: source.TargetID,
		References: BatchReferences{{From: source, To: target}},
	}, nil, tenant, 0)
}

// Merge applies a MergeDocument the way a shard does.
func (r *memRepo) Merge(ctx context.Context, doc MergeDocument, _ *additional.ReplicationProperties,
	tenant string, _ uint64,
) error {
	if err := r.merge(doc, tenant); err != nil {
		return err
	}
	r.mu.Lock()
	var hook func()
	if len(doc.VectorsToUpdate) > 0 {
		hook, r.afterVectorMerge = r.afterVectorMerge, nil
	}
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (r *memRepo) merge(doc MergeDocument, tenant string) error {
	if err := r.rejectDropped(doc.Vectors); err != nil {
		return err
	}
	if r.vectorMergeErr != nil && len(doc.References) == 0 && len(doc.PrimitiveSchema) == 0 {
		return r.vectorMergeErr
	}
	if r.ignoreVectorsToUpdate {
		doc.VectorsToUpdate = nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.objects[memKey(doc.Class, doc.ID, tenant)]
	if !ok {
		return fmt.Errorf("object not found")
	}
	r.writes++
	o = copyObject(o)
	props := o.Properties.(map[string]interface{})
	for _, name := range doc.PropertiesToDelete {
		delete(props, name)
	}
	for name, v := range doc.PrimitiveSchema {
		props[name] = v
	}
	for _, ref := range doc.References {
		name := ref.From.Property.String()
		refs, _ := props[name].(models.MultipleRef)
		props[name] = append(refs, ref.To.SingleRef())
	}
	if doc.Vector != nil {
		o.Vector = doc.Vector
	}
	switch {
	case len(doc.VectorsToUpdate) > 0:
		for _, name := range doc.VectorsToUpdate {
			delete(o.Vectors, name)
			if v, ok := doc.Vectors[name]; ok {
				if o.Vectors == nil {
					o.Vectors = models.Vectors{}
				}
				o.Vectors[name] = v
			}
		}
	case len(doc.Vectors) > 0:
		o.Vectors = maps.Clone(doc.Vectors)
	}
	for _, name := range r.droppedVectors {
		delete(o.Vectors, name)
	}
	r.objects[memKey(doc.Class, doc.ID, tenant)] = o
	return nil
}

// refVecSchemaManager is fakeSchemaManager without the call recording, so
// concurrent writes can share it.
type refVecSchemaManager struct{ *fakeSchemaManager }

func (refVecSchemaManager) WaitForUpdate(context.Context, uint64) error { return nil }

func (s refVecSchemaManager) GetClass(_ context.Context, _ *models.Principal, name string) (*models.Class, error) {
	return s.GetSchemaResponse.GetClass(name), nil
}

func (s refVecSchemaManager) GetCachedClass(ctx context.Context, _ *models.Principal, names ...string,
) (map[string]versioned.Class, error) {
	return s.GetCachedClassNoAuth(ctx, names...)
}

func (s refVecSchemaManager) GetCachedClassNoAuth(_ context.Context, names ...string,
) (map[string]versioned.Class, error) {
	res := map[string]versioned.Class{}
	for _, name := range names {
		res[name] = versioned.Class{Class: s.GetSchemaResponse.GetClass(name)}
	}
	return res, nil
}

func refVecClass(kind string) *models.Class {
	class := articleSchemaForTest().Objects.Classes[1]
	if kind == "legacy" {
		class.ModuleConfig = map[string]interface{}{modcentroid.Name: map[string]interface{}{
			"referenceProperties": []interface{}{"hasParagraphs"},
			"method":              "mean",
		}}
		return class
	}
	class.Vectorizer = ""
	class.ModuleConfig = nil
	class.VectorIndexConfig = nil
	class.VectorConfig = map[string]models.VectorConfig{
		"centroid": {
			Vectorizer: map[string]interface{}{modcentroid.Name: map[string]interface{}{
				"referenceProperties": []interface{}{"hasParagraphs"},
				"method":              "mean",
			}},
			VectorIndexType:   "hnsw",
			VectorIndexConfig: hnsw.UserConfig{},
		},
		"other": {
			Vectorizer:        map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexType:   "hnsw",
			VectorIndexConfig: hnsw.UserConfig{},
		},
	}
	if kind == "named with dropped vector" {
		class.VectorConfig["dropped"] = models.VectorConfig{
			Vectorizer:      map[string]interface{}{"none": map[string]interface{}{}},
			VectorIndexType: "none",
		}
	}
	return class
}

type refVecSchemaGetter struct{ sch schema.Schema }

func (g refVecSchemaGetter) ReadOnlyClass(name string) *models.Class { return g.sch.GetClass(name) }

func newRefVecManager(t *testing.T, kind, tenant string) (*Manager, *memRepo) {
	t.Helper()
	sch := articleSchemaForTest()
	sch.Objects.Classes[1] = refVecClass(kind)
	logger, _ := test.NewNullLogger()

	provider := modules.NewProvider(logger, config.Config{})
	provider.Register(modcentroid.New())
	provider.SetSchemaGetter(refVecSchemaGetter{sch})

	repo := newMemRepo()
	if kind == "named with dropped vector" {
		repo.droppedVectors = []string{"dropped"}
	}
	for _, p := range refVecParagraphs {
		repo.put(&models.Object{Class: "Paragraph", ID: p.id, Tenant: tenant, Vector: p.vector})
	}

	schemaManager := refVecSchemaManager{&fakeSchemaManager{GetSchemaResponse: sch}}
	cfg := &config.WeaviateConfig{}
	m := NewManager(schemaManager, cfg, logger, &authorization.DummyAuthorizer{}, repo, provider, new(fakeMetrics), nil,
		NewAutoSchemaManager(schemaManager, repo, cfg, logger, prometheus.NewPedanticRegistry()))
	return m, repo
}

func refVecBeacon(i int) strfmt.URI {
	return crossref.New("localhost", "Paragraph", refVecParagraphs[i].id).SingleRef().Beacon
}

func refVecCentroid(idx ...int) []float32 {
	if len(idx) == 0 {
		return nil
	}
	out := make([]float32, 3)
	for _, i := range idx {
		for d, v := range refVecParagraphs[i].vector {
			out[d] += v
		}
	}
	for d := range out {
		out[d] /= float32(len(idx))
	}
	return out
}

func refVecAdd(i int) func(*Manager, string) error {
	return func(m *Manager, tenant string) error {
		if err := m.AddObjectReference(context.Background(), nil, &AddReferenceInput{
			Class: "Article", ID: refVecArticleID, Property: "hasParagraphs",
			Ref: models.SingleRef{Beacon: refVecBeacon(i)},
		}, nil, tenant); err != nil {
			return err
		}
		return nil
	}
}

func refVecDelete(i int) func(*Manager, string) error {
	return func(m *Manager, tenant string) error {
		if err := m.DeleteObjectReference(context.Background(), nil, &DeleteReferenceInput{
			Class: "Article", ID: refVecArticleID, Property: "hasParagraphs",
			Reference: models.SingleRef{Beacon: refVecBeacon(i)},
		}, nil, tenant); err != nil {
			return err
		}
		return nil
	}
}

func refVecPatch(title string, other []float32) func(*Manager, string) error {
	return func(m *Manager, tenant string) error {
		update := &models.Object{
			Class: "Article", ID: refVecArticleID, Tenant: tenant,
			Properties: map[string]interface{}{"title": title},
		}
		if other != nil {
			update.Vectors = models.Vectors{"other": other}
		}
		if err := m.MergeObject(context.Background(), nil, update, nil); err != nil {
			return err
		}
		return nil
	}
}

func refVecPut(title string, refs ...int) func(*Manager, string) error {
	return func(m *Manager, tenant string) error {
		var multi []interface{}
		for _, i := range refs {
			multi = append(multi, map[string]interface{}{"beacon": refVecBeacon(i).String()})
		}
		_, err := m.UpdateObject(context.Background(), nil, "Article", refVecArticleID, &models.Object{
			Class: "Article", ID: refVecArticleID, Tenant: tenant,
			Properties: map[string]interface{}{"title": title, "hasParagraphs": multi},
			Vectors:    models.Vectors{"other": []float32{7, 7, 7}},
		}, nil)
		return err
	}
}

func refVecStoredRefs(o *models.Object) []strfmt.URI {
	refs, _ := o.Properties.(map[string]interface{})["hasParagraphs"].(models.MultipleRef)
	beacons := make([]strfmt.URI, len(refs))
	for i, ref := range refs {
		beacons[i] = ref.Beacon
	}
	return beacons
}

func refVecStoredCentroid(kind string, o *models.Object) []float32 {
	if kind == "legacy" {
		if len(o.Vector) == 0 {
			return nil
		}
		return o.Vector
	}
	v, _ := o.Vectors["centroid"].([]float32)
	return v
}

// A write that lands between the read and the write of another write to the
// same object must survive, and the reference vector must end up computed
// from the references stored at the end.
func TestRefVector_InterleavedWrites(t *testing.T) {
	t.Parallel()

	type op = func(*Manager, string) error
	tests := []struct {
		name            string
		kind            string
		tenant          string
		initialRefs     []int
		initialCentroid bool
		write           op
		concurrent      op
		hookAfterWrites int
		wantRefs        []int
		wantTitle       string
		wantOther       []float32
		deleted         bool
	}{
		{
			name: "named: concurrent reference add", kind: "named",
			write: refVecAdd(0), concurrent: refVecAdd(1), hookAfterWrites: 1,
			wantRefs: []int{0, 1}, wantTitle: "initial",
		},
		{
			name: "named: concurrent patch", kind: "named",
			write: refVecAdd(0), concurrent: refVecPatch("patched", []float32{9, 9, 9}), hookAfterWrites: 1,
			wantRefs: []int{0}, wantTitle: "patched", wantOther: []float32{9, 9, 9},
		},
		{
			name: "named: concurrent put", kind: "named",
			write: refVecAdd(0), concurrent: refVecPut("put", 2), hookAfterWrites: 1,
			wantRefs: []int{2}, wantTitle: "put", wantOther: []float32{7, 7, 7},
		},
		{
			name: "named: reference delete, concurrent reference add", kind: "named", initialRefs: []int{0, 1},
			write: refVecDelete(0), concurrent: refVecAdd(2), hookAfterWrites: 1,
			wantRefs: []int{1, 2}, wantTitle: "initial",
		},
		{
			name: "named: patch, concurrent reference add", kind: "named", initialRefs: []int{0}, initialCentroid: true,
			write: refVecPatch("patched", []float32{9, 9, 9}), concurrent: refVecAdd(1), hookAfterWrites: 0,
			wantRefs: []int{0, 1}, wantTitle: "patched", wantOther: []float32{9, 9, 9},
		},
		{
			name: "named: patch healing a missing centroid, concurrent reference add", kind: "named", initialRefs: []int{0},
			write: refVecPatch("patched", nil), concurrent: refVecAdd(1), hookAfterWrites: 0,
			wantRefs: []int{0, 1}, wantTitle: "patched",
		},
		{
			name: "named: last reference deleted", kind: "named", initialRefs: []int{0}, initialCentroid: true,
			write:     refVecDelete(0),
			wantTitle: "initial",
		},
		{
			name: "named: multi-tenant, concurrent reference add", kind: "named", tenant: "tenant1",
			write: refVecAdd(0), concurrent: refVecAdd(1), hookAfterWrites: 1,
			wantRefs: []int{0, 1}, wantTitle: "initial",
		},
		{
			name: "named with a mid-drop vector: concurrent reference add", kind: "named with dropped vector",
			write: refVecAdd(0), concurrent: refVecAdd(1), hookAfterWrites: 1,
			wantRefs: []int{0, 1}, wantTitle: "initial",
		},
		{
			name: "named: object deleted concurrently", kind: "named",
			write: refVecAdd(0), hookAfterWrites: 1,
			concurrent: func(m *Manager, tenant string) error {
				m.vectorRepo.(*memRepo).delete("Article", refVecArticleID, tenant)
				return nil
			},
			deleted: true,
		},
		{
			name: "legacy: concurrent reference add", kind: "legacy",
			write: refVecAdd(0), concurrent: refVecAdd(1), hookAfterWrites: 1,
			wantRefs: []int{0, 1}, wantTitle: "initial",
		},
		{
			name: "legacy: concurrent patch", kind: "legacy",
			write: refVecAdd(0), concurrent: refVecPatch("patched", nil), hookAfterWrites: 1,
			wantRefs: []int{0}, wantTitle: "patched",
		},
		{
			name: "legacy: last reference deleted", kind: "legacy", initialRefs: []int{0}, initialCentroid: true,
			write:     refVecDelete(0),
			wantTitle: "initial",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, repo := newRefVecManager(t, tt.kind, tt.tenant)

			article := &models.Object{
				Class: "Article", ID: refVecArticleID, Tenant: tt.tenant,
				Properties: map[string]interface{}{"title": "initial"},
				Vectors:    models.Vectors{"other": []float32{1, 1, 1}},
			}
			if tt.kind == "named with dropped vector" {
				article.Vectors["dropped"] = []float32{5, 5, 5}
			}
			if len(tt.initialRefs) > 0 {
				var refs models.MultipleRef
				for _, i := range tt.initialRefs {
					refs = append(refs, &models.SingleRef{Beacon: refVecBeacon(i)})
				}
				article.Properties.(map[string]interface{})["hasParagraphs"] = refs
			}
			if tt.initialCentroid {
				if tt.kind == "legacy" {
					article.Vector = refVecCentroid(tt.initialRefs...)
				} else {
					article.Vectors["centroid"] = refVecCentroid(tt.initialRefs...)
				}
			}
			repo.put(article)

			if tt.concurrent != nil {
				repo.hookAfterWrites = tt.hookAfterWrites
				repo.hook = func() { require.NoError(t, tt.concurrent(m, tt.tenant)) }
			}
			require.NoError(t, tt.write(m, tt.tenant))
			require.Nil(t, repo.hook, "the concurrent write never ran")

			stored := repo.get("Article", refVecArticleID, tt.tenant)
			if tt.deleted {
				require.Nil(t, stored)
				return
			}
			require.NotNil(t, stored)
			wantBeacons := make([]strfmt.URI, len(tt.wantRefs))
			for i, idx := range tt.wantRefs {
				wantBeacons[i] = refVecBeacon(idx)
			}
			assert.ElementsMatch(t, wantBeacons, refVecStoredRefs(stored), "references")
			assert.Equal(t, tt.wantTitle, stored.Properties.(map[string]interface{})["title"], "title")
			assert.Equal(t, refVecCentroid(tt.wantRefs...), refVecStoredCentroid(tt.kind, stored), "centroid")
			if tt.kind != "legacy" {
				wantOther := tt.wantOther
				if wantOther == nil {
					wantOther = []float32{1, 1, 1}
				}
				assert.Equal(t, wantOther, stored.Vectors["other"], "other vector")
			}
			if tt.kind == "named with dropped vector" {
				assert.NotContains(t, stored.Vectors, "dropped", "a merge strips a mid-drop vector")
			}
		})
	}
}

// Many reference adds and patches racing on one object all land, and the
// reference vector matches every reference once they are done.
func TestRefVector_ConcurrentWrites(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"named", "legacy"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			m, repo := newRefVecManager(t, kind, "")
			repo.put(&models.Object{
				Class: "Article", ID: refVecArticleID,
				Properties: map[string]interface{}{"title": "initial"},
			})

			const rounds = 30
			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			for i := range rounds {
				eg.Go(func() error { return refVecAdd(i%len(refVecParagraphs))(m, "") })
				if i%10 == 0 {
					eg.Go(func() error { return refVecPatch(fmt.Sprintf("patched-%d", i), nil)(m, "") })
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			done := make(chan error, 1)
			enterrors.GoWrapper(func() { done <- eg.Wait() }, logger)
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("writes did not finish")
			}

			stored := repo.get("Article", refVecArticleID, "")
			refs := refVecStoredRefs(stored)
			require.Len(t, refs, rounds, "references")
			assert.NotEqual(t, "initial", stored.Properties.(map[string]interface{})["title"], "every patch was lost")

			var idx []int
			for _, beacon := range refs {
				for i := range refVecParagraphs {
					if beacon == refVecBeacon(i) {
						idx = append(idx, i)
					}
				}
			}
			assert.InDeltaSlice(t, refVecCentroid(idx...), refVecStoredCentroid(kind, stored), 1e-5, "centroid")
		})
	}
}

// References that change on every read exhaust the attempts: the caller gets an
// error, and the references and properties written so far are all kept.
func TestRefVector_GivesUpWhenReferencesKeepChanging(t *testing.T) {
	t.Parallel()
	m, repo := newRefVecManager(t, "named", "")
	repo.put(&models.Object{
		Class: "Article", ID: refVecArticleID,
		Properties: map[string]interface{}{"title": "initial"},
	})

	added := 0
	var addOne func()
	addOne = func() {
		source := crossref.NewSource("Article", "hasParagraphs", refVecArticleID)
		target := crossref.New("localhost", "Paragraph", refVecParagraphs[1].id)
		require.NoError(t, repo.AddReference(context.Background(), source, target, nil, "", 0))
		added++
		repo.setHook(addOne)
	}
	repo.hookAfterWrites = 1
	repo.setHook(addOne)

	err := refVecAdd(0)(m, "")
	require.ErrorContains(t, err, "gave up after")
	repo.setHook(nil)

	stored := repo.get("Article", refVecArticleID, "")
	assert.Len(t, refVecStoredRefs(stored), added+1, "references")
	assert.Equal(t, "initial", stored.Properties.(map[string]interface{})["title"], "title")
	assert.Equal(t, maxRefVectorAttempts+1, added, "reads after the first write")
}

// A stale writer overwriting the reference vector right after this write, with
// the references unchanged, is still caught by the verifying read.
func TestRefVector_StaleVectorOverwriteAfterWrite(t *testing.T) {
	t.Parallel()
	m, repo := newRefVecManager(t, "named", "")
	repo.put(&models.Object{
		Class: "Article", ID: refVecArticleID,
		Properties: map[string]interface{}{"title": "initial"},
	})
	repo.afterVectorMerge = func() {
		require.NoError(t, repo.merge(MergeDocument{
			Class: "Article", ID: refVecArticleID,
			Vectors:         models.Vectors{"centroid": []float32{9, 9, 9}},
			VectorsToUpdate: []string{"centroid"},
		}, ""))
	}

	require.NoError(t, refVecAdd(0)(m, ""))
	require.Nil(t, repo.afterVectorMerge, "the stale overwrite never ran")
	assert.Equal(t, refVecCentroid(0), refVecStoredCentroid("named", repo.get("Article", refVecArticleID, "")))
}

func refVecPutArticle(repo *memRepo, refs []int, withCentroid bool) {
	var multi models.MultipleRef
	for _, i := range refs {
		multi = append(multi, &models.SingleRef{Beacon: refVecBeacon(i)})
	}
	article := &models.Object{
		Class: "Article", ID: refVecArticleID,
		Properties: map[string]interface{}{"title": "initial", "hasParagraphs": multi},
		Vectors:    models.Vectors{"other": []float32{1, 1, 1}},
	}
	if withCentroid {
		article.Vectors["centroid"] = refVecCentroid(refs...)
	}
	repo.put(article)
}

// A node that predates VectorsToUpdate replaces all named vectors with the map
// it is sent, so every writer must keep sending the whole map.
func TestRefVector_NodeIgnoringVectorsToUpdate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		refs         []int
		write        func(*Manager, string) error
		wantRefs     []int
		wantCentroid []float32
		wantOther    []float32
	}{
		{name: "reference add", write: refVecAdd(0), wantRefs: []int{0}, wantCentroid: refVecCentroid(0), wantOther: []float32{1, 1, 1}},
		{name: "last reference deleted", refs: []int{0}, write: refVecDelete(0), wantCentroid: nil, wantOther: []float32{1, 1, 1}},
		{name: "patch of a sibling vector", refs: []int{0}, write: refVecPatch("p", []float32{9, 9, 9}), wantRefs: []int{0}, wantCentroid: refVecCentroid(0), wantOther: []float32{9, 9, 9}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, repo := newRefVecManager(t, "named", "")
			repo.ignoreVectorsToUpdate = true
			refVecPutArticle(repo, tt.refs, len(tt.refs) > 0)

			require.NoError(t, tt.write(m, ""))
			stored := repo.get("Article", refVecArticleID, "")
			wantBeacons := make([]strfmt.URI, len(tt.wantRefs))
			for i, idx := range tt.wantRefs {
				wantBeacons[i] = refVecBeacon(idx)
			}
			assert.ElementsMatch(t, wantBeacons, refVecStoredRefs(stored))
			assert.Equal(t, tt.wantCentroid, refVecStoredCentroid("named", stored))
			assert.Equal(t, tt.wantOther, stored.Vectors["other"])
		})
	}
}

// A ref vector write that fails on an object that still exists is reported.
func TestRefVector_MergeErrorSurfaces(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		kind    string
		refs    []int
		write   func(*Manager, string) error
		wantErr string
	}{
		{name: "named reference add", kind: "named", write: refVecAdd(0), wantErr: "store ref vector"},
		{name: "legacy reference add", kind: "legacy", write: refVecAdd(0), wantErr: "store ref vector"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, repo := newRefVecManager(t, tt.kind, "")
			refVecPutArticle(repo, tt.refs, false)
			repo.vectorMergeErr = errors.New("shard unavailable")

			require.ErrorContains(t, tt.write(m, ""), tt.wantErr)
			assert.NotEmpty(t, refVecStoredRefs(repo.get("Article", refVecArticleID, "")), "the reference write itself is kept")
		})
	}
}

// A named reference vector is derived from the references: one supplied in a
// patch is replaced by the one computed from them, or removed when there are none.
func TestRefVector_PatchSuppliesRefVector(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		refs         []int
		wantCentroid []float32
	}{
		{name: "no references", wantCentroid: nil},
		{name: "references", refs: []int{0}, wantCentroid: refVecCentroid(0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, repo := newRefVecManager(t, "named", "")
			refVecPutArticle(repo, tt.refs, len(tt.refs) > 0)

			require.Nil(t, m.MergeObject(context.Background(), nil, &models.Object{
				Class: "Article", ID: refVecArticleID,
				Properties: map[string]interface{}{"title": "p"},
				Vectors:    models.Vectors{"centroid": []float32{5, 5, 5}},
			}, nil))
			assert.Equal(t, tt.wantCentroid, refVecStoredCentroid("named", repo.get("Article", refVecArticleID, "")))
		})
	}
}
