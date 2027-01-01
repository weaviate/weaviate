//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package namespace

import (
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
)

// TestNamespaces_Ref2VecCentroid_SameIDInOtherNamespace writes a
// ref2vec-centroid Zoo through every path that vectorizes it and checks its
// vector against its ns1 Animals. ns2 holds an Animal under the same id, so a
// read outside ns1 changes the vector.
func TestNamespaces_Ref2VecCentroid_SameIDInOtherNamespace(t *testing.T) {
	t.Parallel()
	ns1, ns2, user1Key, user2Key := twoNamespaces(t)

	for _, key := range []string{user1Key, user2Key} {
		helper.CreateClassAuth(t, &models.Class{
			Class:      "Animal",
			Vectorizer: "none",
			Properties: []*models.Property{{Name: "name", DataType: []string{"text"}}},
		}, key)
		helper.CreateClassAuth(t, &models.Class{
			Class:      "Zoo",
			Vectorizer: "ref2vec-centroid",
			ModuleConfig: map[string]any{
				"ref2vec-centroid": map[string]any{"referenceProperties": []string{"hasAnimals"}},
			},
			Properties: []*models.Property{
				{Name: "name", DataType: []string{"text"}},
				{Name: "hasAnimals", DataType: []string{"Animal"}},
			},
		}, key)
	}
	t.Cleanup(func() {
		for _, ns := range []string{ns1, ns2} {
			helper.DeleteClassAuth(t, ns+":Zoo", adminKey)
			helper.DeleteClassAuth(t, ns+":Animal", adminKey)
		}
	})

	newID := func() strfmt.UUID { return strfmt.UUID(uuid.New().String()) }
	lion, tiger := newID(), newID()
	for _, a := range []struct {
		key    string
		id     strfmt.UUID
		vector []float32
	}{
		{user1Key, lion, []float32{1, 2, 3}},
		{user1Key, tiger, []float32{3, 4, 5}},
		{user2Key, lion, []float32{100, 100, 100}},
	} {
		_, err := helper.CreateObjectWithResponseAuth(t, &models.Object{
			Class: "Animal", ID: a.id, Vector: a.vector,
			Properties: map[string]any{"name": "animal"},
		}, a.key)
		require.NoError(t, err)
	}

	ref := func(id strfmt.UUID) *models.SingleRef {
		return &models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(id))}
	}
	zooProps := func(animals ...strfmt.UUID) map[string]any {
		refs := make([]any, 0, len(animals))
		for _, id := range animals {
			refs = append(refs, map[string]any{"beacon": string(ref(id).Beacon)})
		}
		return map[string]any{"name": "zoo", "hasAnimals": refs}
	}
	createZoo := func(key string, animals ...strfmt.UUID) strfmt.UUID {
		t.Helper()
		id := newID()
		_, err := helper.CreateObjectWithResponseAuth(t, &models.Object{
			Class: "Zoo", ID: id, Properties: zooProps(animals...),
		}, key)
		require.NoError(t, err)
		return id
	}
	requireZooVector := func(path, ns string, id strfmt.UUID, want []float32) {
		t.Helper()
		got, err := helper.GetObjectAuth(t, ns+":Zoo", id, adminKey, "vector")
		require.NoError(t, err, path)
		assert.Equal(t, want, []float32(got.Vector), path)
	}

	createdID := createZoo(user1Key, lion)
	requireZooVector("create", ns1, createdID, []float32{1, 2, 3})

	batchID := newID()
	helper.CreateObjectsBatchAuth(t, []*models.Object{
		{Class: "Zoo", ID: batchID, Properties: zooProps(lion, tiger)},
	}, user1Key)
	requireZooVector("batch import", ns1, batchID, []float32{2, 3, 4})

	adminID1, adminID2 := newID(), newID()
	helper.CreateObjectsBatchAuth(t, []*models.Object{
		{Class: ns1 + ":Zoo", ID: adminID1, Properties: zooProps(lion)},
		{Class: ns2 + ":Zoo", ID: adminID2, Properties: zooProps(lion)},
	}, adminKey)
	requireZooVector("admin batch import into ns1", ns1, adminID1, []float32{1, 2, 3})
	requireZooVector("admin batch import into ns2", ns2, adminID2, []float32{100, 100, 100})

	replacedID := createZoo(user1Key)
	_, err := helper.Client(t).Objects.ObjectsClassPut(objects.NewObjectsClassPutParams().
		WithClassName("Zoo").WithID(replacedID).
		WithBody(&models.Object{Class: "Zoo", ID: replacedID, Properties: zooProps(tiger)}),
		helper.CreateAuth(user1Key))
	require.NoError(t, err)
	requireZooVector("replace", ns1, replacedID, []float32{3, 4, 5})

	mergedID := createZoo(user1Key, lion)
	_, err = helper.Client(t).Objects.ObjectsClassPatch(objects.NewObjectsClassPatchParams().
		WithClassName("Zoo").WithID(mergedID).
		WithBody(&models.Object{Class: "Zoo", ID: mergedID, Properties: map[string]any{"name": "renamed"}}),
		helper.CreateAuth(user1Key))
	require.NoError(t, err)
	requireZooVector("merge", ns1, mergedID, []float32{1, 2, 3})

	refID := createZoo(user1Key)
	for _, animal := range []strfmt.UUID{lion, tiger} {
		_, err := helper.AddReferenceReturn(t, ref(animal), refID, "Zoo", "hasAnimals", "", helper.CreateAuth(user1Key))
		require.NoError(t, err)
	}
	requireZooVector("add references", ns1, refID, []float32{2, 3, 4})
	_, err = helper.DeleteReferenceReturn(t, ref(tiger), refID, "Zoo", "hasAnimals", "", helper.CreateAuth(user1Key))
	require.NoError(t, err)
	requireZooVector("delete a reference", ns1, refID, []float32{1, 2, 3})
}

// ref2vecEnv is one namespaced ref2vec-centroid setup: a namespaced user, a
// target class with two explicitly vectored objects, and a source class whose vector is
// the centroid of the targets its reference property points to.
type ref2vecEnv struct {
	key      string
	zoo      string
	animal   string
	tenant   string
	targetA  strfmt.UUID
	targetB  strfmt.UUID
	vectorA  []float32
	vectorB  []float32
	centroid []float32
}

func (e *ref2vecEnv) beacon(id strfmt.UUID) string {
	return "weaviate://localhost/" + e.animal + "/" + id.String()
}

func (e *ref2vecEnv) singleRef(id strfmt.UUID) *models.SingleRef {
	return &models.SingleRef{Beacon: strfmt.URI(e.beacon(id))}
}

func (e *ref2vecEnv) refProp(ids ...strfmt.UUID) []any {
	refs := make([]any, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, map[string]any{"beacon": e.beacon(id)})
	}
	return refs
}

func (e *ref2vecEnv) zooObject(id strfmt.UUID, refs ...strfmt.UUID) *models.Object {
	o := &models.Object{ID: id, Class: e.zoo, Tenant: e.tenant, Properties: map[string]any{}}
	if len(refs) > 0 {
		o.Properties = map[string]any{"hasAnimals": e.refProp(refs...)}
	}
	return o
}

// createZoo creates a source object with the given references through the
// plain create endpoint and returns its id.
func (e *ref2vecEnv) createZoo(t *testing.T, refs ...strfmt.UUID) strfmt.UUID {
	t.Helper()
	id := strfmt.UUID(uuid.New().String())
	_, err := helper.CreateObjectWithResponseAuth(t, e.zooObject(id, refs...), e.key)
	require.NoError(t, err)
	return id
}

func (e *ref2vecEnv) assertVector(t *testing.T, id strfmt.UUID, want []float32) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var (
			got *models.Object
			err error
		)
		if e.tenant != "" {
			got, err = helper.GetObjectAuthWithTenant(t, e.zoo, id, e.tenant, e.key, "vector")
		} else {
			got, err = helper.GetObjectAuth(t, e.zoo, id, e.key, "vector")
		}
		if !assert.NoError(c, err) {
			return
		}
		if assert.NotEmpty(c, got.Vector, "ref2vec vector must be computed from the namespaced targets") {
			assert.InDeltaSlice(c, want, []float32(got.Vector), 1e-5)
		}
	}, 10*time.Second, 100*time.Millisecond)
}

func newRef2VecEnv(t *testing.T, multiTenant bool) *ref2vecEnv {
	t.Helper()
	ns := uniqueNS()
	createNamespace(t, ns)
	t.Cleanup(func() { helper.DeleteNamespace(t, ns, adminKey) })
	key := createNamespacedUser(t, "u1", ns, adminKey)
	t.Cleanup(func() { helper.DeleteUser(t, ns+":u1", adminKey) })

	e := &ref2vecEnv{
		key:      key,
		zoo:      "Zoo",
		animal:   "Animal",
		vectorA:  []float32{1, 0, 0},
		vectorB:  []float32{0, 3, 0},
		centroid: []float32{0.5, 1.5, 0},
		targetA:  strfmt.UUID(uuid.New().String()),
		targetB:  strfmt.UUID(uuid.New().String()),
	}
	if multiTenant {
		e.tenant = "tenant1"
	}

	var mt *models.MultiTenancyConfig
	if multiTenant {
		mt = &models.MultiTenancyConfig{Enabled: true}
	}
	animalClass := &models.Class{
		Class:              e.animal,
		Vectorizer:         "none",
		MultiTenancyConfig: mt,
		Properties:         []*models.Property{{Name: "name", DataType: []string{"text"}}},
	}
	zooClass := &models.Class{
		Class:              e.zoo,
		Vectorizer:         "ref2vec-centroid",
		MultiTenancyConfig: mt,
		ModuleConfig: map[string]any{
			"ref2vec-centroid": map[string]any{"referenceProperties": []string{"hasAnimals"}},
		},
		Properties: []*models.Property{
			{Name: "hasAnimals", DataType: []string{e.animal}},
		},
	}

	helper.CreateClassAuth(t, animalClass, key)
	helper.CreateClassAuth(t, zooClass, key)
	t.Cleanup(func() {
		helper.DeleteClassAuth(t, ns+":"+e.zoo, adminKey)
		helper.DeleteClassAuth(t, ns+":"+e.animal, adminKey)
	})
	if multiTenant {
		for _, class := range []string{e.animal, e.zoo} {
			helper.CreateTenantsAuth(t, class, []*models.Tenant{{Name: e.tenant}}, key)
		}
	}
	for id, vec := range map[strfmt.UUID][]float32{e.targetA: e.vectorA, e.targetB: e.vectorB} {
		_, err := helper.CreateObjectWithResponseAuth(t, &models.Object{
			ID: id, Class: e.animal, Tenant: e.tenant, Vector: vec,
			Properties: map[string]any{"name": "animal"},
		}, key)
		require.NoError(t, err)
	}
	return e
}

func TestNamespaces_Ref2VecCentroid(t *testing.T) {
	t.Parallel()

	journeys := []struct {
		name string
		run  func(t *testing.T, e *ref2vecEnv) (id strfmt.UUID, want []float32)
	}{
		{
			name: "create with one inline reference",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				return e.createZoo(t, e.targetA), e.vectorA
			},
		},
		{
			name: "create with two inline references",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				return e.createZoo(t, e.targetA, e.targetB), e.centroid
			},
		},
		{
			name: "full update",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				id := e.createZoo(t)
				_, err := helper.Client(t).Objects.ObjectsClassPut(
					objects.NewObjectsClassPutParams().WithClassName(e.zoo).WithID(id).
						WithBody(e.zooObject(id, e.targetA, e.targetB)),
					helper.CreateAuth(e.key),
				)
				require.NoError(t, err)
				return id, e.centroid
			},
		},
		{
			name: "batch object import",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				id := strfmt.UUID(uuid.New().String())
				helper.CreateObjectsBatchAuth(t, []*models.Object{e.zooObject(id, e.targetA, e.targetB)}, e.key)
				return id, e.centroid
			},
		},
		{
			name: "add reference",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				id := e.createZoo(t)
				for _, target := range []strfmt.UUID{e.targetA, e.targetB} {
					_, err := helper.AddReferenceReturn(t, e.singleRef(target), id, e.zoo, "hasAnimals",
						e.tenant, helper.CreateAuth(e.key))
					require.NoError(t, err)
				}
				return id, e.centroid
			},
		},
		{
			name: "delete reference",
			run: func(t *testing.T, e *ref2vecEnv) (strfmt.UUID, []float32) {
				id := e.createZoo(t, e.targetA, e.targetB)
				_, err := helper.DeleteReferenceReturn(t, e.singleRef(e.targetB), id, e.zoo, "hasAnimals",
					e.tenant, helper.CreateAuth(e.key))
				require.NoError(t, err)
				return id, e.vectorA
			},
		},
	}

	variants := []struct {
		name        string
		multiTenant bool
	}{
		{name: "single-tenant"},
		{name: "multi-tenant", multiTenant: true},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			e := newRef2VecEnv(t, v.multiTenant)
			for _, j := range journeys {
				t.Run(j.name, func(t *testing.T) {
					id, want := j.run(t, e)
					e.assertVector(t, id, want)
				})
			}
		})
	}
}
