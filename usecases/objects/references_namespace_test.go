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
	"slices"
	"strings"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	autherrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/monitoring"
	"github.com/weaviate/weaviate/usecases/objects/validation"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

// zooAnimalNSSchema returns a Zoo/Animal schema. When qualify is true both
// the class identifier AND the cross-ref Property.DataType are stored under
// the "customer1:" namespace, matching what a namespace-enabled cluster
// persists after QualifyPropertyDataTypes runs at the schema handler
// (usecases/schema/class.go:AddClass). User-facing API validation rejects
// `:` in DataType, but QualifyPropertyDataTypes mutates the slice in place
// before it reaches RAFT, and storage keeps the qualified form. The
// reference handlers must therefore strip qualified DataType reads back to
// the short form for downstream resolveNS / beacon construction (see
// autodetectToClass and properties_validation.go).
func zooAnimalNSSchema(qualify bool) []*models.Class {
	zoo, animal := "Zoo", "Animal"
	hasAnimalsDT := []string{"Animal"}
	if qualify {
		zoo = "customer1:Zoo"
		animal = "customer1:Animal"
		hasAnimalsDT = []string{"customer1:Animal"}
	}
	return []*models.Class{
		{
			Class:             zoo,
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
			Properties: []*models.Property{
				{
					Name:         "name",
					DataType:     schema.DataTypeText.PropString(),
					Tokenization: models.PropertyTokenizationWhitespace,
				},
				{Name: "hasAnimals", DataType: hasAnimalsDT},
			},
		},
		{
			Class:             animal,
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
			Properties: []*models.Property{
				{
					Name:         "name",
					DataType:     schema.DataTypeText.PropString(),
					Tokenization: models.PropertyTokenizationWhitespace,
				},
			},
		},
	}
}

// multiTargetNSSchema returns a Source class with a multi-target ref property
// hasOther pointing at [Alpha, Beta]. Used to exercise paths where autodetect
// cannot resolve the target class — autodetectToClass short-circuits on
// len(prop.DataType) > 1, so beacon.Class stays empty unless the caller
// supplied it explicitly.
func multiTargetNSSchema(qualify bool) []*models.Class {
	src, alpha, beta := "Source", "Alpha", "Beta"
	dt := []string{alpha, beta}
	if qualify {
		src = "customer1:Source"
		alpha = "customer1:Alpha"
		beta = "customer1:Beta"
		dt = []string{alpha, beta}
	}
	return []*models.Class{
		{
			Class:             src,
			VectorIndexConfig: hnsw.UserConfig{},
			Vectorizer:        config.VectorizerModuleNone,
			Properties: []*models.Property{
				{
					Name:         "name",
					DataType:     schema.DataTypeText.PropString(),
					Tokenization: models.PropertyTokenizationWhitespace,
				},
				{Name: "hasOther", DataType: dt},
			},
		},
		{Class: alpha, VectorIndexConfig: hnsw.UserConfig{}, Vectorizer: config.VectorizerModuleNone},
		{Class: beta, VectorIndexConfig: hnsw.UserConfig{}, Vectorizer: config.VectorizerModuleNone},
	}
}

// withAutoSchema turns auto-schema on and lets AddClassProperty fail with err,
// so a write carrying an unknown property can be steered. A nil err accepts
// the extension.
func withAutoSchema(err error) func(*config.WeaviateConfig, *fakeSchemaManager) {
	return func(cfg *config.WeaviateConfig, sm *fakeSchemaManager) {
		cfg.Config.AutoSchema.Enabled = runtime.NewDynamicValue(true)
		sm.AddClassPropertyErr = err
	}
}

// newNSManagers returns a Manager + BatchManager wired against the same
// in-memory fakes, with namespaces toggled by nsEnabled. Both managers share
// the schema, repo and authorizer so a test can exercise single-ref and
// batch-ref paths through the same world.
func newNSManagers(t *testing.T, classes []*models.Class, nsEnabled bool,
	opts ...func(*config.WeaviateConfig, *fakeSchemaManager),
) (*Manager, *BatchManager, *fakeObjectFinder, *fakeModulesProvider, *mocks.FakeAuthorizer) {
	t.Helper()
	sch := schema.Schema{Objects: &models.Schema{Classes: classes}}
	vectorRepo := &fakeObjectFinder{}
	cfg := &config.WeaviateConfig{
		Config: config.Config{
			AutoSchema: config.AutoSchema{Enabled: runtime.NewDynamicValue(false)},
			Namespaces: config.Namespaces{Enabled: nsEnabled},
		},
	}
	schemaManager := &fakeSchemaManager{GetSchemaResponse: sch}
	for _, opt := range opts {
		opt(cfg, schemaManager)
	}
	logger, _ := test.NewNullLogger()
	authorizer := mocks.NewMockAuthorizer()
	modulesProvider := getFakeModulesProvider()
	autoSchema := NewAutoSchemaManager(schemaManager, vectorRepo, cfg, logger, prometheus.NewPedanticRegistry())
	qualifier := qualifierFor(cfg.Config.Namespaces.Enabled)
	m := NewManager(schemaManager, cfg, logger, authorizer, vectorRepo, modulesProvider, &fakeMetrics{}, nil, autoSchema, qualifier)
	b := NewBatchManager(vectorRepo, modulesProvider, schemaManager, cfg, logger, authorizer, nil, autoSchema, qualifier)
	return m, b, vectorRepo, modulesProvider, authorizer
}

// withMultiTargetRefsWithoutClassDisabled sets DisableMultiTargetReferencesWithoutClass.
func withMultiTargetRefsWithoutClassDisabled(disabled bool) func(*config.WeaviateConfig, *fakeSchemaManager) {
	return func(cfg *config.WeaviateConfig, _ *fakeSchemaManager) {
		cfg.Config.DisableMultiTargetReferencesWithoutClass = runtime.NewDynamicValue(disabled)
	}
}

// countMultiTargetRefs gives m and b Metrics built on one registry, as the
// server builds them, and returns a reader of the exported
// multi_target_references_without_class_total.
func countMultiTargetRefs(t *testing.T, m *Manager, b *BatchManager) func() float64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	logger, _ := test.NewNullLogger()
	newMetrics := func() *Metrics {
		return NewMetrics(&monitoring.PrometheusMetrics{
			Registerer:       reg,
			QueriesCount:     prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "queries"}, []string{"class_name", "query_type"}),
			BatchTime:        prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "batch_time"}, []string{"operation", "class_name", "shard_name"}),
			BatchSizeTenants: prometheus.NewSummary(prometheus.SummaryOpts{Name: "batch_size_tenants"}),
			BatchSizeObjects: prometheus.NewSummary(prometheus.SummaryOpts{Name: "batch_size_objects"}),
		}, logger)
	}
	m.metrics, b.metrics = newMetrics(), newMetrics()
	return func() float64 {
		families, err := reg.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if f.GetName() == "multi_target_references_without_class_total" {
				return f.GetMetric()[0].GetCounter().GetValue()
			}
		}
		return 0
	}
}

// Test_InlineObjectWrites_CountMultiTargetRefsWithoutClass pins that object
// writes hand the Manager's and BatchManager's Metrics to the validator.
func Test_InlineObjectWrites_CountMultiTargetRefsWithoutClass(t *testing.T) {
	inlineClasslessObject := func() *models.Object {
		return &models.Object{Class: "Source", ID: "11111111-1111-4111-8111-111111111111", Properties: map[string]any{"hasOther": []any{map[string]any{
			"beacon": "weaviate://localhost/8e555f0d-8590-48c2-a9a6-70772ed14c0a",
		}}}}
	}
	t.Run("ValidateObject", func(t *testing.T) {
		m, b, _, _, _ := newNSManagers(t, multiTargetNSSchema(false), false, withMultiTargetRefsWithoutClassDisabled(true))
		counted := countMultiTargetRefs(t, m, b)
		err := m.ValidateObject(context.Background(), &models.Principal{Username: "admin"}, inlineClasslessObject(), nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), validation.ErrMultiTargetRefWithoutClass.Error())
		assert.Equal(t, 1.0, counted())
	})
	t.Run("AddObjects", func(t *testing.T) {
		m, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(false), false, withMultiTargetRefsWithoutClassDisabled(true))
		counted := countMultiTargetRefs(t, m, b)
		repo.On("BatchPutObjects", mock.Anything).Return(nil).Once()
		res, err := b.AddObjects(context.Background(), &models.Principal{Username: "admin"}, []*models.Object{inlineClasslessObject()}, nil, nil)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.Error(t, res[0].Err)
		assert.Contains(t, res[0].Err.Error(), validation.ErrMultiTargetRefWithoutClass.Error())
		assert.Equal(t, 1.0, counted())
	})
}

// qualifierFor returns the Qualifier a node with the given namespaces flag runs.
func qualifierFor(namespacesEnabled bool) namespacing.Qualifier {
	if namespacesEnabled {
		return wlnamespaces.NewPrefixing()
	}
	return namespacing.Disabled
}

// Test_References_NamespaceResolution_Add covers AddObjectReference's two-view
// target handling: the qualified class drives in-memory authz and existence
// checks, while the *stored* beacon (passed to AddReference) carries the
// short class so the on-disk URI stays namespace-portable.
//
// Subtests:
//  1. namespaced principal, autodetected target: source qualifies to
//     customer1:Zoo for authz; existence-checks key on customer1:Animal; the
//     beacon written to the repo is short.
//  2. namespaced principal sending a foreign-namespace target via qualified
//     beacon: rejected with 422 at the prefix validator.
//  3. global admin on NS-enabled cluster submitting a qualified target
//     beacon: stored beacon is normalized to short (StripQualification).
//  4. global principal on a non-namespace cluster: short class names flow
//     through untouched (regression guard).
func Test_References_NamespaceResolution_Add(t *testing.T) {
	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	refID := strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")
	beacon := strfmt.URI("weaviate://localhost/" + string(refID))

	t.Run("namespaced principal: qualified ops, short on storage", func(t *testing.T) {
		m, _, repo, mp, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Exists", "customer1:Animal", refID).Return(true, nil).Once()
		repo.On("Exists", "customer1:Zoo", id).Return(true, nil).Once()
		repo.On("AddReference",
			mock.MatchedBy(func(s *crossref.RefSource) bool {
				return s != nil && string(s.Class) == "customer1:Zoo" && string(s.Property) == "hasAnimals" && s.TargetID == id
			}),
			mock.MatchedBy(func(target *crossref.Ref) bool {
				// Stored beacon must carry the SHORT target class.
				return target != nil && target.Class == "Animal" && target.TargetID == refID
			}),
		).Return(nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &AddReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{Beacon: beacon},
		}
		err := m.AddObjectReference(context.Background(), principal, input, nil, "")
		require.Nil(t, err)

		require.NotEmpty(t, authz.Calls())
		assert.Contains(t, authz.Calls()[0].Resources[0], "customer1:Zoo")
		// The rewritten beacon on input.Ref reflects the storage shape too.
		assert.Equal(t, strfmt.URI("weaviate://localhost/Animal/"+string(refID)), input.Ref.Beacon)
		repo.AssertExpectations(t)
	})

	t.Run("namespaced principal sending qualified target beacon is rejected", func(t *testing.T) {
		m, _, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &AddReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/customer2:Animal/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusUnprocessableEntity, err.Code)
		repo.AssertExpectations(t)
	})

	t.Run("global admin on NS cluster submitting qualified target writes short", func(t *testing.T) {
		// Admin addresses both source and target by their qualified storage
		// names (WS4 contract: admins use qualified). Our job is to make sure
		// the *stored beacon* still ends up short on disk for portability.
		m, _, repo, mp, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Exists", "customer1:Animal", refID).Return(true, nil).Once()
		repo.On("Exists", "customer1:Zoo", id).Return(true, nil).Once()
		repo.On("AddReference",
			mock.MatchedBy(func(s *crossref.RefSource) bool { return string(s.Class) == "customer1:Zoo" }),
			mock.MatchedBy(func(target *crossref.Ref) bool {
				return target.Class == "Animal" && target.TargetID == refID
			}),
		).Return(nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		admin := &models.Principal{Username: "admin"}
		input := &AddReferenceInput{
			Class: "customer1:Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/customer1:Animal/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(), admin, input, nil, "")
		require.Nil(t, err)
		assert.Equal(t, strfmt.URI("weaviate://localhost/Animal/"+string(refID)), input.Ref.Beacon)
		repo.AssertExpectations(t)
	})

	t.Run("global principal on non-namespace cluster leaves class unchanged", func(t *testing.T) {
		m, _, repo, mp, authz := newNSManagers(t, zooAnimalNSSchema(false), false)
		repo.On("Exists", "Animal", refID).Return(true, nil).Once()
		repo.On("Exists", "Zoo", id).Return(true, nil).Once()
		repo.On("AddReference",
			mock.MatchedBy(func(s *crossref.RefSource) bool { return string(s.Class) == "Zoo" }),
			mock.MatchedBy(func(target *crossref.Ref) bool { return target.Class == "Animal" }),
		).Return(nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		input := &AddReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{Beacon: beacon},
		}
		err := m.AddObjectReference(context.Background(), &models.Principal{Username: "admin"}, input, nil, "")
		require.Nil(t, err)
		require.NotEmpty(t, authz.Calls())
		assert.Contains(t, authz.Calls()[0].Resources[0], "/Zoo/")
		assert.NotContains(t, authz.Calls()[0].Resources[0], ":Zoo")
		repo.AssertExpectations(t)
	})

	t.Run("NS: classless beacon on multi-target ref property is rejected before existence check", func(t *testing.T) {
		// Single-ref add mirror of references_delete.go's NS gate and the
		// batch + inline-properties write-path gates. autodetectToClass
		// returns replace=false on a multi-target prop, leaving targetRef
		// classless. Without the gate, validateExistence would hit
		// DB.Exists with Class=="" → anyExists, which refuses it with
		// NAMESPACES_ENABLED.
		m, _, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		// No repo.On("Exists") expectations — the existence check must
		// never run for a classless multi-target ref.

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &AddReferenceInput{
			Class: "Source", ID: id, Property: "hasOther",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusBadRequest, err.Code)
		assert.Contains(t, err.Msg, "multi-target references require")
		repo.AssertExpectations(t)
	})

	t.Run("non-NS: classless beacon is authorized and probed in the property's targets only", func(t *testing.T) {
		// The gate is NS-only, and the stored beacon stays classless. Denying
		// the all-collections scope pins that only Alpha and Beta are needed.
		beacon := strfmt.URI("weaviate://localhost/" + string(refID))
		ops := []struct {
			name    string
			arrange func(*fakeObjectFinder)
			call    func(*Manager) *Error
		}{
			{
				name: "add reference",
				arrange: func(repo *fakeObjectFinder) {
					repo.On("Exists", "Source", id).Return(true, nil).Once()
					repo.On("AddReference", mock.Anything, mock.Anything).Return(nil).Once()
				},
				call: func(m *Manager) *Error {
					return m.AddObjectReference(context.Background(), &models.Principal{Username: "u"},
						&AddReferenceInput{Class: "Source", ID: id, Property: "hasOther", Ref: models.SingleRef{Beacon: beacon}}, nil, "")
				},
			},
			{
				name: "replace references",
				arrange: func(repo *fakeObjectFinder) {
					repo.On("Object", "Source", id, mock.Anything, mock.Anything, "").
						Return(&search.Result{ID: id, ClassName: "Source", Schema: map[string]interface{}{}}, nil).Once()
					repo.On("PutObject", mock.Anything, mock.Anything).Return(nil).Once()
				},
				call: func(m *Manager) *Error {
					return m.UpdateObjectReferences(context.Background(), &models.Principal{Username: "u"},
						&PutReferenceInput{Class: "Source", ID: id, Property: "hasOther", Refs: models.MultipleRef{{Beacon: beacon}}}, nil, "")
				},
			},
		}
		for _, op := range ops {
			t.Run(op.name, func(t *testing.T) {
				m, _, repo, mp, authz := newNSManagers(t, multiTargetNSSchema(false), false)
				authz.Deny(authorization.ShardsData("", "")...)
				repo.On("Exists", "Alpha", refID).Return(false, nil).Once()
				repo.On("Exists", "Beta", refID).Return(true, nil).Once()
				mp.On("UsingRef2Vec", mock.Anything).Return(false)
				op.arrange(repo)

				require.Nil(t, op.call(m))
				var targetReads [][]string
				for _, call := range authz.Calls() {
					if call.Verb == authorization.READ {
						targetReads = append(targetReads, call.Resources)
					}
				}
				require.NotEmpty(t, targetReads)
				var got []string
				for _, r := range targetReads {
					got = append(got, r...)
				}
				assert.Subset(t, got, append(authorization.ShardsData("Alpha", ""), authorization.ShardsData("Beta", "")...))
				repo.AssertNotCalled(t, "Exists", "", refID)
				repo.AssertExpectations(t)
			})
		}
	})

	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("non-NS: classless beacon on multi-target ref property, DisableMultiTargetReferencesWithoutClass=%t", disabled), func(t *testing.T) {
			// Without namespaces the flag decides. Unset, existence is probed in
			// the property's targets. Either way the beacon is counted.
			m, b, repo, mp, _ := newNSManagers(t, multiTargetNSSchema(false), false,
				withMultiTargetRefsWithoutClassDisabled(disabled))
			counted := countMultiTargetRefs(t, m, b)
			if !disabled {
				repo.On("Exists", "Alpha", refID).Return(false, nil).Once()
				repo.On("Exists", "Beta", refID).Return(true, nil).Once()
				repo.On("Exists", "Source", id).Return(true, nil).Once()
				repo.On("AddReference", mock.Anything, mock.Anything).Return(nil).Once()
				mp.On("UsingRef2Vec", mock.Anything).Return(false)
			}

			input := &AddReferenceInput{
				Class: "Source", ID: id, Property: "hasOther",
				Ref: models.SingleRef{
					Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
				},
			}
			err := m.AddObjectReference(context.Background(), &models.Principal{Username: "admin"}, input, nil, "")
			if disabled {
				require.NotNil(t, err)
				assert.Equal(t, StatusBadRequest, err.Code)
				assert.ErrorIs(t, err.Err, validation.ErrMultiTargetRefWithoutClass)
			} else {
				require.Nil(t, err)
			}
			assert.Equal(t, 1.0, counted())
			repo.AssertExpectations(t)
		})
	}

	t.Run("NS: classless multi-target gate fires for global admin too", func(t *testing.T) {
		// Item 2 lock-in: before the explicit gate, root callers were only
		// "accidentally" stopped by the ShardsData("",tenant) wildcard authz
		// — and root has * permissions, so they would have slipped through
		// to DB.anyExists. The gate must reject root identically to a
		// namespaced caller. Admin addresses Source by its qualified name
		// (WS4 contract for admins on NS clusters).
		m, _, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		// No Exists expectations: the gate must fire before validateExistence.
		input := &AddReferenceInput{
			Class: "customer1:Source", ID: id, Property: "hasOther",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusBadRequest, err.Code)
		assert.Contains(t, err.Msg, "multi-target references require")
		repo.AssertExpectations(t)
	})

	t.Run("NS: admin foreign-namespace qualified target is rejected by QualifyRefTarget", func(t *testing.T) {
		// Item 3 lock-in: cross-namespace ref policy on the write paths.
		// Source is in customer1, target prefix is customer2 — QRT must
		// reject ANY caller (even root) because the ref would span
		// namespaces. Wiring check that AddObjectReference routes the
		// target through QualifyRefTarget exactly like the delete path
		// (which has its own coverage at line 322).
		m, _, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		// No Exists expectations: the rejection happens before existence.
		input := &AddReferenceInput{
			Class: "customer1:Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/customer2:Animal/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusUnprocessableEntity, err.Code)
		assert.Contains(t, err.Msg, "is not a valid class name")
		repo.AssertExpectations(t)
	})

	t.Run("NS: a Forbidden from QualifyRefTarget answers 403", func(t *testing.T) {
		m, _, _, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		m.qualifier = refTargetRefusing{wlnamespaces.NewPrefixing(), autherrs.NewForbidden(nil, "read", "collections/Animal")}
		input := &AddReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID))},
		}
		err := m.AddObjectReference(context.Background(),
			&models.Principal{Username: "u", Namespace: "customer1"}, input, nil, "")
		require.ErrorAs(t, errOf(err), &autherrs.Forbidden{})
		assert.Equal(t, StatusForbidden, err.Code)
	})

	t.Run("NS: admin short target qualifies into source namespace (Matrix A row 4)", func(t *testing.T) {
		// Item 4 lock-in: the happy-path branch most other tests skip.
		// Admin submits an unqualified target ("Animal") against a
		// customer1:Zoo source on an NS cluster. QualifyRefTarget must
		// qualify the in-memory class to customer1:Animal (driving authz +
		// existence to the right shard) while the *stored* beacon stays
		// SHORT for namespace portability.
		m, _, repo, mp, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Exists", "customer1:Animal", refID).Return(true, nil).Once()
		repo.On("Exists", "customer1:Zoo", id).Return(true, nil).Once()
		repo.On("AddReference",
			mock.MatchedBy(func(s *crossref.RefSource) bool { return string(s.Class) == "customer1:Zoo" }),
			mock.MatchedBy(func(target *crossref.Ref) bool {
				// Short on disk for portability.
				return target.Class == "Animal" && target.TargetID == refID
			}),
		).Return(nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		input := &AddReferenceInput{
			Class: "customer1:Zoo", ID: id, Property: "hasAnimals",
			Ref: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			},
		}
		err := m.AddObjectReference(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.Nil(t, err)
		// Stored beacon is rewritten to the short class.
		assert.Equal(t, strfmt.URI("weaviate://localhost/Animal/"+string(refID)), input.Ref.Beacon)
		// Authz saw the qualified target class so it routes to the right shard.
		sawQualifiedTarget := false
		for _, c := range authz.Calls() {
			for _, r := range c.Resources {
				if strings.Contains(r, "customer1:Animal") {
					sawQualifiedTarget = true
				}
			}
		}
		assert.True(t, sawQualifiedTarget,
			"authz must see the qualified target — short input must be qualified into source's NS")
		repo.AssertExpectations(t)
	})
}

// Test_References_NamespaceResolution_Update covers UpdateObjectReferences for
// the namespaced happy path: source class and each entry in the multi-ref
// payload pass through resolveNS, so the schema lookup, authz, and existence
// checks all see the qualified names.
func Test_References_NamespaceResolution_Update(t *testing.T) {
	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	refID := strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")

	t.Run("namespaced principal qualifies source and explicit target", func(t *testing.T) {
		m, _, repo, _, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		// Source object lookup — the existing class fetch goes through
		// getObjectFromRepo which calls Object with the qualified class
		// because we pass an explicit (resolved) source class.
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).Return(nil, ErrNotFound{}).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		refs := models.MultipleRef{&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			Class:  "Animal",
		}}
		input := &PutReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals", Refs: refs,
		}
		// UpdateObjectReferences fails at the source object lookup (we don't
		// have a real repo) — what we care about is that authz hit the
		// qualified class before the failure.
		err := m.UpdateObjectReferences(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		require.NotEmpty(t, authz.Calls())
		assert.Contains(t, authz.Calls()[0].Resources[0], "customer1:Zoo")
	})

	t.Run("NS: classless beacon on multi-target ref property is rejected before existence check", func(t *testing.T) {
		// PUT-side mirror of the gate in references_add.go / batch /
		// inline-properties / delete. Without it, a classless ref reaches
		// validateExistence → DB.anyExists, which refuses it with
		// NAMESPACES_ENABLED.
		m, _, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		// Source-object lookup is needed before the loop; mock it as
		// not-found so we exercise the gate during the per-ref loop.
		repo.On("Object", "customer1:Source", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Source",
				Schema:    map[string]interface{}{"name": "src"},
			}, nil).Once()
		// No repo.On("Exists") expectations — the existence check must
		// never run for the classless multi-target ref.

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		refs := models.MultipleRef{&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
		}}
		input := &PutReferenceInput{
			Class: "Source", ID: id, Property: "hasOther", Refs: refs,
		}
		err := m.UpdateObjectReferences(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusBadRequest, err.Code)
		assert.Contains(t, err.Msg, "multi-target references require")
		repo.AssertExpectations(t)
	})

	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("non-NS: classless beacon on multi-target ref property, DisableMultiTargetReferencesWithoutClass=%t", disabled), func(t *testing.T) {
			m, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(false), false,
				withMultiTargetRefsWithoutClassDisabled(disabled))
			counted := countMultiTargetRefs(t, m, b)
			repo.On("Object", "Source", id, mock.Anything, mock.Anything, mock.Anything).
				Return(&search.Result{
					ClassName: "Source",
					Schema:    map[string]interface{}{"name": "src"},
				}, nil).Once()
			if !disabled {
				repo.On("Exists", "Alpha", refID).Return(false, nil).Once()
				repo.On("Exists", "Beta", refID).Return(true, nil).Once()
				repo.On("PutObject", mock.Anything, mock.Anything).Return(nil).Once()
			}

			input := &PutReferenceInput{
				Class: "Source", ID: id, Property: "hasOther",
				Refs: models.MultipleRef{&models.SingleRef{
					Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
				}},
			}
			err := m.UpdateObjectReferences(context.Background(), &models.Principal{Username: "admin"}, input, nil, "")
			if disabled {
				require.NotNil(t, err)
				assert.Equal(t, StatusBadRequest, err.Code)
				assert.ErrorIs(t, err.Err, validation.ErrMultiTargetRefWithoutClass)
			} else {
				require.Nil(t, err)
			}
			assert.Equal(t, 1.0, counted())
			repo.AssertExpectations(t)
		})
	}

	t.Run("NS: classless multi-target gate fires for global admin too", func(t *testing.T) {
		// Item 2 lock-in (PUT side): same gate must fire for root callers,
		// not just namespaced. Without the explicit gate root would have
		// slipped past the wildcard authz backstop.
		m, _, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		repo.On("Object", "customer1:Source", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Source",
				Schema:    map[string]interface{}{"name": "src"},
			}, nil).Once()
		// No Exists expectations.
		refs := models.MultipleRef{&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
		}}
		input := &PutReferenceInput{
			Class: "customer1:Source", ID: id, Property: "hasOther", Refs: refs,
		}
		err := m.UpdateObjectReferences(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusBadRequest, err.Code)
		assert.Contains(t, err.Msg, "multi-target references require")
		repo.AssertExpectations(t)
	})

	t.Run("NS: admin foreign-namespace qualified target is rejected by QualifyRefTarget", func(t *testing.T) {
		// Item 3 lock-in (PUT side): wiring check that the per-ref loop
		// routes the target through QRT. Foreign-NS prefix must be rejected
		// even for root.
		m, _, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Zoo",
				Schema:    map[string]interface{}{"name": "z"},
			}, nil).Once()
		// No Exists expectations: rejection happens before existence.
		refs := models.MultipleRef{&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/customer2:Animal/" + string(refID)),
			Class:  "customer2:Animal",
		}}
		input := &PutReferenceInput{
			Class: "customer1:Zoo", ID: id, Property: "hasAnimals", Refs: refs,
		}
		err := m.UpdateObjectReferences(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusUnprocessableEntity, err.Code)
		assert.Contains(t, err.Msg, "is not a valid class name")
		repo.AssertExpectations(t)
	})

	t.Run("NS: a Forbidden from QualifyRefTarget answers 403", func(t *testing.T) {
		m, _, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		m.qualifier = refTargetRefusing{wlnamespaces.NewPrefixing(), autherrs.NewForbidden(nil, "read", "collections/Animal")}
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{ClassName: "customer1:Zoo"}, nil).Once()
		input := &PutReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Refs: models.MultipleRef{{Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID))}},
		}
		err := m.UpdateObjectReferences(context.Background(),
			&models.Principal{Username: "u", Namespace: "customer1"}, input, nil, "")
		require.ErrorAs(t, errOf(err), &autherrs.Forbidden{})
		assert.Equal(t, StatusForbidden, err.Code)
		repo.AssertExpectations(t)
	})

	t.Run("NS: admin short target qualifies into source namespace (Matrix A row 4)", func(t *testing.T) {
		// Item 4 lock-in (PUT side): admin happy path with short target.
		// QRT must qualify in-memory; stored beacon stays short.
		m, _, repo, mp, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Zoo",
				Schema:    map[string]interface{}{"name": "z"},
			}, nil).Once()
		repo.On("Exists", "customer1:Animal", refID).Return(true, nil).Once()
		repo.On("PutObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		refs := models.MultipleRef{&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			Class:  "Animal",
		}}
		input := &PutReferenceInput{
			Class: "customer1:Zoo", ID: id, Property: "hasAnimals", Refs: refs,
		}
		err := m.UpdateObjectReferences(context.Background(),
			&models.Principal{Username: "admin"}, input, nil, "")
		require.Nil(t, err)
		// Stored beacon ends up SHORT.
		assert.Equal(t, strfmt.URI("weaviate://localhost/Animal/"+string(refID)), input.Refs[0].Beacon)
		// Authz routed to the qualified target shard.
		sawQualifiedTarget := false
		for _, c := range authz.Calls() {
			for _, r := range c.Resources {
				if strings.Contains(r, "customer1:Animal") {
					sawQualifiedTarget = true
				}
			}
		}
		assert.True(t, sawQualifiedTarget,
			"authz must see the qualified target — short input must be qualified into source's NS")
		repo.AssertExpectations(t)
	})
}

// Test_References_NamespaceResolution_Delete covers DeleteObjectReference's
// asymmetric handling: the source class is namespace-qualified for authz, but
// the target beacon is not — it's compared byte-for-byte against the stored
// short beacon. A namespaced user submitting a foreign-namespace target is
// still rejected with 422 via ValidateNamespacePrefix for consistency with
// add/update.
func Test_References_NamespaceResolution_Delete(t *testing.T) {
	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	refID := strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")

	t.Run("namespaced principal qualifies source class for authz", func(t *testing.T) {
		m, _, repo, _, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		// Source-object lookup goes through Object(qualifiedClass, ...). We
		// stub it to return ErrNotFound so DeleteObjectReference returns
		// early — the assertion is on the authz call that already ran with
		// the qualified class.
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).Return(nil, ErrNotFound{}).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &DeleteReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Reference: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			},
		}
		_ = m.DeleteObjectReference(context.Background(), principal, input, nil, "")
		require.NotEmpty(t, authz.Calls())
		assert.Contains(t, authz.Calls()[0].Resources[0], "customer1:Zoo")
		// Delete must not rewrite the input beacon — the user's short form
		// is exactly what removeReference compares against the stored value.
		assert.Equal(t, strfmt.URI("weaviate://localhost/Animal/"+string(refID)), input.Reference.Beacon)
	})

	t.Run("namespaced principal submitting cross-namespace target is rejected", func(t *testing.T) {
		m, _, _, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &DeleteReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Reference: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/customer2:Animal/" + string(refID)),
			},
		}
		err := m.DeleteObjectReference(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusUnprocessableEntity, err.Code)
	})

	t.Run("NS: a Forbidden from QualifyRefTarget answers 403", func(t *testing.T) {
		m, _, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		m.qualifier = refTargetRefusing{wlnamespaces.NewPrefixing(), autherrs.NewForbidden(nil, "read", "collections/Animal")}
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{ClassName: "customer1:Zoo"}, nil).Once()
		input := &DeleteReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Reference: models.SingleRef{Beacon: strfmt.URI("weaviate://localhost/Animal/" + string(refID))},
		}
		err := m.DeleteObjectReference(context.Background(),
			&models.Principal{Username: "u", Namespace: "customer1"}, input, nil, "")
		require.ErrorAs(t, errOf(err), &autherrs.Forbidden{})
		assert.Equal(t, StatusForbidden, err.Code)
		repo.AssertExpectations(t)
	})

	t.Run("NS: classless beacon on multi-target property is rejected with 400", func(t *testing.T) {
		// removeReference's NS path strips classes on both sides for the
		// structural compare, so an empty supplied class would wildcard
		// across every stored class for that TargetID — silently deleting
		// refs to unrelated classes on a multi-target property. The handler
		// gates this right after autodetect (which returns replace=false
		// on multi-target) with the same contract the write side uses in
		// validateReferenceMultiTenancy. The source-object lookup happens
		// upstream so its mock returns a minimal valid result.
		m, _, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		repo.On("Object", "customer1:Source", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Source",
				Schema:    map[string]interface{}{"name": "src"},
			}, nil).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &DeleteReferenceInput{
			Class: "Source", ID: id, Property: "hasOther",
			Reference: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
			},
		}
		err := m.DeleteObjectReference(context.Background(), principal, input, nil, "")
		require.NotNil(t, err)
		assert.Equal(t, StatusBadRequest, err.Code)
		assert.Contains(t, err.Msg, "multi-target references require")
		repo.AssertExpectations(t)
	})

	t.Run("NS: classless beacon on single-target property still resolves via autodetect", func(t *testing.T) {
		// Negative control for the gate above: single-target classless
		// beacons must NOT trip the multi-target rejection. autodetect
		// fills beacon.Class from the schema's pre-qualified DataType
		// (stripped back to short), the gate sees beacon.Class != "" and
		// passes through. PutObject is expected because the source object
		// has no matching ref to delete (returns ok=false but the call
		// still doesn't error — assertion is that no 400 came back).
		m, _, repo, mp, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("Object", "customer1:Zoo", id, mock.Anything, mock.Anything, mock.Anything).
			Return(&search.Result{
				ClassName: "customer1:Zoo",
				Schema:    map[string]interface{}{"name": "z"},
			}, nil).Once()
		mp.On("UsingRef2Vec", mock.Anything).Return(false)

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		input := &DeleteReferenceInput{
			Class: "Zoo", ID: id, Property: "hasAnimals",
			Reference: models.SingleRef{
				Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
			},
		}
		err := m.DeleteObjectReference(context.Background(), principal, input, nil, "")
		// No matching ref → handler returns nil (ok=false, errmsg="") without
		// hitting the multi-target gate. Asserting nil is the cleanest way
		// to pin "the gate did not fire".
		require.Nil(t, err,
			"single-target classless must pass the multi-target gate via autodetect")
		// Stored beacon is rewritten to the autodetected short class.
		assert.Equal(t,
			strfmt.URI("weaviate://localhost/Animal/"+string(refID)),
			input.Reference.Beacon,
			"autodetect should fill the short target class into the beacon")
		repo.AssertExpectations(t)
	})

	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("non-NS: classless beacon on multi-target property is NOT rejected, DisableMultiTargetReferencesWithoutClass=%t", disabled), func(t *testing.T) {
			// removeReferenceByteExact compares bytes without namespaces, so a
			// classless beacon stored before the flag was set can still be
			// deleted. It finds no match here and returns nil.
			m, _, repo, mp, _ := newNSManagers(t, multiTargetNSSchema(false), false,
				withMultiTargetRefsWithoutClassDisabled(disabled))
			repo.On("Object", "Source", id, mock.Anything, mock.Anything, mock.Anything).
				Return(&search.Result{
					ClassName: "Source",
					Schema:    map[string]interface{}{"name": "src"},
				}, nil).Once()
			mp.On("UsingRef2Vec", mock.Anything).Return(false)

			input := &DeleteReferenceInput{
				Class: "Source", ID: id, Property: "hasOther",
				Reference: models.SingleRef{
					Beacon: strfmt.URI("weaviate://localhost/" + string(refID)),
				},
			}
			err := m.DeleteObjectReference(context.Background(),
				&models.Principal{Username: "admin"}, input, nil, "")
			require.Nil(t, err)
			repo.AssertExpectations(t)
		})
	}
}

// Test_References_NamespaceResolution_Batch proves BatchManager.AddReferences
// qualifies From.Class through resolveNS (for authz and schema lookup) while
// normalising the stored beacon target to the short form, so on-disk beacons
// stay namespace-portable. Per-ref Err isolation is preserved when one ref
// in a batch is a cross-namespace violation.
func Test_References_NamespaceResolution_Batch(t *testing.T) {
	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	refID := strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")

	t.Run("namespaced principal: qualified source, short stored target", func(t *testing.T) {
		_, b, repo, _, authz := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 1 {
				return false
			}
			r := refs[0]
			// Source qualified (for shard routing), stored target short.
			return r.Err == nil &&
				string(r.From.Class) == "customer1:Zoo" &&
				r.To != nil && r.To.Class == "Animal"
		})).Return(nil).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		refs := []*models.BatchReference{{
			From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
			To:   strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
		}}
		_, err := b.AddReferences(context.Background(), principal, refs, nil)
		require.NoError(t, err)

		// Authorization must have been called against the qualified resource.
		seenQualified := false
		for _, c := range authz.Calls() {
			for _, r := range c.Resources {
				if strings.Contains(r, "customer1:Zoo") {
					seenQualified = true
				}
			}
		}
		assert.True(t, seenQualified, "expected authz to see qualified class")
		repo.AssertExpectations(t)
	})

	t.Run("foreign-namespace beacon class fails that ref only", func(t *testing.T) {
		_, b, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(true), true)
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 2 {
				return false
			}
			// First ref is bad (qualified target across namespaces); second is
			// fine. validateReferenceMultiTenancy / AddBatchReferences run on
			// the batch as a whole — we only care the bad ref carries an Err.
			return refs[0].Err != nil && refs[1].Err == nil
		})).Return(nil).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		refs := []*models.BatchReference{
			{
				From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
				To:   strfmt.URI("weaviate://localhost/customer2:Animal/" + string(refID)),
			},
			{
				From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
				To:   strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			},
		}
		_, err := b.AddReferences(context.Background(), principal, refs, nil)
		require.NoError(t, err)
		repo.AssertExpectations(t)
	})

	t.Run("global principal on non-namespace cluster passes through", func(t *testing.T) {
		_, b, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(false), false)
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			return len(refs) == 1 && string(refs[0].From.Class) == "Zoo" && refs[0].To.Class == "Animal"
		})).Return(nil).Once()

		refs := []*models.BatchReference{{
			From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
			To:   strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
		}}
		_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)
		repo.AssertExpectations(t)
	})

	t.Run("MT-validation failure on one ref: per-row Err, batch still completes, authz tracks user intent", func(t *testing.T) {
		// Authorization tracks the user's INTENT (every target they asked to
		// touch), not what survived validation. A ref that fails
		// validateReferenceMultiTenancy must still pin its (qualifiedTarget,
		// tenant) in the READ-authz set so a caller lacking permission on
		// that shard gets a 403 — see TestAuthZBatchRefAuthZTenantFiltering's
		// "missing read_data" subtest, which depends on this. The failing
		// ref also carries an Err so AddBatchReferences skips persisting it.
		classes := []*models.Class{
			{
				Class:             "SourcePlain",
				VectorIndexConfig: hnsw.UserConfig{},
				Vectorizer:        config.VectorizerModuleNone,
				Properties: []*models.Property{
					{
						Name:         "name",
						DataType:     schema.DataTypeText.PropString(),
						Tokenization: models.PropertyTokenizationWhitespace,
					},
					{Name: "refTo", DataType: []string{"TargetPlain"}},
				},
			},
			{
				Class:              "TargetMT",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			},
			{
				Class:             "TargetPlain",
				VectorIndexConfig: hnsw.UserConfig{},
				Vectorizer:        config.VectorizerModuleNone,
			},
		}
		_, b, repo, _, authz := newNSManagers(t, classes, false)

		// Both refs must reach AddBatchReferences — the failing one marked
		// with Err, the valid one untouched.
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 2 {
				return false
			}
			return refs[0].Err != nil &&
				strings.Contains(refs[0].Err.Error(), "multi-tenant") &&
				refs[1].Err == nil && refs[1].To != nil && refs[1].To.Class == "TargetPlain"
		})).Return(nil).Once()

		refs := []*models.BatchReference{
			// Bad: source is non-MT, target is MT — validateReferenceMultiTenancy rejects.
			{
				From: strfmt.URI("weaviate://localhost/SourcePlain/" + string(id) + "/refTo"),
				To:   strfmt.URI("weaviate://localhost/TargetMT/" + string(refID)),
			},
			// Good: both sides non-MT.
			{
				From: strfmt.URI("weaviate://localhost/SourcePlain/" + string(id) + "/refTo"),
				To:   strfmt.URI("weaviate://localhost/TargetPlain/" + string(refID)),
			},
		}
		_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)

		// User-intent authz: TargetMT must appear in the READ-authz set even
		// though its ref failed MT validation, so a non-admin without
		// permission on that shard would correctly be denied.
		sawTargetMT := false
		for _, c := range authz.Calls() {
			for _, r := range c.Resources {
				if strings.Contains(r, "TargetMT") {
					sawTargetMT = true
				}
			}
		}
		assert.True(t, sawTargetMT,
			"authz must include the failed ref's target — authorization tracks user intent, not validation outcome")
		repo.AssertExpectations(t)
	})

	t.Run("every ref fails MT validation: no empty-resource authz call, no 500", func(t *testing.T) {
		// Regression: when every ref hits a per-ref pre-authz error (here,
		// every MT existence check returns false), uniqueClassShard ends up
		// empty in the inner addReferences. Before the fix the function still
		// invoked b.authorizer.Authorize(READ) with an empty resources slice;
		// the real RBAC authorizer rejects that with "at least 1 resource is
		// required", which the REST handler maps to 500. The expected
		// behaviour is a 200 OK with per-ref errors preserved.
		classes := []*models.Class{
			{
				Class:              "SourceMT",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
				Properties: []*models.Property{
					{Name: "refTo", DataType: []string{"TargetMT"}},
				},
			},
			{
				Class:              "TargetMT",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			},
		}
		_, b, repo, _, authz := newNSManagers(t, classes, false)
		// Source object does not exist in tenant1 — validateTenantRefObject
		// fails the first existence check and aborts the rest of MT
		// validation for that ref. Mirrors the acceptance fixture
		// (TestAuthZBatchRefAuthZTenantFiltering) where the test sets up MT
		// classes but never creates the source object inside the tenant.
		repo.On("Exists", "SourceMT", id).Return(false, nil)
		// AddBatchReferences must still be invoked so per-ref Err propagates
		// back in the response payload — the 200-with-per-ref-errors contract
		// the REST layer relies on.
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 2 {
				return false
			}
			for _, r := range refs {
				if r.Err == nil {
					return false
				}
			}
			return true
		})).Return(nil).Once()

		refs := []*models.BatchReference{
			{
				From:   strfmt.URI("weaviate://localhost/SourceMT/" + string(id) + "/refTo"),
				To:     strfmt.URI("weaviate://localhost/TargetMT/" + string(refID)),
				Tenant: "tenant1",
			},
			{
				From:   strfmt.URI("weaviate://localhost/SourceMT/" + string(id) + "/refTo"),
				To:     strfmt.URI("weaviate://localhost/TargetMT/" + string(refID)),
				Tenant: "tenant1",
			},
		}
		_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)

		for _, c := range authz.Calls() {
			require.NotEmpty(t, c.Resources,
				"authz must never be called with an empty resources slice "+
					"(the real authorizer rejects it as a 500-level error)")
		}
		repo.AssertExpectations(t)
	})

	t.Run("mixed valid and malformed-target URIs: autodetectToClass survives nil To", func(t *testing.T) {
		// Regression: validateReference produces a BatchReference with To=nil
		// whenever crossref.Parse on the target URI fails. Before the fix
		// autodetectToClass evaluated `ref.To.Class != ""` before checking
		// ref.Err, panicking on the nil dereference. The bug surfaces only
		// when at least one valid ref keeps allClasses non-empty (so the
		// outer short-circuit doesn't fire); the panic would otherwise crash
		// the whole batch.
		_, b, repo, _, _ := newNSManagers(t, zooAnimalNSSchema(false), false)
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 2 {
				return false
			}
			return refs[0].Err != nil && refs[1].Err == nil
		})).Return(nil).Once()

		refs := []*models.BatchReference{
			// Bad target URI: target is parsed as nil, ref.Err is set.
			{
				From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
				To:   strfmt.URI("not-a-uri"),
			},
			// Good ref keeps the outer allClasses non-empty so we exercise
			// autodetectToClass with at least one nil-To entry alongside a
			// resolvable one.
			{
				From: strfmt.URI("weaviate://localhost/Zoo/" + string(id) + "/hasAnimals"),
				To:   strfmt.URI("weaviate://localhost/Animal/" + string(refID)),
			},
		}
		_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)
		repo.AssertExpectations(t)
	})

	t.Run("every ref has a malformed URI: no empty-resource authz call, no 500", func(t *testing.T) {
		// Regression for the outer AddReferences. When every input ref has an
		// unparseable URI, the resolve/uniqueClass loops produce empty maps,
		// so allClasses ends up empty. Before the fix GetCachedClass was then
		// invoked with no names — its internal authz READ call hit the same
		// "at least 1 resource is required" path and returned a 500. The
		// expected response is the per-ref parse errors carried back to the
		// caller, not a server error.
		_, b, _, _, authz := newNSManagers(t, zooAnimalNSSchema(false), false)

		refs := []*models.BatchReference{
			{From: strfmt.URI("not-a-uri"), To: strfmt.URI("also-not-a-uri")},
			{From: strfmt.URI("weaviate://localhost"), To: strfmt.URI("weaviate://localhost")},
		}
		out, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)
		require.Len(t, out, 2)
		for _, r := range out {
			require.Error(t, r.Err)
		}
		for _, c := range authz.Calls() {
			require.NotEmpty(t, c.Resources,
				"authz must never be called with an empty resources slice")
		}
	})

	t.Run("NS: classless beacon on multi-target ref property is rejected per-row", func(t *testing.T) {
		// Write-side mirror of references_delete.go's NS gate: a classless
		// beacon on a multi-target property is ambiguous (autodetect can't
		// pick a class). Persisting it would leave an undeletable ref because
		// the delete path now explicitly rejects classless beacons on NS
		// clusters. Mark the ref with Err so AddBatchReferences skips it.
		// The class-qualified ref next to it must still go through.
		_, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
		repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
			if len(refs) != 2 {
				return false
			}
			return refs[0].Err != nil &&
				strings.Contains(refs[0].Err.Error(), "multi-target references require") &&
				refs[1].Err == nil && refs[1].To != nil && refs[1].To.Class == "Alpha"
		})).Return(nil).Once()

		principal := &models.Principal{Username: "u", Namespace: "customer1"}
		refs := []*models.BatchReference{
			// Classless beacon on multi-target prop — must be rejected on NS.
			{
				From: strfmt.URI("weaviate://localhost/Source/" + string(id) + "/hasOther"),
				To:   strfmt.URI("weaviate://localhost/" + string(refID)),
			},
			// Same prop, class supplied — passes the gate.
			{
				From: strfmt.URI("weaviate://localhost/Source/" + string(id) + "/hasOther"),
				To:   strfmt.URI("weaviate://localhost/Alpha/" + string(refID)),
			},
		}
		_, err := b.AddReferences(context.Background(), principal, refs, nil)
		require.NoError(t, err)
		repo.AssertExpectations(t)
	})

	t.Run("non-NS: classless beacon on multi-target ref property is not gated", func(t *testing.T) {
		// Non-NS clusters do byte-exact beacon matching on delete, so a
		// classless write CAN be matched by a classless delete. Preserve the
		// legacy behaviour: the ref reaches AddBatchReferences with no Err
		// and no class on the target. (The NS gate above is the only new
		// rejection introduced.)
		// The target scope is every collection the property points to, not
		// every collection: denying the all-collections scope must not matter.
		for _, permission := range []struct {
			name   string
			denied []string
		}{
			{name: "property targets readable", denied: authorization.ShardsData("", "")},
			{name: "one property target denied", denied: authorization.ShardsData("Beta", "")},
		} {
			t.Run(permission.name, func(t *testing.T) {
				_, b, repo, _, authz := newNSManagers(t, multiTargetNSSchema(false), false)
				authz.Deny(permission.denied...)
				allowed := permission.name == "property targets readable"
				if allowed {
					repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
						return len(refs) == 1 && refs[0].Err == nil &&
							refs[0].To != nil && refs[0].To.Class == ""
					})).Return(nil).Once()
				}

				refs := []*models.BatchReference{
					{
						From: strfmt.URI("weaviate://localhost/Source/" + string(id) + "/hasOther"),
						To:   strfmt.URI("weaviate://localhost/" + string(refID)),
					},
				}
				_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
				if allowed {
					require.NoError(t, err)
				} else {
					require.ErrorAs(t, err, &autherrs.Forbidden{})
					repo.AssertNotCalled(t, "AddBatchReferences", mock.Anything)
				}
				targetResources := append(authorization.ShardsData("Alpha", ""), authorization.ShardsData("Beta", "")...)
				require.True(t, slices.ContainsFunc(authz.Calls(), func(call mocks.AuthZReq) bool {
					return call.Verb == authorization.READ && assert.ObjectsAreEqual(len(targetResources), len(call.Resources)) &&
						assert.Subset(t, call.Resources, targetResources)
				}))
				repo.AssertExpectations(t)
			})
		}
	})

	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("non-NS: classless beacon on multi-target ref property, DisableMultiTargetReferencesWithoutClass=%t", disabled), func(t *testing.T) {
			// Without namespaces the flag decides. Unset, the ref reaches
			// AddBatchReferences with no Err and no class on the target.
			// Either way the beacon is counted.
			m, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(false), false,
				withMultiTargetRefsWithoutClassDisabled(disabled))
			counted := countMultiTargetRefs(t, m, b)
			repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
				if len(refs) != 1 || refs[0].To == nil || refs[0].To.Class != "" {
					return false
				}
				if disabled {
					return errors.Is(refs[0].Err, validation.ErrMultiTargetRefWithoutClass)
				}
				return refs[0].Err == nil
			})).Return(nil).Once()

			refs := []*models.BatchReference{
				{
					From: strfmt.URI("weaviate://localhost/Source/" + string(id) + "/hasOther"),
					To:   strfmt.URI("weaviate://localhost/" + string(refID)),
				},
			}
			_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
			require.NoError(t, err)
			assert.Equal(t, 1.0, counted())
			repo.AssertExpectations(t)
		})
	}

	t.Run("all target scopes are authorized before multi-tenancy existence checks", func(t *testing.T) {
		const tenant = "tenant1"
		classes := []*models.Class{
			{
				Class:              "SourceMT",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
				Properties: []*models.Property{
					{Name: "refMT", DataType: []string{"TargetMT"}},
					{Name: "refPlain", DataType: []string{"TargetPlain"}},
				},
			},
			{
				Class:              "TargetMT",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
			},
			{
				Class:              "TargetPlain",
				VectorIndexConfig:  hnsw.UserConfig{},
				Vectorizer:         config.VectorizerModuleNone,
				MultiTenancyConfig: &models.MultiTenancyConfig{},
			},
		}
		_, b, repo, _, authz := newNSManagers(t, classes, false)
		mtResources := authorization.ShardsData("TargetMT", tenant)
		plainResources := authorization.ShardsData("TargetPlain", "")
		authz.Deny(plainResources...)

		refs := []*models.BatchReference{
			{
				From:   strfmt.URI("weaviate://localhost/SourceMT/" + string(id) + "/refMT"),
				To:     strfmt.URI("weaviate://localhost/TargetMT/" + string(refID)),
				Tenant: tenant,
			},
			{
				From:   strfmt.URI("weaviate://localhost/SourceMT/" + string(id) + "/refPlain"),
				To:     strfmt.URI("weaviate://localhost/TargetPlain/" + string(refID)),
				Tenant: tenant,
			},
		}
		_, err := b.AddReferences(context.Background(), &models.Principal{Username: "u"}, refs, nil)
		require.ErrorAs(t, err, &autherrs.Forbidden{})

		var targetRead *mocks.AuthZReq
		for _, call := range authz.Calls() {
			if call.Verb == authorization.READ {
				call := call
				targetRead = &call
				break
			}
		}
		require.NotNil(t, targetRead)
		wantResources := append(mtResources, plainResources...)
		assert.ElementsMatch(t, wantResources, targetRead.Resources)
		repo.AssertNotCalled(t, "Exists", mock.Anything, mock.Anything)
	})

	t.Run("admin: qualified source class in the batch URI", func(t *testing.T) {
		tests := []struct {
			name, target string
			wantErr      bool
		}{
			{name: "short target", target: "Alpha"},
			{name: "target in the source's namespace", target: "customer1:Alpha"},
			{name: "target in another namespace", target: "customer2:Alpha", wantErr: true},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, b, repo, _, authz := newNSManagers(t, multiTargetNSSchema(true), true)
				repo.On("AddBatchReferences", mock.MatchedBy(func(refs BatchReferences) bool {
					if len(refs) != 1 {
						return false
					}
					r := refs[0]
					if tc.wantErr {
						return r.Err != nil
					}
					return r.Err == nil &&
						string(r.From.Class) == "customer1:Source" &&
						r.To != nil && r.To.Class == "Alpha"
				})).Return(nil).Once()

				refs := []*models.BatchReference{{
					From: strfmt.URI("weaviate://localhost/customer1:Source/" + string(id) + "/hasOther"),
					To:   strfmt.URI("weaviate://localhost/" + tc.target + "/" + string(refID)),
				}}
				_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
				require.NoError(t, err)
				repo.AssertExpectations(t)

				sourcePath := authorization.Objects("customer1:Source", "")
				assert.True(t, slices.ContainsFunc(authz.Calls(), func(c mocks.AuthZReq) bool {
					return c.Verb == authorization.UPDATE && slices.Contains(c.Resources, sourcePath)
				}), "expected UPDATE on %s, got %+v", sourcePath, authz.Calls())
			})
		}
	})

	t.Run("NS-disabled: qualified source class in the batch URI fails that ref", func(t *testing.T) {
		_, b, _, _, _ := newNSManagers(t, multiTargetNSSchema(false), false)
		refs := []*models.BatchReference{{
			From: strfmt.URI("weaviate://localhost/customer1:Source/" + string(id) + "/hasOther"),
			To:   strfmt.URI("weaviate://localhost/Alpha/" + string(refID)),
		}}
		out, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)
		require.NoError(t, err)
		require.Len(t, out, 1)
		require.ErrorContains(t, out[0].Err, "is not a valid class name")
	})

	t.Run("namespaced principal: qualified source class in the batch URI fails that ref", func(t *testing.T) {
		for _, source := range []string{"customer1:Source", "customer2:Source"} {
			t.Run(source, func(t *testing.T) {
				_, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(true), true)
				refs := []*models.BatchReference{{
					From: strfmt.URI("weaviate://localhost/" + source + "/" + string(id) + "/hasOther"),
					To:   strfmt.URI("weaviate://localhost/Alpha/" + string(refID)),
				}}
				out, err := b.AddReferences(context.Background(),
					&models.Principal{Username: "u", Namespace: "customer1"}, refs, nil)
				require.NoError(t, err)
				require.Len(t, out, 1)
				require.ErrorContains(t, out[0].Err, "is not a valid class name")
				repo.AssertExpectations(t)
			})
		}
	})
}

// Test_References_Batch_Uses_SchemaVersion pins the version the batch write is
// made with, which is what db.AddBatchReferences waits for. A classless beacon on
// a multi-target property skips the multi-tenancy check, the only other place the
// version is raised.
func Test_References_Batch_Uses_SchemaVersion(t *testing.T) {
	const classVersion uint64 = 5

	id := strfmt.UUID("d18c8e5e-0000-0000-0000-56b0cfe33ce7")
	refID := strfmt.UUID("d18c8e5e-a339-4c15-8af6-56b0cfe33ce7")

	tests := []struct {
		name string
		to   strfmt.URI
	}{
		{
			name: "target class in the beacon",
			to:   strfmt.URI("weaviate://localhost/Alpha/" + string(refID)),
		},
		{
			name: "classless beacon on a multi-target property",
			to:   strfmt.URI("weaviate://localhost/" + string(refID)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, b, repo, _, _ := newNSManagers(t, multiTargetNSSchema(false), false,
				func(_ *config.WeaviateConfig, sm *fakeSchemaManager) {
					sm.ClassVersion = classVersion
				})
			repo.On("AddBatchReferences", mock.Anything).Return(nil).Once()

			refs := []*models.BatchReference{{
				From: strfmt.URI("weaviate://localhost/Source/" + string(id) + "/hasOther"),
				To:   tt.to,
			}}
			_, err := b.AddReferences(context.Background(), &models.Principal{Username: "admin"}, refs, nil)

			require.NoError(t, err)
			assert.Equal(t, classVersion, repo.CapturedSchemaVersion,
				"the batch write must be made with the source collection's version")
		})
	}
}
