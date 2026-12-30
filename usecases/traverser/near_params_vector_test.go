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

package traverser

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/usecases/objects"
)

func Test_nearParamsVector_validateNearParams(t *testing.T) {
	type args struct {
		nearVector   *searchparams.NearVector
		nearObject   *searchparams.NearObject
		moduleParams map[string]interface{}
		className    []string
	}
	tests := []struct {
		name       string
		args       args
		wantErr    bool
		errMessage string
	}{
		{
			name: "Should be OK, when all near params are nil",
			args: args{
				nearVector:   nil,
				nearObject:   nil,
				moduleParams: nil,
				className:    nil,
			},
			wantErr: false,
		},
		{
			name: "Should be OK, when nearVector param is set",
			args: args{
				nearVector:   &searchparams.NearVector{},
				nearObject:   nil,
				moduleParams: nil,
				className:    nil,
			},
			wantErr: false,
		},
		{
			name: "Should be OK, when nearObject param is set",
			args: args{
				nearVector:   nil,
				nearObject:   &searchparams.NearObject{},
				moduleParams: nil,
				className:    nil,
			},
			wantErr: false,
		},
		{
			name: "Should be OK, when moduleParams param is set",
			args: args{
				nearVector: nil,
				nearObject: nil,
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{},
				},
				className: nil,
			},
			wantErr: false,
		},
		{
			name: "Should throw error, when nearVector and nearObject is set",
			args: args{
				nearVector:   &searchparams.NearVector{},
				nearObject:   &searchparams.NearObject{},
				moduleParams: nil,
				className:    nil,
			},
			wantErr:    true,
			errMessage: "found both 'nearVector' and 'nearObject' parameters which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearVector and moduleParams is set",
			args: args{
				nearVector: &searchparams.NearVector{},
				nearObject: nil,
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{},
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "found both 'nearText' and 'nearVector' parameters which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearObject and moduleParams is set",
			args: args{
				nearVector: nil,
				nearObject: &searchparams.NearObject{},
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{},
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "found both 'nearText' and 'nearObject' parameters which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearVector and nearObject and moduleParams is set",
			args: args{
				nearVector: &searchparams.NearVector{},
				nearObject: &searchparams.NearObject{},
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{},
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "found 'nearText' and 'nearVector' and 'nearObject' parameters which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearVector certainty and distance are set",
			args: args{
				nearVector: &searchparams.NearVector{
					Certainty:    0.1,
					Distance:     0.9,
					WithDistance: true,
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "found 'certainty' and 'distance' set in nearVector which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearObject certainty and distance are set",
			args: args{
				nearObject: &searchparams.NearObject{
					Certainty:    0.1,
					Distance:     0.9,
					WithDistance: true,
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "found 'certainty' and 'distance' set in nearObject which are conflicting, choose one instead",
		},
		{
			name: "Should throw error, when nearText certainty and distance are set",
			args: args{
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{
						Certainty:    0.1,
						Distance:     0.9,
						WithDistance: true,
					},
				},
				className: nil,
			},
			wantErr:    true,
			errMessage: "nearText cannot provide both distance and certainty",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &nearParamsVector{
				modulesProvider: &fakeModulesProvider{},
				search:          &fakeNearParamsSearcher{returnVec: true},
			}
			err := e.validateNearParams(tt.args.nearVector, tt.args.nearObject, tt.args.moduleParams, tt.args.className...)
			if (err != nil) != tt.wantErr {
				t.Errorf("nearParamsVector.validateNearParams() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil && tt.errMessage != err.Error() {
				t.Errorf("nearParamsVector.validateNearParams() error = %v, errMessage = %v", err, tt.errMessage)
			}
		})
	}
}

func Test_nearParamsVector_vectorFromParams(t *testing.T) {
	type args struct {
		ctx          context.Context
		nearVector   *searchparams.NearVector
		nearObject   *searchparams.NearObject
		moduleParams map[string]interface{}
		className    string
	}
	tests := []struct {
		name    string
		args    args
		want    models.Vector
		wantErr bool
	}{
		{
			name: "Should get vector from nearVector",
			args: args{
				nearVector: &searchparams.NearVector{
					Vectors: []models.Vector{[]float32{1.1, 1.0, 0.1}},
				},
			},
			want:    []float32{1.1, 1.0, 0.1},
			wantErr: false,
		},
		{
			name: "Should get vector from nearObject",
			args: args{
				nearObject: &searchparams.NearObject{
					ID: "uuid",
				},
			},
			want:    []float32{1.0, 1.0, 1.0},
			wantErr: false,
		},
		{
			name: "Should get vector from nearText",
			args: args{
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{
						Values: []string{"a"},
					},
				},
			},
			want:    []float32{1, 2, 3},
			wantErr: false,
		},
		{
			name: "Should get vector from nearObject",
			args: args{
				nearObject: &searchparams.NearObject{
					Beacon: crossref.NewLocalhost("Class", "uuid").String(),
				},
			},
			wantErr: true,
		},
		{
			name: "Should get vector from nearObject",
			args: args{
				nearObject: &searchparams.NearObject{
					Beacon: crossref.NewLocalhost("Class", "e5dc4a4c-ef0f-3aed-89a3-a73435c6bbcf").String(),
				},
			},
			want:    []float32{1.0, 1.0, 1.0},
			wantErr: false,
		},
		{
			name: "Should get vector from nearObject across classes",
			args: args{
				nearObject: &searchparams.NearObject{
					Beacon: crossref.NewLocalhost("LegacyClass", "e5dc4a4c-ef0f-3aed-89a3-a73435c6bbcf").String(),
				},
			},
			want:    []float32{0.0, 0.0, 0.0},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &nearParamsVector{
				modulesProvider: &fakeModulesProvider{},
				search:          &fakeNearParamsSearcher{returnVec: true},
			}
			got, err := e.vectorFromParams(tt.args.ctx, tt.args.nearVector, tt.args.nearObject, tt.args.moduleParams, tt.args.className, "", "", 0)
			if (err != nil) != tt.wantErr {
				t.Errorf("nearParamsVector.targetFromParams() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("nearParamsVector.targetFromParams() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_nearParamsVector_multiVectorFromParams(t *testing.T) {
	type args struct {
		ctx          context.Context
		nearVector   *searchparams.NearVector
		nearObject   *searchparams.NearObject
		moduleParams map[string]interface{}
		className    string
	}
	tests := []struct {
		name             string
		args             args
		want             models.Vector
		returnVec        bool
		wantErr          bool
		wantTargetVector string
	}{
		{
			name: "should get vector from nearObject with single multi vector no target vector",
			args: args{
				nearObject: &searchparams.NearObject{
					ID: "uuid",
				},
				className: "SingleNamedVector",
			},
			want:             []float32{2.0, 2.0, 2.0},
			returnVec:        true,
			wantErr:          false,
			wantTargetVector: "",
		},
		{
			name: "should get vector from nearObject with single named vector and target vector",
			args: args{
				nearObject: &searchparams.NearObject{
					ID:            "uuid",
					TargetVectors: []string{"Vector"},
				},
				className: "SingleNamedVector",
			},
			want:             []float32{2.0, 2.0, 2.0},
			returnVec:        true,
			wantErr:          false,
			wantTargetVector: "Vector",
		},
		{
			name: "should get vector from nearObject with multi named vector and target vector",
			args: args{
				nearObject: &searchparams.NearObject{
					ID:            "uuid",
					TargetVectors: []string{"B"},
				},
				className: "MultiNamedVector",
			},
			want:             []float32{4.0, 4.0, 4.0},
			returnVec:        true,
			wantErr:          false,
			wantTargetVector: "B",
		},
		{
			name: "should get legacy vector from nearObject with default named vector name from legacy collection",
			args: args{
				nearObject: &searchparams.NearObject{
					ID:            "uuid",
					TargetVectors: []string{modelsext.DefaultNamedVectorName},
				},
				className: "LegacyCollection",
			},
			want:             []float32{1, 1, 1},
			returnVec:        true,
			wantErr:          false,
			wantTargetVector: modelsext.DefaultNamedVectorName,
		},
		{
			name: "should get legacy vector from nearObject from legacy collection",
			args: args{
				nearObject: &searchparams.NearObject{
					ID: "uuid",
				},
				className: "LegacyCollection",
			},
			want:      []float32{1, 1, 1},
			returnVec: true,
			wantErr:   false,
		},
		{
			name: "error if no vector is present",
			args: args{
				nearObject: &searchparams.NearObject{
					ID: "uuid",
				},
				className: "LegacyClass",
			},
			returnVec: false,
			wantErr:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &nearParamsVector{
				modulesProvider: &fakeModulesProvider{},
				search:          &fakeNearParamsSearcher{returnVec: tt.returnVec},
			}
			targetVector, err := e.targetFromParams(tt.args.ctx, tt.args.nearVector, tt.args.nearObject, tt.args.moduleParams, tt.args.className, "")
			assert.Nil(t, err)
			if tt.wantTargetVector != "" {
				assert.Equal(t, tt.wantTargetVector, targetVector[0])
			} else {
				assert.Empty(t, targetVector)
			}

			got, err := e.vectorFromParams(tt.args.ctx, tt.args.nearVector, tt.args.nearObject, tt.args.moduleParams, tt.args.className, "", tt.wantTargetVector, 0)
			if (err != nil) != tt.wantErr {
				t.Errorf("nearParamsVector.vectorFromParams() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("nearParamsVector.vectorFromParams() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_nearParamsVector_extractCertaintyFromParams(t *testing.T) {
	type args struct {
		nearVector   *searchparams.NearVector
		nearObject   *searchparams.NearObject
		hybrid       *searchparams.HybridSearch
		moduleParams map[string]interface{}
	}
	tests := []struct {
		name string
		args args
		want float64
	}{
		{
			name: "Should extract distance from nearVector",
			args: args{
				nearVector: &searchparams.NearVector{
					Distance:     0.88,
					WithDistance: true,
				},
			},
			want: 1 - 0.88/2,
		},
		{
			name: "Should extract certainty from nearVector",
			args: args{
				nearVector: &searchparams.NearVector{
					Certainty: 0.88,
				},
			},
			want: 0.88,
		},
		{
			name: "Should extract distance from nearObject",
			args: args{
				nearObject: &searchparams.NearObject{
					Distance:     0.99,
					WithDistance: true,
				},
			},
			want: 1 - 0.99/2,
		},
		{
			name: "Should extract certainty from nearObject",
			args: args{
				nearObject: &searchparams.NearObject{
					Certainty: 0.99,
				},
			},
			want: 0.99,
		},
		{
			name: "Should extract distance from nearText",
			args: args{
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{
						Distance:     0.77,
						WithDistance: true,
					},
				},
			},
			want: 1 - 0.77/2,
		},
		{
			name: "Should extract certainty from nearText",
			args: args{
				moduleParams: map[string]interface{}{
					"nearCustomText": &nearCustomTextParams{
						Certainty: 0.77,
					},
				},
			},
			want: 0.77,
		},
		{
			name: "Should extract distance from hybrid nearVector",
			args: args{
				hybrid: &searchparams.HybridSearch{
					NearVectorParams: &searchparams.NearVector{
						Distance:     0.88,
						WithDistance: true,
					},
				},
			},
			want: 1 - 0.88/2,
		},
		{
			name: "Should extract certainty from hybrid nearText",
			args: args{
				hybrid: &searchparams.HybridSearch{
					NearTextParams: &searchparams.NearTextParams{
						Certainty: 0.77,
					},
				},
			},
			want: 0.77,
		},
		{
			name: "Should extract distance from hybrid nearText",
			args: args{
				hybrid: &searchparams.HybridSearch{
					NearTextParams: &searchparams.NearTextParams{
						Distance:     0.77,
						WithDistance: true,
					},
				},
			},
			want: 1 - 0.77/2,
		},
		{
			name: "Should extract distance from hybrid nearVector",
			args: args{
				hybrid: &searchparams.HybridSearch{
					NearVectorParams: &searchparams.NearVector{
						Distance:     0.88,
						WithDistance: true,
					},
				},
			},
			want: 1 - 0.88/2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := &nearParamsVector{
				modulesProvider: &fakeModulesProvider{},
				search:          &fakeNearParamsSearcher{returnVec: true},
			}
			got := e.extractCertaintyFromParams(tt.args.nearVector, tt.args.nearObject, tt.args.moduleParams, tt.args.hybrid)
			if !assert.InDelta(t, tt.want, got, 1e-9) {
				t.Errorf("nearParamsVector.extractCertaintyFromParams() = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakeNearParamsSearcher struct {
	returnVec bool
}

func (f *fakeNearParamsSearcher) ObjectsByID(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties, tenant, namespace string,
) (search.Results, error) {
	return search.Results{
		{Vector: []float32{1.0, 1.0, 1.0}},
	}, nil
}

func (f *fakeNearParamsSearcher) Object(ctx context.Context, className string, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	repl *additional.ReplicationProperties, tenant string,
) (*search.Result, error) {
	switch className {
	case "LegacyClass":
		vec := []float32{0.0, 0.0, 0.0}
		if !f.returnVec {
			vec = nil
		}

		return &search.Result{
			Vector: vec,
		}, nil
	case "SingleNamedVector":
		return &search.Result{
			Vectors: models.Vectors{
				"Vector": []float32{2.0, 2.0, 2.0},
			},
		}, nil
	case "MultiNamedVector":
		return &search.Result{
			Vectors: models.Vectors{
				"A": []float32{3.0, 3.0, 3.0},
				"B": []float32{4.0, 4.0, 4.0},
			},
		}, nil
	default:
		return &search.Result{
			Vector: []float32{1.0, 1.0, 1.0},
		}, nil
	}
}

// failingVectorModulesProvider overrides VectorFromSearchParam to fail, so
// the wrap applied in vectorFromModules can be pinned.
type failingVectorModulesProvider struct {
	fakeModulesProvider
}

func (p *failingVectorModulesProvider) VectorFromSearchParam(ctx context.Context, className, targetVector, tenant, param string, params interface{},
	findVectorFn modulecapabilities.FindVectorFn[[]float32],
) ([]float32, error) {
	return nil, errors.New("remote client vectorize: connection refused")
}

// API handlers (e.g. adapters/handlers/rest/search) classify the failure by this type
func Test_nearParamsVector_vectorFromModules_TypedError(t *testing.T) {
	v := newNearParamsVector(&failingVectorModulesProvider{}, nil)

	_, err := v.vectorFromModules(context.Background(), "Movie", "nearText", nil, "", "")
	require.Error(t, err)
	assert.True(t, errors.As(err, &enterrors.ErrQueryVectorization{}),
		"vectorization failures must carry entities/errors.ErrQueryVectorization, got: %v", err)
	assert.Equal(t, "vectorize params: remote client vectorize: connection refused", err.Error())
}

// fixedObjectSearcher answers every source-object lookup with the same
// result, so the near-object failure modes can be staged.
type fixedObjectSearcher struct {
	res   *search.Result
	repls []*additional.ReplicationProperties
}

func (f *fixedObjectSearcher) Object(ctx context.Context, className string, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	repl *additional.ReplicationProperties, tenant string,
) (*search.Result, error) {
	f.repls = append(f.repls, repl)
	return f.res, nil
}

func (f *fixedObjectSearcher) ObjectsByID(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties, tenant, namespace string,
) (search.Results, error) {
	if f.res == nil {
		return nil, nil
	}
	return search.Results{*f.res}, nil
}

// API handlers (e.g. adapters/handlers/rest/search) classify these failures
// by type: a missing source object is a client error (400), a source object
// without a usable vector a data-state error (422) — neither may degrade to
// the generic vectorization 500.
func Test_nearParamsVector_vectorFromNearObjectParams_TypedErrors(t *testing.T) {
	nearObject := &searchparams.NearObject{ID: "73f2eb5f-5abf-447a-81ca-74b1dd168247"}

	t.Run("missing source object", func(t *testing.T) {
		v := newNearParamsVector(&fakeModulesProvider{}, &fixedObjectSearcher{res: nil})

		_, err := v.vectorFromParams(context.Background(), nil, nearObject, nil, "Movie", "", "", 0)
		require.Error(t, err)
		assert.True(t, errors.As(err, &enterrors.ErrSourceObjectNotFound{}),
			"a missing source object must carry entities/errors.ErrSourceObjectNotFound, got: %v", err)
		assert.Equal(t, "nearObject params: nearObject search-object with id 73f2eb5f-5abf-447a-81ca-74b1dd168247 not found", err.Error())
	})

	t.Run("source object without any vector", func(t *testing.T) {
		v := newNearParamsVector(&fakeModulesProvider{}, &fixedObjectSearcher{res: &search.Result{}})

		_, err := v.vectorFromParams(context.Background(), nil, nearObject, nil, "Movie", "", "", 0)
		require.Error(t, err)
		assert.True(t, errors.As(err, &enterrors.ErrSourceObjectNoVector{}),
			"a vectorless source object must carry entities/errors.ErrSourceObjectNoVector, got: %v", err)
	})

	t.Run("source object without the target vector", func(t *testing.T) {
		v := newNearParamsVector(&fakeModulesProvider{}, &fixedObjectSearcher{res: &search.Result{
			Vectors: models.Vectors{"other_vec": []float32{1, 2, 3}},
		}})

		_, err := v.vectorFromParams(context.Background(), nil, nearObject, nil, "Movie", "", "title_vec", 0)
		require.Error(t, err)
		assert.True(t, errors.As(err, &enterrors.ErrSourceObjectNoVector{}),
			"a missing target vector on the source object must carry entities/errors.ErrSourceObjectNoVector, got: %v", err)
		assert.Equal(t, "nearObject params: vector not found for target: title_vec", err.Error())
	})
}

// The source-object lookup must read at ONE: a nil level defaults to QUORUM in
// the db layer, which the router rejects when most replicas are unreachable.
func Test_nearParamsVector_findVectorForNearObject(t *testing.T) {
	for _, tt := range []struct {
		name      string
		res       *search.Result
		wantCalls int // The multi-vector lookup runs first; a single-vector source falls back to the single-vector lookup.
	}{
		{
			name:      "single-vector source object reads at ONE on both lookups",
			res:       &search.Result{Vector: []float32{1, 2, 3}},
			wantCalls: 2,
		},
		{
			name:      "multi-vector source object reads at ONE",
			res:       &search.Result{Vectors: models.Vectors{"colbert": [][]float32{{1, 2}, {3, 4}}}},
			wantCalls: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			searcher := &fixedObjectSearcher{res: tt.res}
			v := newNearParamsVector(&fakeModulesProvider{}, searcher)

			vec, _, err := v.findVectorForNearObject(context.Background(), "Movie",
				"73f2eb5f-5abf-447a-81ca-74b1dd168247", "", "")
			require.NoError(t, err)
			require.NotNil(t, vec)

			require.Len(t, searcher.repls, tt.wantCalls, "source-object lookups")
			for _, repl := range searcher.repls {
				require.NotNil(t, repl, "replication properties")
				assert.Equal(t, string(types.ConsistencyLevelOne), repl.ConsistencyLevel)
			}
		})
	}
}

// tenantScriptedSearcher sees two lookups per attempt: findVectorForNearObject tries the multi-vector read first.
type tenantScriptedSearcher struct {
	fixedObjectSearcher
	errs    map[string]error // by tenant
	tenants []string
}

func (s *tenantScriptedSearcher) Object(ctx context.Context, className string, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	repl *additional.ReplicationProperties, tenant string,
) (*search.Result, error) {
	s.tenants = append(s.tenants, tenant)
	if err := s.errs[tenant]; err != nil {
		return nil, err
	}
	return s.res, nil
}

// A multi-tenant collection may reference an object in a single-tenant one.
func Test_nearParamsVector_beaconToSingleTenantCollection(t *testing.T) {
	const beacon = "weaviate://localhost/Target/73f2eb5f-5abf-447a-81ca-74b1dd168247"
	const sameClassBeacon = "weaviate://localhost/Source/73f2eb5f-5abf-447a-81ca-74b1dd168247"
	mtErr := objects.NewErrMultiTenancy(errors.New("class Target has multi-tenancy disabled, but request was with tenant"))
	otherErr := errors.New("boom")
	retryErr := errors.New("retry failed")
	vec := []float32{1, 2, 3}

	for _, tt := range []struct {
		name        string
		beacon      string
		tenant      string
		errs        map[string]error
		wantErr     error
		wantTenants []string
	}{
		{
			name: "multi-tenancy error on another class retries without tenant", beacon: beacon, tenant: "t1",
			errs: map[string]error{"t1": mtErr}, wantTenants: []string{"t1", "t1", "", ""},
		},
		{
			name: "failed retry returns the original error", beacon: beacon, tenant: "t1",
			errs: map[string]error{"t1": mtErr, "": retryErr}, wantErr: mtErr, wantTenants: []string{"t1", "t1", "", ""},
		},
		{
			name: "same class does not retry", beacon: sameClassBeacon, tenant: "t1",
			errs: map[string]error{"t1": mtErr}, wantErr: mtErr, wantTenants: []string{"t1", "t1"},
		},
		{
			name: "same class in another casing does not retry", beacon: "weaviate://localhost/SOURCE/73f2eb5f-5abf-447a-81ca-74b1dd168247", tenant: "t1",
			errs: map[string]error{"t1": mtErr}, wantErr: mtErr, wantTenants: []string{"t1", "t1"},
		},
		{
			name: "no tenant does not retry", beacon: beacon, tenant: "",
			errs: map[string]error{"": mtErr}, wantErr: mtErr, wantTenants: []string{"", ""},
		},
		{
			name: "other error does not retry", beacon: beacon, tenant: "t1",
			errs: map[string]error{"t1": otherErr}, wantErr: otherErr, wantTenants: []string{"t1", "t1"},
		},
		{
			name: "no error does not retry", beacon: beacon, tenant: "t1",
			wantTenants: []string{"t1", "t1"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			searcher := &tenantScriptedSearcher{
				fixedObjectSearcher: fixedObjectSearcher{res: &search.Result{Vector: vec}},
				errs:                tt.errs,
			}
			v := newNearParamsVector(&fakeModulesProvider{}, searcher)

			got, _, err := v.vectorFromNearObjectParams(context.Background(), "Source",
				&searchparams.NearObject{Beacon: tt.beacon}, tt.tenant, "")
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotErrorIs(t, err, retryErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, vec, got)
			}
			assert.Equal(t, tt.wantTenants, searcher.tenants)
		})
	}
}
