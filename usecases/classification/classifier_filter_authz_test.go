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

package classification

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
)

func TestScheduleFilterAuthorization(t *testing.T) {
	text := schema.DataTypeText.PropString()
	sg := &fakeSchemaGetter{schema: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{
		{Class: "Region", Properties: []*models.Property{{Name: "code", DataType: text}}},
		{Class: "Customer", Properties: []*models.Property{
			{Name: "tier", DataType: text},
			{Name: "region", DataType: []string{"Region"}},
		}},
		{Class: "Label", Properties: []*models.Property{{Name: "name", DataType: text}}},
		{Class: "Ticket", Properties: []*models.Property{
			{Name: "body", DataType: text},
			{Name: "label", DataType: []string{"Label"}},
			{Name: "customer", DataType: []string{"Customer"}},
		}},
	}}}}

	where := func(path ...string) *models.WhereFilter {
		value := "enterprise"
		return &models.WhereFilter{Path: path, Operator: models.WhereFilterOperatorEqual, ValueText: &value}
	}
	source := func(w *models.WhereFilter) *models.ClassificationFilters {
		return &models.ClassificationFilters{SourceWhere: w}
	}
	var (
		customerTier  = where("customer", "Customer", "tier")
		regionCode    = where("customer", "Customer", "region", "Region", "code")
		customerData  = authorization.CollectionsData("Customer")[0]
		customerMeta  = authorization.CollectionsMetadata("Customer")[0]
		regionData    = authorization.CollectionsData("Region")[0]
		unknownClass  = where("customer", "CUSTOMER", "tier")
		unknownMidHop = where("customer", "CUSTOMER", "region", "Region", "code")
	)

	tests := []struct {
		name          string
		classifyType  string
		filters       *models.ClassificationFilters
		denied        string
		wantForbidden bool
		wantErr       string
	}{
		{name: "no filter", classifyType: TypeKNN, denied: customerData},
		{name: "own property", classifyType: TypeKNN, filters: source(where("body")), denied: customerData},
		{name: "reference with every permission", classifyType: TypeKNN, filters: source(regionCode)},

		{name: "sourceWhere", classifyType: TypeKNN, filters: source(customerTier), denied: customerData, wantForbidden: true, wantErr: "invalid sourceWhere"},
		{name: "sourceWhere without read on the collection config", classifyType: TypeKNN, filters: source(customerTier), denied: customerMeta, wantForbidden: true, wantErr: "invalid sourceWhere"},
		{name: "sourceWhere, unknown type", classifyType: "unknown", filters: source(customerTier), denied: customerData, wantForbidden: true, wantErr: "invalid sourceWhere"},
		{
			name: "trainingSetWhere", classifyType: TypeKNN, denied: customerData, wantForbidden: true, wantErr: "invalid trainingSetWhere",
			filters: &models.ClassificationFilters{TrainingSetWhere: customerTier},
		},
		{
			name: "trainingSetWhere, zeroshot", classifyType: TypeZeroShot, denied: customerData, wantForbidden: true, wantErr: "invalid trainingSetWhere",
			filters: &models.ClassificationFilters{TrainingSetWhere: customerTier},
		},
		{
			name: "targetWhere, zeroshot", classifyType: TypeZeroShot, denied: customerData, wantForbidden: true, wantErr: "invalid targetWhere",
			filters: &models.ClassificationFilters{TargetWhere: customerTier},
		},

		{name: "middle hop", classifyType: TypeKNN, filters: source(regionCode), denied: customerData, wantForbidden: true},
		{name: "last hop", classifyType: TypeKNN, filters: source(regionCode), denied: regionData, wantForbidden: true},
		{name: "_id of a reference", classifyType: TypeKNN, filters: source(where("customer", "Customer", "_id")), denied: customerData, wantForbidden: true},
		{name: "creation time of a reference", classifyType: TypeKNN, filters: source(where("customer", "Customer", "_creationTimeUnix")), denied: customerData, wantForbidden: true},
		{
			name: "nested operand", classifyType: TypeKNN, denied: customerData, wantForbidden: true,
			filters: source(&models.WhereFilter{Operator: models.WhereFilterOperatorOr, Operands: []*models.WhereFilter{
				where("body"),
				{Operator: models.WhereFilterOperatorAnd, Operands: []*models.WhereFilter{where("body"), where("customer", "Customer", "_id")}},
			}}),
		},

		// storage ignores the case of a collection name, so a name the schema
		// does not know must not reach it
		{name: "collection name in the wrong case", classifyType: TypeKNN, filters: source(unknownClass), wantErr: "could not find class CUSTOMER"},
		{name: "middle hop in the wrong case", classifyType: TypeKNN, filters: source(unknownMidHop), wantErr: "could not find class CUSTOMER"},
		{name: "unparsable filter", classifyType: TypeKNN, filters: source(&models.WhereFilter{Operator: "bogus"}), wantErr: "unrecognized operator"},
		{name: "filter on a missing property", classifyType: TypeKNN, filters: source(where("missing")), wantErr: "missing"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := mocks.NewMockAuthorizer()
			if tt.denied != "" {
				authorizer.Deny(tt.denied)
			}
			repo := newFakeClassificationRepo()
			classifier := New(sg, repo, newFakeVectorRepoKNN(nil, nil), authorizer, newNullLogger(), nil)

			res, err := classifier.Schedule(context.Background(), nil, models.Classification{
				Class:              "Ticket",
				Type:               tt.classifyType,
				BasedOnProperties:  []string{"body"},
				ClassifyProperties: []string{"label"},
				Filters:            tt.filters,
			})

			if !tt.wantForbidden && tt.wantErr == "" {
				require.NoError(t, err)
				waitForStatusToNoLongerBeRunning(t, classifier, res.ID)
				return
			}

			require.Error(t, err)
			assert.ErrorContains(t, err, tt.wantErr)
			var forbidden authzerrors.Forbidden
			assert.Equal(t, tt.wantForbidden, errors.As(err, &forbidden))
			repo.Lock()
			defer repo.Unlock()
			assert.Empty(t, repo.db, "a refused request must not leave a run behind")
		})
	}
}
