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
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/search"
)

func Test_findObjectFor(t *testing.T) {
	const tenant = "tenantA"
	id := strfmt.UUID("5b6a08ba-1d46-43aa-89cc-8b070790c6f2")

	tests := []struct {
		name              string
		namespacesEnabled bool
		sourceClass       string
		lookupClass       string
		// readClass is the class repo.Object reads. Empty means a read by id.
		readClass string
		// missing means the lookup finds nothing and reads nothing.
		missing bool
	}{
		{
			name:              "beacon's class differs from the stored one by case",
			namespacesEnabled: true,
			sourceClass:       "customer1:Zoo",
			lookupClass:       "ANIMAL",
			missing:           true,
		},
		{
			name:              "beacon's short class reads in the source's namespace",
			namespacesEnabled: true,
			sourceClass:       "customer1:Zoo",
			lookupClass:       "Animal",
			readClass:         "customer1:Animal",
		},
		{
			name:        "classless beacon reads by id outside any namespace",
			sourceClass: "Zoo",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			source := &models.Class{Class: tc.sourceClass, Properties: []*models.Property{
				{Name: "hasAnimal", DataType: []string{"Animal"}},
			}}
			repo := &fakeObjectFinder{}
			stored := &search.Result{ID: id, ClassName: "Animal"}
			if tc.missing {
				stored = nil
			} else if tc.readClass == "" {
				repo.On("ObjectsByID", id, search.SelectProperties(nil), additional.Properties{}, tenant, "").
					Return(search.Results{*stored}, nil).Once()
			} else {
				repo.On("Object", tc.readClass, id, search.SelectProperties(nil), additional.Properties{}, tenant).
					Return(stored, nil).Once()
			}

			lookup := findObjectFor(repo, storing("customer1:Animal"), qualifierFor(tc.namespacesEnabled), source)
			res, err := lookup(context.Background(), tc.lookupClass, "hasAnimal", id, nil, additional.Properties{}, tenant)

			require.NoError(t, err)
			assert.Equal(t, stored, res)
			repo.AssertExpectations(t)
		})
	}
}
