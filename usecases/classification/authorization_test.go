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

package classification

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
)

// exactAuthorizer denies one verb on exactly one resource list, so a check made
// with another verb or a superset of those resources still passes.
type exactAuthorizer struct {
	*mocks.FakeAuthorizer
	verb      string
	resources []string
}

func (a *exactAuthorizer) Authorize(ctx context.Context, principal *models.Principal, verb string, resources ...string) error {
	if err := a.FakeAuthorizer.Authorize(ctx, principal, verb, resources...); err != nil {
		return err
	}
	if verb == a.verb && slices.Equal(resources, a.resources) {
		return assert.AnError
	}
	return nil
}

func Test_Classifier_Schedule_Authorization(t *testing.T) {
	tests := []struct {
		name    string
		class   string
		denied  []string
		wantErr bool
	}{
		{name: "all allowed", class: "Article"},
		{
			name:    "update data denied",
			class:   "Article",
			denied:  authorization.CollectionsData("Article"),
			wantErr: true,
		},
		{
			name:    "update collection metadata denied",
			class:   "Article",
			denied:  authorization.CollectionsMetadata("Article"),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := newFakeClassificationRepo()
			vectorRepo := newFakeVectorRepoKNN(testDataToBeClassified(), testDataAlreadyClassified())
			authorizer := &exactAuthorizer{
				FakeAuthorizer: mocks.NewMockAuthorizer(),
				verb:           authorization.UPDATE,
				resources:      tt.denied,
			}
			classifier := New(&fakeSchemaGetter{schema: testSchema()}, repo, vectorRepo, authorizer, newNullLogger(), nil)

			class, err := classifier.Schedule(context.Background(), nil, models.Classification{
				Class:              tt.class,
				BasedOnProperties:  []string{"description"},
				ClassifyProperties: []string{"exactCategory", "mainCategory"},
				Settings:           map[string]interface{}{"k": json.Number("1")},
			})

			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, class)
				// Schedule returns before spawning the run, so both stores are still empty.
				repo.Lock()
				assert.Empty(t, repo.db, "classification must not be stored")
				repo.Unlock()
				vectorRepo.Lock()
				assert.Empty(t, vectorRepo.db, "objects must not be written")
				vectorRepo.Unlock()
				return
			}

			require.NoError(t, err)
			waitForStatusToNoLongerBeRunning(t, classifier, class.ID)
			vectorRepo.Lock()
			assert.NotEmpty(t, vectorRepo.db, "objects must be written")
			vectorRepo.Unlock()

			var updates [][]string
			for _, call := range authorizer.Calls() {
				if call.Verb == authorization.UPDATE {
					updates = append(updates, call.Resources)
				}
			}
			assert.Contains(t, updates, authorization.CollectionsData("Article"))
			assert.Contains(t, updates, authorization.CollectionsMetadata("Article"))
		})
	}
}
