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

package authz

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

// A role limited to one tenant of a multi-tenant collection must not read a
// collection without multi-tenancy through a reference filter: storage ignores
// the tenant there and searches the whole referenced collection.
func TestAuthzRESTSearchRefFilterIntoCollectionWithoutTenants(t *testing.T) {
	const (
		user       = "tenant-read-user"
		key        = "tenant-read-key"
		tenant     = "t1"
		author     = "RefFilterAuthor"
		article    = "RefFilterArticle"
		roleT1     = "t1-reader"
		roleAuthor = "author-reader"
	)

	_, down := composeUpShared(t)
	defer down()

	defer helper.DeleteClassAuth(t, article, sharedRootKey)
	defer helper.DeleteClassAuth(t, author, sharedRootKey)
	helper.CreateClassAuth(t, &models.Class{
		Class:      author,
		Vectorizer: "none",
		Properties: []*models.Property{{Name: "name", DataType: schema.DataTypeText.PropString()}},
	}, sharedRootKey)
	helper.CreateClassAuth(t, &models.Class{
		Class:              article,
		Vectorizer:         "none",
		MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true},
		Properties: []*models.Property{
			{Name: "title", DataType: schema.DataTypeText.PropString()},
			{Name: "hasAuthor", DataType: []string{author}},
		},
	}, sharedRootKey)
	helper.CreateTenantsAuth(t, article, []*models.Tenant{{Name: tenant}}, sharedRootKey)

	authorID := strfmt.UUID(uuid.NewString())
	helper.CreateObjectsBatchAuth(t, []*models.Object{{
		Class: author, ID: authorID, Properties: map[string]any{"name": "anna"},
	}}, sharedRootKey)
	helper.CreateObjectsBatchAuth(t, []*models.Object{{
		Class: article, Tenant: tenant,
		Properties: map[string]any{
			"title":     "news",
			"hasAuthor": []any{map[string]any{"beacon": "weaviate://localhost/" + author + "/" + authorID.String()}},
		},
	}}, sharedRootKey)

	helper.CreateRole(t, sharedRootKey, &models.Role{Name: String(roleT1), Permissions: []*models.Permission{
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection("*").WithTenant(tenant).Permission(),
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection("*").Permission(),
	}})
	helper.AssignRoleToUser(t, sharedRootKey, roleT1, user)

	// post returns the status and the raw body, decoded into out on a 200.
	post := func(t *testing.T, path string, body map[string]any, out any) (int, string) {
		t.Helper()
		payload, err := json.Marshal(body)
		require.NoError(t, err)
		url := fmt.Sprintf("http://%s:%s/v1/%s", helper.ServerHost, helper.ServerPort, path)
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		if resp.StatusCode == http.StatusOK {
			require.NoError(t, json.Unmarshal(raw, out))
		}
		return resp.StatusCode, string(raw)
	}

	where := map[string]any{"path": []string{"hasAuthor", author, "name"}, "operator": "Like", "valueText": "a*"}
	routes := []struct {
		name string
		run  func(t *testing.T) (status, matches int, body string)
	}{
		{"search", func(t *testing.T) (int, int, string) {
			var out struct {
				Results []any `json:"results"`
			}
			status, body := post(t, "search/"+article+"/bm25",
				map[string]any{"tenant": tenant, "query": "news", "where": where}, &out)
			return status, len(out.Results), body
		}},
		{"aggregate", func(t *testing.T) (int, int, string) {
			var out struct {
				Count int `json:"count"`
			}
			status, body := post(t, "aggregate/"+article, map[string]any{"tenant": tenant, "where": where}, &out)
			return status, out.Count, body
		}},
	}

	for _, r := range routes {
		t.Run(r.name+"/denied without read_data on the whole referenced collection", func(t *testing.T) {
			status, _, body := r.run(t)
			require.Equal(t, http.StatusForbidden, status, body)
			require.Contains(t, body, author)
		})
	}

	helper.CreateRole(t, sharedRootKey, &models.Role{Name: String(roleAuthor), Permissions: []*models.Permission{
		helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(author).Permission(),
	}})
	helper.AssignRoleToUser(t, sharedRootKey, roleAuthor, user)

	for _, r := range routes {
		t.Run(r.name+"/allowed with read_data on the whole referenced collection", func(t *testing.T) {
			status, matches, body := r.run(t)
			require.Equal(t, http.StatusOK, status, body)
			require.Equal(t, 1, matches)
		})
	}
}
