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
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/authz"
	"github.com/weaviate/weaviate/client/classifications"
	"github.com/weaviate/weaviate/client/objects"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func TestAuthzClassification(t *testing.T) {
	adminKey := "existing-key"

	customUser := "custom-user"
	customKey := "custom-key"

	postRole := "post"
	getRole := "get"

	_, down := composeUpShared(t)
	defer down()

	clsA := articles.ArticlesClass()
	clsB := articles.ParagraphsClass()

	classify := func() (*classifications.ClassificationsPostCreated, error) {
		return helper.Client(t).Classifications.ClassificationsPost(
			classifications.NewClassificationsPostParams().WithParams(&models.Classification{
				Class:              clsA.Class,
				ClassifyProperties: []string{"hasParagraphs"},
				BasedOnProperties:  []string{"title"},
				Type:               "knn",
				Settings: map[string]interface{}{
					"k": 5,
				},
			}), helper.CreateAuth(customKey),
		)
	}

	get := func(id string) (*classifications.ClassificationsGetOK, error) {
		return helper.Client(t).Classifications.ClassificationsGet(
			classifications.NewClassificationsGetParams().WithID(id), helper.CreateAuth(customKey),
		)
	}

	var id string

	t.Run("setup", func(t *testing.T) {
		helper.CreateClassAuth(t, clsB, adminKey)
		helper.CreateClassAuth(t, clsA, adminKey)
		helper.CreateObjectAuth(t, articles.NewParagraph().WithID(UUID1).WithContents("Hello, World!").Object(), adminKey)
		helper.CreateObjectAuth(t, articles.NewArticle().WithID(UUID1).WithTitle("Classifications").WithReferences(&models.SingleRef{
			Beacon: strfmt.URI("weaviate://localhost/" + clsB.Class + "/" + UUID1.String()),
			Class:  strfmt.URI(clsB.Class),
		}).Object(), adminKey)
	})

	t.Run("fail to start a classification without update_collections:Article", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.UpdateCollections)
		require.Contains(t, parsed.Payload.Error[0].Message, clsA.Class)
	})

	t.Run("add the permission to update the collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.CreateRole(authz.NewCreateRoleParams().WithBody(&models.Role{
			Name: &postRole,
			Permissions: []*models.Permission{
				helper.NewCollectionsPermission().WithAction(authorization.UpdateCollections).WithCollection(clsA.Class).Permission(),
			},
		}), helper.CreateAuth(adminKey))
		require.NoError(t, err)
		helper.AssignRoleToUser(t, adminKey, postRole, customUser)
	})

	t.Run("fail to start a classification without update_data:Article", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.UpdateData)
		require.Contains(t, parsed.Payload.Error[0].Message, clsA.Class)
	})

	t.Run("add the permission to update data in the collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AddPermissions(
			authz.NewAddPermissionsParams().WithID(postRole).WithBody(authz.AddPermissionsBody{
				Permissions: []*models.Permission{
					helper.NewDataPermission().WithAction(authorization.UpdateData).WithCollection(clsA.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("fail to start a classification without read_data:Article", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.ReadData)
		require.Contains(t, parsed.Payload.Error[0].Message, clsA.Class)
	})

	t.Run("add the permission to read data in the collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AddPermissions(
			authz.NewAddPermissionsParams().WithID(postRole).WithBody(authz.AddPermissionsBody{
				Permissions: []*models.Permission{
					helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(clsA.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("fail to start a classification without read_collections:Article", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.ReadCollections)
		require.Contains(t, parsed.Payload.Error[0].Message, clsA.Class)
	})

	t.Run("add the permission to read the collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AddPermissions(
			authz.NewAddPermissionsParams().WithID(postRole).WithBody(authz.AddPermissionsBody{
				Permissions: []*models.Permission{
					helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(clsA.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("fail to start a classification without read_data:Paragraph", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.ReadData)
		require.Contains(t, parsed.Payload.Error[0].Message, clsB.Class)
	})

	t.Run("add the permission to read data in the reference collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AddPermissions(
			authz.NewAddPermissionsParams().WithID(postRole).WithBody(authz.AddPermissionsBody{
				Permissions: []*models.Permission{
					helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(clsB.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("fail to start a classification without read_collections:Paragraph", func(t *testing.T) {
		_, err := classify()
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsPostForbidden) //nolint:errorlint
		require.True(t, ok)
		require.Contains(t, parsed.Payload.Error[0].Message, authorization.ReadCollections)
		require.Contains(t, parsed.Payload.Error[0].Message, clsB.Class)
	})

	t.Run("add the permission to read the reference collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.AddPermissions(
			authz.NewAddPermissionsParams().WithID(postRole).WithBody(authz.AddPermissionsBody{
				Permissions: []*models.Permission{
					helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(clsB.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("start a classification with the correct permissions", func(t *testing.T) {
		res, err := classify()
		require.NoError(t, err)
		id = res.Payload.ID.String()
	})

	t.Run("revoke postRole from user", func(t *testing.T) {
		_, err := helper.Client(t).Authz.RevokeRoleFromUser(
			authz.NewRevokeRoleFromUserParams().WithID(customUser).WithBody(authz.RevokeRoleFromUserBody{Roles: []string{postRole}}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
	})

	t.Run("fail to get a classification without the correct permissions", func(t *testing.T) {
		_, err := get(id)
		require.Error(t, err)
		parsed, ok := err.(*classifications.ClassificationsGetForbidden) //nolint:errorlint
		require.True(t, ok)
		require.NotNil(t, parsed.Payload)
	})

	t.Run("add the permission to read the collection", func(t *testing.T) {
		_, err := helper.Client(t).Authz.CreateRole(
			authz.NewCreateRoleParams().WithBody(&models.Role{
				Name: &getRole,
				Permissions: []*models.Permission{
					helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(clsA.Class).Permission(),
				},
			}),
			helper.CreateAuth(adminKey),
		)
		require.NoError(t, err)
		helper.AssignRoleToUser(t, adminKey, getRole, customUser)
	})

	t.Run("get a classification with the correct permissions", func(t *testing.T) {
		_, err := get(id)
		require.NoError(t, err)
	})
}

func TestAuthzClassificationFilter(t *testing.T) {
	const (
		adminKey   = "existing-key"
		customUser = "custom-user"
		customKey  = "custom-key"
		noMatch    = "no classes to be classified"
	)

	triageRole := "triage"

	_, down := composeUpShared(t)
	defer down()

	label := &models.Class{Class: "ClassificationLabel", Vectorizer: "none", Properties: []*models.Property{
		{Name: "name", DataType: schema.DataTypeText.PropString()},
	}}
	customer := &models.Class{Class: "ClassificationCustomer", Vectorizer: "none", Properties: []*models.Property{
		{Name: "tier", DataType: schema.DataTypeText.PropString()},
	}}
	ticket := &models.Class{Class: "ClassificationTicket", Vectorizer: "none", Properties: []*models.Property{
		{Name: "body", DataType: schema.DataTypeText.PropString()},
		{Name: "label", DataType: []string{label.Class}},
		{Name: "customer", DataType: []string{customer.Class}},
	}}
	for _, class := range []*models.Class{label, customer, ticket} {
		helper.CreateClassAuth(t, class, adminKey)
	}

	require.NoError(t, helper.CreateObjectAuth(t, &models.Object{
		Class: customer.Class, ID: UUID1, Properties: map[string]any{"tier": "enterprise"},
	}, adminKey))
	require.NoError(t, helper.CreateObjectAuth(t, &models.Object{
		Class: ticket.Class, ID: UUID2, Vector: []float32{0.1, 0.2, 0.3},
		Properties: map[string]any{
			"body":     "refund",
			"customer": []any{map[string]any{"beacon": "weaviate://localhost/" + customer.Class + "/" + UUID1.String()}},
		},
	}, adminKey))

	// a run rewrites the objects it matches, so the own-property check gets its own
	require.NoError(t, helper.CreateObjectAuth(t, &models.Object{
		Class: ticket.Class, ID: UUID3, Vector: []float32{0.1, 0.2, 0.3},
		Properties: map[string]any{"body": "invoice"},
	}, adminKey))

	var permissions []*models.Permission
	for _, class := range []string{ticket.Class, label.Class} {
		permissions = append(permissions,
			helper.NewCollectionsPermission().WithAction(authorization.UpdateCollections).WithCollection(class).Permission(),
			helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(class).Permission(),
			helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(class).Permission())
	}
	permissions = append(permissions,
		helper.NewDataPermission().WithAction(authorization.UpdateData).WithCollection(ticket.Class).Permission(),
		helper.NewCollectionsPermission().WithAction(authorization.ReadCollections).WithCollection(customer.Class).Permission())
	helper.CreateRole(t, adminKey, &models.Role{Name: &triageRole, Permissions: permissions})
	helper.AssignRoleToUser(t, adminKey, triageRole, customUser)

	classify := func(classifyType, value string, path ...string) (*classifications.ClassificationsPostCreated, error) {
		return helper.Client(t).Classifications.ClassificationsPost(
			classifications.NewClassificationsPostParams().WithParams(&models.Classification{
				Class:              ticket.Class,
				Type:               classifyType,
				ClassifyProperties: []string{"label"},
				BasedOnProperties:  []string{"body"},
				Filters: &models.ClassificationFilters{
					SourceWhere: &models.WhereFilter{Path: path, Operator: models.WhereFilterOperatorEqual, ValueText: &value},
				},
			}), helper.CreateAuth(customKey))
	}
	finished := func(t *testing.T, id strfmt.UUID) *models.Classification {
		t.Helper()
		var run *models.Classification
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			res, err := helper.Client(t).Classifications.ClassificationsGet(
				classifications.NewClassificationsGetParams().WithID(id.String()), helper.CreateAuth(customKey))
			if !assert.NoError(c, err) {
				return
			}
			run = res.Payload
			assert.NotEqual(c, models.ClassificationStatusRunning, run.Status)
		}, 30*time.Second, 100*time.Millisecond)
		return run
	}
	assertMatch := func(t *testing.T, want bool, value string, path ...string) {
		t.Helper()
		res, err := classify("knn", value, path...)
		require.NoError(t, err)
		run := finished(t, res.Payload.ID)
		if want {
			require.NotContains(t, run.Error, noMatch)
			require.EqualValues(t, 1, run.Meta.Count)
		} else {
			require.Contains(t, run.Error, noMatch)
		}
	}

	_, err := helper.GetObjectAuth(t, customer.Class, UUID1, customKey)
	var getForbidden *objects.ObjectsClassGetForbidden
	require.ErrorAs(t, err, &getForbidden, "the role must not read customers directly")

	customerTier := []string{"customer", customer.Class, "tier"}

	t.Run("filter on the own property needs nothing on the referenced collection", func(t *testing.T) {
		assertMatch(t, true, "invoice", "body")
		assertMatch(t, false, "other", "body")
	})

	for _, tt := range []struct {
		name, classifyType, value string
		path                      []string
	}{
		{"property", "knn", "enterprise", customerTier},
		{"id", "knn", UUID1.String(), []string{"customer", customer.Class, "_id"}},
		{"unknown type", "unknown", "enterprise", customerTier},
	} {
		t.Run("refuse without read_data on the referenced collection: "+tt.name, func(t *testing.T) {
			_, err := classify(tt.classifyType, tt.value, tt.path...)
			var forbidden *classifications.ClassificationsPostForbidden
			require.ErrorAs(t, err, &forbidden)
			require.Contains(t, forbidden.Payload.Error[0].Message, authorization.ReadData)
			require.Contains(t, forbidden.Payload.Error[0].Message, customer.Class)
		})
	}

	t.Run("allow with read_data on the referenced collection", func(t *testing.T) {
		helper.AddPermissions(t, adminKey, triageRole,
			helper.NewDataPermission().WithAction(authorization.ReadData).WithCollection(customer.Class).Permission())
		assertMatch(t, false, "free", customerTier...)
		assertMatch(t, true, "enterprise", customerTier...)
	})
}
