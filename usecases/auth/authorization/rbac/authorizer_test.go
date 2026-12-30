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

package rbac

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/weaviate/weaviate/usecases/auth/authentication"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	authzErrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rolevisibility"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

func TestAuthorize(t *testing.T) {
	tests := []struct {
		name          string
		principal     *models.Principal
		verb          string
		resources     []string
		skipAudit     bool
		setupPolicies func(*Manager) error
		wantErr       bool
		errContains   string
	}{
		{
			name:      "nil principal returns unauthenticated error",
			principal: nil,
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test"),
			wantErr:   true,
		},
		{
			name: "empty resources returns error",
			principal: &models.Principal{
				Username: "test-user",
				Groups:   []string{},
			},
			verb:        authorization.READ,
			resources:   []string{},
			wantErr:     true,
			errContains: "at least 1 resource is required",
		},
		{
			name: "authorized user with correct permissions",
			principal: &models.Principal{
				Username: "admin-user",
				Groups:   []string{"admin-group"},
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("admin"), "*", authorization.SchemaDomain, authorization.READ)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("admin-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("admin"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
		},
		{
			name: "unauthorized user returns forbidden error",
			principal: &models.Principal{
				Username: "regular-user",
				Groups:   []string{},
			},
			verb:        authorization.UPDATE,
			resources:   authorization.CollectionsMetadata("Test1"),
			wantErr:     true,
			errContains: "forbidden",
		},
		{
			name: "partial authorization fails completely",
			principal: &models.Principal{
				Username: "partial-user",
				Groups:   []string{},
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("partial"), authorization.CollectionsMetadata("Test1")[0], authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("partial-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("partial"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantErr:     true,
			errContains: "Test2",
		},
		{
			name: "group-based authorization",
			principal: &models.Principal{
				Username: "group-user",
				Groups:   []string{"authorized-group"},
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("group-role"), authorization.CollectionsMetadata("Test1")[0], authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.PrefixGroupName("authorized-group"),
					conv.PrefixRoleName("group-role"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for group")
				}
				return nil
			},
		},
		{
			name: "audit logging can be skipped",
			principal: &models.Principal{
				Username: "audit-test-user",
				Groups:   []string{},
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1"),
			skipAudit: true,
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("audit-role"), authorization.CollectionsMetadata("Test1")[0], authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("audit-test-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("audit-role"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
		},
		{
			name: "namespaced principal allowed in own namespace",
			principal: &models.Principal{
				Username:  "ns-user",
				UserType:  models.UserTypeInputDb,
				Namespace: "customer1",
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("customer1:Movies"),
			setupPolicies: func(m *Manager) error {
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("ns-role"),
					authorization.CollectionsMetadata("Movies")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("ns-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("ns-role"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
		},
		{
			name: "namespaced principal denied for matching name in another namespace",
			principal: &models.Principal{
				Username:  "ns-user-2",
				UserType:  models.UserTypeInputDb,
				Namespace: "customer1",
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("customer2:Movies"),
			setupPolicies: func(m *Manager) error {
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("ns-role-2"),
					authorization.CollectionsMetadata("Movies")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("ns-user-2", authentication.AuthTypeDb),
					conv.PrefixRoleName("ns-role-2"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantErr:     true,
			errContains: "forbidden",
		},
		{
			name: "namespaced group inherits role and is scoped to its namespace",
			principal: &models.Principal{
				Username:  "ns-group-user",
				Groups:    []string{"customer1-group"},
				UserType:  models.UserTypeInputDb,
				Namespace: "customer1",
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("customer1:Movies"),
			setupPolicies: func(m *Manager) error {
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("ns-group-role"),
					authorization.CollectionsMetadata("Movies")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.PrefixGroupName("customer1-group"),
					conv.PrefixRoleName("ns-group-role"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for group")
				}
				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup logger with hook for testing
			logger, hook := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)

			// Setup policies if needed
			if tt.setupPolicies != nil {
				err := tt.setupPolicies(m)
				require.NoError(t, err)
			}

			// Execute
			err = m.authorize(context.Background(), tt.principal, tt.verb, tt.skipAudit, tt.resources...)

			// Assert error conditions
			if tt.wantErr {
				require.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}

			require.NoError(t, err)

			// Verify logging behavior
			if !tt.skipAudit {
				require.NotEmpty(t, hook.AllEntries())
				lastEntry := hook.LastEntry()
				require.NotNil(t, lastEntry)

				// Verify log fields
				assert.Equal(t, "authorize", lastEntry.Data["action"])
				assert.Equal(t, tt.principal.Username, lastEntry.Data["user"])
				assert.Equal(t, authorization.ComponentName, lastEntry.Data["component"])
				assert.Equal(t, tt.verb, lastEntry.Data["request_action"])

				if len(tt.principal.Groups) > 0 {
					assert.Contains(t, lastEntry.Data, "groups")
					assert.ElementsMatch(t, tt.principal.Groups, lastEntry.Data["groups"])
				}
			} else {
				// Verify no info logs when audit is skipped
				for _, entry := range hook.AllEntries() {
					assert.NotEqual(t, logrus.InfoLevel, entry.Level)
				}
			}
		})
	}
}

func TestFilterAuthorizedResources(t *testing.T) {
	tests := []struct {
		name          string
		principal     *models.Principal
		verb          string
		resources     []string
		setupPolicies func(*Manager) error
		wantResources []string
		wantErr       bool
		errType       error
	}{
		{
			name:      "nil principal returns unauthenticated error",
			principal: nil,
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test"),
			wantErr:   true,
			errType:   authzErrors.Unauthenticated{},
		},
		{
			name: "wildcard permission allows all resources",
			principal: &models.Principal{
				Username: "admin-user",
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("admin"),
					"*", authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("admin-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("admin"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantResources: authorization.CollectionsMetadata("Test1", "Test2"),
		},
		{
			name: "specific permission allows only matching resource",
			principal: &models.Principal{
				Username: "limited-user",
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("limited"),
					authorization.CollectionsMetadata("Test1")[0], authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("limited-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("limited"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantResources: authorization.CollectionsMetadata("Test1"),
		},
		{
			name: "no permissions returns empty list",
			principal: &models.Principal{
				Username: "no-perm-user",
			},
			verb:          authorization.READ,
			resources:     authorization.CollectionsMetadata("Test1", "Test2"),
			wantResources: []string{},
		},
		{
			name: "wildcard collection permission allows all collections",
			principal: &models.Principal{
				Username: "collections-admin",
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2"),
			setupPolicies: func(m *Manager) error {
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("collections-admin"),
					authorization.CollectionsMetadata()[0], authorization.READ, authorization.SchemaDomain)
				if err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("collections-admin", authentication.AuthTypeDb),
					conv.PrefixRoleName("collections-admin"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantResources: authorization.CollectionsMetadata("Test1", "Test2"),
		},
		{
			name: "empty resources list returns empty result",
			principal: &models.Principal{
				Username: "test-user",
			},
			verb:          authorization.READ,
			resources:     []string{},
			wantResources: []string{},
			wantErr:       true,
			errType:       fmt.Errorf("at least 1 resource is required"),
		},
		{
			name: "user with multiple roles",
			principal: &models.Principal{
				Username: "multi-role-user",
				UserType: models.UserTypeInputDb,
			},
			verb:      authorization.READ,
			resources: authorization.CollectionsMetadata("Test1", "Test2", "Test3"),
			setupPolicies: func(m *Manager) error {
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("role1"), authorization.CollectionsMetadata("Test1")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("role2"), authorization.CollectionsMetadata("Test2")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				if ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("multi-role-user", authentication.AuthTypeDb), conv.PrefixRoleName("role1")); err != nil {
					return err
				} else if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				if ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("multi-role-user", authentication.AuthTypeDb), conv.PrefixRoleName("role2")); err != nil {
					return err
				} else if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantResources: authorization.CollectionsMetadata("Test1", "Test2"),
		},
		{
			name: "namespaced principal filters by both namespace and collection scope",
			principal: &models.Principal{
				Username:  "ns-filter-user",
				UserType:  models.UserTypeInputDb,
				Namespace: "customer1",
			},
			verb: authorization.READ,
			resources: append(append(append(
				authorization.CollectionsMetadata("customer1:Movies1"),
				authorization.CollectionsMetadata("customer1:Movies2")...),
				authorization.CollectionsMetadata("customer1:Films")...),
				authorization.CollectionsMetadata("customer2:Movies1")...),
			setupPolicies: func(m *Manager) error {
				if _, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("ns-filter-role"),
					authorization.CollectionsMetadata("Movies.*")[0], authorization.READ, authorization.SchemaDomain); err != nil {
					return err
				}
				ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("ns-filter-user", authentication.AuthTypeDb),
					conv.PrefixRoleName("ns-filter-role"))
				if err != nil {
					return err
				}
				if !ok {
					return fmt.Errorf("failed to add role for user")
				}
				return nil
			},
			wantResources: authorization.CollectionsMetadata("customer1:Movies1", "customer1:Movies2"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup
			logger, _ := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)

			// Setup policies if needed
			if tt.setupPolicies != nil {
				err := tt.setupPolicies(m)
				require.NoError(t, err)
			}

			// Execute
			got, err := m.FilterAuthorizedResources(context.Background(), tt.principal, tt.verb, tt.resources...)

			// Assert
			if tt.wantErr {
				require.Error(t, err)
				if tt.errType != nil {
					assert.Contains(t, err.Error(), tt.errType.Error())
				}
				return
			}

			require.NoError(t, err)
			assert.ElementsMatch(t, tt.wantResources, got)
		})
	}
}

func TestFilterAuthorizedResourcesLogging(t *testing.T) {
	logger, hook := test.NewNullLogger()
	m, err := setupTestManager(t, logger)
	require.NoError(t, err)

	principal := &models.Principal{
		Username: "test-user",
		Groups:   []string{"group1"},
		UserType: models.UserTypeInputDb,
	}

	testResources := authorization.CollectionsMetadata("Test1", "Test2")

	// Setup a policy
	_, err = m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("admin"), "*", "*", authorization.RolesDomain)
	require.NoError(t, err)
	_, err = m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("test-user", authentication.AuthTypeDb), conv.PrefixRoleName("admin"))
	require.NoError(t, err)

	// Call the function
	allowedResources, err := m.FilterAuthorizedResources(context.Background(), principal, authorization.READ, testResources...)
	require.NoError(t, err)

	// Verify logging
	require.NotEmpty(t, hook.AllEntries())
	entry := hook.LastEntry()
	require.NotNil(t, entry)

	// Check the permissions array exists and has the correct structure
	permissions, ok := entry.Data["permissions"].([]logrus.Fields)
	require.True(t, ok, "permissions should be []logrus.Fields")
	require.NotEmpty(t, permissions, "permissions should not be empty")

	// Check that we have entries for both resources
	require.Len(t, permissions, 2, "Should have permissions entries for both resources")

	// Check the first permission entry
	firstPerm := permissions[0]
	assert.Contains(t, firstPerm, "resource", "First permission entry should contain resource field")
	assert.Contains(t, firstPerm, "results", "First permission entry should contain results field")
	assert.Equal(t, "[Domain: collections, Collection: Test1]", firstPerm["resource"])
	assert.Equal(t, "success", firstPerm["results"])

	// Check the second permission entry
	secondPerm := permissions[1]
	assert.Contains(t, secondPerm, "resource", "Second permission entry should contain resource field")
	assert.Contains(t, secondPerm, "results", "Second permission entry should contain results field")
	assert.Equal(t, "[Domain: collections, Collection: Test2]", secondPerm["resource"])
	assert.Equal(t, "success", secondPerm["results"])

	// Check other required fields
	assert.Equal(t, "authorize", entry.Data["action"])
	assert.Equal(t, principal.Username, entry.Data["user"])
	assert.Equal(t, principal.Groups, entry.Data["groups"])
	assert.Equal(t, authorization.ComponentName, entry.Data["component"])
	assert.Equal(t, authorization.READ, entry.Data["request_action"])
	assert.Equal(t, AuditLogVersion, entry.Data["rbac_log_version"])
	assert.Contains(t, entry.Data, "source_ip", "source_ip must be present when IpInAuditDisabled=false")

	// Verify the final result matches the logged permissions
	assert.ElementsMatch(t, testResources, allowedResources,
		"Allowed resources should match input resources")
}

func TestAuthorizeResourceAggregation(t *testing.T) {
	// Setup proper logger with hook for testing
	logger := logrus.New()
	logger.SetLevel(logrus.InfoLevel)

	// Create a hook to capture log entries
	hook := &test.Hook{}
	logger.AddHook(hook)

	m, err := setupTestManager(t, logger)
	require.NoError(t, err)

	// Setup admin policy
	_, err = m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("admin"), "*", authorization.READ, authorization.DataDomain)
	require.NoError(t, err)
	ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("admin-user", authentication.AuthTypeDb),
		conv.PrefixRoleName("admin"))
	require.NoError(t, err)
	require.True(t, ok)

	principal := &models.Principal{
		Username: "admin-user",
		Groups:   []string{"admin-group"},
		UserType: models.UserTypeInputDb,
	}

	// Test with 1000 duplicate resources (simulating the original issue)
	resources := make([]string, 1000)
	for i := 0; i < 1000; i++ {
		resources[i] = "data/collections/ContactRecommendations/shards/*/objects/*"
	}

	// Execute authorization
	err = m.authorize(context.Background(), principal, authorization.READ, false, resources...)
	require.NoError(t, err)

	// Verify logging behavior
	require.NotEmpty(t, hook.AllEntries())
	lastEntry := hook.LastEntry()
	require.NotNil(t, lastEntry)

	// Verify log fields
	assert.Equal(t, "authorize", lastEntry.Data["action"])
	assert.Equal(t, "admin-user", lastEntry.Data["user"])
	assert.Equal(t, authorization.ComponentName, lastEntry.Data["component"])
	assert.Equal(t, authorization.READ, lastEntry.Data["request_action"])
	assert.Equal(t, AuditLogVersion, lastEntry.Data["rbac_log_version"])
	assert.Contains(t, lastEntry.Data, "source_ip", "source_ip must be present when IpInAuditDisabled=false")

	// Verify permissions field exists
	permissions, ok := lastEntry.Data["permissions"].([]logrus.Fields)
	require.True(t, ok, "permissions field should be present")

	// Verify aggregation - should only have 1 entry instead of 1000
	assert.Len(t, permissions, 1, "should aggregate 1000 duplicate resources into 1 entry")

	// Verify the single entry has the correct resource and count
	require.Len(t, permissions, 1)
	perm := permissions[0]

	resource, ok := perm["resource"].(string)
	require.True(t, ok, "resource should be a string")
	assert.Equal(t, "[Domain: data, Collection: ContactRecommendations, Tenant: *]", resource)

	// Verify aggregation by checking that we have fewer log entries than resources
	// This proves that 1000 identical resources were aggregated into 1 log entry
	assert.Len(t, permissions, 1, "should aggregate 1000 duplicate resources into 1 log entry")

	results, ok := perm["results"].(string)
	require.True(t, ok, "results should be a string")
	assert.Equal(t, "success", results)
}

func TestFilterAuthorizedResourcesAggregation(t *testing.T) {
	// Setup proper logger with hook for testing
	logger := logrus.New()
	logger.SetLevel(logrus.InfoLevel)

	// Create a hook to capture log entries
	hook := &test.Hook{}
	logger.AddHook(hook)

	m, err := setupTestManager(t, logger)
	require.NoError(t, err)

	// Setup admin policy
	_, err = m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("admin"), "*", authorization.READ, authorization.DataDomain)
	require.NoError(t, err)
	ok, err := m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId("admin-user", authentication.AuthTypeDb),
		conv.PrefixRoleName("admin"))
	require.NoError(t, err)
	require.True(t, ok)

	principal := &models.Principal{
		Username: "admin-user",
		Groups:   []string{"admin-group"},
		UserType: models.UserTypeInputDb,
	}

	// Test with 1000 duplicate resources (simulating the original issue)
	resources := make([]string, 1000)
	for i := 0; i < 1000; i++ {
		resources[i] = "data/collections/ContactRecommendations/shards/*/objects/*"
	}

	// Execute FilterAuthorizedResources
	allowedResources, err := m.FilterAuthorizedResources(context.Background(), principal, authorization.READ, resources...)
	require.NoError(t, err)

	// Verify logging behavior
	require.NotEmpty(t, hook.AllEntries())
	lastEntry := hook.LastEntry()
	require.NotNil(t, lastEntry)

	// Verify log fields
	assert.Equal(t, "authorize", lastEntry.Data["action"])
	assert.Equal(t, "admin-user", lastEntry.Data["user"])
	assert.Equal(t, authorization.ComponentName, lastEntry.Data["component"])
	assert.Equal(t, authorization.READ, lastEntry.Data["request_action"])
	assert.Equal(t, AuditLogVersion, lastEntry.Data["rbac_log_version"])
	assert.Contains(t, lastEntry.Data, "source_ip", "source_ip must be present when IpInAuditDisabled=false")

	// Verify permissions field exists
	permissions, ok := lastEntry.Data["permissions"].([]logrus.Fields)
	require.True(t, ok, "permissions field should be present")

	// Verify aggregation - should only have 1 entry instead of 1000
	assert.Len(t, permissions, 1, "should aggregate 1000 duplicate resources into 1 entry")

	// Verify the single entry has the correct resource and count
	require.Len(t, permissions, 1)
	perm := permissions[0]

	resource, ok := perm["resource"].(string)
	require.True(t, ok, "resource should be a string")
	assert.Equal(t, "[Domain: data, Collection: ContactRecommendations, Tenant: *]", resource)

	results, ok := perm["results"].(string)
	require.True(t, ok, "results should be a string")
	assert.Equal(t, "success", results)

	// Verify that all 1000 resources are returned in allowedResources
	assert.Len(t, allowedResources, 1, "should return 1 unique resource (duplicates are aggregated)")

	// Verify the returned resource is correct
	assert.Equal(t, "data/collections/ContactRecommendations/shards/*/objects/*", allowedResources[0], "returned resource should be the same as input")
}

// TestAudit_NamespaceFields verifies the top-level audit fields emitted by
// the success paths of Authorize and FilterAuthorizedResources: NS-disabled
// clusters never emit namespace/global_operator; namespace enabled clusters emit
// exactly one of them depending on the principal shape. It also confirms
// the permissions[].resource string strips own-namespace prefixes for
// namespace-bound principals and keeps them raw for global operators.
func TestAudit_NamespaceFields(t *testing.T) {
	type principalCase struct {
		name            string
		nsEnabled       bool
		principal       *models.Principal
		resources       []string
		wantField       map[string]any
		wantAbsent      []string
		wantPrettyMatch string
	}

	nsDisabledPrincipal := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
	nsNamespacedPrincipal := &models.Principal{Username: "customer1:alice", Namespace: "customer1", UserType: models.UserTypeInputDb}
	nsGlobalPrincipal := &models.Principal{Username: "admin-key", IsGlobalOperator: true, UserType: models.UserTypeInputDb}

	principalCases := []principalCase{
		{
			name:      "ns_disabled_no_new_fields",
			nsEnabled: false,
			principal: nsDisabledPrincipal,
			resources: authorization.ShardsData("Movies", "*"),
			wantField: map[string]any{
				"rbac_log_version": AuditLogVersion,
				"user":             "alice",
				"action":           "authorize",
			},
			wantAbsent:      []string{"namespace", "global_operator", "unclassified"},
			wantPrettyMatch: "Collection: Movies",
		},
		{
			name:      "ns_enabled_namespaced_caller",
			nsEnabled: true,
			principal: nsNamespacedPrincipal,
			resources: authorization.ShardsData("customer1:Movies", "*"),
			wantField: map[string]any{
				"namespace":        "customer1",
				"rbac_log_version": AuditLogVersion,
				"user":             "customer1:alice",
				"action":           "authorize",
			},
			wantAbsent:      []string{"global_operator"},
			wantPrettyMatch: "Collection: Movies",
		},
		{
			name:      "ns_enabled_global_operator",
			nsEnabled: true,
			principal: nsGlobalPrincipal,
			resources: authorization.ShardsData("customer1:Movies", "*"),
			wantField: map[string]any{
				"global_operator":  true,
				"rbac_log_version": AuditLogVersion,
				"user":             "admin-key",
				"action":           "authorize",
			},
			wantAbsent:      []string{"namespace"},
			wantPrettyMatch: "Collection: customer1:Movies",
		},
	}

	callSites := []struct {
		name          string
		wantAuditMode string
		run           func(m *Manager, p *models.Principal, rs []string) error
	}{
		{"Authorize", "authorize", func(m *Manager, p *models.Principal, rs []string) error {
			return m.Authorize(context.Background(), p, authorization.READ, rs...)
		}},
		{"FilterAuthorizedResources", "filter", func(m *Manager, p *models.Principal, rs []string) error {
			_, err := m.FilterAuthorizedResources(context.Background(), p, authorization.READ, rs...)
			return err
		}},
	}

	for _, pc := range principalCases {
		for _, cs := range callSites {
			t.Run(pc.name+"/"+cs.name, func(t *testing.T) {
				logger, hook := test.NewNullLogger()
				var (
					m   *Manager
					err error
				)
				if pc.nsEnabled {
					m, err = setupNSEnabledTestManager(t, logger)
				} else {
					m, err = setupTestManager(t, logger)
				}
				require.NoError(t, err)

				// Grant a permissive READ in the data domain to the principal so
				// the success path runs and emits one info-level entry.
				_, err = m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("audit-role"),
					conv.CasbinData("*", "*"), authorization.READ, authorization.DataDomain)
				require.NoError(t, err)
				_, err = m.casbin.AddRoleForUser(
					conv.UserNameWithTypeFromId(pc.principal.Username, authentication.AuthTypeDb),
					conv.PrefixRoleName("audit-role"))
				require.NoError(t, err)

				require.NoError(t, cs.run(m, pc.principal, pc.resources))

				entry := hook.LastEntry()
				require.NotNil(t, entry)
				for k, v := range pc.wantField {
					require.Equal(t, v, entry.Data[k], "field %q", k)
				}
				for _, k := range pc.wantAbsent {
					_, present := entry.Data[k]
					require.False(t, present, "field %q must be absent", k)
				}
				require.Equal(t, cs.wantAuditMode, entry.Data["audit_mode"])
				perms, ok := entry.Data["permissions"].([]logrus.Fields)
				require.True(t, ok, "permissions should be []logrus.Fields")
				require.NotEmpty(t, perms)
				require.Contains(t, perms[0]["resource"].(string), pc.wantPrettyMatch)
			})
		}
	}
}

// TestAudit_NamespaceFields_DenyPath ensures the deny-side log entry on an
// namespace enabled cluster carries the top-level namespace field, matching the
// success-path shape so SIEM consumers see consistent fields across allow
// and deny.
func TestAudit_NamespaceFields_DenyPath(t *testing.T) {
	logger, hook := test.NewNullLogger()
	m, err := setupNSEnabledTestManager(t, logger)
	require.NoError(t, err)

	p := &models.Principal{Username: "customer1:alice", Namespace: "customer1", UserType: models.UserTypeInputDb}
	err = m.Authorize(context.Background(), p, authorization.READ,
		authorization.ShardsData("customer1:Movies", "*")...)
	require.Error(t, err)

	entry := hook.LastEntry()
	require.NotNil(t, entry)
	require.Equal(t, logrus.ErrorLevel, entry.Level)
	require.Equal(t, "customer1", entry.Data["namespace"])
	require.Equal(t, AuditLogVersion, entry.Data["rbac_log_version"])
	require.Equal(t, "authorize", entry.Data["audit_mode"])
	_, hasGlobal := entry.Data["global_operator"]
	require.False(t, hasGlobal)
}

// TestAudit_UnclassifiedPrincipal_DeniedAndWarns pins that on a namespace-enabled
// cluster Authorize denies a granted principal failing namespacing.IsClassified,
// warns, and audits the deny as unclassified, not as global_operator or namespace.
func TestAudit_UnclassifiedPrincipal_DeniedAndWarns(t *testing.T) {
	tests := []struct {
		name      string
		principal *models.Principal
	}{
		{name: "neither namespace nor operator", principal: &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}},
		{name: "both namespace and operator", principal: &models.Principal{Username: "alice", Namespace: "customer1", IsGlobalOperator: true, UserType: models.UserTypeInputDb}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			m, err := setupNSEnabledTestManager(t, logger)
			require.NoError(t, err)

			_, err = m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("audit-role"),
				"*", authorization.READ, authorization.DataDomain)
			require.NoError(t, err)
			_, err = m.casbin.AddRoleForUser(
				conv.UserNameWithTypeFromId(tt.principal.Username, authentication.AuthTypeDb),
				conv.PrefixRoleName("audit-role"))
			require.NoError(t, err)

			err = m.Authorize(context.Background(), tt.principal, authorization.READ,
				authorization.ShardsData("Movies", "*")...)
			require.ErrorAs(t, err, new(authzErrors.Forbidden))

			var warnEntry, denyEntry *logrus.Entry
			for _, e := range hook.AllEntries() {
				switch e.Level {
				case logrus.WarnLevel:
					warnEntry = e
				case logrus.ErrorLevel:
					denyEntry = e
				default:
				}
			}
			require.NotNil(t, warnEntry)
			require.Equal(t, "rbac: principal is not exactly one of namespace-confined and global operator on namespace-enabled cluster", warnEntry.Message)

			require.NotNil(t, denyEntry)
			require.Equal(t, "authorization denied", denyEntry.Message)
			require.Equal(t, true, denyEntry.Data["unclassified"])
			require.NotContains(t, denyEntry.Data, "global_operator")
			require.NotContains(t, denyEntry.Data, "namespace")
		})
	}
}

// TestAuditLoggerRouting pins which logger receives each authorization
// decision, by the levels of the entries each logger gets.
func TestAuditLoggerRouting(t *testing.T) {
	namespaced := &models.Principal{Username: "alpha:alice", Namespace: "alpha", UserType: models.UserTypeInputDb}
	operator := &models.Principal{Username: "admin-key", IsGlobalOperator: true, UserType: models.UserTypeInputDb}
	allow := []logrus.Level{logrus.InfoLevel}
	deny := []logrus.Level{logrus.ErrorLevel}

	authorize := func(m *Manager, p *models.Principal, _ string, resources []string) error {
		return m.Authorize(context.Background(), p, authorization.READ, resources...)
	}
	filter := func(m *Manager, p *models.Principal, _ string, resources []string) error {
		_, err := m.FilterAuthorizedResources(context.Background(), p, authorization.READ, resources...)
		return err
	}
	requireActive := func(m *Manager, p *models.Principal, class string, resources []string) error {
		return m.AuthorizeAndRequireActiveNamespace(context.Background(), p, authorization.READ, class, resources...)
	}

	tests := []struct {
		name        string
		nsDisabled  bool
		principal   *models.Principal
		denied      bool
		suspended   bool
		brokenVerb  bool
		call        func(m *Manager, p *models.Principal, class string, resources []string) error
		wantAudit   []logrus.Level
		wantRegular []logrus.Level
	}{
		{name: "namespaced allow", principal: namespaced, call: authorize, wantRegular: allow},
		{name: "namespaced filter allow", principal: namespaced, call: filter, wantRegular: allow},
		{name: "global operator allow", principal: operator, call: authorize, wantAudit: allow},
		{name: "global operator filter allow", principal: operator, call: filter, wantAudit: allow},
		{name: "operator flag on a namespace-disabled cluster", nsDisabled: true, principal: operator, call: authorize, wantRegular: allow},
		{name: "namespaced denial", principal: namespaced, denied: true, call: authorize, wantAudit: deny},
		// Authorize writes its allow to the regular logger, and the refusal goes to the audit logger.
		{name: "namespace refusal", principal: namespaced, suspended: true, call: requireActive, wantAudit: allow, wantRegular: allow},
		// An enforce failure logs at error level, as a denial does. namespaceAwareMatcher
		// refuses a namespaced principal before regexMatch runs, so these rows use an
		// operator on a namespace-disabled cluster.
		{name: "enforce failure", nsDisabled: true, principal: operator, brokenVerb: true, call: authorize, wantAudit: deny},
		{name: "enforce failure in filter", nsDisabled: true, principal: operator, brokenVerb: true, call: filter, wantAudit: deny},
	}

	levels := func(h *test.Hook) []logrus.Level {
		var out []logrus.Level
		for _, e := range h.AllEntries() {
			out = append(out, e.Level)
		}
		return out
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, class := cmd.NamespaceStateActive, "alpha:Movies"
			if tt.suspended {
				state = cmd.NamespaceStateSuspended
			}
			if tt.nsDisabled {
				class = "Movies"
			}
			regular, regularHook := test.NewNullLogger()
			audit, auditHook := test.NewNullLogger()
			m, err := New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true}, config.Authentication{},
				!tt.nsDisabled, fakeNamespaceLister{"alpha": state}, regular, audit)
			require.NoError(t, err)
			resources := authorization.CollectionsData(class)
			switch {
			case tt.brokenVerb:
				grantBrokenAliasVerb(t, m, tt.principal.Username)
				resources = authorization.Aliases(class, "Foo")
			case !tt.denied:
				grantDataRead(t, m, tt.principal.Username)
			}
			regularHook.Reset()
			auditHook.Reset()

			err = tt.call(m, tt.principal, class, resources)
			require.Equal(t, tt.denied || tt.suspended || tt.brokenVerb, err != nil, "err: %v", err)
			if tt.brokenVerb {
				require.ErrorContains(t, err, "rbac: enforce policy")
			}
			require.Equal(t, tt.wantAudit, levels(auditHook), "audit logger")
			require.Equal(t, tt.wantRegular, levels(regularHook), "regular logger")
		})
	}
}

// TestAuditOmitsSourceIPWhenDisabled pins that IpInAuditDisabled drops
// source_ip from the audit line, and a client identifier adds client_identifier.
func TestAuditOmitsSourceIPWhenDisabled(t *testing.T) {
	ctx := context.WithValue(context.Background(), "sourceIp", "10.0.0.1")
	ctx = context.WithValue(ctx, "clientIdentifier", "weaviate-client-python/4.10.0")
	logger, hook := test.NewNullLogger()
	m, err := New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true, IpInAuditDisabled: true},
		config.Authentication{}, false, nil, logger, logger)
	require.NoError(t, err)

	alice := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
	require.Error(t, m.Authorize(ctx, alice, authorization.READ, authorization.CollectionsData("Movies")...))
	entry := hook.LastEntry()
	require.NotNil(t, entry)
	assert.NotContains(t, entry.Data, "source_ip")
	assert.Equal(t, "weaviate-client-python/4.10.0", entry.Data["client_identifier"])
}

// TestAuthorizeEnforceErrorOmitsStack checks that a matcher panic on a stored
// pattern keeps casbin's goroutine stack in the log and out of the error.
func TestAuthorizeEnforceErrorOmitsStack(t *testing.T) {
	logger, hook := test.NewNullLogger()
	m, err := setupTestManager(t, logger)
	require.NoError(t, err)
	grantBrokenAliasVerb(t, m, "alice")
	principal := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
	resource := "aliases/collections/Movies/aliases/Foo"

	check := func(t *testing.T, err error) {
		t.Helper()
		require.ErrorContains(t, err, "error parsing regexp")
		assert.NotContains(t, err.Error(), "goroutine")
		assert.NotContains(t, err.Error(), "\n")
		entry := hook.LastEntry()
		require.NotNil(t, entry)
		assert.Contains(t, entry.Message, "goroutine", "the log must keep the stack")
	}
	t.Run("authorize", func(t *testing.T) {
		check(t, m.Authorize(context.Background(), principal, authorization.READ, resource))
	})
	t.Run("filter", func(t *testing.T) {
		_, err := m.FilterAuthorizedResources(context.Background(), principal, authorization.READ, resource)
		check(t, err)
	})
}

// grantBrokenAliasVerb gives the user a role on every alias whose verb "(" does
// not compile, so casbin's regexMatch panics and Enforce fails. The authz API
// never stores such a verb.
func grantBrokenAliasVerb(t *testing.T, m *Manager, username string) {
	t.Helper()

	_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName("bad"), "aliases/collections/.*/aliases/.*", "(", authorization.AliasesDomain)
	require.NoError(t, err)
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(username, authentication.AuthTypeDb), []string{"bad"}))
}

func setupTestManager(t *testing.T, logger *logrus.Logger) (*Manager, error) {
	tmpDir, err := os.MkdirTemp("", "rbac-test-*")
	if err != nil {
		return nil, err
	}

	t.Cleanup(func() {
		os.RemoveAll(tmpDir)
	})

	rbacDir := filepath.Join(tmpDir, "rbac")
	if err := os.MkdirAll(rbacDir, 0o755); err != nil {
		return nil, err
	}

	policyPath := filepath.Join(rbacDir, "policy.csv")

	conf := rbacconf.Config{
		Enabled: true,
	}

	return New(policyPath, conf, config.Authentication{OIDC: config.OIDC{Enabled: true}, APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"test-user"}}}, false, nil, logger, logger)
}

// setupTestManagerWithStaticUsers is setupTestManager with a caller-chosen
// AUTHENTICATION_APIKEY_USERS list, for the paths that read it.
func setupTestManagerWithStaticUsers(t *testing.T, logger *logrus.Logger, users ...string) (*Manager, error) {
	return setupTestManagerWithAPIKey(t, logger, config.StaticAPIKey{Enabled: true, Users: users})
}

// setupTestManagerWithAPIKey is setupTestManager with a caller-chosen static API
// key configuration, so a test can also populate the user list while API keys
// are turned off, which a configuration file is free to do.
func setupTestManagerWithAPIKey(t *testing.T, logger *logrus.Logger, apiKey config.StaticAPIKey) (*Manager, error) {
	rbacDir := filepath.Join(t.TempDir(), "rbac")
	if err := os.MkdirAll(rbacDir, 0o755); err != nil {
		return nil, err
	}

	return New(filepath.Join(rbacDir, "policy.csv"), rbacconf.Config{Enabled: true},
		config.Authentication{OIDC: config.OIDC{Enabled: true}, APIKey: apiKey},
		false, nil, logger, logger)
}

// fakeNamespaceLister reports a fixed namespace set and each namespace's state,
// standing in for the cluster's namespace controller.
type fakeNamespaceLister map[string]cmd.NamespaceState

// activeNamespaces builds a lister holding each named namespace in the active state.
func activeNamespaces(names ...string) fakeNamespaceLister {
	out := make(fakeNamespaceLister, len(names))
	for _, name := range names {
		out[name] = cmd.NamespaceStateActive
	}
	return out
}

func (f fakeNamespaceLister) List() []cmd.Namespace {
	out := make([]cmd.Namespace, 0, len(f))
	for name, state := range f {
		out = append(out, cmd.Namespace{Name: name, State: state})
	}
	return out
}

func (f fakeNamespaceLister) GetNamespace(name string) (cmd.Namespace, bool) {
	state, ok := f[name]
	if !ok {
		return cmd.Namespace{}, false
	}
	return cmd.Namespace{Name: name, State: state}, true
}

// setupNSEnabledTestManager is setupTestManager with namespacesEnabled=true:
// admin/viewer get the narrowed shape, root/read-only stay wildcard. The caller's
// namespaces are the ones a snapshot may record, all of them active.
func setupNSEnabledTestManager(t *testing.T, logger *logrus.Logger, namespaces ...string) (*Manager, error) {
	return setupNSEnabledTestManagerWithLister(t, logger, activeNamespaces(namespaces...))
}

// setupNSEnabledTestManagerWithLister is setupNSEnabledTestManager for a caller
// that needs namespaces in a state other than active, or none at all.
func setupNSEnabledTestManagerWithLister(t *testing.T, logger *logrus.Logger, lister NamespaceLister) (*Manager, error) {
	tmpDir, err := os.MkdirTemp("", "rbac-test-ns-*")
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { os.RemoveAll(tmpDir) })

	rbacDir := filepath.Join(tmpDir, "rbac")
	if err := os.MkdirAll(rbacDir, 0o755); err != nil {
		return nil, err
	}
	policyPath := filepath.Join(rbacDir, "policy.csv")

	return New(policyPath, rbacconf.Config{Enabled: true},
		config.Authentication{OIDC: config.OIDC{Enabled: true}, APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"test-user"}}},
		true, lister, logger, logger)
}

// TestNarrowedViewerVsReadOnly_ClusterReadDenied asserts enforcement of
// the narrowed viewer on namespace enabled clusters: a viewer-assigned principal
// is denied on cluster-only read endpoints, while a read-only principal
// is allowed.
func TestNarrowedViewerVsReadOnly_ClusterReadDenied(t *testing.T) {
	logger, _ := test.NewNullLogger()
	m, err := setupNSEnabledTestManager(t, logger)
	require.NoError(t, err)

	// viewerUser inherits the narrowed viewer; readOnlyUser inherits
	// read-only (grouping added directly to bypass the env-var bootstrap).
	const (
		viewerSubject   = "viewer-user"
		readOnlySubject = "read-only-user"
	)
	viewerKey := conv.UserNameWithTypeFromId(viewerSubject, authentication.AuthTypeDb)
	readOnlyKey := conv.UserNameWithTypeFromId(readOnlySubject, authentication.AuthTypeDb)

	_, err = m.casbin.AddRoleForUser(viewerKey, conv.PrefixRoleName(authorization.Viewer))
	require.NoError(t, err)
	_, err = m.casbin.AddRoleForUser(readOnlyKey, conv.PrefixRoleName(authorization.ReadOnly))
	require.NoError(t, err)

	viewer := &models.Principal{Username: viewerSubject, UserType: models.UserTypeInputDb, IsGlobalOperator: true}
	readOnly := &models.Principal{Username: readOnlySubject, UserType: models.UserTypeInputDb, IsGlobalOperator: true}

	// Cluster-only read surfaces — none of these are in the narrowed viewer
	// allowlist (collections/data/tenants/aliases). read-only keeps wildcard
	// READ via its operator policy.
	cases := []struct {
		name     string
		resource string
	}{
		{"GET /nodes (minimal)", authorization.Nodes("minimal")[0]},
		{"GET /nodes/<class> (verbose)", authorization.Nodes("verbose", "Movies")[0]},
		{"backups list (per-class)", authorization.Backups("Movies")[0]},
		{"cluster status", authorization.Cluster()},
	}

	for _, tc := range cases {
		t.Run(tc.name+" — viewer denied", func(t *testing.T) {
			err := m.Authorize(context.Background(), viewer, authorization.READ, tc.resource)
			require.Error(t, err, "narrowed viewer must not have READ on %s", tc.resource)
			assert.ErrorAs(t, err, new(authzErrors.Forbidden))
		})
		t.Run(tc.name+" — read-only allowed", func(t *testing.T) {
			err := m.Authorize(context.Background(), readOnly, authorization.READ, tc.resource)
			assert.NoError(t, err, "env-var-only read-only must keep cluster-wide READ on %s", tc.resource)
		})
	}
}

// Minimal nodes output is a subset of verbose output, so any verbose grant also
// satisfies a minimal request. This does not help a namespaced caller, who is
// denied every nodes request.
func TestAuthorize_NodesVerboseImpliesMinimal(t *testing.T) {
	global := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb, IsGlobalOperator: true}
	namespaced := &models.Principal{Username: "customer1:alice", Namespace: "customer1", UserType: models.UserTypeInputDb}

	nodesGrant := func(verbosity, collection string) *models.PermissionNodes {
		return &models.PermissionNodes{Verbosity: &verbosity, Collection: &collection}
	}

	tests := []struct {
		name      string
		nsEnabled bool
		principal *models.Principal
		grant     *models.PermissionNodes
		request   []string
		wantErr   bool
	}{
		{
			name:      "verbose on all collections grants minimal",
			principal: global,
			grant:     nodesGrant("verbose", "*"),
			request:   authorization.Nodes("minimal"),
		},
		{
			name:      "verbose on one collection grants minimal",
			principal: global,
			grant:     nodesGrant("verbose", "Articles"),
			request:   authorization.Nodes("minimal"),
		},
		{
			name:      "verbose grants minimal on a namespace-enabled cluster",
			nsEnabled: true,
			principal: global,
			grant:     nodesGrant("verbose", "Articles"),
			request:   authorization.Nodes("minimal"),
		},
		{
			name:      "verbose does not grant minimal to a namespaced caller",
			nsEnabled: true,
			principal: namespaced,
			grant:     nodesGrant("verbose", "*"),
			request:   authorization.Nodes("minimal"),
			wantErr:   true,
		},
		{
			name:      "minimal does not grant verbose on one collection",
			principal: global,
			grant:     nodesGrant("minimal", ""),
			request:   authorization.Nodes("verbose", "Articles"),
			wantErr:   true,
		},
		{
			name:      "minimal does not grant verbose on all collections",
			principal: global,
			grant:     nodesGrant("minimal", ""),
			request:   authorization.Nodes("verbose"),
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			var m *Manager
			var err error
			if tt.nsEnabled {
				m, err = setupNSEnabledTestManager(t, logger, "customer1")
			} else {
				m, err = setupTestManager(t, logger)
			}
			require.NoError(t, err)

			policies, err := conv.PermissionToPolicies(&models.Permission{
				Action: authorization.String(authorization.ReadNodes),
				Nodes:  tt.grant,
			})
			require.NoError(t, err)
			role := conv.PrefixRoleName("nodes-role")
			for _, p := range policies {
				_, err := m.casbin.AddNamedPolicy("p", role, p.Resource, p.Verb, p.Domain)
				require.NoError(t, err)
			}
			_, err = m.casbin.AddRoleForUser(conv.UserNameWithTypeFromId(tt.principal.Username, authentication.AuthTypeDb), role)
			require.NoError(t, err)

			err = m.Authorize(context.Background(), tt.principal, authorization.READ, tt.request...)
			if tt.wantErr {
				require.Error(t, err)
				assert.ErrorAs(t, err, new(authzErrors.Forbidden))
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestBackupsWildcardProbeRequiresBlanketGrant pins what backup listing relies
// on. Only a grant covering every collection answers a request for the backups
// wildcard, because KeyMatch5 expands wildcards in the policy and never in the
// request. If that changed, one collection's grant would list every backup.
func TestBackupsWildcardProbeRequiresBlanketGrant(t *testing.T) {
	logger, _ := test.NewNullLogger()
	m, err := setupTestManager(t, logger)
	require.NoError(t, err)

	tests := []struct {
		name string
		// Exactly one of resource and builtInRole grants the subject its access.
		resource    string
		builtInRole string
		// alsoReads is a resource the grant covers, so a subject denied the
		// wildcard is denied for that reason and not for holding nothing.
		alsoReads    string
		wantWildcard bool
	}{
		{
			name:         "a single collection does not answer the wildcard",
			resource:     authorization.Backups("ABC")[0],
			alsoReads:    authorization.Backups("ABC")[0],
			wantWildcard: false,
		},
		{
			name:         "a collection prefix does not answer the wildcard",
			resource:     "backups/collections/Movies.*",
			alsoReads:    authorization.Backups("MoviesEU")[0],
			wantWildcard: false,
		},
		{
			name:         "blanket backup READ answers the wildcard",
			resource:     authorization.Backups()[0],
			alsoReads:    authorization.Backups("ABC")[0],
			wantWildcard: true,
		},
		{
			name:         "built-in root answers the wildcard",
			builtInRole:  authorization.Root,
			alsoReads:    authorization.Backups("ABC")[0],
			wantWildcard: true,
		},
		{
			name:         "built-in viewer answers the wildcard",
			builtInRole:  authorization.Viewer,
			alsoReads:    authorization.Backups("ABC")[0],
			wantWildcard: true,
		},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subject := fmt.Sprintf("probe-user-%d", i)
			role := tt.builtInRole
			if role == "" {
				role = fmt.Sprintf("probe-role-%d", i)
				_, err := m.casbin.AddNamedPolicy("p", conv.PrefixRoleName(role),
					tt.resource, authorization.READ, authorization.BackupsDomain)
				require.NoError(t, err)
			}
			_, err := m.casbin.AddRoleForUser(
				conv.UserNameWithTypeFromId(subject, authentication.AuthTypeDb),
				conv.PrefixRoleName(role))
			require.NoError(t, err)
			m.casbin.InvalidateCache()

			principal := &models.Principal{Username: subject, UserType: models.UserTypeInputDb}
			ctx := context.Background()

			require.NoError(t, m.AuthorizeSilent(ctx, principal, authorization.READ, tt.alsoReads),
				"the grant must cover %s, otherwise the wildcard result below proves nothing", tt.alsoReads)

			err = m.AuthorizeSilent(ctx, principal, authorization.READ, authorization.Backups()...)
			if tt.wantWildcard {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.ErrorAs(t, err, new(authzErrors.Forbidden))
		})
	}
}

// TestAuthorize_DenialKeepsGroupGrants pins that a denied check leaves the
// principal's groups intact, so a later check still finds the group's role.
func TestAuthorize_DenialKeepsGroupGrants(t *testing.T) {
	tests := []struct {
		name   string
		groups []string
	}{
		{name: "one group", groups: []string{"g1"}},
		{name: "two groups", groups: []string{"g1", "g2"}},
		{name: "three groups", groups: []string{"g2", "g1", "g3"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)

			role := conv.PrefixRoleName("group-role")
			_, err = m.casbin.AddNamedPolicy("p", role, authorization.CollectionsMetadata("Mine")[0], authorization.READ, authorization.SchemaDomain)
			require.NoError(t, err)
			_, err = m.casbin.AddRoleForUser(conv.PrefixGroupName("g1"), role)
			require.NoError(t, err)

			principal := &models.Principal{Username: "alice", Groups: slices.Clone(tt.groups), UserType: models.UserTypeInputOidc}
			granted := authorization.CollectionsMetadata("Mine")
			notGranted := authorization.CollectionsMetadata("Other")

			require.NoError(t, m.Authorize(context.Background(), principal, authorization.READ, granted...))
			for range 2 {
				err = m.Authorize(context.Background(), principal, authorization.READ, notGranted...)
				require.ErrorAs(t, err, new(authzErrors.Forbidden))
			}
			require.NoError(t, m.Authorize(context.Background(), principal, authorization.READ, granted...))

			allowed, err := m.FilterAuthorizedResources(context.Background(), principal, authorization.READ, append(notGranted, granted...)...)
			require.NoError(t, err)
			assert.Equal(t, granted, allowed)
			assert.Equal(t, tt.groups, principal.Groups)
		})
	}
}

// TestGroupRolesMatchExactClaim checks that a token's group holds only the roles
// of the group with that exact name, configured or assigned, and that IsRootUser
// agrees with casbin.
func TestGroupRolesMatchExactClaim(t *testing.T) {
	tests := []struct {
		name          string
		rootGroup     string
		assignedGroup string
		claim         string
		wantRole      string
	}{
		{name: "root group, prefixed claim", rootGroup: "admins", claim: "group:admins"},
		{name: "root group configured with the prefix", rootGroup: "group:admins", claim: "group:admins", wantRole: authorization.Root},
		{name: "root group configured with the prefix, bare claim", rootGroup: "group:admins", claim: "admins"},
		{name: "assigned group", assignedGroup: "admins", claim: "admins", wantRole: authorization.Admin},
		{name: "assigned group, prefixed claim", assignedGroup: "admins", claim: "group:admins"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			conf := rbacconf.Config{Enabled: true, RootGroups: []string{tt.rootGroup}}
			conf.DropBlankEntries()
			m, err := New(filepath.Join(t.TempDir(), "policy.csv"), conf, config.Authentication{OIDC: config.OIDC{Enabled: true}}, false, nil, logger, logger)
			require.NoError(t, err)
			if tt.assignedGroup != "" {
				require.NoError(t, m.AddRolesForUser(conv.PrefixGroupName(tt.assignedGroup), []string{authorization.Admin}))
			}

			principal := &models.Principal{Username: "alice", Groups: []string{tt.claim}, UserType: models.UserTypeInputOidc}
			allowed, err := m.checkPermissions(principal, authorization.CollectionsMetadata("Movies")[0], authorization.DELETE)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRole != "", allowed)

			roles, err := m.GetRolesForUserOrGroup(tt.claim, authentication.AuthTypeOIDC, true)
			require.NoError(t, err)
			var wantRoles []string
			if tt.wantRole != "" {
				wantRoles = []string{tt.wantRole}
			}
			assert.ElementsMatch(t, wantRoles, slices.Collect(maps.Keys(roles)))

			assert.Equal(t, tt.wantRole == authorization.Root, conf.IsRootUser(principal.Username, principal.Groups))
		})
	}
}

// TestPlaceholderUserIsDenied pins that the db:wv_internal_empty row every custom
// role has grants nothing to a DB user of that name. An OIDC user of that name is
// another subject and keeps the role assigned to it.
func TestPlaceholderUserIsDenied(t *testing.T) {
	logger, _ := test.NewNullLogger()
	m, err := setupTestManager(t, logger)
	require.NoError(t, err)
	invoices := authorization.CollectionsMetadata("Invoices")
	require.NoError(t, m.CreateRolesPermissions(map[string][]authorization.Policy{
		"finance-reader": {{Resource: invoices[0], Verb: authorization.READ, Domain: authorization.SchemaDomain}},
	}))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId(conv.InternalPlaceHolder, authentication.AuthTypeOIDC), []string{"finance-reader"}))
	ctx := context.Background()

	dbUser := &models.Principal{Username: conv.InternalPlaceHolder, UserType: models.UserTypeInputDb}
	require.ErrorAs(t, m.Authorize(ctx, dbUser, authorization.READ, invoices...), new(authzErrors.Forbidden))

	oidcUser := &models.Principal{Username: conv.InternalPlaceHolder, UserType: models.UserTypeInputOidc}
	require.NoError(t, m.Authorize(ctx, oidcUser, authorization.READ, invoices...))
}

// TestTenantGrantDoesNotReachCollection checks that a tenant grant whose
// pattern also matches the collection-level "#" updates and deletes tenants,
// never the collection itself, for global and namespace-confined callers.
func TestTenantGrantDoesNotReachCollection(t *testing.T) {
	for _, tc := range []struct{ tenantPattern, tenant string }{
		{"*", "t1"}, {".+", "t1"}, {".", "a"}, {"(.*)", "t1"}, {`\x23|t1`, "t1"},
	} {
		for _, namespace := range []string{"", "customer1"} {
			t.Run(tc.tenantPattern+"/namespace="+namespace, func(t *testing.T) {
				logger, _ := test.NewNullLogger()
				m, err := New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true}, config.Authentication{}, namespace != "", nil, logger, logger)
				require.NoError(t, err)
				var perms []*models.Permission
				for _, action := range []string{authorization.UpdateTenants, authorization.DeleteTenants} {
					perms = append(perms, &models.Permission{
						Action:  authorization.String(action),
						Tenants: &models.PermissionTenants{Collection: authorization.String("Movies"), Tenant: authorization.String(tc.tenantPattern)},
					})
				}
				policies, err := conv.RolesToPolicies(&models.Role{Name: authorization.String("tenant-admin"), Permissions: perms})
				require.NoError(t, err)
				require.NoError(t, m.CreateRolesPermissions(policies))
				require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb), []string{"tenant-admin"}))
				alice := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb, Namespace: namespace}
				collection := namespacing.QualifiedName(namespace, "Movies")
				ctx := context.Background()

				for _, verb := range []string{authorization.UPDATE, authorization.DELETE} {
					require.NoError(t, m.Authorize(ctx, alice, verb, authorization.ShardsMetadata(collection, tc.tenant)...))
					require.Error(t, m.Authorize(ctx, alice, verb, authorization.CollectionsMetadata(collection)...))
				}
			})
		}
	}
}

// TestAuthorizeRefusesNUL pins that a NUL from a request never reaches the
// matcher, where it would mark the request as a granted pattern.
func TestAuthorizeRefusesNUL(t *testing.T) {
	logger, _ := test.NewNullLogger()
	m, err := setupTestManager(t, logger)
	require.NoError(t, err)
	policies, err := conv.RolesToPolicies(&models.Role{Name: authorization.String("bob-reader"), Permissions: []*models.Permission{{
		Action: authorization.String(authorization.ReadUsers), Users: &models.PermissionUsers{Users: authorization.String("bob")},
	}}})
	require.NoError(t, err)
	require.NoError(t, m.CreateRolesPermissions(policies))
	require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb), []string{"bob-reader"}))
	alice := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb}
	ctx := context.Background()

	require.NoError(t, m.Authorize(ctx, alice, authorization.READ, "users/bob"))
	forged := "users/bob" + coverSuffix
	require.Error(t, m.Authorize(ctx, alice, authorization.READ, forged))
	got, err := m.FilterAuthorizedResources(ctx, alice, authorization.READ, "users/bob", forged)
	require.NoError(t, err)
	require.Equal(t, []string{"users/bob"}, got)
}

func TestFilterAuthorizedResourcesCover(t *testing.T) {
	const wildcard, id = "backups/users/*", "backups/users/alice"
	for _, tt := range []struct {
		grant        string
		plain, cover []string
	}{
		{grant: "*", plain: []string{wildcard, id}, cover: []string{wildcard, id}},
		{grant: "[^x]*", plain: []string{wildcard, id}, cover: []string{id}},
		{grant: ".+", plain: []string{wildcard, id}, cover: []string{id}},
		{grant: "alice", plain: []string{id}, cover: []string{id}},
		{grant: "bob", plain: []string{}, cover: []string{}},
	} {
		t.Run(tt.grant, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			m, err := setupTestManager(t, logger)
			require.NoError(t, err)
			policies, err := conv.RolesToPolicies(&models.Role{Name: authorization.String("operator"), Permissions: []*models.Permission{{
				Action: authorization.String(authorization.ManageBackups), Backups: &models.PermissionBackups{User: &tt.grant},
			}}})
			require.NoError(t, err)
			require.NoError(t, m.CreateRolesPermissions(policies))
			require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("op", authentication.AuthTypeDb), []string{"operator"}))
			op := &models.Principal{Username: "op", UserType: models.UserTypeInputDb}
			ctx := context.Background()

			got, err := m.FilterAuthorizedResources(ctx, op, authorization.READ, wildcard, id)
			require.NoError(t, err)
			assert.Equal(t, tt.plain, got)

			covered := authorization.WithCover(ctx)
			got, err = m.FilterAuthorizedResources(covered, op, authorization.READ, wildcard, id)
			require.NoError(t, err)
			assert.Equal(t, tt.cover, got)
			assert.Equal(t, slices.Contains(tt.cover, wildcard), m.Authorize(covered, op, authorization.READ, wildcard) == nil, "Authorize agrees")
		})
	}
}

// TestNamespacedAdminCoversBuiltInRoles pins that a namespaced admin holds
// every permission of the built-in roles it may see and assign, mcp included.
func TestNamespacedAdminCoversBuiltInRoles(t *testing.T) {
	for _, role := range []string{authorization.Viewer, authorization.Admin} {
		t.Run(role, func(t *testing.T) {
			logger, _ := test.NewNullLogger()
			m, err := New(filepath.Join(t.TempDir(), "policy.csv"), rbacconf.Config{Enabled: true}, config.Authentication{}, true, nil, logger, logger)
			require.NoError(t, err)
			require.NoError(t, m.AddRolesForUser(conv.UserNameWithTypeFromId("alice", authentication.AuthTypeDb), []string{authorization.Admin}))
			alice := &models.Principal{Username: "alice", UserType: models.UserTypeInputDb, Namespace: "customer1"}

			policies, err := conv.RolesToPolicies(&models.Role{Name: authorization.String(role), Permissions: authorization.BuiltInPermissionsFor(true)[role]})
			require.NoError(t, err)
			require.NoError(t, rolevisibility.AuthorizePolicies(context.Background(), m, alice, "customer1", policies[role]))
		})
	}
}
