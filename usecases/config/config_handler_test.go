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

package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-openapi/swag"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"

	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/config/runtime"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigModules(t *testing.T) {
	t.Run("invalid DefaultVectorDistanceMetric", func(t *testing.T) {
		config := Config{DefaultVectorDistanceMetric: "euclidean"}
		err := config.ValidateDefaultVectorDistanceMetric()
		assert.EqualError(
			t,
			err,
			"default vector distance metric: must be one of [\"cosine\", \"dot\", \"l2-squared\", \"manhattan\",\"hamming\"]",
		)
	})

	t.Run("valid DefaultVectorDistanceMetric", func(t *testing.T) {
		config := Config{DefaultVectorDistanceMetric: "l2-squared"}
		assert.NoError(t, config.ValidateDefaultVectorDistanceMetric())
	})

	t.Run("without DefaultVectorDistanceMetric", func(t *testing.T) {
		config := Config{}
		assert.NoError(t, config.ValidateDefaultVectorDistanceMetric())
	})

	t.Run("parse config.yaml file", func(t *testing.T) {
		configFileName := "config.yaml"
		configYaml := `authentication:
  apikey:
    enabled: true
    allowed_keys:
      - api-key-1
    users:
      - readonly@weaviate.io`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		f, err := os.Create(filepath)
		require.Nil(t, err)
		defer f.Close()
		_, err2 := f.WriteString(configYaml)
		require.Nil(t, err2)

		file, err := os.ReadFile(filepath)
		require.Nil(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.Nil(t, err)

		assert.True(t, config.Authentication.APIKey.Enabled)
		assert.ElementsMatch(t, []string{"api-key-1"}, config.Authentication.APIKey.AllowedKeys)
		assert.ElementsMatch(t, []string{"readonly@weaviate.io"}, config.Authentication.APIKey.Users)
	})
}

func TestConfigParsing(t *testing.T) {
	t.Run("parse config.yaml with oidc config - yaml", func(t *testing.T) {
		configFileName := "config.yaml"
		configYaml := `authentication:
  oidc:
    enabled: true
    issuer: http://localhost:9090/auth/realms/weaviate
    username_claim: preferred_username
    groups_claim: groups
    client_id: demo
    skip_client_id_check: false
    scopes: ['email', 'openid']
    certificate: "valid-certificate"
`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		f, err := os.Create(filepath)
		require.Nil(t, err)
		defer f.Close()
		_, err2 := f.WriteString(configYaml)
		require.Nil(t, err2)

		file, err := os.ReadFile(filepath)
		require.Nil(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.Nil(t, err)

		assert.True(t, config.Authentication.OIDC.Enabled)
		assert.Equal(t, "http://localhost:9090/auth/realms/weaviate", config.Authentication.OIDC.Issuer.Get())
		assert.Equal(t, "preferred_username", config.Authentication.OIDC.UsernameClaim.Get())
		assert.Equal(t, "groups", config.Authentication.OIDC.GroupsClaim.Get())
		assert.Equal(t, "demo", config.Authentication.OIDC.ClientID.Get())
		assert.False(t, config.Authentication.OIDC.SkipClientIDCheck.Get())
		assert.ElementsMatch(t, []string{"email", "openid"}, config.Authentication.OIDC.Scopes.Get())
		assert.Equal(t, "valid-certificate", config.Authentication.OIDC.Certificate.Get())
	})

	t.Run("parse config.yaml with oidc config - json", func(t *testing.T) {
		configFileName := "config.json"
		configYaml := `{
  "authentication": {
    "oidc": {
      "enabled": true,
      "issuer": "http://localhost:9090/auth/realms/weaviate",
      "username_claim": "preferred_username",
      "groups_claim": "groups",
      "client_id": "demo",
      "skip_client_id_check": false,
      "scopes": ["email", "openid"],
      "certificate": "valid-certificate"
    }
  }
}
`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		f, err := os.Create(filepath)
		require.Nil(t, err)
		defer f.Close()
		_, err2 := f.WriteString(configYaml)
		require.Nil(t, err2)

		file, err := os.ReadFile(filepath)
		require.Nil(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.Nil(t, err)

		assert.True(t, config.Authentication.OIDC.Enabled)
		assert.Equal(t, "http://localhost:9090/auth/realms/weaviate", config.Authentication.OIDC.Issuer.Get())
		assert.Equal(t, "preferred_username", config.Authentication.OIDC.UsernameClaim.Get())
		assert.Equal(t, "groups", config.Authentication.OIDC.GroupsClaim.Get())
		assert.Equal(t, "demo", config.Authentication.OIDC.ClientID.Get())
		assert.False(t, config.Authentication.OIDC.SkipClientIDCheck.Get())
		assert.ElementsMatch(t, []string{"email", "openid"}, config.Authentication.OIDC.Scopes.Get())
		assert.Equal(t, "valid-certificate", config.Authentication.OIDC.Certificate.Get())
	})

	t.Run("parse config.yaml file with admin_list and read_only_users", func(t *testing.T) {
		configFileName := "config.yaml"
		configYaml := `authorization:
  admin_list:
    enabled: true
    users:
      - userA
    read_only_users:
      - userA@read.only
      - userB@read.only`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		f, err := os.Create(filepath)
		require.Nil(t, err)
		defer f.Close()
		_, err2 := f.WriteString(configYaml)
		require.Nil(t, err2)

		file, err := os.ReadFile(filepath)
		require.Nil(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.Nil(t, err)

		assert.True(t, config.Authorization.AdminList.Enabled)
		assert.ElementsMatch(t, []string{"userA"}, config.Authorization.AdminList.Users)
		assert.ElementsMatch(t, []string{"userA@read.only", "userB@read.only"}, config.Authorization.AdminList.ReadOnlyUsers)
	})

	t.Run("parse config.yaml file multiple keys and users", func(t *testing.T) {
		configFileName := "config.yaml"
		configYaml := `authentication:
  apikey:
    enabled: true
    allowed_keys:
      - api-key-1
      - api-key-2
      - api-key-3
    users:
      - user1@weaviate.io
      - user2@weaviate.io`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		f, err := os.Create(filepath)
		require.Nil(t, err)
		defer f.Close()
		_, err2 := f.WriteString(configYaml)
		require.Nil(t, err2)

		file, err := os.ReadFile(filepath)
		require.Nil(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.Nil(t, err)

		assert.True(t, config.Authentication.APIKey.Enabled)
		assert.ElementsMatch(t, []string{"api-key-1", "api-key-2", "api-key-3"}, config.Authentication.APIKey.AllowedKeys)
		assert.ElementsMatch(t, []string{"user1@weaviate.io", "user2@weaviate.io"}, config.Authentication.APIKey.Users)
	})

	t.Run("parse backup_gcs config and survive the env pass - yaml", func(t *testing.T) {
		for _, key := range []string{"GCS_MODULE_TRANSPORT", "GCS_MODULE_GRPC_CONN_POOL"} {
			t.Setenv(key, "")
		}

		configFileName := "config.yaml"
		configYaml := `backup_gcs:
  use_grpc: true
  grpc_conn_pool: 32
`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		require.NoError(t, os.WriteFile(filepath, []byte(configYaml), 0o600))

		file, err := os.ReadFile(filepath)
		require.NoError(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.NoError(t, err)
		require.Equal(t, BackupGCS{UseGRPC: new(true), GRPCConnPool: 32}, config.BackupGCS)

		// LoadConfig reads the file before the environment, so an unset variable
		// has to leave the parsed value alone.
		require.NoError(t, FromEnv(&config))
		assert.Equal(t, BackupGCS{UseGRPC: new(true), GRPCConnPool: 32}, config.BackupGCS)
	})

	t.Run("parse backup_gcs http config and survive the env pass - yaml", func(t *testing.T) {
		for _, key := range []string{"GCS_MODULE_TRANSPORT", "GCS_MODULE_GRPC_CONN_POOL"} {
			t.Setenv(key, "")
		}

		configFileName := "config.yaml"
		configYaml := `backup_gcs:
  use_grpc: false
`

		filepath := fmt.Sprintf("%s/%s", t.TempDir(), configFileName)
		require.NoError(t, os.WriteFile(filepath, []byte(configYaml), 0o600))

		file, err := os.ReadFile(filepath)
		require.NoError(t, err)
		weaviateConfig := &WeaviateConfig{}
		config, err := weaviateConfig.parseConfigFile(file, configFileName)
		require.NoError(t, err)

		// gRPC is the default, so an explicit false has to be distinguishable
		// from an absent key or this config file silently changes transport.
		require.NoError(t, FromEnv(&config))
		require.NotNil(t, config.BackupGCS.UseGRPC)
		assert.False(t, config.BackupGCS.UseGRPCOrDefault())
	})

	t.Run("a config file cannot grant the license", func(t *testing.T) {
		t.Setenv("LICENSE_KEY", "")
		t.Setenv("LICENSE_KEY_FILE", "")

		filepath := fmt.Sprintf("%s/config.yaml", t.TempDir())
		require.NoError(t, os.WriteFile(filepath, []byte("weaviate_license: true\n"), 0o600))

		weaviateConfig := &WeaviateConfig{}
		flags := &swag.CommandLineOptionsGroup{Options: &Flags{ConfigFile: filepath}}
		logger, _ := logrustest.NewNullLogger()
		require.NoError(t, weaviateConfig.LoadConfig(flags, logger))

		assert.False(t, weaviateConfig.Config.WeaviateLicense)
	})
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name     string
		config   *Config
		expected bool
	}{
		{
			name: "invalid combination of rbac and anon access",
			config: &Config{
				Authentication: Authentication{AnonymousAccess: AnonymousAccess{Enabled: true}},
				Authorization:  Authorization{Rbac: rbacconf.Config{Enabled: true}},
			},
			expected: true,
		},
		{
			name: "valid combination of anon access and no authorization",
			config: &Config{
				Authentication: Authentication{AnonymousAccess: AnonymousAccess{Enabled: true}},
			},
			expected: true,
		},
		{
			name:     "backup gcs connection pool out of range",
			config:   &Config{BackupGCS: BackupGCS{GRPCConnPool: 100}},
			expected: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.config.Validate()
			if test.expected {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestBackupGCSValidate(t *testing.T) {
	tests := []struct {
		name     string
		connPool int
		wantErr  string
	}{
		{name: "unset takes the default", connPool: 0},
		{name: "at the cap", connPool: MaxBackupGCSGRPCConnPool},
		{
			name:     "past the cap",
			connPool: MaxBackupGCSGRPCConnPool + 1,
			wantErr:  "backup_gcs.grpc_conn_pool must be an integer between 1 and 64. Got: 65",
		},
		{
			name:     "negative",
			connPool: -1,
			wantErr:  "backup_gcs.grpc_conn_pool must be an integer between 1 and 64. Got: -1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := BackupGCS{GRPCConnPool: tt.connPool}.Validate()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestConfigValidation_OIDCNamespaceClaims covers the cross-field invariant
// for AUTHENTICATION_OIDC_NAMESPACE_CLAIM /
// AUTHENTICATION_OIDC_GLOBAL_PRINCIPAL_CLAIM: required when NS+OIDC are
// both on, forbidden when NS=off, and unconstrained when OIDC is off.
func TestConfigValidation_OIDCNamespaceClaims(t *testing.T) {
	type wantErr struct {
		want   bool
		substr string
	}

	tests := []struct {
		name              string
		namespacesEnabled bool
		oidcEnabled       bool
		nsClaim           string
		globalClaim       string
		want              wantErr
	}{
		{
			name:              "NS+OIDC on, both claims set — pass",
			namespacesEnabled: true,
			oidcEnabled:       true,
			nsClaim:           "weaviate_namespace",
			globalClaim:       "weaviate_global_principal",
			want:              wantErr{},
		},
		{
			name:              "NS+OIDC on, namespace claim missing — fail",
			namespacesEnabled: true,
			oidcEnabled:       true,
			nsClaim:           "",
			globalClaim:       "weaviate_global_principal",
			want:              wantErr{want: true, substr: "are required when NAMESPACES_ENABLED=true"},
		},
		{
			name:              "NS+OIDC on, global claim missing — fail",
			namespacesEnabled: true,
			oidcEnabled:       true,
			nsClaim:           "weaviate_namespace",
			globalClaim:       "",
			want:              wantErr{want: true, substr: "are required when NAMESPACES_ENABLED=true"},
		},
		{
			name:              "NS off, namespace claim set — fail",
			namespacesEnabled: false,
			oidcEnabled:       true,
			nsClaim:           "weaviate_namespace",
			globalClaim:       "",
			want:              wantErr{want: true, substr: "must not be set when NAMESPACES_ENABLED=false"},
		},
		{
			name:              "NS off, global claim set — fail",
			namespacesEnabled: false,
			oidcEnabled:       true,
			nsClaim:           "",
			globalClaim:       "weaviate_global_principal",
			want:              wantErr{want: true, substr: "must not be set when NAMESPACES_ENABLED=false"},
		},
		{
			name:              "NS off, both claims unset — pass",
			namespacesEnabled: false,
			oidcEnabled:       true,
			nsClaim:           "",
			globalClaim:       "",
			want:              wantErr{},
		},
		{
			name:              "NS on, OIDC off — pass even if claims missing",
			namespacesEnabled: true,
			oidcEnabled:       false,
			nsClaim:           "",
			globalClaim:       "",
			want:              wantErr{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := &Config{
				Authentication: Authentication{
					APIKey: StaticAPIKey{Enabled: true, Users: []string{"u"}, AllowedKeys: []string{"k"}},
					OIDC: OIDC{
						Enabled:              tc.oidcEnabled,
						NamespaceClaim:       runtime.NewDynamicValue(tc.nsClaim),
						GlobalPrincipalClaim: runtime.NewDynamicValue(tc.globalClaim),
					},
				},
				// RBAC is required whenever NS is on; enable in lockstep.
				Authorization:  Authorization{Rbac: rbacconf.Config{Enabled: tc.namespacesEnabled}},
				DisableGraphQL: runtime.NewDynamicValue(true),
				Namespaces:     Namespaces{Enabled: tc.namespacesEnabled},
			}
			err := c.Validate()
			if tc.want.want {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.want.substr)
			} else if err != nil {
				assert.NotContains(t, err.Error(), "AUTHENTICATION_OIDC_NAMESPACE_CLAIM")
				assert.NotContains(t, err.Error(), "AUTHENTICATION_OIDC_GLOBAL_PRINCIPAL_CLAIM")
			}
		})
	}
}

// TestConfigValidation_Namespaces pins the DISABLE_GRAPHQL, RBAC and static
// API-key user-name checks NAMESPACES_ENABLED=true adds to Validate by their
// error substrings. Each row breaks at most one requirement.
func TestConfigValidation_Namespaces(t *testing.T) {
	const (
		graphQLErr     = "NAMESPACES_ENABLED=true requires DISABLE_GRAPHQL=true"
		rbacErr        = "NAMESPACES_ENABLED=true requires RBAC to be enabled"
		staticUserErr  = "NAMESPACES_ENABLED=true requires static API-key user names without ':'"
		unqualifiedErr = "which NAMESPACES_ENABLED=true never matches"
		qualifiedErr   = "which only NAMESPACES_ENABLED=true can match"
	)
	tests := []struct {
		name              string
		namespacesEnabled bool
		disableGraphQL    bool
		rbacEnabled       bool
		// apiKeyUsers defaults to the single user "u".
		apiKeyUsers    []string
		apiKeyDisabled bool
		persistence    Persistence
		reindex        map[string][]string
		// wantErrSubstr is empty when no namespace cross-field error is expected.
		wantErrSubstr string
	}{
		{
			name:              "namespaces disabled — no namespace error",
			namespacesEnabled: false,
			disableGraphQL:    true,
			rbacEnabled:       false,
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces enabled without RBAC — requires RBAC error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       false,
			wantErrSubstr:     rbacErr,
		},
		{
			name:              "namespaces enabled without DISABLE_GRAPHQL — requires DISABLE_GRAPHQL error",
			namespacesEnabled: true,
			disableGraphQL:    false,
			rbacEnabled:       true,
			wantErrSubstr:     graphQLErr,
		},
		{
			name:              "namespaces enabled with DISABLE_GRAPHQL and RBAC — no namespace error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces enabled with a static API-key user containing ':' — names the user",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			apiKeyUsers:       []string{"ops", "acme:ops"},
			wantErrSubstr:     staticUserErr + `, got "acme:ops"; revoke its roles before renaming it`,
		},
		{
			name:              "namespaces disabled with a static API-key user containing ':' — no namespace error",
			namespacesEnabled: false,
			disableGraphQL:    true,
			rbacEnabled:       true,
			apiKeyUsers:       []string{"acme:ops"},
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces enabled with API keys disabled and a listed user containing ':' — no namespace error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			apiKeyUsers:       []string{"acme:ops"},
			apiKeyDisabled:    true,
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces enabled with an unqualified collection for rangeable in memory — names both sources",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexRangeableInMemoryProps: map[string][]string{"Movies": {"price"}}},
			wantErrSubstr: `INDEX_RANGEABLE_IN_MEMORY (persistence.indexRangeableInMemoryProps) names "Movies", ` +
				unqualifiedErr + `: write it as "<namespace>:Movies"`,
		},
		{
			name:              "namespaces enabled with an unqualified collection for filterable mmap — names both sources",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexFilterableMMapProps: map[string][]string{"Movies": {"title"}}},
			wantErrSubstr:     `INDEX_FILTERABLE_MMAP (persistence.indexFilterableMMapProps) names "Movies"`,
		},
		{
			name:              "namespaces enabled with an unqualified collection for a key/doc column — names both sources",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexFilterableKeyDocColumn: map[string][]string{"Movies": {"title"}}},
			wantErrSubstr:     `INDEX_FILTERABLE_KEY_DOC_COLUMN (persistence.indexFilterableKeyDocColumn) names "Movies"`,
		},
		{
			name:              "namespaces enabled with a qualified collection — no namespace error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence: Persistence{
				IndexRangeableInMemoryProps: map[string][]string{"acme:Movies": {"price"}},
				IndexFilterableMMapProps:    map[string][]string{"acme:Movies": {"title"}},
				IndexFilterableKeyDocColumn: map[string][]string{"acme:Movies": {"title"}},
			},
			wantErrSubstr: "",
		},
		{
			name:              "namespaces enabled with an unqualified collection to reindex — names it",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			reindex:           map[string][]string{"Movies": {"title"}},
			wantErrSubstr:     `REINDEX_INDEXES_AT_STARTUP (reindex_indexes_at_startup) names "Movies", ` + unqualifiedErr,
		},
		{
			name:              "namespaces enabled with a qualified collection to reindex — no namespace error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			reindex:           map[string][]string{"acme:Movies": {"title"}},
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces disabled with a qualified collection — names it",
			namespacesEnabled: false,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexFilterableMMapProps: map[string][]string{"acme:Movies": {"title"}}},
			wantErrSubstr:     `INDEX_FILTERABLE_MMAP (persistence.indexFilterableMMapProps) names "acme:Movies", ` + qualifiedErr,
		},
		{
			name:              "namespaces enabled with every collection named — no namespace error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence: Persistence{
				IndexRangeableInMemoryProps: map[string][]string{AllCollections: {AllProperties}},
				IndexFilterableMMapProps:    map[string][]string{AllCollections: {AllProperties}},
			},
			wantErrSubstr: "",
		},
		{
			name:              "namespaces disabled with a collection named — no namespace error",
			namespacesEnabled: false,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexFilterableMMapProps: map[string][]string{"Movies": {"title"}}},
			wantErrSubstr:     "",
		},
		{
			name:              "namespaces enabled with a malformed collection — names the class-name error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			persistence:       Persistence{IndexFilterableMMapProps: map[string][]string{"foo": {"title"}}},
			wantErrSubstr:     `INDEX_FILTERABLE_MMAP (persistence.indexFilterableMMapProps) names "foo": 'foo' is not a valid class name`,
		},
		{
			name:              "namespaces enabled with a malformed collection to reindex — names the class-name error",
			namespacesEnabled: true,
			disableGraphQL:    true,
			rbacEnabled:       true,
			reindex:           map[string][]string{"acme:foo": {"title"}},
			wantErrSubstr:     `REINDEX_INDEXES_AT_STARTUP (reindex_indexes_at_startup) names "acme:foo": 'acme:foo' is not a valid class name`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			users := tc.apiKeyUsers
			if users == nil {
				users = []string{"u"}
			}
			c := &Config{
				Authentication: Authentication{
					APIKey: StaticAPIKey{Enabled: !tc.apiKeyDisabled, Users: users, AllowedKeys: []string{"k"}},
					// DB users keep an auth method selected when a row disables API keys,
					// so Validate gets past Authentication.Validate to the namespace checks.
					DBUsers: DbUsers{Enabled: true},
				},
				Authorization:           Authorization{Rbac: rbacconf.Config{Enabled: tc.rbacEnabled}},
				DisableGraphQL:          runtime.NewDynamicValue(tc.disableGraphQL),
				Namespaces:              Namespaces{Enabled: tc.namespacesEnabled},
				Persistence:             tc.persistence,
				ReindexIndexesAtStartup: tc.reindex,
			}
			err := c.Validate()
			if tc.wantErrSubstr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErrSubstr)
			} else if err != nil {
				// Validate may still fail on an unrelated field such as Persistence,
				// so the row only asserts that no namespace check fired.
				for _, nsErr := range []string{graphQLErr, rbacErr, staticUserErr, unqualifiedErr, qualifiedErr} {
					assert.NotContains(t, err.Error(), nsErr)
				}
			}
		})
	}
}

func TestBackupGCSUseGRPCOrDefault(t *testing.T) {
	tests := []struct {
		name    string
		useGRPC *bool
		want    bool
	}{
		{name: "unset defaults to grpc", useGRPC: nil, want: true},
		{name: "explicit false selects http", useGRPC: new(false), want: false},
		{name: "explicit true selects grpc", useGRPC: new(true), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, BackupGCS{UseGRPC: tt.useGRPC}.UseGRPCOrDefault())
		})
	}
}

// The deprecated config-file bool must still keep every rangeable bucket in memory.
func TestLoadConfigIndexRangeableInMemoryBool(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		// json, when set, is the whole file, written as config.json instead
		json     string
		env      string
		expected map[string][]string
		// warning is the deprecation warning's advice, empty when none is logged
		warning string
	}{
		{
			name:     "bool alone keeps everything in memory",
			yaml:     "indexRangeableInMemory: true",
			expected: map[string][]string{AllCollections: {AllProperties}},
			warning:  "set INDEX_RANGEABLE_IN_MEMORY=true instead",
		},
		{
			name:     "bool wins over the map in the same file",
			yaml:     "indexRangeableInMemory: true\n  indexRangeableInMemoryProps: {Movies: [price]}",
			expected: map[string][]string{AllCollections: {AllProperties}},
			warning:  "replaces persistence.indexRangeableInMemoryProps",
		},
		{
			name:     "environment wins over the bool",
			yaml:     "indexRangeableInMemory: true",
			env:      "Movies:price",
			expected: map[string][]string{"Movies": {"price"}},
			warning:  "has no effect, since INDEX_RANGEABLE_IN_MEMORY is set",
		},
		{
			name: "false changes nothing",
			yaml: "indexRangeableInMemory: false",
		},
		{
			name:     "bool read from a json file",
			json:     `{"persistence": {"indexRangeableInMemory": true}}`,
			expected: map[string][]string{AllCollections: {AllProperties}},
			warning:  "set INDEX_RANGEABLE_IN_MEMORY=true instead",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(indexRangeableInMemoryEnv, tt.env)
			path, content := filepath.Join(t.TempDir(), "config.yaml"), "persistence:\n  "+tt.yaml+"\n"
			if tt.json != "" {
				path, content = filepath.Join(t.TempDir(), "config.json"), tt.json
			}
			require.NoError(t, os.WriteFile(path, []byte(content), 0o600))

			weaviateConfig := &WeaviateConfig{}
			flags := &swag.CommandLineOptionsGroup{Options: &Flags{ConfigFile: path}}
			logger, hook := logrustest.NewNullLogger()
			require.NoError(t, weaviateConfig.LoadConfig(flags, logger))

			assert.Equal(t, tt.expected, weaviateConfig.Config.Persistence.IndexRangeableInMemoryProps)
			var warnings []string
			for _, e := range hook.AllEntries() {
				if strings.Contains(e.Message, "indexRangeableInMemory is deprecated") {
					warnings = append(warnings, e.Message)
				}
			}
			if tt.warning == "" {
				assert.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], tt.warning)
		})
	}
}

// A config file is unmarshalled straight into Persistence, past every refusal
// the environment parser makes.
func TestPersistenceValidateIndexCollectionProps(t *testing.T) {
	tests := []struct {
		name   string
		props  map[string][]string
		errMsg string
	}{
		{
			name: "nothing configured",
		},
		{
			name:  "named properties",
			props: map[string][]string{"Foo": {"price"}},
		},
		{
			name:  "every property of a collection",
			props: map[string][]string{"Foo": {AllProperties}},
		},
		{
			name:  "every collection",
			props: map[string][]string{AllCollections: {AllProperties}},
		},
		{
			name:   "named properties of every collection are refused",
			props:  map[string][]string{AllCollections: {"price"}},
			errMsg: "every collection takes only",
		},
		{
			name:   "every collection with no properties is refused",
			props:  map[string][]string{AllCollections: {}},
			errMsg: "every collection takes only",
		},
		{
			name:  "a namespaced collection",
			props: map[string][]string{"acme:Foo": {"price"}},
		},
		{
			name:   "a namespace starting with an uppercase letter is refused",
			props:  map[string][]string{"Acme:Foo": {"price"}},
			errMsg: "not a valid class name",
		},
		{
			name:   "a collection with no properties is refused",
			props:  map[string][]string{"Foo": {}},
			errMsg: "with no properties",
		},
		{
			name:   "a property starting with an uppercase letter is refused",
			props:  map[string][]string{"Foo": {"price", "Weight"}},
			errMsg: `property "Weight" starts with an uppercase letter`,
		},
		{
			name:   "a property name the schema cannot hold is refused as invalid",
			props:  map[string][]string{"Foo": {"émail"}},
			errMsg: `'émail' is not a valid property name`,
		},
		{
			name:   "a key that is not a collection name is refused",
			props:  map[string][]string{"foo": {"price"}},
			errMsg: `names "foo"`,
		},
	}

	fields := []struct {
		name string
		set  func(*Persistence, map[string][]string)
	}{
		{
			name: "persistence.indexRangeableInMemoryProps",
			set:  func(p *Persistence, m map[string][]string) { p.IndexRangeableInMemoryProps = m },
		},
		{
			name: "persistence.indexFilterableMMapProps",
			set:  func(p *Persistence, m map[string][]string) { p.IndexFilterableMMapProps = m },
		},
		{
			name: "persistence.indexFilterableKeyDocColumn",
			set:  func(p *Persistence, m map[string][]string) { p.IndexFilterableKeyDocColumn = m },
		},
	}

	for _, field := range fields {
		for _, tt := range tests {
			t.Run(field.name+"/"+tt.name, func(t *testing.T) {
				p := Persistence{DataPath: "./data"}
				field.set(&p, tt.props)
				err := p.Validate()
				if tt.errMsg != "" {
					require.ErrorContains(t, err, tt.errMsg)
					require.ErrorContains(t, err, field.name)
					return
				}
				require.NoError(t, err)
			})
		}
	}
}

func TestLoadConfigTrimsRbacGroupPrefixes(t *testing.T) {
	tests := []struct {
		name         string
		rootEnv      string
		readOnlyEnv  string
		wantRoot     []string
		wantReadOnly []string
		wantWarnings int
	}{
		{
			name:         "prefixed env entries",
			rootEnv:      "group:admins,ops",
			readOnlyEnv:  "group:readers",
			wantRoot:     []string{"admins", "ops"},
			wantReadOnly: []string{"readers"},
			wantWarnings: 1,
		},
		{
			name:         "bare env entries",
			rootEnv:      "admins",
			readOnlyEnv:  "readers",
			wantRoot:     []string{"admins"},
			wantReadOnly: []string{"readers"},
		},
		{
			name:         "trailing comma leaves no blank entry",
			rootEnv:      "admins,",
			readOnlyEnv:  "readers",
			wantRoot:     []string{"admins"},
			wantReadOnly: []string{"readers"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AUTHENTICATION_DB_USERS_ENABLED", "true")
			t.Setenv("AUTHORIZATION_RBAC_ENABLED", "true")
			t.Setenv("AUTHORIZATION_RBAC_ROOT_GROUPS", tt.rootEnv)
			t.Setenv("AUTHORIZATION_RBAC_READONLY_GROUPS", tt.readOnlyEnv)

			logger, hook := logrustest.NewNullLogger()
			wc := &WeaviateConfig{}
			flags := &swag.CommandLineOptionsGroup{Options: &Flags{ConfigFile: filepath.Join(t.TempDir(), "absent.yaml")}}
			require.NoError(t, wc.LoadConfig(flags, logger))

			assert.Equal(t, tt.wantRoot, wc.Config.Authorization.Rbac.RootGroups)
			assert.Equal(t, tt.wantReadOnly, wc.Config.Authorization.Rbac.ReadOnlyGroups)

			var warnings int
			for _, e := range hook.AllEntries() {
				if e.Level == logrus.WarnLevel {
					warnings++
				}
			}
			assert.Equal(t, tt.wantWarnings, warnings)
		})
	}
}
