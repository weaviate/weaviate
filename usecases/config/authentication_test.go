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
	"cmp"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_Authentication(t *testing.T) {
	t.Run("no auth selected", func(t *testing.T) {
		auth := Authentication{}
		expected := fmt.Errorf("no authentication scheme configured, you must select at least one")

		err := auth.Validate()

		assert.Equal(t, expected, err)
	})

	t.Run("only anonymous selected", func(t *testing.T) {
		auth := Authentication{
			AnonymousAccess: AnonymousAccess{
				Enabled: true,
			},
		}

		err := auth.Validate()

		assert.Nil(t, err, "should not error")
	})

	t.Run("only oidc selected", func(t *testing.T) {
		auth := Authentication{
			OIDC: OIDC{
				Enabled: true,
			},
		}

		err := auth.Validate()

		assert.Nil(t, err, "should not error")
	})

	t.Run("oidc and anonymous enabled together", func(t *testing.T) {
		// this might seem counter-intuitive at first, but this makes a lot of
		// sense when you consider the authorization strategies: for example we
		// could allow reads for everyone, but only explicitly authenticated users
		// may write
		auth := Authentication{
			OIDC: OIDC{
				Enabled: true,
			},
			AnonymousAccess: AnonymousAccess{
				Enabled: true,
			},
		}

		err := auth.Validate()

		assert.Nil(t, err, "should not error")
	})
}

func TestDbUserAuth(t *testing.T) {
	tests := []struct {
		name          string
		staticEnabled bool
		dbEnabled     bool
		expected      bool
	}{
		{"none enabled", false, false, false},
		{"both enabled", true, true, true},
		{"only static", true, false, true},
		{"only db", false, true, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			auth := Authentication{
				APIKey: StaticAPIKey{Enabled: test.staticEnabled}, DBUsers: DbUsers{Enabled: test.dbEnabled},
			}

			require.Equal(t, auth.AnyApiKeyAvailable(), test.expected)
		})
	}
}

// TestValidateNamespaceClaimNames varies the refused claim choices per row from
// a passing set of distinct names. wantErrs are the claim names the error quotes.
func TestValidateNamespaceClaimNames(t *testing.T) {
	type row struct {
		name                                string
		namespace, global, username, groups string
		wantErrs                            []string
	}
	tests := []row{
		{name: "namespace equals global", namespace: "uid", global: "uid", wantErrs: []string{`"uid"`}},
		{name: "namespace equals username", namespace: "uid", username: "uid", wantErrs: []string{`"uid"`}},
		{name: "namespace equals groups", namespace: "uid", groups: "uid", wantErrs: []string{`"uid"`}},
		{name: "global equals username", global: "uid", username: "uid", wantErrs: []string{`"uid"`}},
		{name: "global equals groups", global: "uid", groups: "uid", wantErrs: []string{`"uid"`}},
		{name: "username equals groups", username: "uid", groups: "uid", wantErrs: []string{`"uid"`}},
		{name: "global email_verified", global: "email_verified", wantErrs: []string{`"email_verified"`}},
		{name: "global phone_number_verified", global: "phone_number_verified", wantErrs: []string{`"phone_number_verified"`}},
		{
			name: "global email_verified and namespace email", namespace: "email", global: "email_verified", username: "sub",
			wantErrs: []string{`"email_verified"`, `"email"`},
		},
		{name: "distinct names, namespace sub"},
		{name: "names differing in case are distinct", namespace: "Preferred_Username", global: "Email_Verified", username: "preferred_username"},
	}
	for _, claim := range []string{
		"name", "given_name", "family_name", "middle_name", "nickname", "preferred_username",
		"profile", "picture", "website", "email", "gender", "birthdate", "zoneinfo", "locale", "phone_number",
		"nonce",
	} {
		tests = append(tests, row{name: "namespace " + claim, namespace: claim, username: "sub", wantErrs: []string{fmt.Sprintf("%q", claim)}})
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNamespaceClaimNames(cmp.Or(tc.namespace, "sub"), cmp.Or(tc.global, "weaviate_global_principal"),
				cmp.Or(tc.username, "email"), cmp.Or(tc.groups, "groups"))
			if len(tc.wantErrs) == 0 {
				require.NoError(t, err)
				return
			}
			for _, want := range tc.wantErrs {
				require.ErrorContains(t, err, want)
			}
		})
	}
}
