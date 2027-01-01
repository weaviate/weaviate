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

package composer

import (
	"context"
	"fmt"
	"testing"

	openapi "github.com/go-openapi/errors"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/config"
)

func Test_TokenAuthComposer(t *testing.T) {
	type test struct {
		name              string
		token             string
		config            config.Authentication
		namespacesEnabled bool
		oidc              TokenFunc
		apiKey            func(token string, scopes []string) (*models.Principal, error)
		expectErr         bool
		expectErrMsg      string
		expectErrCode     int32
	}
	const unclassifiedErrMsg = "principal must be exactly one of namespace-confined and global operator"

	tests := []test{
		{
			name: "everything disabled - returns generic error",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: false,
				},
				APIKey: config.StaticAPIKey{
					Enabled: false,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				// We panic here to verify that the OIDC validator isnot called
				panic("i should never be called")
			},
			expectErr:    true,
			expectErrMsg: "no authentication scheme is configured",
		},
		{
			// This explicitly tests the scenario requested by the maintainer
			// "when no auth is enabled but token is provided"
			name: "everything disabled - generic error on invalid token",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: false,
				},
				APIKey: config.StaticAPIKey{
					Enabled: false,
				},
			},
			token: "some-token",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:    true,
			expectErrMsg: "no authentication scheme is configured",
		},
		{
			name: "only oidc enabled, returns success",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: true,
				},
				APIKey: config.StaticAPIKey{
					Enabled: false,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				return nil, nil
			},
			expectErr: false,
		},
		{
			name: "only oidc enabled, returns no success",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: true,
				},
				APIKey: config.StaticAPIKey{
					Enabled: false,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				return nil, fmt.Errorf("thou shalt not pass")
			},
			expectErr:    true,
			expectErrMsg: "thou shalt not pass",
		},
		{
			name: "only apiKey enabled, returns success",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: false,
				},
				APIKey: config.StaticAPIKey{
					Enabled: true,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return nil, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr: false,
		},
		{
			name: "only apiKey enabled, returns no success",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: false,
				},
				APIKey: config.StaticAPIKey{
					Enabled: true,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return nil, fmt.Errorf("you think I let anyone through?")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:    true,
			expectErrMsg: "you think I let anyone through?",
		},
		{
			name: "both an enabled, with an 'obvious' api key",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: true,
				},
				APIKey: config.StaticAPIKey{
					Enabled: true,
				},
			},
			token: "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return nil, fmt.Errorf("it's a pretty key, but not good enough")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:    true,
			expectErrMsg: "it's a pretty key, but not good enough",
		},
		{
			name: "both an enabled, empty token",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: true,
				},
				APIKey: config.StaticAPIKey{
					Enabled: true,
				},
			},
			token: "",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return nil, fmt.Errorf("really? an empty one?")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:    true,
			expectErrMsg: "empty one",
		},
		{
			name: "both an enabled, jwt token",
			config: config.Authentication{
				OIDC: config.OIDC{
					Enabled: true,
				},
				APIKey: config.StaticAPIKey{
					Enabled: true,
				},
			},
			token: "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkpvaG4gRG9lIiwiaWF0IjoxNTE2MjM5MDIyfQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				return nil, fmt.Errorf("john doe ... that sounds like a fake name!")
			},
			expectErr:    true,
			expectErrMsg: "john doe",
		},
		{
			name: "namespaces enabled - rejects global non-operator principal",
			config: config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true},
			},
			namespacesEnabled: true,
			token:             "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return &models.Principal{Username: "drifted", Namespace: "", IsGlobalOperator: false}, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:     true,
			expectErrMsg:  unclassifiedErrMsg,
			expectErrCode: 401,
		},
		{
			name: "namespaces enabled - rejects principal with both namespace and operator flag",
			config: config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true},
			},
			namespacesEnabled: true,
			token:             "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return &models.Principal{Username: "both", Namespace: "ns1", IsGlobalOperator: true}, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr:     true,
			expectErrMsg:  unclassifiedErrMsg,
			expectErrCode: 401,
		},
		{
			name: "namespaces enabled - allows global operator principal",
			config: config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true},
			},
			namespacesEnabled: true,
			token:             "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return &models.Principal{Username: "root", Namespace: "", IsGlobalOperator: true}, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr: false,
		},
		{
			name: "namespaces enabled - allows namespace-confined principal",
			config: config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true},
			},
			namespacesEnabled: true,
			token:             "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return &models.Principal{Username: "ns-user", Namespace: "ns1", IsGlobalOperator: false}, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr: false,
		},
		{
			name: "namespaces disabled - allows global non-operator principal",
			config: config.Authentication{
				APIKey: config.StaticAPIKey{Enabled: true},
			},
			namespacesEnabled: false,
			token:             "does not matter",
			apiKey: func(t string, s []string) (*models.Principal, error) {
				return &models.Principal{Username: "regular", Namespace: "", IsGlobalOperator: false}, nil
			},
			oidc: func(_ context.Context, t string, s []string) (*models.Principal, error) {
				panic("i should never be called")
			},
			expectErr: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			v := New(
				test.config,
				test.namespacesEnabled,
				logrus.New(),
				fakeAPIKeyValidator{v: test.apiKey},
				fakeOIDCValidator{v: test.oidc},
			)
			_, err := v(context.Background(), test.token, nil)
			if test.expectErr {
				require.NotNil(t, err)
				assert.Contains(t, err.Error(), test.expectErrMsg)
				if test.expectErrCode != 0 {
					var apiErr openapi.Error
					require.ErrorAs(t, err, &apiErr)
					assert.Equal(t, test.expectErrCode, apiErr.Code())
				}
				return
			}

			require.Nil(t, err)
		})
	}
}

type fakeAPIKeyValidator struct {
	v func(token string, scopes []string) (*models.Principal, error)
}

func (v fakeAPIKeyValidator) ValidateAndExtract(t string, s []string) (*models.Principal, error) {
	return v.v(t, s)
}

type fakeOIDCValidator struct {
	v TokenFunc
}

func (v fakeOIDCValidator) ValidateAndExtract(ctx context.Context, t string, s []string) (*models.Principal, error) {
	return v.v(ctx, t, s)
}

func TestComposerPassesContextToOIDC(t *testing.T) {
	type ctxKey struct{}
	var got any
	oidc := fakeOIDCValidator{v: func(ctx context.Context, _ string, _ []string) (*models.Principal, error) {
		got = ctx.Value(ctxKey{})
		return &models.Principal{Username: "u"}, nil
	}}
	v := New(config.Authentication{OIDC: config.OIDC{Enabled: true}}, false, logrus.New(), nil, oidc)

	_, err := v(context.WithValue(context.Background(), ctxKey{}, "marker"), "token", nil)
	require.NoError(t, err)
	require.Equal(t, "marker", got)
}
