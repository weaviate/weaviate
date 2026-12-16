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

package aws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestCredentialsProvider(t *testing.T) {
	headerKeys := map[string]string{"X-Aws-Access-Key": "header-access", "X-Aws-Secret-Key": "header-secret"}
	chain := credentials.NewStaticCredentialsProvider("chain-access", "chain-secret", "chain-token")
	tests := []struct {
		name            string
		startup         [3]string
		headers         map[string]string
		useDefaultChain bool
		chainErr        error
		wantCreds       aws.Credentials
		wantErr         string
		wantChainLoads  int32
	}{
		{
			name:      "startup keys and session token",
			startup:   [3]string{"startup-access", "startup-secret", "startup-token"},
			wantCreds: aws.Credentials{AccessKeyID: "startup-access", SecretAccessKey: "startup-secret", SessionToken: "startup-token"},
		},
		{
			name:            "header keys win over startup keys and the default chain",
			startup:         [3]string{"startup-access", "startup-secret", ""},
			headers:         map[string]string{"X-Aws-Access-Key": "header-access", "X-Aws-Secret-Key": "header-secret", "X-Aws-Session-Token": "header-token"},
			useDefaultChain: true,
			wantCreds:       aws.Credentials{AccessKeyID: "header-access", SecretAccessKey: "header-secret", SessionToken: "header-token"},
		},
		{
			name:            "header keys win over the default chain when the server has no keys",
			headers:         headerKeys,
			useDefaultChain: true,
			wantCreds:       aws.Credentials{AccessKeyID: "header-access", SecretAccessKey: "header-secret"},
		},
		{
			name:            "no keys uses the default chain",
			useDefaultChain: true,
			wantCreds:       aws.Credentials{AccessKeyID: "chain-access", SecretAccessKey: "chain-secret", SessionToken: "chain-token"},
			wantChainLoads:  1,
		},
		{
			name:    "no keys without the default chain is refused",
			wantErr: "AWS Access Key: no access key found neither in request header: X-AWS-Access-Key nor in environment variable under AWS_ACCESS_KEY_ID or AWS_ACCESS_KEY, and the AWS default credential chain is off (set MODULES_AWS_USE_DEFAULT_CREDENTIALS=true to use it)",
		},
		{
			name:            "an access key without a secret is refused even with the default chain",
			startup:         [3]string{"startup-access", "", ""},
			useDefaultChain: true,
			wantErr:         "AWS Secret Key: no secret found neither in request header: X-AWS-Secret-Key nor in environment variable under AWS_SECRET_ACCESS_KEY or AWS_SECRET_KEY",
		},
		{
			name:            "a header secret without an access key is refused even with the default chain",
			headers:         map[string]string{"X-Aws-Secret-Key": "header-secret"},
			useDefaultChain: true,
			wantErr:         "AWS Access Key: no access key found neither in request header: X-AWS-Access-Key nor in environment variable under AWS_ACCESS_KEY_ID or AWS_ACCESS_KEY",
		},
		{
			name:            "a default chain with no identity is refused",
			useDefaultChain: true,
			chainErr:        errors.New("no EC2 IMDS role found"),
			wantErr:         "no AWS credentials found in request headers, in environment variables or in the AWS default credential chain: failed to refresh cached credentials, no EC2 IMDS role found",
			wantChainLoads:  1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var chainLoads atomic.Int32
			c := NewCredentials(tt.startup[0], tt.startup[1], tt.startup[2])
			c.useDefaultChain = tt.useDefaultChain
			c.loadDefault = func(context.Context, string) (aws.CredentialsProvider, error) {
				chainLoads.Add(1)
				if tt.chainErr != nil {
					return aws.NewCredentialsCache(aws.CredentialsProviderFunc(
						func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, tt.chainErr })), nil
				}
				return chain, nil
			}

			provider, err := c.Provider(credentialtest.Context(tt.headers), "us-east-1")

			assert.Equal(t, tt.wantChainLoads, chainLoads.Load())
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantErr, err.Error())
				var precondition enterrors.ErrModulePrecondition
				assert.True(t, errors.As(err, &precondition), "err: %v", err)
				return
			}
			require.NoError(t, err)
			creds, err := provider.Retrieve(context.Background())
			require.NoError(t, err)
			assert.Equal(t, tt.wantCreds.AccessKeyID, creds.AccessKeyID)
			assert.Equal(t, tt.wantCreds.SecretAccessKey, creds.SecretAccessKey)
			assert.Equal(t, tt.wantCreds.SessionToken, creds.SessionToken)
		})
	}
}

func TestCredentialsLoadsTheDefaultChainOnce(t *testing.T) {
	var chainLoads, retrievals atomic.Int32
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(context.Context, string) (aws.CredentialsProvider, error) {
		chainLoads.Add(1)
		return aws.NewCredentialsCache(aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			retrievals.Add(1)
			return aws.Credentials{
				AccessKeyID: "chain-access", SecretAccessKey: "chain-secret",
				CanExpire: true, Expires: time.Now().Add(time.Hour),
			}, nil
		})), nil
	}

	for range 3 {
		_, err := c.Provider(context.Background(), "us-east-1")
		require.NoError(t, err)
	}

	assert.Equal(t, int32(1), chainLoads.Load())
	assert.Equal(t, int32(1), retrievals.Load(), "cached credentials must be reused until they expire")
}

func TestNewCredentialsReadsTheDefaultChainSwitch(t *testing.T) {
	for _, value := range []string{"", "false", "true"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(UseDefaultCredentialsEnv, value)
			assert.Equal(t, value == "true", NewCredentials("", "", "").useDefaultChain)
		})
	}
}

func TestVectorizeUsesTheDefaultCredentialChain(t *testing.T) {
	tests := []struct {
		name          string
		startup       [3]string
		headers       map[string]string
		wantAccessKey string
	}{
		{name: "no keys", wantAccessKey: "chain-access"},
		{
			name:          "header keys",
			headers:       map[string]string{"X-Aws-Access-Key": "header-access", "X-Aws-Secret-Key": "header-secret"},
			wantAccessKey: "header-access",
		},
		{
			name:          "startup keys",
			startup:       [3]string{"startup-access", "startup-secret", ""},
			wantAccessKey: "startup-access",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var authorization atomic.Value
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authorization.Store(r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				w.Write([]byte(`[[0.1, 0.2]]`))
			}))
			t.Cleanup(srv.Close)
			isolateDefaultChain(t)
			t.Setenv("AWS_ENDPOINT_URL", srv.URL)
			t.Setenv(UseDefaultCredentialsEnv, "true")
			// The module reads these at startup; here the AWS SDK reads them through
			// the default chain, as it would read a web identity token or a role.
			t.Setenv("AWS_ACCESS_KEY_ID", "chain-access")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "chain-secret")
			c := New(tt.startup[0], tt.startup[1], tt.startup[2], 5*time.Second, nullLogger())

			_, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"},
				Settings{Service: Sagemaker, Region: "us-east-1", Endpoint: "e"})

			require.NoError(t, err)
			auth, _ := authorization.Load().(string)
			assert.True(t, strings.Contains(auth, "Credential="+tt.wantAccessKey+"/"), "Authorization: %q", auth)
		})
	}
}

func TestVectorizeChecksTheRegionBeforeTheDefaultChain(t *testing.T) {
	c := New("", "", "", time.Second, nullLogger())
	c.credentials.useDefaultChain = true
	c.credentials.loadDefault = func(context.Context, string) (aws.CredentialsProvider, error) {
		t.Fatal("the default chain must not load for an invalid region")
		return nil, nil
	}

	_, err := c.Vectorize(context.Background(), []string{"text"},
		Settings{Service: Sagemaker, Region: "attacker.example/", Endpoint: "e"})

	var precondition enterrors.ErrModulePrecondition
	assert.True(t, errors.As(err, &precondition), "err: %v", err)
}

// isolateDefaultChain keeps the developer's AWS config, profile and the EC2
// metadata service out of the default chain.
func isolateDefaultChain(t *testing.T) {
	t.Helper()
	missing := filepath.Join(t.TempDir(), "missing")
	t.Setenv("AWS_CONFIG_FILE", missing)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", missing)
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_SESSION_TOKEN", "")
}
