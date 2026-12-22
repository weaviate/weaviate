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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
		wantPrecondErr  bool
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
			name:      "a header key pair does not take the server session token",
			startup:   [3]string{"startup-access", "startup-secret", "startup-token"},
			headers:   headerKeys,
			wantCreds: aws.Credentials{AccessKeyID: "header-access", SecretAccessKey: "header-secret"},
		},
		{
			name:      "a header access key with the startup secret does not take the server session token",
			startup:   [3]string{"startup-access", "startup-secret", "startup-token"},
			headers:   map[string]string{"X-Aws-Access-Key": "header-access"},
			wantCreds: aws.Credentials{AccessKeyID: "header-access", SecretAccessKey: "startup-secret"},
		},
		{
			name:      "the startup access key with a header secret keeps the server session token",
			startup:   [3]string{"startup-access", "startup-secret", "startup-token"},
			headers:   map[string]string{"X-Aws-Secret-Key": "header-secret"},
			wantCreds: aws.Credentials{AccessKeyID: "startup-access", SecretAccessKey: "header-secret", SessionToken: "startup-token"},
		},
		{
			name:      "a header session token applies to the startup keys",
			startup:   [3]string{"startup-access", "startup-secret", "startup-token"},
			headers:   map[string]string{"X-Aws-Session-Token": "header-token"},
			wantCreds: aws.Credentials{AccessKeyID: "startup-access", SecretAccessKey: "startup-secret", SessionToken: "header-token"},
		},
		{
			name:            "no keys uses the default chain",
			useDefaultChain: true,
			wantCreds:       aws.Credentials{AccessKeyID: "chain-access", SecretAccessKey: "chain-secret", SessionToken: "chain-token"},
			wantChainLoads:  1,
		},
		{
			name:           "no keys without the default chain is refused",
			wantErr:        "AWS Access Key: no access key found neither in request header: X-AWS-Access-Key nor in environment variable under AWS_ACCESS_KEY_ID or AWS_ACCESS_KEY, and the AWS default credential chain is off (set MODULES_AWS_USE_DEFAULT_CREDENTIALS=true to use it)",
			wantPrecondErr: true,
		},
		{
			name:            "an access key without a secret is refused even with the default chain",
			startup:         [3]string{"startup-access", "", ""},
			useDefaultChain: true,
			wantErr:         "AWS Secret Key: no secret found neither in request header: X-AWS-Secret-Key nor in environment variable under AWS_SECRET_ACCESS_KEY or AWS_SECRET_KEY",
			wantPrecondErr:  true,
		},
		{
			name:            "a header secret without an access key is refused even with the default chain",
			headers:         map[string]string{"X-Aws-Secret-Key": "header-secret"},
			useDefaultChain: true,
			wantErr:         "AWS Access Key: no access key found neither in request header: X-AWS-Access-Key nor in environment variable under AWS_ACCESS_KEY_ID or AWS_ACCESS_KEY",
			wantPrecondErr:  true,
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
			c.loadDefault = func(context.Context, string) (aws.Config, error) {
				chainLoads.Add(1)
				if tt.chainErr != nil {
					return aws.Config{Region: "eu-west-1", Credentials: aws.NewCredentialsCache(aws.CredentialsProviderFunc(
						func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, tt.chainErr }))}, nil
				}
				return aws.Config{Region: "eu-west-1", Credentials: chain}, nil
			}

			provider, err := c.Provider(credentialtest.Context(tt.headers), "us-east-1")

			assert.Equal(t, tt.wantChainLoads, chainLoads.Load())
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantErr, err.Error())
				var precondition enterrors.ErrModulePrecondition
				assert.Equal(t, tt.wantPrecondErr, errors.As(err, &precondition), "err: %v", err)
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

// With a region in the SDK configuration, as IRSA sets it, one provider serves
// requests for all regions.
func TestCredentialsLoadsTheDefaultChainOnce(t *testing.T) {
	var chainLoads, retrievals atomic.Int32
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(context.Context, string) (aws.Config, error) {
		chainLoads.Add(1)
		return aws.Config{Region: "eu-west-1", Credentials: aws.NewCredentialsCache(aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			retrievals.Add(1)
			return aws.Credentials{
				AccessKeyID: "chain-access", SecretAccessKey: "chain-secret",
				CanExpire: true, Expires: time.Now().Add(time.Hour),
			}, nil
		}))}, nil
	}

	for _, region := range []string{"us-east-1", "us-west-2", "us-east-1"} {
		_, err := c.Provider(context.Background(), region)
		require.NoError(t, err)
	}

	assert.Equal(t, int32(1), chainLoads.Load())
	assert.Equal(t, int32(1), retrievals.Load(), "cached credentials must be reused until they expire")
}

func TestCredentialsUsesTheRequestRegionWhenTheSDKHasNone(t *testing.T) {
	var loadedRegions []string
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(_ context.Context, region string) (aws.Config, error) {
		loadedRegions = append(loadedRegions, region)
		if region == "us-east-99" {
			// STS does not answer in a region that does not exist.
			return aws.Config{Region: region, Credentials: aws.NewCredentialsCache(aws.CredentialsProviderFunc(
				func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errors.New("no such host") }))}, nil
		}
		return aws.Config{Region: region, Credentials: credentials.NewStaticCredentialsProvider("chain-access", "chain-secret", "")}, nil
	}

	_, err := c.Provider(context.Background(), "us-east-99")
	require.Error(t, err)
	var precondition enterrors.ErrModulePrecondition
	assert.False(t, errors.As(err, &precondition), "a chain failure is not the caller's fault: %v", err)
	_, err = c.Provider(context.Background(), "us-east-1")
	require.NoError(t, err, "a bad region in one request must not break other regions")
	_, err = c.Provider(context.Background(), "us-east-1")
	require.NoError(t, err)

	assert.Equal(t, []string{"", "us-east-99", "us-east-1"}, loadedRegions)
}

func TestCredentialsBoundsThePerRegionCache(t *testing.T) {
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(_ context.Context, region string) (aws.Config, error) {
		return aws.Config{Region: region, Credentials: credentials.NewStaticCredentialsProvider("chain-access", "chain-secret", "")}, nil
	}

	for i := range maxRegionProviders + 10 {
		_, err := c.Provider(context.Background(), fmt.Sprintf("region-%d", i))
		require.NoError(t, err)
	}

	assert.Len(t, c.regionProviders, maxRegionProviders)
	assert.Contains(t, c.regionProviders, fmt.Sprintf("region-%d", maxRegionProviders+9),
		"a new region must evict an old one when the cache is full")
}

func TestCredentialsCachesAValidRegionAfterFailedRegions(t *testing.T) {
	loads := map[string]int{}
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(_ context.Context, region string) (aws.Config, error) {
		loads[region]++
		if strings.HasPrefix(region, "bad-") {
			return aws.Config{Credentials: aws.NewCredentialsCache(aws.CredentialsProviderFunc(
				func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errors.New("no such host") }))}, nil
		}
		return aws.Config{Credentials: credentials.NewStaticCredentialsProvider("chain-access", "chain-secret", "")}, nil
	}

	for i := range maxRegionProviders {
		_, err := c.Provider(context.Background(), fmt.Sprintf("bad-%d", i))
		require.Error(t, err)
	}
	assert.Empty(t, c.regionProviders, "failed regions must not stay in the cache")
	for range 3 {
		_, err := c.Provider(context.Background(), "us-east-1")
		require.NoError(t, err)
	}

	assert.Equal(t, 1, loads["us-east-1"], "a valid region must load the chain once")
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
			credentialtest.IsolateAWSDefaultChain(t)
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
	c.credentials.loadDefault = func(context.Context, string) (aws.Config, error) {
		t.Fatal("the default chain must not load for an invalid region")
		return aws.Config{}, nil
	}

	_, err := c.Vectorize(context.Background(), []string{"text"},
		Settings{Service: Sagemaker, Region: "attacker.example/", Endpoint: "e"})

	var precondition enterrors.ErrModulePrecondition
	assert.True(t, errors.As(err, &precondition), "err: %v", err)
}

func TestCredentialsKeepsTheProviderWhenTheRequestIsCancelled(t *testing.T) {
	var loads atomic.Int32
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(_ context.Context, region string) (aws.Config, error) {
		if region == "" {
			return aws.Config{}, nil
		}
		loads.Add(1)
		return aws.Config{Credentials: aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
			if err := ctx.Err(); err != nil {
				return aws.Credentials{}, err
			}
			return aws.Credentials{AccessKeyID: "chain-access", SecretAccessKey: "chain-secret"}, nil
		})}, nil
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.Provider(cancelled, "us-east-1")
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.Provider(context.Background(), "us-east-1")
	require.NoError(t, err)

	assert.Equal(t, int32(1), loads.Load(), "a cancelled request must not evict the provider")
}

func TestCredentialsForgetKeepsANewerEntry(t *testing.T) {
	c := NewCredentials("", "", "")
	stale := &regionEntry{}
	fresh := &regionEntry{}
	c.regionProviders["us-east-1"] = fresh

	c.forgetRegionProvider("us-east-1", stale)

	assert.Same(t, fresh, c.regionProviders["us-east-1"])
}

func TestCredentialsConcurrentRequestsWithFailingRegions(t *testing.T) {
	c := NewCredentials("", "", "")
	c.useDefaultChain = true
	c.loadDefault = func(_ context.Context, region string) (aws.Config, error) {
		if strings.HasPrefix(region, "bad-") {
			return aws.Config{Credentials: aws.NewCredentialsCache(aws.CredentialsProviderFunc(
				func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errors.New("no such host") }))}, nil
		}
		return aws.Config{Credentials: credentials.NewStaticCredentialsProvider("chain-access", "chain-secret", "")}, nil
	}

	var wg sync.WaitGroup
	for i := range 4 * maxRegionProviders {
		wg.Add(1)
		enterrors.GoWrapper(func() {
			defer wg.Done()
			region := fmt.Sprintf("bad-%d", i%(2*maxRegionProviders))
			if i%2 == 0 {
				region = fmt.Sprintf("region-%d", i%8)
			}
			_, err := c.Provider(context.Background(), region)
			assert.Equal(t, strings.HasPrefix(region, "region-"), err == nil, "region %s: %v", region, err)
		}, nullLogger())
	}
	wg.Wait()

	assert.LessOrEqual(t, len(c.regionProviders), maxRegionProviders)
}
