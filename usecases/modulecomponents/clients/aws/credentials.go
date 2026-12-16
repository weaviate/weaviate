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
	"fmt"
	"os"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/pkg/errors"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
)

// UseDefaultCredentialsEnv turns on the AWS SDK default credential chain (web
// identity / IRSA, ECS task role, EC2 instance role, shared config) for requests
// that carry no access key and secret, when the server has none either. It is
// opt-in: with it, every caller that can vectorize or generate uses the identity
// of the machine that runs Weaviate.
const UseDefaultCredentialsEnv = "MODULES_AWS_USE_DEFAULT_CREDENTIALS"

const (
	accessKeyHeader    = "X-Aws-Access-Key"
	secretKeyHeader    = "X-Aws-Secret-Key"
	sessionTokenHeader = "X-Aws-Session-Token"
)

// Credentials resolves the AWS credentials for one request. Request headers come
// first, then the keys that the module read from the environment at startup, then
// (only when UseDefaultCredentialsEnv is set) the AWS SDK default credential chain.
type Credentials struct {
	accessKey       string
	secretKey       string
	sessionToken    string
	useDefaultChain bool
	loadDefault     func(ctx context.Context, region string) (aws.CredentialsProvider, error)

	mu              sync.Mutex
	defaultProvider aws.CredentialsProvider
}

// NewCredentials returns a resolver with the keys that the module read at startup.
func NewCredentials(accessKey, secretKey, sessionToken string) *Credentials {
	return &Credentials{
		accessKey:       accessKey,
		secretKey:       secretKey,
		sessionToken:    sessionToken,
		useDefaultChain: entcfg.Enabled(os.Getenv(UseDefaultCredentialsEnv)),
		loadDefault:     loadDefaultProvider,
	}
}

// Provider returns the credentials provider for the request in ctx. Validate the
// region before you call it: the default chain can send a web identity token to
// the STS endpoint of that region.
func (c *Credentials) Provider(ctx context.Context, region string) (aws.CredentialsProvider, error) {
	accessKey := c.value(ctx, accessKeyHeader, c.accessKey)
	secretKey := c.value(ctx, secretKeyHeader, c.secretKey)
	if accessKey == "" && secretKey == "" && c.useDefaultChain {
		return c.defaultChain(ctx, region)
	}
	if accessKey == "" {
		return nil, errors.Wrap(enterrors.NewErrModulePrecondition(errors.New("no access key found "+
			"neither in request header: X-AWS-Access-Key "+
			"nor in environment variable under AWS_ACCESS_KEY_ID or AWS_ACCESS_KEY"+
			c.defaultChainHint(secretKey))), "AWS Access Key")
	}
	if secretKey == "" {
		return nil, errors.Wrap(enterrors.NewErrModulePrecondition(errors.New("no secret found "+
			"neither in request header: X-AWS-Secret-Key "+
			"nor in environment variable under AWS_SECRET_ACCESS_KEY or AWS_SECRET_KEY"+
			c.defaultChainHint(accessKey))), "AWS Secret Key")
	}
	sessionToken := c.value(ctx, sessionTokenHeader, c.sessionToken)
	return credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionToken), nil
}

func (c *Credentials) value(ctx context.Context, header, startupValue string) string {
	if v := modulecomponents.GetValueFromContext(ctx, header); v != "" {
		return v
	}
	return startupValue
}

// defaultChainHint points to the default chain only when both keys are missing,
// because a half-set pair is a configuration mistake.
func (c *Credentials) defaultChainHint(otherKey string) string {
	if c.useDefaultChain || otherKey != "" {
		return ""
	}
	return fmt.Sprintf(", and the AWS default credential chain is off (set %s=true to use it)",
		UseDefaultCredentialsEnv)
}

func (c *Credentials) defaultChain(ctx context.Context, region string) (aws.CredentialsProvider, error) {
	provider, err := c.cachedDefaultProvider(ctx, region)
	if err != nil {
		return nil, err
	}
	// Retrieve returns cached credentials until they expire; calling it here turns
	// a missing identity into a precondition error before any request is built.
	if _, err := provider.Retrieve(ctx); err != nil {
		return nil, enterrors.NewErrModulePrecondition(fmt.Errorf("no AWS credentials found "+
			"in request headers, in environment variables or in the AWS default credential chain: %w", err))
	}
	return provider, nil
}

// cachedDefaultProvider loads the default chain once per client, so that its
// credentials cache (and the STS or metadata calls behind it) is shared across
// requests.
func (c *Credentials) cachedDefaultProvider(ctx context.Context, region string) (aws.CredentialsProvider, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.defaultProvider != nil {
		return c.defaultProvider, nil
	}
	provider, err := c.loadDefault(ctx, region)
	if err != nil {
		return nil, fmt.Errorf("load AWS default credential chain: %w", err)
	}
	c.defaultProvider = provider
	return provider, nil
}

func loadDefaultProvider(ctx context.Context, region string) (aws.CredentialsProvider, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		return nil, err
	}
	return cfg.Credentials, nil
}
