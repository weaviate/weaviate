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

// maxRegionProviders bounds the per-region cache of default chain providers,
// because the generative module takes the region from each query. When the cache
// is full, a new region evicts an arbitrary one.
const maxRegionProviders = 32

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
	// loadDefault loads the SDK default configuration. An empty region keeps the
	// region of the SDK configuration.
	loadDefault func(ctx context.Context, region string) (aws.Config, error)

	mu               sync.Mutex
	sdkRegionChecked bool
	sharedProvider   aws.CredentialsProvider
	regionProviders  map[string]*regionEntry
}

// regionEntry wraps a cached provider so that an entry can be compared by pointer:
// comparing providers directly panics for func-typed providers.
type regionEntry struct {
	provider aws.CredentialsProvider
}

// NewCredentials returns a resolver with the keys that the module read at startup.
func NewCredentials(accessKey, secretKey, sessionToken string) *Credentials {
	return &Credentials{
		accessKey:       accessKey,
		secretKey:       secretKey,
		sessionToken:    sessionToken,
		useDefaultChain: entcfg.Enabled(os.Getenv(UseDefaultCredentialsEnv)),
		loadDefault:     loadDefaultConfig,
		regionProviders: map[string]*regionEntry{},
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
	return credentials.NewStaticCredentialsProvider(accessKey, secretKey, c.sessionTokenFor(ctx)), nil
}

// sessionTokenFor returns the session token that belongs to the access key in use.
// A caller's access key gets only the caller's token, never the server's: AWS
// rejects a request signed with a key and a token that do not belong together.
func (c *Credentials) sessionTokenFor(ctx context.Context) string {
	headerToken := modulecomponents.GetValueFromContext(ctx, sessionTokenHeader)
	if modulecomponents.GetValueFromContext(ctx, accessKeyHeader) != "" {
		return headerToken
	}
	if headerToken != "" {
		return headerToken
	}
	return c.sessionToken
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
	provider, entry, err := c.cachedDefaultProvider(ctx, region)
	if err != nil {
		return nil, err
	}
	// Retrieve returns cached credentials until they expire; calling it here gives a
	// clear error before any request is built. It is not a precondition error: a
	// missing role is a server problem, and STS or IMDS errors can be transient.
	if _, err := provider.Retrieve(ctx); err != nil {
		// A cancelled request says nothing about the provider, so keep it cached.
		if entry != nil && ctx.Err() == nil {
			c.forgetRegionProvider(region, entry)
		}
		return nil, fmt.Errorf("no AWS credentials found "+
			"in request headers, in environment variables or in the AWS default credential chain: %w", err)
	}
	return provider, nil
}

// cachedDefaultProvider caches the default chain, so that its credentials cache
// (and the STS or metadata calls behind it) is shared across requests. When the
// SDK configuration has a region (AWS_REGION, which IRSA sets, or the shared
// config), one provider serves all requests. Otherwise STS uses the request
// region, with one provider per region, so that a bad region in one request cannot
// break the requests for other regions. The returned entry is nil for the shared
// provider.
func (c *Credentials) cachedDefaultProvider(ctx context.Context, region string) (aws.CredentialsProvider, *regionEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.sdkRegionChecked {
		cfg, err := c.loadDefault(ctx, "")
		if err != nil {
			return nil, nil, fmt.Errorf("load AWS default credential chain: %w", err)
		}
		c.sdkRegionChecked = true
		if cfg.Region != "" {
			c.sharedProvider = cfg.Credentials
		}
	}
	if c.sharedProvider != nil {
		return c.sharedProvider, nil, nil
	}
	if entry, ok := c.regionProviders[region]; ok {
		return entry.provider, entry, nil
	}
	cfg, err := c.loadDefault(ctx, region)
	if err != nil {
		return nil, nil, fmt.Errorf("load AWS default credential chain: %w", err)
	}
	if len(c.regionProviders) >= maxRegionProviders {
		// Evict any one region, so that a region that becomes active later is still
		// cached instead of reloading the chain on every request.
		for evicted := range c.regionProviders {
			delete(c.regionProviders, evicted)
			break
		}
	}
	entry := &regionEntry{provider: cfg.Credentials}
	c.regionProviders[region] = entry
	return entry.provider, entry, nil
}

// forgetRegionProvider drops the cached provider of a region whose credentials
// could not be retrieved, so that failed regions do not fill the cache. A later
// request for that region loads the chain again. It keeps a newer entry that
// another request cached for the same region in the meantime.
func (c *Credentials) forgetRegionProvider(region string, entry *regionEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.regionProviders[region] == entry {
		delete(c.regionProviders, region)
	}
}

func loadDefaultConfig(ctx context.Context, region string) (aws.Config, error) {
	if region == "" {
		return config.LoadDefaultConfig(ctx)
	}
	return config.LoadDefaultConfig(ctx, config.WithRegion(region))
}
