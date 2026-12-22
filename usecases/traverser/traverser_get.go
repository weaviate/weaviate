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

package traverser

import (
	"context"
	"fmt"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/entities/filters"

	"github.com/weaviate/weaviate/entities/dto"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func (t *Traverser) GetClass(ctx context.Context, principal *models.Principal,
	params dto.GetParams,
) ([]interface{}, error) {
	before := time.Now()

	ok := t.ratelimiter.TryInc()
	if !ok {
		// GraphQL answers HTTP 200. ErrRateLimit carries status 429, which the
		// response builder copies onto errors[].code. The message still names
		// 429 so clients that match the text keep working.
		return nil, enterrors.NewErrRateLimit()
	}

	defer t.ratelimiter.Dec()

	t.metrics.QueriesGetInc(params.ClassName)
	defer t.metrics.QueriesGetDec(params.ClassName)
	defer t.metrics.QueriesObserveDuration(params.ClassName, before.UnixMilli())

	if err := t.probeForRefDepthLimit(params.Properties); err != nil {
		return nil, err
	}

	// validate here, because filters can contain references that need to be authorized
	if err := t.validateFilters(ctx, principal, params.Filters, params.Tenant); err != nil {
		return nil, errors.Wrap(err, "invalid 'where' filter")
	}

	if err := t.authorizeNearObjectBeacon(ctx, principal, params.NearObject,
		params.ClassName, params.Tenant); err != nil {
		return nil, err
	}

	certainty := ExtractCertaintyFromParams(params)
	if certainty != 0 || params.AdditionalProperties.Certainty {
		// if certainty is provided as input, we must ensure
		// that the vector index is configured to use cosine
		// distance
		if err := t.validateGetDistanceParams(params); err != nil {
			return nil, err
		}
	}

	return t.explorer.GetClass(ctx, params)
}

// probeForRefDepthLimit checks to ensure reference nesting depth doesn't exceed the limit
// provided by QUERY_CROSS_REFERENCE_DEPTH_LIMIT
func (t *Traverser) probeForRefDepthLimit(props search.SelectProperties) error {
	var (
		determineDepth func(props search.SelectProperties, currDepth int) int
		depthLimit     = t.config.Config.QueryCrossReferenceDepthLimit
	)

	determineDepth = func(props search.SelectProperties, currDepth int) int {
		if len(props) == 0 || currDepth > depthLimit {
			return 0
		}

		currDepth++
		maxDepth := 0
		for _, prop := range props {
			for _, refTarget := range prop.Refs {
				maxDepth = max(maxDepth, determineDepth(refTarget.RefProperties, currDepth))
			}
		}

		return maxDepth + 1
	}

	depth := determineDepth(props, 0)
	if depth > depthLimit {
		return fmt.Errorf("nested references depth exceeds QUERY_CROSS_REFERENCE_DEPTH_LIMIT (%d)", depthLimit)
	}
	return nil
}

func (t *Traverser) validateFilters(ctx context.Context, principal *models.Principal,
	filter *filters.LocalFilter, tenant string,
) error {
	if filter == nil {
		return nil
	}

	authorizedClasses := map[string]*models.Class{}
	f := func(name string) (*models.Class, error) {
		if class, ok := authorizedClasses[name]; ok {
			return class, nil
		}
		// an empty tenant makes this the same resource as CollectionsData
		err := t.authorizer.Authorize(ctx, principal, authorization.READ, authorization.ShardsData(name, tenant)...)
		if err != nil {
			return nil, err
		}

		class := t.schemaGetter.ReadOnlyClass(name)
		// Without multi-tenancy the tenant does not narrow what a filter reads. This
		// second check runs after the lookup, because a lookup ahead of the first one
		// would let a 403 reveal whether the class exists.
		if tenant != "" && class != nil && !schema.MultiTenancyEnabled(class) {
			err := t.authorizer.Authorize(ctx, principal, authorization.READ, authorization.CollectionsData(name)...)
			if err != nil {
				return nil, err
			}
		}
		authorizedClasses[name] = class
		return class, nil
	}

	return filters.ValidateFilters(f, filter)
}
