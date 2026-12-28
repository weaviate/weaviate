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

package runtime

import (
	"os"

	"github.com/sirupsen/logrus"
)

type CollectionRetrievalStrategy string

const (
	LeaderOnly       CollectionRetrievalStrategy = "LeaderOnly"
	LocalOnly        CollectionRetrievalStrategy = "LocalOnly"
	LeaderOnMismatch CollectionRetrievalStrategy = "LeaderOnMismatch"

	CollectionRetrievalStrategyEnvVariable = "COLLECTION_RETRIEVAL_STRATEGY"
)

// CollectionRetrievalStrategyFromEnv reads COLLECTION_RETRIEVAL_STRATEGY; unset or unknown values mean LeaderOnly.
func CollectionRetrievalStrategyFromEnv(logger logrus.FieldLogger) CollectionRetrievalStrategy {
	v, ok := os.LookupEnv(CollectionRetrievalStrategyEnvVariable)
	if !ok {
		return LeaderOnly
	}
	switch s := CollectionRetrievalStrategy(v); s {
	case LeaderOnly, LocalOnly, LeaderOnMismatch:
		return s
	default:
		logger.WithField("value", v).Warnf("unknown %s, using %s", CollectionRetrievalStrategyEnvVariable, LeaderOnly)
		return LeaderOnly
	}
}
