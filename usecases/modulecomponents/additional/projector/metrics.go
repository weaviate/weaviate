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

package projector

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// requestsTotal is package-level because every text2vec module creates its own
// FeatureProjector, while a metric can be registered only once. It has no
// labels, so an unused feature is reported as 0 instead of a missing series.
var requestsTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "weaviate_feature_projection_requests_total",
	Help: "Total number of requests that ran the featureProjection additional property, including failed ones.",
})
