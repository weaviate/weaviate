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

package googlecommon

import (
	"fmt"
	"net/http"

	"github.com/weaviate/weaviate/usecases/build"
)

// SetAPIClientHeader sets the x-goog-api-client header, which identifies
// Weaviate and its version to Google APIs.
func SetAPIClientHeader(header http.Header) {
	header.Set("x-goog-api-client", apiClientHeaderValue())
}

func apiClientHeaderValue() string {
	if build.Version != "" {
		return fmt.Sprintf("weaviate/%s", build.Version)
	}
	return "weaviate"
}
