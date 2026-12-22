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
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/weaviate/weaviate/usecases/build"
)

func TestSetAPIClientHeader(t *testing.T) {
	orig := build.Version
	t.Cleanup(func() { build.Version = orig })

	tests := []struct {
		name    string
		version string
		want    string
	}{
		{name: "empty version", version: "", want: "weaviate"},
		{name: "nonempty version", version: "1.2.3", want: "weaviate/1.2.3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			build.Version = tt.version
			header := http.Header{}
			header.Set("x-goog-api-client", "stale")

			SetAPIClientHeader(header)

			assert.Equal(t, []string{tt.want}, header.Values("x-goog-api-client"))
		})
	}
}
