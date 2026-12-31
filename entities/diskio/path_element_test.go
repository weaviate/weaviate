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

package diskio

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIsPathElement(t *testing.T) {
	for name, want := range map[string]bool{
		"tenant-a:Movies": true, "a.b": true, "..a": true,
		"": false, ".": false, "..": false, "a/b": false, `a\b`: false, "a\x00b": false,
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, want, IsPathElement(name))
		})
	}
}
