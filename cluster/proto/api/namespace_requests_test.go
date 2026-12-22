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

package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNamespace_PlacementNodes(t *testing.T) {
	tests := []struct {
		name      string
		available []string
		want      []string
	}{
		{name: "the order of available", available: []string{"n3", "n2", "n1"}, want: []string{"n3", "n2", "n1"}},
		{name: "a foreign entry is dropped and the list is not padded", available: []string{"n3", "n4"}, want: []string{"n3"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns := Namespace{Name: "alpha", HomeNodes: []string{"n1", "n2", "n3"}}
			assert.Equal(t, tt.want, ns.PlacementNodes(tt.available))
		})
	}
}
