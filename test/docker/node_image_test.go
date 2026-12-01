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

package docker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateNodeImages(t *testing.T) {
	tests := []struct {
		name    string
		compose *Compose
		wantErr string
	}{
		{name: "no overrides", compose: New()},
		{name: "no overrides without cluster", compose: New().WithWeaviateEnv("A", "b")},
		{name: "every node of a 3-node cluster", compose: New().With3NodeCluster().
			WithWeaviateNodeImage(0, "a").WithWeaviateNodeImage(1, "b").WithWeaviateNodeImage(2, "c")},
		{name: "index past cluster size", compose: New().With1NodeCluster().WithWeaviateNodeImage(1, "a"), wantErr: "node 1 is not in the cluster"},
		{name: "negative index", compose: New().With3NodeCluster().WithWeaviateNodeImage(-1, "a"), wantErr: "node -1 is not in the cluster"},
		{name: "no cluster", compose: New().WithWeaviateNodeImage(0, "a"), wantErr: "node 0 is not in the cluster"},
		{name: "empty image", compose: New().With3NodeCluster().WithWeaviateNodeImage(0, ""), wantErr: "empty image for node 0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.compose.validateNodeImages()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestStartRejectsBadNodeImageBeforeCreatingAnything(t *testing.T) {
	_, err := New().With1NodeCluster().WithWeaviateNodeImage(2, "a").Start(context.Background())
	require.ErrorContains(t, err, "node 2 is not in the cluster")
}

func TestNodeImageNames(t *testing.T) {
	got := New().With3NodeCluster().WithWeaviateNodeImage(0, "old").WithWeaviateNodeImage(2, "new").nodeImageNames()
	require.Equal(t, map[string]string{Weaviate0: "old", Weaviate2: "new"}, got)
}

func TestPreviousReleaseImage(t *testing.T) {
	t.Run("default is a pinned release", func(t *testing.T) {
		t.Setenv(envTestWeaviatePreviousImage, "")
		require.Equal(t, "semitechnologies/weaviate:1.39.17", PreviousReleaseImage())
	})
	t.Run("env wins", func(t *testing.T) {
		t.Setenv(envTestWeaviatePreviousImage, "example/weaviate:custom")
		require.Equal(t, "example/weaviate:custom", PreviousReleaseImage())
	})
}

func TestReplaceNodeImageRejects(t *testing.T) {
	tests := []struct {
		name    string
		compose *DockerCompose
		image   string
		wantErr string
	}{
		{name: "empty image", compose: &DockerCompose{dataVolumes: true}, image: "", wantErr: "empty image"},
		{name: "no data volumes", compose: &DockerCompose{}, image: "a", wantErr: "not built with WithWeaviateDataVolumes"},
		{name: "unknown node", compose: &DockerCompose{dataVolumes: true}, image: "a", wantErr: `weaviate node 0 ("weaviate-0") not found`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorContains(t, tt.compose.ReplaceNodeImage(context.Background(), 0, tt.image), tt.wantErr)
		})
	}
}
