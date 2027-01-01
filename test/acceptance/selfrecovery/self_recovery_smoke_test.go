//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

// Package selfrecovery: SELF_RECOVERY acceptance tests; tmpfs-backed /data so a container stop wipes the shard dir.
package selfrecovery

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/test/docker"
)

func TestSelfRecoveryDebugEndpointsDisabledWhenFeatureOff(t *testing.T) {
	mainCtx := context.Background()
	ctx, cancel := context.WithTimeout(mainCtx, 4*time.Minute)
	defer cancel()

	compose, err := docker.New().
		WithWeaviate().
		WithWeaviateWithDebugPort().
		Start(ctx)
	require.NoError(t, err)
	defer func() {
		if err := compose.Terminate(ctx); err != nil {
			t.Fatalf("terminate compose: %v", err)
		}
	}()

	debugURI := compose.GetWeaviate().DebugURI()
	require.NotEmpty(t, debugURI)

	for _, path := range []string{
		"/debug/self-recovery/accept-empty?collection=C&shard=S",
		"/debug/self-recovery/restart?collection=C&shard=S",
		"/debug/raft/snapshot",
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+debugURI+path, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.Equal(t, http.StatusNotFound, resp.StatusCode,
			"%s must be 404 (handler not registered) when SELF_RECOVERY_ENABLED is off; got %d (%s)", path, resp.StatusCode, string(body))
	}
}
