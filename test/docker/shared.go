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
	stderrors "errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/test/helper"
)

// SharedCompose is one set of containers that several tests of a package use.
// The first Get starts it. RunWithShared terminates it after the last test, so
// a package calls that from its TestMain.
type SharedCompose struct {
	build   func() *Compose
	compose *DockerCompose
}

func NewSharedCompose(build func() *Compose) *SharedCompose {
	return &SharedCompose{build: build}
}

// Get returns the running containers. Tests that call it must not run in
// parallel. A restart gives a node new ports, so read its URI from the returned
// compose in every test.
func (s *SharedCompose) Get(t *testing.T) *DockerCompose {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	if s.compose == nil {
		compose, err := s.build().Start(ctx)
		if err != nil && compose != nil {
			compose.DumpWeaviateLogs(ctx, t.Output(), 200)
			err = stderrors.Join(err, compose.Terminate(ctx))
		}
		require.NoError(t, err)
		s.compose = compose
		return compose
	}

	// A test that failed between stopping and starting a node leaves it stopped.
	for n := 0; ; n++ {
		if _, err := s.compose.weaviateNodeIndex(n); err != nil {
			return s.compose
		}
		require.NoError(t, s.compose.EnsureRunning(ctx, n))
	}
}

// Use points the test clients at node 1 and empties the schema, so a test does
// not see what an earlier one left. A compose with authentication needs its own
// reset on top of Get.
func (s *SharedCompose) Use(t *testing.T) *DockerCompose {
	t.Helper()
	compose := s.Get(t)
	helper.SetupClient(compose.GetWeaviate().URI())
	t.Cleanup(helper.ResetClient)
	if uri := compose.GetWeaviate().GrpcURI(); uri != "" {
		helper.SetupGRPCClient(t, uri)
	}
	helper.DeleteAllClasses(t)
	return compose
}

// RunWithShared runs the package's tests, terminates every shared compose they
// started and returns the exit code.
func RunWithShared(m *testing.M, shared ...*SharedCompose) int {
	code := m.Run()
	for _, s := range shared {
		if s.compose == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		if err := s.compose.Terminate(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "failed to terminate shared compose: %v\n", err)
			code = 1
		}
		cancel()
	}
	return code
}
