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

package test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	// Environment variable names for sharing cluster endpoints
	envSharedWeaviateEndpoint = "SHARED_WEAVIATE_ENDPOINT"
)

// sharedCompose holds the Docker compose instance for all tests in this package.
// This is set up once in TestMain and shared across all tests.
var sharedCompose *docker.DockerCompose

// TestMain sets up a shared single-node Weaviate cluster with filesystem backup enabled.
// Filesystem backup only works on single-node clusters, so we use With1NodeCluster().
// This is reused across all tests in this package to reduce test execution time.
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	var err error
	sharedCompose, err = setupSharedCluster(ctx)
	if err != nil {
		panic(errors.Wrap(err, "failed to start shared cluster"))
	}

	// Log container URI for debugging
	weaviateURI := sharedCompose.GetWeaviate().URI()

	// Set up environment variables for tests to use
	os.Setenv(envSharedWeaviateEndpoint, weaviateURI)

	// Set up the helper client to point to the shared cluster
	helper.SetupClient(weaviateURI)

	// Run all tests
	code := m.Run()

	// Tear down the shared cluster
	if err := sharedCompose.Terminate(ctx); err != nil {
		panic(errors.Wrap(err, "failed to terminate shared cluster"))
	}

	os.Exit(code)
}

// setupSharedCluster creates a single-node Weaviate cluster with filesystem backup enabled.
// The cluster includes:
// - Single-node Weaviate (filesystem backup only works on single-node clusters)
// - Filesystem backup module with BACKUP_FILESYSTEM_PATH=/tmp/backups and /tmp/extra allowed
// - text2vec-model2vec vectorizer (for tests that need vectorization)
// - Async indexing and a debug port, which the dynamic index test needs
func setupSharedCluster(ctx context.Context) (*docker.DockerCompose, error) {
	// PERSISTENCE_LSM_MAX_SEGMENT_SIZE=1024 effectively disables LSM compaction:
	// the compactor only merges a pair of segments if their combined size is <= this cap,
	// and real segments always exceed 1024 bytes. This keeps the on-disk segment set
	// stable across backups so the incremental backup assertions (which rely on
	// unchanged-file detection via size+mtime, and on monotonic pre-compression size
	// growth) are not perturbed by background segment rewrites.
	//
	// BACKUP_MIN_CHUNK_SIZE is the size from which an incremental backup reuses an
	// unchanged file. At the 1MB default it would copy the smaller ones again.
	//
	// ASYNC_INDEXING is required by the dynamic index, which only upgrades to hnsw
	// off the async queue. ASYNC_INDEXING_STALE_TIMEOUT keeps a partially filled
	// queue chunk from sitting unindexed for the default interval.
	compose, err := docker.New().
		WithBackendFilesystem().
		WithWeaviateEnv("BACKUP_FILESYSTEM_ALLOWED_PATHS", "/tmp/extra").
		WithText2VecModel2Vec().
		WithWeaviateEnv("BACKUP_MIN_CHUNK_SIZE", "1024").
		WithWeaviateEnv("PERSISTENCE_LSM_MAX_SEGMENT_SIZE", "1024").
		WithWeaviateEnv("ASYNC_INDEXING", "true").
		WithWeaviateEnv("ASYNC_INDEXING_STALE_TIMEOUT", "1s").
		With1NodeCluster().
		WithWeaviateExposeGRPCPort().
		WithWeaviateWithDebugPort().
		Start(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "failed to start docker compose")
	}

	if compose.GetText2VecModel2Vec() == nil {
		return nil, errors.New("text2vec-model2vec container not found - vectorizer may not be available")
	}

	return compose, nil
}

// GetSharedCompose returns the shared Docker compose instance.
// This should only be called after TestMain has completed setup.
func GetSharedCompose() *docker.DockerCompose {
	return sharedCompose
}

// GetWeaviateURI returns the URI of the Weaviate node.
func GetWeaviateURI() string {
	if sharedCompose == nil {
		return os.Getenv(envSharedWeaviateEndpoint)
	}
	return sharedCompose.GetWeaviate().URI()
}
