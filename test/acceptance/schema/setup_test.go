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

package test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/test/docker"
)

const runtimeOverridesPath = "/etc/weaviate/runtime-overrides.yaml"

var (
	// defaultCluster runs without schema limits and defaults, for the tests that
	// check what applies when nothing is configured.
	defaultCluster = docker.NewSharedCompose(func() *docker.Compose {
		return docker.New().
			WithWeaviateClusterWithGRPC().
			WithText2VecGoogle("not-used-vectors-are-supplied").
			WithText2VecOpenAI("", "", "")
	})

	// configuredCluster sets schema limits and defaults. A test that needs other
	// values sets them with overrideConfig.
	configuredCluster = docker.NewSharedCompose(func() *docker.Compose {
		return docker.New().
			WithWeaviateCluster(3).
			WithWeaviateEnv("MAXIMUM_ALLOWED_COLLECTIONS_COUNT", "3").
			WithWeaviateEnv("DEFAULT_SHARDING_COUNT", "12").
			WithWeaviateEnv("DEFAULT_QUANTIZATION", "rq-8").
			WithWeaviateEnv("ASYNC_INDEXING", "true").
			WithWeaviateEnv("PROMETHEUS_MONITORING_ENABLED", "true").
			WithWeaviateEnv("RUNTIME_OVERRIDES_ENABLED", "true").
			WithWeaviateEnv("RUNTIME_OVERRIDES_PATH", runtimeOverridesPath).
			WithWeaviateEnv("RUNTIME_OVERRIDES_LOAD_INTERVAL", "1s").
			WithWeaviateFiles(testcontainers.ContainerFile{
				Reader:            strings.NewReader(""),
				ContainerFilePath: runtimeOverridesPath,
				FileMode:          0o644,
			})
	})
)

func TestMain(m *testing.M) {
	os.Exit(docker.RunWithShared(m, defaultCluster, configuredCluster))
}

// overrideConfig sets one runtime override on every node of configuredCluster
// until the test ends. It returns once every node has loaded the override.
func overrideConfig(t *testing.T, compose *docker.DockerCompose, yaml string) {
	t.Helper()
	// A write that fails can leave the override on some nodes, so the cleanup is
	// registered first.
	t.Cleanup(func() { writeOverrides(t, compose, "") })
	writeOverrides(t, compose, yaml)
}

func writeOverrides(t *testing.T, compose *docker.DockerCompose, yaml string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	for node := 1; node <= 3; node++ {
		exitCode, _, err := compose.GetWeaviateNode(node).Container().Exec(ctx, []string{
			"sh", "-c", fmt.Sprintf("printf '%%s' '%s' > %s", yaml, runtimeOverridesPath),
		})
		require.NoError(t, err)
		require.Equal(t, 0, exitCode, "write overrides on node %d", node)
	}

	// The metric carries the hash of the file whose values are in effect.
	loaded := fmt.Sprintf("wget -qO- localhost:2112/metrics | grep -q 'weaviate_runtime_config_hash.*%x'", sha256.Sum256([]byte(yaml)))
	for node := 1; node <= 3; node++ {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			exitCode, _, err := compose.GetWeaviateNode(node).Container().Exec(ctx, []string{"sh", "-c", loaded})
			assert.NoError(c, err)
			assert.Equal(c, 0, exitCode, "node %d has not loaded the overrides %q", node, yaml)
		}, 30*time.Second, 200*time.Millisecond)
	}
}
