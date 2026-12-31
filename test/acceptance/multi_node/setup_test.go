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

package multi_node

import (
	"os"
	"testing"

	"github.com/weaviate/weaviate/test/docker"
)

// cluster serves every test that can run with the TTL deletion triggered by
// hand. The long schedule keeps the ticker from deleting objects by itself.
var cluster = docker.NewSharedCompose(func() *docker.Compose {
	return docker.New().
		WithWeaviateClusterWithGRPC().
		WithWeaviateEnv("OBJECTS_TTL_DELETE_SCHEDULE", "@every 12h")
})

func TestMain(m *testing.M) {
	os.Exit(docker.RunWithShared(m, cluster))
}
