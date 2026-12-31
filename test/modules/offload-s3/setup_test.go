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
	"os"
	"testing"

	"github.com/weaviate/weaviate/test/docker"
)

const offloadBucket = "offloading"

// cluster serves every test that needs a three-node cluster with a reachable
// provider. The compose creates the bucket in MinIO, so with auto-create off
// the tests also cover a bucket that Weaviate did not create.
var cluster = docker.NewSharedCompose(func() *docker.Compose {
	return docker.New().
		WithOffloadS3(offloadBucket, "us-west-1").
		WithWeaviateEnv("OFFLOAD_S3_BUCKET_AUTO_CREATE", "false").
		WithText2VecModel2Vec().
		WithWeaviateClusterWithGRPC()
})

func TestMain(m *testing.M) {
	os.Exit(docker.RunWithShared(m, cluster))
}

// useCluster returns the shared cluster and sets the credentials that the
// MinIO client of the delete tests reads. Collection names must differ between
// tests, because objects a test leaves in the bucket stay there.
func useCluster(t *testing.T) *docker.DockerCompose {
	t.Helper()
	t.Setenv(envS3AccessKey, s3BackupJourneyAccessKey)
	t.Setenv(envS3SecretKey, s3BackupJourneySecretKey)
	return cluster.Use(t)
}
