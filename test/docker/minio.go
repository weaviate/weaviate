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
	"fmt"
	"time"

	dockercontainer "github.com/docker/docker/api/types/container"
	"github.com/docker/go-connections/nat"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	MinIO = "test-minio"
	// MinIOImage runs as a non-root user that cannot write to /data, so
	// callers run it as root.
	MinIOImage = "alpine/minio:RELEASE.2025-10-15T17-29-55Z"
)

func startMinIO(ctx context.Context, networkName string, netOctet int, buckets map[string]string) (*DockerContainer, error) {
	port := nat.Port("9000/tcp")
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        MinIOImage,
			ExposedPorts: []string{"9000/tcp"},
			Name:         minioContainerName(netOctet),
			Hostname:     MinIO,
			AutoRemove:   true,
			Networks:     []string{networkName},
			NetworkAliases: map[string][]string{
				// alias stays MinIO even though the container is named per-process
				networkName: {MinIO},
			},
			Env: map[string]string{
				"MINIO_ROOT_USER":     "aws_access_key",
				"MINIO_ROOT_PASSWORD": "aws_secret_key",
			},
			Cmd: []string{"server", "/data"},
			ConfigModifier: func(c *dockercontainer.Config) {
				c.User = "root"
			},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort(port),
				wait.ForHTTP("/minio/health/ready").WithPort(port),
			).WithDeadline(60 * time.Second),
		},
		Started: true,
		Reuse:   true,
	})
	if err != nil {
		return nil, err
	}

	if len(buckets) > 0 {
		for bName := range buckets {
			if bName == "" {
				continue
			}
			// The image has no mc; MinIO serves each directory under /data as a bucket.
			code, _, err := container.Exec(ctx, []string{"mkdir", "-p", fmt.Sprintf("/data/%s", bName)})
			if err != nil {
				return nil, fmt.Errorf("failed to create bucket %s: %s", bName, err.Error())
			}
			if code != 0 {
				return nil, fmt.Errorf("failed to create bucket %s: mkdir exited with code %d", bName, code)
			}
		}
	}
	uri, err := container.PortEndpoint(ctx, port, "")
	if err != nil {
		return nil, err
	}
	envSettings := make(map[string]string)
	envSettings["BACKUP_S3_ENDPOINT"] = fmt.Sprintf("%s:%s", MinIO, port.Port())
	envSettings["OFFLOAD_S3_ENDPOINT"] = fmt.Sprintf("http://%s:%s", MinIO, port.Port())
	envSettings["BACKUP_S3_USE_SSL"] = "false"
	envSettings["AWS_ACCESS_KEY_ID"] = "aws_access_key"
	envSettings["AWS_SECRET_KEY"] = "aws_secret_key"
	endpoints := make(map[EndpointName]endpoint)
	endpoints[HTTP] = endpoint{port, uri}
	return &DockerContainer{MinIO, endpoints, container, envSettings}, nil
}
