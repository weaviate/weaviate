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
	"bytes"
	"context"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	Weaviate0      = "weaviate-0"
	Weaviate1      = "weaviate-1"
	Weaviate2      = "weaviate-2"
	SecondWeaviate = "second-weaviate"
)

func startWeaviate(ctx context.Context,
	enableModules []string,
	extraEnvSettings map[string]string, networkName string, netOctet int,
	weaviateImage, hostname string,
	exposeGRPCPort, exposeDebugPort, exposeRaftPorts, tmpfsData bool,
	wellKnownEndpoint string,
	files []testcontainers.ContainerFile,
	hostGateway, dataVolume bool,
) (*DockerContainer, error) {
	fromDockerFile := testcontainers.FromDockerfile{}
	if len(weaviateImage) == 0 {
		path, err := os.Getwd()
		if err != nil {
			return nil, err
		}
		getContextPath := func(path string) string {
			if strings.Contains(path, "test/acceptance_with_go_client") {
				return path[:strings.Index(path, "/test/acceptance_with_go_client")]
			}
			if strings.Contains(path, "test/acceptance") {
				return path[:strings.Index(path, "/test/acceptance")]
			}
			return path[:strings.Index(path, "/test/modules")]
		}
		targetArch := runtime.GOARCH
		gitHashBytes, err := exec.Command("git", "rev-parse", "--short", "HEAD").CombinedOutput()
		if err != nil {
			return nil, err
		}
		gitHash := strings.ReplaceAll(string(gitHashBytes), "\n", "")
		contextPath := getContextPath(path)
		fromDockerFile = testcontainers.FromDockerfile{
			Context:    contextPath,
			Dockerfile: "Dockerfile",
			BuildArgs: map[string]*string{
				"TARGETARCH":   &targetArch,
				"GIT_REVISION": &gitHash,
			},
			PrintBuildLog: true,
			KeepImage:     false,
		}
	}
	containerName := Weaviate0
	if hostname != "" {
		containerName = hostname
	}
	env := map[string]string{
		"AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED": "true",
		"LOG_LEVEL":                         "debug",
		"QUERY_DEFAULTS_LIMIT":              "20",
		"PERSISTENCE_DATA_PATH":             "./data",
		"MEMBERLIST_FAST_FAILURE_DETECTION": "true",
		"DISABLE_TELEMETRY":                 "true",
		"RAFT_DRAIN_SLEEP":                  "1ms", // almost as no sleep, no 0 because will fail validation
		"RAFT_TIMEOUTS_MULTIPLIER":          "1",   // force raft timeouts to 1 to not affect tests which does do heavy restarts
		"DEBUG_ENDPOINTS_ENABLED":           "true",
		// Without this, GoWrapper recovers a server panic and only logs it, so a test can pass despite it.
		"DISABLE_RECOVERY_ON_PANIC": "true",
	}
	// Forward replication gRPC flag from host env if set (for CI matrix testing)
	if v := os.Getenv("REPLICATION_GRPC_ENABLED"); v != "" {
		env["REPLICATION_GRPC_ENABLED"] = v
	}
	if len(enableModules) > 0 {
		env["ENABLE_MODULES"] = strings.Join(enableModules, ",")
	}
	for key, value := range extraEnvSettings {
		env[key] = value
	}

	httpPort := "8080/tcp"
	exposedPorts := []string{"8080/tcp"}
	waitStrategies := []wait.Strategy{
		wait.ForListeningPort(httpPort),
		wait.ForHTTP(wellKnownEndpoint).WithPort(httpPort),
	}

	// Expose the cluster API port (CLUSTER_DATA_BIND_PORT) if configured.
	// This allows tests to access /v1/cluster/* endpoints from the host.
	var (
		clusterPort     string
		hasClusterPort  bool
		clusterPortStr  string
		clusterPortSpec string
	)
	if p, ok := env["CLUSTER_DATA_BIND_PORT"]; ok && p != "" {
		clusterPortStr = p
		clusterPortSpec = fmt.Sprintf("%s/tcp", clusterPortStr)
		clusterPort = clusterPortSpec
		exposedPorts = append(exposedPorts, clusterPortSpec)
		// Wait until the cluster API port is listening as well, so tests don't race it.
		waitStrategies = append(waitStrategies, wait.ForListeningPort(clusterPort))
		hasClusterPort = true
	}
	grpcPort := "50051/tcp"
	if exposeGRPCPort {
		exposedPorts = append(exposedPorts, "50051/tcp")
		waitStrategies = append(waitStrategies, wait.ForListeningPort(grpcPort))
	}
	debugPort := "6060/tcp"
	if exposeDebugPort {
		exposedPorts = append(exposedPorts, "6060/tcp")
		waitStrategies = append(waitStrategies, wait.ForListeningPort(debugPort))
	}
	raftPort, raftRPCPort := "8300/tcp", "8301/tcp"
	if exposeRaftPorts {
		exposedPorts = append(exposedPorts, raftPort, raftRPCPort)
		waitStrategies = append(waitStrategies, wait.ForListeningPort(raftPort), wait.ForListeningPort(raftRPCPort))
	}
	// Opt-in tmpfs at /data: stop unmounts it, start gets a fresh empty one.
	var tmpfs map[string]string
	if tmpfsData {
		tmpfs = map[string]string{"/data": ""}
	}
	req := testcontainers.ContainerRequest{
		FromDockerfile: fromDockerFile,
		Image:          weaviateImage,
		Hostname:       containerName,
		Networks:       []string{networkName},
		NetworkAliases: map[string][]string{
			networkName: {containerName},
		},
		ExposedPorts: exposedPorts,
		WaitingFor:   wait.ForAll(waitStrategies...),
		Env:          env,
		Files:        files,
		Tmpfs:        tmpfs,
		LifecycleHooks: []testcontainers.ContainerLifecycleHooks{
			{
				// Use wait strategies as part of the lifecycle hooks as this gets propagated to the underlying container,
				// which survives stop/start commands
				PostStarts: []testcontainers.ContainerHook{
					func(ctx context.Context, container testcontainers.Container) error {
						for _, waitStrategy := range waitStrategies {
							if err := func() error {
								ctx, cancel := context.WithTimeout(ctx, 180*time.Second)
								defer cancel()

								return waitStrategy.WaitUntilReady(ctx, container)
							}(); err != nil {
								return fmt.Errorf("startWeaviate(%s): PostStart wait failed: %w", containerName, err)
							}
						}
						return nil
					},
				},
			},
		},
	}
	if ip := staticIPForHostname(netOctet, containerName); ip != "" && networkName != "" {
		req.EndpointSettingsModifier = func(settings map[string]*dockernetwork.EndpointSettings) {
			s := settings[networkName]
			s.IPAMConfig = &dockernetwork.EndpointIPAMConfig{
				IPv4Address: netip.MustParseAddr(ip),
			}
		}
	}
	if hostGateway {
		// Map host.docker.internal to the host gateway so container-side clients
		// can reach a server on the test host. A plain extra-host entry, so it
		// survives container Stop/Start (unlike testcontainers HostAccessPorts).
		req.HostConfigModifier = func(hc *container.HostConfig) {
			hc.ExtraHosts = append(hc.ExtraHosts, "host.docker.internal:host-gateway")
		}
	}
	if dataVolume {
		// In the image, PERSISTENCE_DATA_PATH (./data) resolves to /data.
		// Raft state lives under it too. The network name makes the volume
		// name unique per cluster. A replacement container with the same
		// name mounts the same volume.
		req.Mounts = testcontainers.Mounts(testcontainers.VolumeMount(networkName+"-"+containerName, "/data"))
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
		Reuse:            false,
	})
	if err != nil {
		// Capture container logs before terminating — critical for diagnosing
		// startup crashes (exit code 1) where the container is gone by the time
		// test helpers try to read logs.
		if c != nil {
			if reader, logErr := c.Logs(ctx); logErr == nil {
				logs, _ := io.ReadAll(reader)
				reader.Close()
				lines := strings.Split(string(logs), "\n")
				if len(lines) > 50 {
					lines = lines[len(lines)-50:]
				}
				err = fmt.Errorf("%w\n--- %s container logs (last 50 lines) ---\n%s",
					err, containerName, strings.Join(lines, "\n"))
				if trace, traceErr := findPanicTrace(bytes.NewReader(logs)); traceErr == nil && trace != "" {
					err = fmt.Errorf("%w:\n%s\n%w", errNodePanicked, trace, err)
				}
			}
		}
		if terminateErr := testcontainers.TerminateContainer(c); terminateErr != nil {
			return nil, fmt.Errorf("startWeaviate(%s): container create/start failed: %w: failed to terminate: %w", containerName, err, terminateErr)
		}
		return nil, fmt.Errorf("startWeaviate(%s): container create/start failed: %w", containerName, err)
	}
	httpUri, err := c.PortEndpoint(ctx, httpPort, "")
	if err != nil {
		return nil, fmt.Errorf("startWeaviate(%s): get HTTP endpoint: %w", containerName, err)
	}
	endpoints := make(map[EndpointName]endpoint)
	endpoints[HTTP] = endpoint{httpPort, httpUri}
	endpoints[MCP] = endpoint{httpPort, fmt.Sprintf("%s/v1/mcp", httpUri)}

	// Map the cluster API endpoint if the port is exposed.
	if hasClusterPort {
		clusterURI, err := c.PortEndpoint(ctx, clusterPort, "")
		if err != nil {
			return nil, fmt.Errorf("startWeaviate(%s): get cluster endpoint: %w", containerName, err)
		}
		endpoints[CLUSTER] = endpoint{clusterPort, clusterURI}
	}
	if exposeGRPCPort {
		grpcUri, err := c.PortEndpoint(ctx, grpcPort, "")
		if err != nil {
			return nil, fmt.Errorf("startWeaviate(%s): get gRPC endpoint: %w", containerName, err)
		}
		endpoints[GRPC] = endpoint{grpcPort, grpcUri}
	}
	if exposeDebugPort {
		debugUri, err := c.PortEndpoint(ctx, debugPort, "")
		if err != nil {
			return nil, fmt.Errorf("startWeaviate(%s): get debug endpoint: %w", containerName, err)
		}
		endpoints[DEBUG] = endpoint{debugPort, debugUri}
	}
	if exposeRaftPorts {
		raftUri, err := c.PortEndpoint(ctx, raftPort, "")
		if err != nil {
			return nil, fmt.Errorf("startWeaviate(%s): get raft endpoint: %w", containerName, err)
		}
		endpoints[RAFT] = endpoint{raftPort, raftUri}
		raftRPCUri, err := c.PortEndpoint(ctx, raftRPCPort, "")
		if err != nil {
			return nil, fmt.Errorf("startWeaviate(%s): get raft rpc endpoint: %w", containerName, err)
		}
		endpoints[RAFTRPC] = endpoint{raftRPCPort, raftRPCUri}
	}
	return &DockerContainer{
		name:        containerName,
		endpoints:   endpoints,
		container:   c,
		envSettings: env,
	}, nil
}
