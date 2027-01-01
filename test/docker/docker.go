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

package docker

import (
	"bufio"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// nodeReadinessTimeout replaces the testcontainers default of 60s, which a node
// replaying a large commit log routinely exceeds.
const nodeReadinessTimeout = 120 * time.Second

type DockerCompose struct {
	network    *testcontainers.DockerNetwork
	netOctet   int // second octet of this cluster's subnet (10.<netOctet>.0.0/16)
	containers []*DockerContainer
	// weaviate nodes mount a data volume, see WithWeaviateDataVolumes
	dataVolumes bool
}

func (d *DockerCompose) Containers() []*DockerContainer {
	return d.containers
}

// DumpWeaviateLogs writes the last `tail` log lines of every weaviate node to w.
// Call from TestMain on failure to capture the leader side; the start-failure
// dump only covers boot crashes, not mid-test misbehavior.
func (d *DockerCompose) DumpWeaviateLogs(ctx context.Context, w io.Writer, tail int) {
	// crash traces can run to thousands of lines (full goroutine dumps);
	// bound the per-node dump so a marker-triggered dump can't flood CI.
	const dumpCeiling = 6000

	for _, c := range d.containers {
		if !strings.HasPrefix(c.name, "weaviate") {
			continue
		}

		header := fmt.Sprintf("--- %s", c.name)
		if ep, ok := c.getEndpoints()[HTTP]; ok {
			header += fmt.Sprintf(" (http %s)", ep.uri)
		}
		if state, err := c.container.State(ctx); err != nil {
			header += fmt.Sprintf(" state-unavailable=%q", err.Error())
		} else {
			header += fmt.Sprintf(" status=%s exitCode=%d oomKilled=%v", state.Status, state.ExitCode, state.OOMKilled)
		}

		reader, err := c.container.Logs(ctx)
		if err != nil {
			fmt.Fprintf(w, "%s logs unavailable: %v ---\n", header, err)
			continue
		}
		logs, _ := io.ReadAll(reader)
		reader.Close()
		lines := strings.Split(string(logs), "\n")

		start := dumpWindowStart(lines, tail, dumpCeiling)
		fmt.Fprintf(w, "%s logs (%d of %d lines) ---\n%s\n", header, len(lines)-start, len(lines), strings.Join(lines[start:], "\n"))
	}
}

func dumpWindowStart(lines []string, tail, ceiling int) int {
	start := len(lines) - tail
	for i, line := range lines {
		if strings.Contains(line, "panic:") || strings.Contains(line, "fatal error:") || strings.Contains(line, "WARNING: DATA RACE") {
			// back up a little so the lines leading into the crash are visible
			if i-20 < start {
				start = i - 20
			}
			break
		}
	}
	if start < len(lines)-ceiling {
		start = len(lines) - ceiling
	}
	if start < 0 {
		start = 0
	}
	return start
}

// terminateStopTimeout bounds the graceful stop before a container is killed
// and removed. Terminate keeps only a panic trace from the log, so it does not
// wait for a slow graceful shutdown.
const terminateStopTimeout = time.Second

// panicTraceLines caps the trace in the error, since a restarted node logs its
// next run right after the trace.
const panicTraceLines = 100

var errNodePanicked = errors.New("weaviate node panicked")

// findPanicTrace returns the first runtime panic or fatal error in logs, or ""
// if there is none. The Go runtime starts that line with the marker, while a
// recovered panic is logged with the marker inside a log entry.
func findPanicTrace(logs io.Reader) (string, error) {
	var trace []string
	r := bufio.NewReader(logs)
	for len(trace) < panicTraceLines {
		line, err := r.ReadString('\n')
		if len(trace) > 0 || strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: ") {
			trace = append(trace, line)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
	}
	return strings.Join(trace, ""), nil
}

// checkNoPanic returns errNodePanicked with the trace if the container's log
// holds a panic. Docker keeps the log across stop and start, so one call covers
// every run of the container.
func (d *DockerContainer) checkNoPanic(ctx context.Context) error {
	logs, err := d.container.Logs(ctx)
	if err != nil {
		return fmt.Errorf("cannot read log of %s: %w", d.name, err)
	}
	defer logs.Close()
	trace, err := findPanicTrace(logs)
	if err != nil {
		return fmt.Errorf("cannot read log of %s: %w", d.name, err)
	}
	if trace != "" {
		return fmt.Errorf("%s: %w:\n%s", d.name, errNodePanicked, trace)
	}
	return nil
}

// Terminate removes all containers concurrently, then the network. It returns
// an error with the trace if a weaviate node panicked, even if the node was
// started again.
func (d *DockerCompose) Terminate(ctx context.Context) error {
	errs := make([]error, len(d.containers)+1)
	panics := make([]error, len(d.containers))
	eg := enterrors.NewErrorGroupWrapper(logrus.New())
	for i, c := range d.containers {
		eg.Go(func() error {
			var stopErr error
			if strings.HasPrefix(c.name, "weaviate") {
				// Stop first, so the log also holds a panic during shutdown.
				timeout := terminateStopTimeout
				stopErr = c.container.Stop(ctx, &timeout)
				panics[i] = c.checkNoPanic(ctx)
			}
			terminateErr := testcontainers.TerminateContainer(c.container,
				testcontainers.StopContext(ctx), testcontainers.StopTimeout(terminateStopTimeout))
			if err := stderrors.Join(stopErr, terminateErr); err != nil {
				errs[i] = errors.Wrapf(err, "cannot terminate: %v", c.name)
			}
			return nil
		})
	}
	eg.Wait()
	if d.network != nil {
		if err := d.network.Remove(ctx); err != nil {
			errs[len(d.containers)] = errors.Wrapf(err, "cannot remove network")
		}
	}
	return stderrors.Join(append(panics, errs...)...)
}

func (d *DockerCompose) Stop(ctx context.Context, container string, timeout *time.Duration) error {
	for _, c := range d.containers {
		if c.name == container {
			if err := c.container.Stop(ctx, timeout); err != nil {
				return fmt.Errorf("cannot stop %q: %w", c.name, err)
			}
			break
		}
	}
	return nil
}

func (d *DockerCompose) TerminateContainer(ctx context.Context, container string) error {
	for idx, c := range d.containers {
		if c.name == container {
			if err := testcontainers.TerminateContainer(c.container, testcontainers.StopContext(ctx)); err != nil {
				return fmt.Errorf("cannot stop %q: %w", c.name, err)
			}
			d.containers = append(d.containers[:idx], d.containers[idx+1:]...)
			break
		}
	}
	return nil
}

func (d *DockerCompose) Start(ctx context.Context, container string) error {
	idx := -1
	for i, c := range d.containers {
		if c.name == container {
			idx = i
			break
		}
	}
	if idx == -1 {
		return fmt.Errorf("container %q does not exist ", container)
	}
	return d.StartAt(ctx, idx)
}

func (d *DockerCompose) StopAt(ctx context.Context, nodeIndex int, timeout *time.Duration) error {
	if nodeIndex >= len(d.containers) {
		return fmt.Errorf("node index: %v is greater than available nodes: %v", nodeIndex, len(d.containers))
	}
	stoppedNode := d.containers[nodeIndex]
	if err := stoppedNode.container.Stop(ctx, timeout); err != nil {
		return err
	}

	// Poll a surviving node's /v1/nodes endpoint until the stopped node is no
	// longer reported as HEALTHY. This replaces a hardcoded 3s sleep and adapts
	// to the actual memberlist failure detection speed.
	stoppedHostname := stoppedNode.name
	var survivorURIs []string
	for i, c := range d.containers {
		// Sidecars such as MinIO have an HTTP endpoint too, but no /v1/nodes.
		if i != nodeIndex && strings.HasPrefix(c.name, "weaviate") {
			if uri, ok := c.getEndpoints()[HTTP]; ok {
				survivorURIs = append(survivorURIs, uri.uri)
			}
		}
	}
	if len(survivorURIs) > 0 {
		pollCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		for {
			if pollCtx.Err() != nil {
				return fmt.Errorf("StopAt[%s]: timed out after 30s waiting for node to be detected as down (polled via %v, ctx err: %w)",
					stoppedHostname, survivorURIs, pollCtx.Err())
			}
			// /v1/nodes can hang while the survivors still dial the stopped node, so
			// a request cut off by its timeout is retried.
			reqCtx, cancelReq := context.WithTimeout(pollCtx, time.Second)
			healthy := isNodeHealthy(reqCtx, survivorURIs, stoppedHostname)
			cutOff := reqCtx.Err() != nil
			cancelReq()
			if !healthy && !cutOff {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	return nil
}

// isNodeHealthy asks every survivor at once, each under ctx's full deadline, and
// reports whether the first to answer lists nodeName as HEALTHY on /v1/nodes.
// It returns false if no survivor answers.
func isNodeHealthy(ctx context.Context, survivorURIs []string, nodeName string) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type status struct{ healthy, answered bool }
	statuses := make(chan status, len(survivorURIs))
	for _, uri := range survivorURIs {
		enterrors.GoWrapper(func() {
			healthy, answered := nodeStatus(ctx, uri, nodeName)
			statuses <- status{healthy, answered}
		}, logrus.New())
	}
	for range survivorURIs {
		if s := <-statuses; s.answered {
			return s.healthy
		}
	}
	return false
}

// nodeStatus reports whether survivorURI lists nodeName as HEALTHY on
// /v1/nodes. answered is false if the survivor gave no valid answer.
func nodeStatus(ctx context.Context, survivorURI, nodeName string) (healthy, answered bool) {
	u := url.URL{Scheme: "http", Host: survivorURI, Path: "/v1/nodes"}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return false, false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, false
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, false
	}
	var result struct {
		Nodes []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return false, false
	}
	for _, n := range result.Nodes {
		if n.Name == nodeName {
			return n.Status == "HEALTHY", true
		}
	}
	return false, true // node not in list = not healthy
}

func (d *DockerCompose) StartAt(ctx context.Context, nodeIndex int) error {
	if nodeIndex >= len(d.containers) {
		return errors.Errorf("node index is greater than available nodes")
	}

	c := d.containers[nodeIndex]
	if err := c.container.Start(ctx); err != nil {
		return fmt.Errorf("cannot start container at index %d : %w", nodeIndex, err)
	}

	endPoints := map[EndpointName]endpoint{}
	for name, e := range c.getEndpoints() {
		newURI, err := c.container.PortEndpoint(context.Background(), e.port, "")
		if err != nil {
			return fmt.Errorf("failed to get new uri for container %q: %w", c.name, err)
		}
		endPoints[name] = endpoint{e.port, newURI}
	}
	// Published before the readiness wait: a wait that times out must not leave
	// callers holding the ports the container had before it was stopped.
	c.setEndpoints(endPoints)

	if e, ok := endPoints[HTTP]; ok {
		waitStrategy := wait.ForHTTP("/v1/.well-known/ready").WithPort(e.port).
			WithStartupTimeout(nodeReadinessTimeout)
		if err := waitStrategy.WaitUntilReady(ctx, c.container); err != nil {
			return fmt.Errorf("StartAt[%s]: readiness check /v1/.well-known/ready failed: %w",
				c.name, err)
		}
	}
	return nil
}

// RestartAt restarts a container via `docker restart` and waits for
// /v1/.well-known/ready. timeout=nil uses Docker's default SIGTERM grace;
// &zero forces SIGKILL. See weaviate/0-weaviate-issues#254.
func (d *DockerCompose) RestartAt(ctx context.Context, nodeIndex int, timeout *time.Duration) error {
	if nodeIndex >= len(d.containers) {
		return errors.Errorf("node index is greater than available nodes")
	}
	c := d.containers[nodeIndex]
	containerID := c.container.GetContainerID()

	args := []string{"restart"}
	if timeout != nil {
		if *timeout < 0 {
			return fmt.Errorf("RestartAt[%s]: negative timeout %s", c.name, *timeout)
		}
		// docker -t is integer seconds. Round a non-zero sub-second
		// timeout up to 1s — truncating e.g. 500ms to 0 would force an
		// unintended SIGKILL. An explicit 0 stays 0 (intentional SIGKILL).
		secs := int(timeout.Seconds())
		if *timeout > 0 && secs == 0 {
			secs = 1
		}
		args = append(args, "-t", fmt.Sprintf("%d", secs))
	}
	args = append(args, containerID)
	cmd := exec.CommandContext(ctx, "docker", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("RestartAt[%s]: docker restart %s failed: %w (output: %s)",
			c.name, containerID, err, string(out))
	}

	endPoints := map[EndpointName]endpoint{}
	for name, e := range c.getEndpoints() {
		newURI, err := c.container.PortEndpoint(ctx, e.port, "")
		if err != nil {
			return fmt.Errorf("RestartAt[%s]: failed to resolve port %s: %w",
				c.name, e.port, err)
		}
		endPoints[name] = endpoint{e.port, newURI}
	}
	// Published before the readiness wait: a wait that times out must not leave
	// callers holding the ports the container had before it was restarted.
	c.setEndpoints(endPoints)

	if e, ok := endPoints[HTTP]; ok {
		waitStrategy := wait.ForHTTP("/v1/.well-known/ready").WithPort(e.port).
			WithStartupTimeout(nodeReadinessTimeout)
		if err := waitStrategy.WaitUntilReady(ctx, c.container); err != nil {
			return fmt.Errorf("RestartAt[%s]: readiness check /v1/.well-known/ready failed: %w",
				c.name, err)
		}
	}
	return nil
}

// SetLicenseKeyFileAt overwrites the license key file of a WithLicenseKeyFile
// node. The node reads the new key when RestartAt next restarts it.
func (d *DockerCompose) SetLicenseKeyFileAt(ctx context.Context, nodeIndex int, key string) error {
	if nodeIndex >= len(d.containers) {
		return errors.Errorf("node index is greater than available nodes")
	}
	c := d.containers[nodeIndex]
	if err := c.container.CopyToContainer(ctx, []byte(key), licenseKeyFilePath, 0o644); err != nil {
		return fmt.Errorf("SetLicenseKeyFileAt[%s]: %w", c.name, err)
	}
	return nil
}

// weaviateNodeIndex resolves the containers-slice position of weaviate node n
// (0-based, matching the weaviate-<n> container name) so callers are unaffected
// by sidecar containers (e.g. MinIO) that may precede the cluster nodes in the
// slice. Note GetWeaviateNode counts from 1 instead.
func (d *DockerCompose) weaviateNodeIndex(n int) (int, error) {
	name := fmt.Sprintf("weaviate-%d", n)
	for i, c := range d.containers {
		if c.name == name {
			return i, nil
		}
	}
	return -1, fmt.Errorf("weaviate node %d (%q) not found", n, name)
}

// StopNode stops the weaviate node named weaviate-<n> (0-based name suffix,
// unlike GetWeaviateNode which is 1-based).
func (d *DockerCompose) StopNode(ctx context.Context, n int, timeout *time.Duration) error {
	idx, err := d.weaviateNodeIndex(n)
	if err != nil {
		return err
	}
	return d.StopAt(ctx, idx, timeout)
}

// StartNode starts the weaviate node named weaviate-<n> (0-based name suffix,
// unlike GetWeaviateNode which is 1-based), re-mapping its endpoints.
func (d *DockerCompose) StartNode(ctx context.Context, n int) error {
	idx, err := d.weaviateNodeIndex(n)
	if err != nil {
		return err
	}
	return d.StartAt(ctx, idx)
}

// RestartNode is RestartAt for the weaviate node named weaviate-<n> (0-based
// name suffix, unlike GetWeaviateNode which is 1-based).
func (d *DockerCompose) RestartNode(ctx context.Context, n int, timeout *time.Duration) error {
	idx, err := d.weaviateNodeIndex(n)
	if err != nil {
		return err
	}
	return d.RestartAt(ctx, idx, timeout)
}

// ReplaceNodeWithEnv replaces the weaviate node named weaviate-<n> (0-based
// name suffix, unlike GetWeaviateNode which is 1-based) with a new container,
// like a Kubernetes rolling update. As at cluster start, the image comes from
// resolveWeaviateImage. The new container gets the old env with set applied on
// top. It keeps the old hostname, IP, and data volume, so the node keeps its
// data and Raft identity. The cluster must be built with
// WithWeaviateDataVolumes. Files and the host gateway are not carried over.
func (d *DockerCompose) ReplaceNodeWithEnv(ctx context.Context, n int, set map[string]string) error {
	if !d.dataVolumes {
		return errors.New("ReplaceNodeWithEnv: cluster not built with WithWeaviateDataVolumes")
	}
	idx, err := d.weaviateNodeIndex(n)
	if err != nil {
		return err
	}
	old := d.containers[idx]
	image, err := resolveWeaviateImage(ctx)
	if err != nil {
		return fmt.Errorf("ReplaceNodeWithEnv[%s]: %w", old.name, err)
	}
	if err := d.StopAt(ctx, idx, nil); err != nil {
		return fmt.Errorf("ReplaceNodeWithEnv[%s]: stop: %w", old.name, err)
	}
	// Removing the old container deletes its log, so Terminate cannot check it.
	if err := old.checkNoPanic(ctx); err != nil {
		return fmt.Errorf("ReplaceNodeWithEnv[%s]: %w", old.name, err)
	}
	// Remove the old container first: the new one reuses its hostname alias
	// and static IP. Removing a container keeps its named volumes.
	if err := testcontainers.TerminateContainer(old.container, testcontainers.StopContext(ctx)); err != nil {
		return fmt.Errorf("ReplaceNodeWithEnv[%s]: remove old container: %w", old.name, err)
	}

	env := maps.Clone(old.envSettings)
	maps.Copy(env, set)
	_, hasGRPC := old.getEndpoints()[GRPC]
	_, hasDebug := old.getEndpoints()[DEBUG]
	_, hasRaft := old.getEndpoints()[RAFT]
	// Modules are not passed: the cloned env already carries ENABLE_MODULES.
	c, err := startWeaviate(ctx, nil /* enableModules */, env,
		d.network.Name, d.netOctet, image, old.name, hasGRPC, hasDebug, hasRaft,
		false /* tmpfsData */, "/v1/.well-known/ready" /* wellKnownEndpoint */, nil /* files */, false /* hostGateway */, true /* dataVolume */)
	if err != nil {
		return fmt.Errorf("ReplaceNodeWithEnv[%s]: %w", old.name, err)
	}
	d.containers[idx] = c
	return nil
}

// EnsureRunning starts the weaviate node named weaviate-<n> (0-based name
// suffix, unlike GetWeaviateNode which is 1-based) if it is not currently
// running; a no-op when the node is already up.
func (d *DockerCompose) EnsureRunning(ctx context.Context, n int) error {
	idx, err := d.weaviateNodeIndex(n)
	if err != nil {
		return err
	}
	state, err := d.containers[idx].container.State(ctx)
	if err != nil {
		return err
	}
	if state.Running {
		return nil
	}
	return d.StartAt(ctx, idx)
}

func (d *DockerCompose) ContainerURI(index int) string {
	return d.containers[index].URI()
}

func (d *DockerCompose) ContainerAt(index int) (*DockerContainer, error) {
	if index > len(d.containers) {
		return nil, fmt.Errorf("container at index %d does not exit", index)
	}
	return d.containers[index], nil
}

func (d *DockerCompose) GetMinIO() *DockerContainer {
	return d.getContainerByName(MinIO)
}

func (d *DockerCompose) StopMinIO(ctx context.Context) error {
	minio := d.getContainerByName(MinIO)

	return minio.container.Stop(ctx, nil)
}

// PauseMinIO freezes MinIO's processes, so a request to it hangs until the caller's
// own deadline rather than being refused. UnpauseMinIO reverses it, which is what
// makes this usable on a shared compose: StopMinIO cannot be undone, because the
// container is created with AutoRemove and a stop deletes it.
func (d *DockerCompose) PauseMinIO(ctx context.Context) error {
	return d.pauseMinIO(ctx, "pause")
}

// UnpauseMinIO resumes a MinIO paused by PauseMinIO, keeping its container, network
// alias, and published port.
func (d *DockerCompose) UnpauseMinIO(ctx context.Context) error {
	return d.pauseMinIO(ctx, "unpause")
}

func (d *DockerCompose) pauseMinIO(ctx context.Context, action string) error {
	minio := d.getContainerByName(MinIO)
	if minio == nil {
		return fmt.Errorf("container with name %s was not found", MinIO)
	}

	containerID := minio.container.GetContainerID()
	cmd := exec.CommandContext(ctx, "docker", action, containerID)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s %s failed: %w (output: %s)", action, containerID, err, string(out))
	}
	return nil
}

func (d *DockerCompose) GetGCS() *DockerContainer {
	return d.getContainerByName(GCS)
}

func (d *DockerCompose) GetAzurite() *DockerContainer {
	return d.getContainerByName(Azurite)
}

func (d *DockerCompose) GetWeaviate() *DockerContainer {
	return d.getContainerByName(Weaviate0)
}

func (d *DockerCompose) GetWeaviateNode2() *DockerContainer {
	return d.getContainerByName(Weaviate1)
}

func (d *DockerCompose) GetWeaviateNode3() *DockerContainer {
	return d.getContainerByName(Weaviate2)
}

func (d *DockerCompose) GetWeaviateNode(n int) *DockerContainer {
	return d.getContainerByName(fmt.Sprintf("weaviate-%d", n-1))
}

func (d *DockerCompose) GetText2VecTransformers() *DockerContainer {
	return d.getContainerByName(Text2VecTransformers)
}

func (d *DockerCompose) GetText2VecModel2Vec() *DockerContainer {
	return d.getContainerByName(Text2VecModel2Vec)
}

func (d *DockerCompose) GetText2VecContextionary() *DockerContainer {
	return d.getContainerByName(Text2VecContextionary)
}

func (d *DockerCompose) GetQnATransformers() *DockerContainer {
	return d.getContainerByName(QnATransformers)
}

func (d *DockerCompose) GetOllamaVectorizer() *DockerContainer {
	return d.getContainerByName(OllamaVectorizer)
}

func (d *DockerCompose) GetOllamaGenerative() *DockerContainer {
	return d.getContainerByName(OllamaGenerative)
}

func (d *DockerCompose) GetMockOIDC() *DockerContainer {
	return d.getContainerByName(MockOIDC)
}

func (d *DockerCompose) GetMockOIDCHelper() *DockerContainer {
	return d.getContainerByName(MockOIDCHelper)
}

func (d *DockerCompose) getContainerByName(name string) *DockerContainer {
	for _, c := range d.containers {
		if c.name == name {
			return c
		}
	}
	return nil
}

// DisconnectFromNetwork disconnects a container from the network by its index
func (d *DockerCompose) DisconnectFromNetwork(ctx context.Context, containerName string) error {
	container := d.getContainerByName(containerName)
	if container == nil {
		return fmt.Errorf("container with name %s was not found", containerName)
	}

	if d.network == nil {
		return fmt.Errorf("network is nil")
	}

	// Get the network name
	networkName := d.network.Name
	// Get the container ID
	containerID := container.container.GetContainerID()

	// Execute docker network disconnect command
	cmd := exec.CommandContext(ctx, "docker", "network", "disconnect", networkName, containerID)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("failed to disconnect container %s (id: %s) from network: %w", container.name, containerID, err)
	}
	// sleep to make sure that the off node is detected by memberlist and marked failed
	time.Sleep(3 * time.Second)
	return nil
}

// ConnectToNetwork connects a container to the network by its index
func (d *DockerCompose) ConnectToNetwork(ctx context.Context, containerName string) error {
	container := d.getContainerByName(containerName)
	if container == nil {
		return fmt.Errorf("container with name %s was not found", containerName)
	}

	if d.network == nil {
		return fmt.Errorf("network is nil")
	}

	// Get the network name
	networkName := d.network.Name
	// Get the container ID
	containerID := container.container.GetContainerID()

	// Execute docker network connect command. If the container has a static IP,
	// pass --ip to preserve it — otherwise Docker assigns a new IP and Raft/memberlist
	// can't resolve the rejoining node.
	args := []string{"network", "connect"}
	if ip := staticIPForHostname(d.netOctet, container.name); ip != "" {
		args = append(args, "--ip", ip)
	}
	args = append(args, networkName, containerID)
	cmd := exec.CommandContext(ctx, "docker", args...)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("failed to connect container %s (id: %s) to network: %w", container.name, containerID, err)
	}

	// sleep to make sure that the off node is detected by memberlist and connected to the network
	time.Sleep(3 * time.Second)
	return nil
}
