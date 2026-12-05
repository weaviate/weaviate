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

package backup_restore_staging

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/test/docker"
)

// s3Gate is a host-side proxy in front of MinIO that holds one node's chunk downloads until the test releases them.
type s3Gate struct {
	ln       net.Listener
	srv      *http.Server
	ready    chan struct{}
	upstream *httputil.ReverseProxy

	mu      sync.Mutex
	node    string
	held    chan struct{}
	heldSet bool
	release chan struct{}
}

func newS3Gate(t *testing.T) *s3Gate {
	t.Helper()
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	require.NoError(t, err)
	g := &s3Gate{ln: ln, ready: make(chan struct{})}
	g.srv = &http.Server{Handler: g, ReadHeaderTimeout: time.Minute}
	served := make(chan error, 1)
	go func() { served <- g.srv.Serve(ln) }()
	t.Cleanup(func() {
		g.open()
		require.NoError(t, g.srv.Close())
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("s3 gate: %v", err)
		}
	})
	return g
}

// endpoint is the BACKUP_S3_ENDPOINT that makes a container reach the gate.
func (g *s3Gate) endpoint() string {
	return fmt.Sprintf("host.docker.internal:%d", g.ln.Addr().(*net.TCPAddr).Port)
}

func (g *s3Gate) forwardTo(t *testing.T, minioURI string) {
	t.Helper()
	target, err := url.Parse("http://" + minioURI)
	require.NoError(t, err)
	g.upstream = httputil.NewSingleHostReverseProxy(target)
	close(g.ready)
}

// hold makes every chunk download of node block until open is called.
func (g *s3Gate) hold(node string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.node, g.held, g.heldSet, g.release = node, make(chan struct{}), false, make(chan struct{})
}

// awaitHeld waits until a chunk download of the held node is blocked in the gate.
func (g *s3Gate) awaitHeld(t *testing.T) {
	t.Helper()
	g.mu.Lock()
	held := g.held
	g.mu.Unlock()
	require.NotNil(t, held, "nothing is held")
	select {
	case <-held:
	case <-time.After(restoreDeadline):
		require.FailNow(t, "the held node never downloaded a chunk")
	}
}

// open lets every held and future download through.
func (g *s3Gate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.release != nil {
		close(g.release)
	}
	g.node, g.held, g.heldSet, g.release = "", nil, false, nil
}

func (g *s3Gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	select {
	case <-g.ready:
	case <-r.Context().Done():
		return
	}
	if release := g.holdFor(r); release != nil {
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
	}
	g.upstream.ServeHTTP(w, r)
}

func (g *s3Gate) holdFor(r *http.Request) chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.node == "" || r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "/"+g.node+"/") || !strings.Contains(r.URL.Path, "/chunk-") {
		return nil
	}
	if !g.heldSet {
		g.heldSet = true
		close(g.held)
	}
	return g.release
}

// newGatedCluster starts a three-node S3 cluster whose backup traffic goes through an s3Gate.
func newGatedCluster(t *testing.T, opts ...func(*docker.Compose) *docker.Compose) (*docker.DockerCompose, *s3Gate) {
	t.Helper()
	gate := newS3Gate(t)
	c := docker.New().WithWeaviateCluster(nodeCount).WithBackendS3(s3Bucket, s3Region).
		WithWeaviateHostGateway().WithWeaviateEnv("BACKUP_S3_ENDPOINT", gate.endpoint())
	for _, opt := range opts {
		c = opt(c)
	}
	compose := startCompose(t, c)
	gate.forwardTo(t, compose.GetMinIO().URI())
	return compose, gate
}
