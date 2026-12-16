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
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// StartAt republishes a node's endpoints while StopAt on another goroutine reads them.
func TestContainerEndpointsConcurrentAccess(t *testing.T) {
	c := &DockerContainer{endpoints: map[EndpointName]endpoint{HTTP: {"8080/tcp", "localhost:1"}}}

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 1000 {
			c.setEndpoints(map[EndpointName]endpoint{HTTP: {"8080/tcp", "localhost:2"}})
		}
	})
	wg.Go(func() {
		for range 1000 {
			_ = c.URI()
		}
	})
	wg.Wait()
}

// A survivor that is itself restarting must not end StopAt's wait for the stopped node.
func TestIsNodeHealthySkipsUnreachableSurvivor(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	downURI := down.Listener.Addr().String()
	down.Close()

	starting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":[{"message":"not ready"}]}`)
	}))
	defer starting.Close()
	startingURI := starting.Listener.Addr().String()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"nodes":[{"name":"weaviate-1","status":"HEALTHY"}]}`)
	}))
	defer up.Close()
	upURI := up.Listener.Addr().String()

	tests := []struct {
		name      string
		survivors []string
		want      bool
	}{
		{name: "first survivor down", survivors: []string{downURI, upURI}, want: true},
		{name: "first survivor errors", survivors: []string{startingURI, upURI}, want: true},
		{name: "first survivor up", survivors: []string{upURI, downURI}, want: true},
		{name: "no survivor answers", survivors: []string{downURI}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isNodeHealthy(context.Background(), tt.survivors, "weaviate-1"))
		})
	}
}
