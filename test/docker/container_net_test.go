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
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPickNetOctet(t *testing.T) {
	t.Run("valid SOAK_NET_OCTET wins", func(t *testing.T) {
		t.Setenv("SOAK_NET_OCTET", "42")
		if got := pickNetOctet(); got != 42 {
			t.Fatalf("want 42, got %d", got)
		}
	})
	t.Run("invalid/excluded override falls back to a random in-range octet", func(t *testing.T) {
		for _, v := range []string{"128", "0", "255", "300", "-1", "abc", " 42"} {
			t.Setenv("SOAK_NET_OCTET", v)
			if got := pickNetOctet(); got < 16 || got > 127 {
				t.Fatalf("override %q: fallback octet %d not in [16,127]", v, got)
			}
		}
	})
	t.Run("unset always yields an octet in [16,127]", func(t *testing.T) {
		t.Setenv("SOAK_NET_OCTET", "")
		for i := 0; i < 2000; i++ {
			if got := pickNetOctet(); got < 16 || got > 127 {
				t.Fatalf("random octet %d not in [16,127]", got)
			}
		}
	})
}

// subnet, gateway, node IPs, and MinIO name must all derive from the cluster's
// octet, else the network is broken / MinIO unreachable.
func TestOctetDerivedAddresses(t *testing.T) {
	const octet = 73
	prefix := fmt.Sprintf("10.%d.", octet)
	for name, got := range map[string]string{
		"subnet":    subnetForOctet(octet),
		"gateway":   gatewayForOctet(octet),
		"weaviate0": staticIPForHostname(octet, Weaviate0),
		"weaviate1": staticIPForHostname(octet, Weaviate1),
		"weaviate2": staticIPForHostname(octet, Weaviate2),
	} {
		if !strings.HasPrefix(got, prefix) {
			t.Fatalf("%s=%q does not start with %q", name, got, prefix)
		}
	}
	if got := staticIPForHostname(octet, "not-a-weaviate-node"); got != "" {
		t.Fatalf("non-weaviate static IP should be empty, got %q", got)
	}
	if want := fmt.Sprintf("%s-%d", MinIO, octet); minioContainerName(octet) != want {
		t.Fatalf("minioContainerName(%d)=%q, want %q", octet, minioContainerName(octet), want)
	}
}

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
	starting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, `{"error":[{"message":"not ready"}]}`)
	}))
	defer starting.Close()
	startingURI := starting.Listener.Addr().String()

	stalled := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer stalled.Close()
	stalledURI := stalled.Listener.Addr().String()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"nodes":[{"name":"weaviate-1","status":"HEALTHY"}]}`)
	}))
	defer up.Close()
	upURI := up.Listener.Addr().String()

	// Closed last, so no other server here can take its port.
	down := httptest.NewServer(http.NotFoundHandler())
	downURI := down.Listener.Addr().String()
	down.Close()

	tests := []struct {
		name      string
		survivors []string
		want      bool
	}{
		{name: "first survivor down", survivors: []string{downURI, upURI}, want: true},
		{name: "first survivor errors", survivors: []string{startingURI, upURI}, want: true},
		{name: "first survivor stalls", survivors: []string{stalledURI, upURI}, want: true},
		{name: "first survivor up", survivors: []string{upURI, downURI}, want: true},
		{name: "no survivor answers", survivors: []string{downURI}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if got := isNodeHealthy(ctx, tt.survivors, "weaviate-1"); got != tt.want {
				t.Fatalf("want %v, got %v", tt.want, got)
			}
		})
	}
}
