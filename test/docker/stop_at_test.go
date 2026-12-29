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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
)

type stoppableContainer struct {
	testcontainers.Container
}

func (stoppableContainer) Stop(context.Context, *time.Duration) error { return nil }

func TestStopAtRetriesHangingSurvivor(t *testing.T) {
	const (
		hangs   = "hangs"
		healthy = `{"nodes":[{"name":"weaviate-0","status":"HEALTHY"},{"name":"weaviate-1","status":"HEALTHY"}]}`
		evicted = `{"nodes":[{"name":"weaviate-0","status":"HEALTHY"}]}`
	)
	answers := []string{hangs, healthy, evicted}

	var requests atomic.Int32
	survivor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer := answers[min(int(requests.Add(1)), len(answers))-1]
		if answer == hangs {
			<-r.Context().Done()
			return
		}
		fmt.Fprint(w, answer)
	}))
	defer survivor.Close()

	compose := &DockerCompose{containers: []*DockerContainer{
		{name: Weaviate0, endpoints: map[EndpointName]endpoint{
			HTTP: {uri: strings.TrimPrefix(survivor.URL, "http://")},
		}},
		{name: Weaviate1, container: stoppableContainer{}},
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, compose.StopAt(ctx, 1, nil))
	require.GreaterOrEqual(t, int(requests.Load()), len(answers), "StopAt returned before the survivor dropped the node")
}
