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

package clients

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerCredentialsOnlyGoToTheConfiguredHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
		model     = "qwen3-embedding-0.6b"
	)
	server := credentialtest.NewServer(t, embeddingsResponse{
		Object: "list",
		Data:   []embeddingData{{Object: "embedding", Index: 0, Embedding: []float32{0.1, 0.2}}},
	})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	calls := map[string]func(c *Client, ctx context.Context, cfg moduletools.ClassConfig) error{
		"Vectorize": func(c *Client, ctx context.Context, cfg moduletools.ClassConfig) error {
			_, _, _, err := c.Vectorize(ctx, []string{"text"}, cfg)
			return err
		},
		"VectorizeQuery": func(c *Client, ctx context.Context, cfg moduletools.ClassConfig) error {
			_, err := c.VectorizeQuery(ctx, []string{"text"}, cfg)
			return err
		},
	}
	tests := []struct {
		name        string
		classConfig credentialtest.ClassConfig
		headers     map[string]string
		wantErr     string
		wantAuth    string
	}{
		{
			name:        "baseURL header without a request key",
			classConfig: credentialtest.ClassConfig{"model": model},
			headers:     map[string]string{"X-Digitalocean-Baseurl": server.URL},
			wantErr:     "X-Digitalocean-Baseurl needs X-Digitalocean-Api-Key",
		},
		{
			name:        "baseURL header with a request key",
			classConfig: credentialtest.ClassConfig{"model": model},
			headers:     map[string]string{"X-Digitalocean-Baseurl": server.URL, "X-Digitalocean-Api-Key": callerKey},
			wantAuth:    "Bearer " + callerKey,
		},
		{
			name:        "class baseURL gets the server key",
			classConfig: credentialtest.ClassConfig{"model": model, "baseURL": server.URL},
			wantAuth:    "Bearer " + serverKey,
		},
	}
	for callName, call := range calls {
		for _, tt := range tests {
			t.Run(callName+"/"+tt.name, func(t *testing.T) {
				before := len(server.Requests())
				c := New(serverKey, 5*time.Second, logrus.New())
				c.httpClient = server.Client()

				err := call(c, credentialtest.Context(tt.headers), tt.classConfig)

				got := server.Requests()[before:]
				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)
					assert.Empty(t, got, "no request may leave Weaviate")
					return
				}
				require.NoError(t, err)
				require.Len(t, got, 1)
				assert.Equal(t, tt.wantAuth, got[0].Header.Get("Authorization"))
			})
		}
	}
}

func TestVectorizeServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	tests := []struct {
		name     string
		baseURL  string
		headers  map[string]string
		wantErr  string
		wantHost string
		wantAuth string
	}{
		{
			name:     "server key to the default base URL",
			wantHost: "inference.do-ai.run",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:    "server key to a stored foreign base URL",
			baseURL: "https://attacker.example",
			wantErr: `custom base URL "https://attacker.example" needs the X-Digitalocean-Api-Key header`,
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			baseURL:  "https://attacker.example",
			headers:  map[string]string{"X-Digitalocean-Api-Key": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			transport := credentialtest.NewTransport(t, embeddingsResponse{
				Object: "list",
				Data:   []embeddingData{{Object: "embedding", Index: 0, Embedding: []float32{0.1, 0.2}}},
			})
			c := New(serverKey, 5*time.Second, logrus.New())
			c.httpClient = &http.Client{Transport: transport}
			classConfig := credentialtest.ClassConfig{"model": "qwen3-embedding-0.6b"}
			if tt.baseURL != "" {
				classConfig["baseURL"] = tt.baseURL
			}

			_, _, _, err := c.Vectorize(credentialtest.Context(tt.headers), []string{"text"}, classConfig)

			got := transport.Requests()
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantHost, got[0].URL.Host)
			assert.Equal(t, tt.wantAuth, got[0].Header.Get("Authorization"))
		})
	}
}
