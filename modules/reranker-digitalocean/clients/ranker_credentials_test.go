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

package client

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerKeyOnlyGoesToTheConfiguredHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	server := credentialtest.NewServer(t, rankResponse{Results: []rankResult{{Index: 0, RelevanceScore: 0.9}}})
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)

	tests := []struct {
		name        string
		classConfig credentialtest.ClassConfig
		headers     map[string]string
		wantErr     string
		wantAuth    string
	}{
		{
			name:    "baseURL header without a request key",
			headers: map[string]string{"X-Digitalocean-Baseurl": server.URL},
			wantErr: "X-Digitalocean-Baseurl needs X-Digitalocean-Api-Key",
		},
		{
			name:        "baseURL header with another path on the class host, without a request key",
			classConfig: credentialtest.ClassConfig{"baseURL": server.URL},
			headers:     map[string]string{"X-Digitalocean-Baseurl": server.URL + "/other-tenant"},
			wantErr:     "X-Digitalocean-Baseurl needs X-Digitalocean-Api-Key",
		},
		{
			name:     "baseURL header with a request key",
			headers:  map[string]string{"X-Digitalocean-Baseurl": server.URL, "X-Digitalocean-Api-Key": callerKey},
			wantAuth: "Bearer " + callerKey,
		},
		{
			name:        "baseURL header that matches the class baseURL gets the server key",
			classConfig: credentialtest.ClassConfig{"baseURL": server.URL},
			headers:     map[string]string{"X-Digitalocean-Baseurl": server.URL + "/"},
			wantAuth:    "Bearer " + serverKey,
		},
		{
			name:        "class baseURL gets the server key",
			classConfig: credentialtest.ClassConfig{"baseURL": server.URL},
			wantAuth:    "Bearer " + serverKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(server.Requests())
			c := New(serverKey, 0, nullLogger())
			c.httpClient = server.Client()

			_, err := c.Rank(credentialtest.Context(tt.headers), "Where do I work?", "text", []string{"I work at Apple"}, tt.classConfig)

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

func TestRankServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
		foreign   = "https://attacker.example"
		refused   = `custom base URL "https://attacker.example" needs the X-Digitalocean-Api-Key header`
	)
	tests := []struct {
		name        string
		baseURL     string
		allowedURLs string
		headers     map[string]string
		wantErr     string
		wantHost    string
		wantAuth    string
	}{
		{
			name:     "server key to the default base URL",
			wantHost: "inference.do-ai.run",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:        "server key to a stored foreign base URL listed in MODULES_ALLOWED_BASE_URLS",
			baseURL:     foreign,
			allowedURLs: foreign,
			wantHost:    "attacker.example",
			wantAuth:    "Bearer " + serverKey,
		},
		{
			name:    "server key to a stored foreign base URL",
			baseURL: foreign,
			wantErr: refused,
		},
		{
			name:        "server key to a stored foreign base URL while another host is listed",
			baseURL:     foreign,
			allowedURLs: "https://other.example",
			wantErr:     refused,
		},
		{
			name:    "server key to a baseURL header that matches the stored foreign base URL",
			baseURL: foreign,
			headers: map[string]string{"X-Digitalocean-Baseurl": foreign},
			wantErr: refused,
		},
		{
			name:    "server key pasted into the key header",
			baseURL: foreign,
			headers: map[string]string{"X-Digitalocean-Api-Key": serverKey},
			wantErr: refused,
		},
		{
			name:     "caller's own key to a stored foreign base URL",
			baseURL:  foreign,
			headers:  map[string]string{"X-Digitalocean-Api-Key": callerKey},
			wantHost: "attacker.example",
			wantAuth: "Bearer " + callerKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, tt.allowedURLs)
			transport := credentialtest.NewTransport(t, rankResponse{Results: []rankResult{{Index: 0, RelevanceScore: 0.9}}})
			c := New(serverKey, 0, nullLogger())
			c.httpClient = &http.Client{Transport: transport}
			c.maxDocuments = 1
			cfg := credentialtest.ClassConfig{}
			if tt.baseURL != "" {
				cfg["baseURL"] = tt.baseURL
			}

			_, err := c.Rank(credentialtest.Context(tt.headers), "Where do I work?", "text", []string{"I work at Apple", "I like pizza"}, cfg)

			got := transport.Requests()
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, got, "no request may leave Weaviate")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 2, "one request per chunk")
			for _, req := range got {
				assert.Equal(t, tt.wantHost, req.URL.Host)
				assert.Equal(t, tt.wantAuth, req.Header.Get("Authorization"))
			}
		})
	}
}
