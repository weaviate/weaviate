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

//	_       _
//
// __      _____  __ ___   ___  __ _| |_ ___
//
//	\ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//	 \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//	  \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//	 Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//	 CONTACT: hello@weaviate.io
package clients

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/modules/reranker-typesafeai/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestRankServerKeyHost(t *testing.T) {
	const (
		serverKey = "server-key"
		callerKey = "caller-key"
	)
	tests := []struct {
		name      string
		baseURL   string
		callerKey string
		wantErr   string
		wantHost  string
		wantAuth  string
	}{
		{
			name:     "server key to the default base URL",
			baseURL:  config.DefaultBaseURL,
			wantHost: "api.typesafe.ai",
			wantAuth: "Bearer " + serverKey,
		},
		{
			name:    "server key to a stored foreign base URL",
			baseURL: "https://attacker.example",
			wantErr: `custom base URL "https://attacker.example" needs the X-Typesafeai-Api-Key header, or list it in MODULES_ALLOWED_BASE_URLS`,
		},
		{
			name:      "caller's own key to a stored foreign base URL",
			baseURL:   "https://attacker.example",
			callerKey: callerKey,
			wantHost:  "attacker.example",
			wantAuth:  "Bearer " + callerKey,
		},
		{
			name:      "server key sent as the caller's key to a stored foreign base URL",
			baseURL:   "https://attacker.example",
			callerKey: serverKey,
			wantErr:   `custom base URL "https://attacker.example" needs the X-Typesafeai-Api-Key header, or list it in MODULES_ALLOWED_BASE_URLS`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, "")
			transport := credentialtest.NewTransport(t, typesafeaiResponse{Answers: map[string]typesafeaiAnswer{questionKey: {Type: noulType, Noul: new(0.5)}}})
			c := newTestClient(serverKey)
			c.httpClient = &http.Client{Transport: transport}
			ctx := context.Background()
			if tt.callerKey != "" {
				ctx = context.WithValue(ctx, "X-Typesafeai-Api-Key", []string{tt.callerKey})
			}

			_, err := c.Rank(ctx, "query", "text", []string{"document"}, classConfig(tt.baseURL, nil))

			got := transport.Requests()
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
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
