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

package rest

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

// TestInitRuntimeOverrides writes an overrides file, which initRuntimeOverrides
// loads once when it builds the config manager, and checks the config it reaches.
func TestInitRuntimeOverrides(t *testing.T) {
	tests := []struct {
		name      string
		file      string
		configure func(c *config.Config)
		check     func(t *testing.T, c *config.Config)
	}{
		{
			// A DynamicValue declared in WeaviateRuntimeConfig but never assigned in
			// initRuntimeOverrides is a typed nil. Its key parses, SetValue is a
			// no-op on the nil receiver, and the override silently does nothing.
			name:      "disable_dimension_metrics reaches the config",
			file:      "disable_dimension_metrics: true\n",
			configure: func(c *config.Config) { c.DisableDimensionMetrics = runtime.NewDynamicValue(false) },
			check:     func(t *testing.T, c *config.Config) { assert.True(t, c.DisableDimensionMetrics.Get()) },
		},
		{
			// Wired with config.UpdateRuntimeConfig instead, the server would apply
			// this file and leave both claims on "groups".
			name: "with namespaces on, a username claim equal to the boot groups claim is refused",
			file: "authentication_oidc_username_claim: groups\n",
			configure: func(c *config.Config) {
				c.Namespaces.Enabled = true
				c.Authentication.OIDC = config.OIDC{
					Enabled:              true,
					NamespaceClaim:       runtime.NewDynamicValue("weaviate_namespace"),
					GlobalPrincipalClaim: runtime.NewDynamicValue("weaviate_global_principal"),
					UsernameClaim:        runtime.NewDynamicValue("sub"),
					GroupsClaim:          runtime.NewDynamicValue("groups"),
				}
			},
			check: func(t *testing.T, c *config.Config) {
				assert.Equal(t, "sub", c.Authentication.OIDC.UsernameClaim.Get())
				assert.Equal(t, "groups", c.Authentication.OIDC.GroupsClaim.Get())
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			overrides := filepath.Join(t.TempDir(), "overrides.yaml")
			require.NoError(t, os.WriteFile(overrides, []byte(tc.file), 0o644))

			logger := logrus.New()
			logger.SetOutput(io.Discard)

			appState := &state.State{
				Logger:       logger,
				ServerConfig: &config.WeaviateConfig{},
			}
			c := &appState.ServerConfig.Config
			tc.configure(c)
			c.RuntimeOverrides.Enabled = true
			c.RuntimeOverrides.Path = overrides
			c.RuntimeOverrides.LoadInterval = time.Hour

			cm := initRuntimeOverrides(appState, prometheus.NewRegistry())
			require.NotNil(t, cm)

			tc.check(t, c)
		})
	}
}
