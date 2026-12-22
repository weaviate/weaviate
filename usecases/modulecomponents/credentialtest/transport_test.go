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

package credentialtest_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

// A module client built after InstallAsDefault sends through the transport,
// also when the environment turns on the SSRF check.
func TestInstallAsDefaultWithBaseURLValidation(t *testing.T) {
	t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
	transport := credentialtest.NewTransport(t, map[string]any{})
	transport.InstallAsDefault(t)

	req, err := http.NewRequest(http.MethodGet, "https://api.openai.com/v1/models", nil)
	require.NoError(t, err)
	res, err := modulecomponents.NewBaseHttpClient(0).Do(req)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Len(t, transport.Requests(), 1)
}
