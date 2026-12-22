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
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func TestServerKeyGoesToTheModuleDefault(t *testing.T) {
	transport := credentialtest.NewTransport(t, map[string]any{"data": []map[string]any{{"embedding": []float32{0.1}}}})
	transport.InstallAsDefault(t)
	logger, _ := test.NewNullLogger()
	c := New("server-key", 0, logger)

	_, err := c.VectorizeQuery(context.Background(), []string{"text"}, credentialtest.ClassConfig{})

	require.NoError(t, err)
	got := transport.Requests()
	require.Len(t, got, 1)
	assert.Equal(t, "integrate.api.nvidia.com", got[0].URL.Host)
	assert.Equal(t, "Bearer server-key", got[0].Header.Get("Authorization"))
}
