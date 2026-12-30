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

package clusterapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/clients"
	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/export"
)

type exportBackends struct {
	backend modulecapabilities.BackupBackend
}

func (b exportBackends) BackupBackend(string, modulecapabilities.BackendUseCase) (modulecapabilities.BackupBackend, error) {
	return b.backend, nil
}

type exportNodes struct{}

func (exportNodes) NodeHostname(string) (string, bool) { return "", false }

func TestExportsPrepareRefusals(t *testing.T) {
	tests := []struct {
		name     string
		enabled  bool
		path     string
		wantErr  error
		wantBody error
	}{
		{name: "export disabled", path: "configured", wantErr: export.ErrExportValidation, wantBody: export.ErrExportDisabled},
		{name: "path of the caller's choice", enabled: true, path: "elsewhere", wantErr: export.ErrExportValidation, wantBody: export.ErrExportValidation},
		{name: "finished export", enabled: true, path: "configured", wantErr: export.ErrExportAlreadyActive, wantBody: export.ErrExportAlreadyExists},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			backend := modulecapabilities.NewMockBackupBackend(t)
			backend.EXPECT().HomeDir(mock.Anything, mock.Anything, mock.Anything).Return("home").Maybe()
			backend.EXPECT().GetObject(mock.Anything, "nightly", "export_metadata.json", "", "configured").
				Return([]byte(`{"id":"nightly","status":"SUCCESS"}`), nil).Maybe()

			logger, _ := test.NewNullLogger()
			participant := export.NewParticipant(nil, exportBackends{backend}, config.Export{
				Enabled:       runtime.NewDynamicValue(tc.enabled),
				DefaultBucket: runtime.NewDynamicValue(""),
				DefaultPath:   runtime.NewDynamicValue("configured"),
			}, logger, clients.NewClusterExports(&http.Client{}), exportNodes{}, "node1",
				export.NewExportMetrics(prometheus.NewRegistry()), nil)
			server := httptest.NewServer(clusterapi.NewExports(participant, clusterapi.NewNoopAuthHandler()).Prepare())
			defer server.Close()

			// The coordinator's client, so a refusal keeps its meaning on the way back.
			err := clients.NewClusterExports(server.Client()).Prepare(t.Context(), strings.TrimPrefix(server.URL, "http://"),
				&export.ExportRequest{ID: "nightly", Backend: "filesystem", NodeName: "node1", Path: tc.path})

			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorContains(t, err, tc.wantBody.Error())
		})
	}
}
