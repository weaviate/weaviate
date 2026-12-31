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
	"errors"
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
	"github.com/weaviate/weaviate/entities/backup"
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

func newExportParticipant(backend modulecapabilities.BackupBackend, enabled bool) *export.Participant {
	logger, _ := test.NewNullLogger()
	return export.NewParticipant(nil, exportBackends{backend}, config.Export{
		Enabled:       runtime.NewDynamicValue(enabled),
		DefaultBucket: runtime.NewDynamicValue(""),
		DefaultPath:   runtime.NewDynamicValue("configured"),
	}, logger, clients.NewClusterExports(&http.Client{}), exportNodes{}, "node1",
		export.NewExportMetrics(prometheus.NewRegistry()), nil)
}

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

			server := httptest.NewServer(clusterapi.NewExports(newExportParticipant(backend, tc.enabled), clusterapi.NewNoopAuthHandler()).Prepare())
			defer server.Close()

			// The coordinator's client, so a refusal keeps its meaning on the way back.
			err := clients.NewClusterExports(server.Client()).Prepare(t.Context(), strings.TrimPrefix(server.URL, "http://"),
				&export.ExportRequest{ID: "nightly", Backend: "filesystem", NodeName: "node1", Path: tc.path})

			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorContains(t, err, tc.wantBody.Error())
		})
	}
}

// TestExportsCarryAttemptID sends each request through the coordinator's client and
// this node's handlers, so that the attempt ID has to survive both.
func TestExportsCarryAttemptID(t *testing.T) {
	backend := modulecapabilities.NewMockBackupBackend(t)
	backend.EXPECT().HomeDir(mock.Anything, mock.Anything, mock.Anything).Return("home")
	backend.EXPECT().GetObject(mock.Anything, "nightly", mock.Anything, "", "configured").
		Return(nil, backup.NewErrNotFound(errors.New("no such file")))

	exports := clusterapi.NewExports(newExportParticipant(backend, true), clusterapi.NewNoopAuthHandler())
	mux := http.NewServeMux()
	mux.Handle("/exports/prepare", exports.Prepare())
	mux.Handle("/exports/commit", exports.Commit())
	mux.Handle("/exports/abort", exports.Abort())
	mux.Handle("/exports/status", exports.Status())
	server := httptest.NewServer(mux)
	defer server.Close()

	client, host := clients.NewClusterExports(server.Client()), strings.TrimPrefix(server.URL, "http://")
	requireRunning := func(want bool) {
		running, err := client.IsRunning(t.Context(), host, "nightly")
		require.NoError(t, err)
		require.Equal(t, want, running)
	}

	require.NoError(t, client.Prepare(t.Context(), host,
		&export.ExportRequest{ID: "nightly", Backend: "filesystem", NodeName: "node1", Path: "configured", AttemptID: "first"}))

	require.ErrorContains(t, client.Commit(t.Context(), host, "nightly", "second"), "no matching export prepared")
	require.NoError(t, client.Abort(t.Context(), host, "nightly", "second"))
	requireRunning(true)

	require.NoError(t, client.Abort(t.Context(), host, "nightly", "first"))
	requireRunning(false)
}
