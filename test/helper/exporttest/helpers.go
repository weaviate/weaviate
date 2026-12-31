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

package exporttest

import (
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/client/export"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
	ucexport "github.com/weaviate/weaviate/usecases/export"
)

func CreateExport(t *testing.T, backend, exportID string, include []string) (*export.ExportCreateOK, error) {
	t.Helper()
	return CreateExportWithAuth(t, backend, exportID, include, nil)
}

func CreateExportWithAuth(t *testing.T, backend, exportID string, include []string, auth runtime.ClientAuthInfoWriter) (*export.ExportCreateOK, error) {
	t.Helper()
	t.Logf("Creating export with ID: %s, backend: %s, include: %v", exportID, backend, include)
	return createExport(t, exportCreateParams(backend, exportID, include), auth)
}

// CreateExportRaw creates an export using a raw ExportCreateRequest body,
// allowing tests to set arbitrary combinations of fields (e.g. include+exclude).
func CreateExportRaw(t *testing.T, backend string, body *models.ExportCreateRequest) (*export.ExportCreateOK, error) {
	t.Helper()
	params := export.NewExportCreateParams().
		WithBackend(backend).
		WithBody(body)
	return createExport(t, params, nil)
}

// TryCreateExport sends a single request, for tests that expect the 409 on which
// CreateExport retries.
func TryCreateExport(t *testing.T, backend, exportID string, include []string) (*export.ExportCreateOK, error) {
	t.Helper()
	return helper.Client(t).Export.ExportCreate(exportCreateParams(backend, exportID, include), nil)
}

func exportCreateParams(backend, exportID string, include []string) *export.ExportCreateParams {
	fileFormat := models.ExportCreateRequestFileFormatParquet
	return export.NewExportCreateParams().
		WithBackend(backend).
		WithBody(&models.ExportCreateRequest{
			ID:         &exportID,
			Include:    include,
			FileFormat: &fileFormat,
		})
}

// createExport retries while a node is still busy with an earlier export. An export
// reports its final status before its nodes accept the next one.
func createExport(t *testing.T, params *export.ExportCreateParams, auth runtime.ClientAuthInfoWriter) (*export.ExportCreateOK, error) {
	t.Helper()

	deadline := time.Now().Add(60 * time.Second)
	for {
		resp, err := helper.Client(t).Export.ExportCreate(params, auth)
		busy := alreadyActiveMessage(err)
		if busy == "" || time.Now().After(deadline) {
			return resp, err
		}
		t.Logf("Retrying export with ID %s: %s", *params.Body.ID, busy)
		// Another node may have accepted the refused attempt and still be deleting its
		// snapshots. A retry with the same ID fails if it finds them.
		time.Sleep(2 * time.Second)
	}
}

// alreadyActiveMessage returns the server's message if err is the 409 of a node busy with
// another export. For any other err, such as the 409 for a used ID, it returns "".
func alreadyActiveMessage(err error) string {
	var conflict *export.ExportCreateConflict
	if !errors.As(err, &conflict) || conflict.Payload == nil {
		return ""
	}
	for _, e := range conflict.Payload.Error {
		if strings.Contains(e.Message, ucexport.ErrExportAlreadyActive.Error()) {
			return e.Message
		}
	}
	return ""
}

func ExportStatus(t *testing.T, backend, exportID string) (*export.ExportStatusOK, error) {
	t.Helper()
	params := export.NewExportStatusParams().
		WithBackend(backend).
		WithID(exportID)
	return helper.Client(t).Export.ExportStatus(params, nil)
}

func ExportStatusWithAuth(t *testing.T, backend, exportID string, auth runtime.ClientAuthInfoWriter) (*export.ExportStatusOK, error) {
	t.Helper()
	params := export.NewExportStatusParams().
		WithBackend(backend).
		WithID(exportID)
	return helper.Client(t).Export.ExportStatus(params, auth)
}

func CancelExport(t *testing.T, backend, exportID string) (*export.ExportCancelNoContent, error) {
	t.Helper()
	return CancelExportWithAuth(t, backend, exportID, nil)
}

func CancelExportWithAuth(t *testing.T, backend, exportID string, auth runtime.ClientAuthInfoWriter) (*export.ExportCancelNoContent, error) {
	t.Helper()
	params := export.NewExportCancelParams().
		WithBackend(backend).
		WithID(exportID)
	t.Logf("Cancelling export with ID: %s, backend: %s", exportID, backend)
	return helper.Client(t).Export.ExportCancel(params, auth)
}

// VerifyStatusResponse checks that a successful export status response has
// reasonable metadata: timestamps, duration, ID, backend, path, and classes.
// calledAt should be captured just before the CreateExport call.
func VerifyStatusResponse(t *testing.T, resp *models.ExportStatusResponse, backend, exportID string, expectedClasses []string, calledAt time.Time) {
	t.Helper()

	now := time.Now()

	assert.Equal(t, exportID, resp.ID, "ID mismatch")
	assert.Equal(t, backend, resp.Backend, "backend mismatch")
	assert.NotEmpty(t, resp.Path, "path should not be empty")

	// Classes should match (order-independent)
	gotClasses := make([]string, len(resp.Classes))
	copy(gotClasses, resp.Classes)
	wantClasses := make([]string, len(expectedClasses))
	copy(wantClasses, expectedClasses)
	sort.Strings(gotClasses)
	sort.Strings(wantClasses)
	assert.Equal(t, wantClasses, gotClasses, "classes mismatch")

	// Timestamps: calledAt <= startedAt <= completedAt <= now
	startedAt := time.Time(resp.StartedAt)
	completedAt := time.Time(resp.CompletedAt)
	assert.WithinRange(t, startedAt, calledAt, now, "startedAt out of range")
	assert.WithinRange(t, completedAt, startedAt, now, "completedAt out of range")
	assert.InDelta(t, completedAt.Sub(startedAt).Milliseconds(), resp.TookInMs, 1, "tookInMs should equal completedAt - startedAt")
}

func ExpectExportEventuallySucceeded(t *testing.T, backend, exportID string) {
	t.Helper()

	deadline := 60 * time.Second
	interval := 500 * time.Millisecond

	require.EventuallyWithTf(t, func(c *assert.CollectT) {
		resp, err := ExportStatus(t, backend, exportID)
		require.NoError(c, err, "fetch export status")
		require.NotNil(c, resp.Payload, "empty response")

		status := resp.Payload.Status
		require.Equalf(c, "SUCCESS", status, "export status (error: %s)", resp.Payload.Error)
	}, deadline, interval, "export %s not succeeded after %s", exportID, deadline)
}

func ExpectExportEventuallyCanceled(t *testing.T, backend, exportID string) {
	t.Helper()

	deadline := 60 * time.Second
	interval := 500 * time.Millisecond

	require.EventuallyWithTf(t, func(c *assert.CollectT) {
		resp, err := ExportStatus(t, backend, exportID)
		require.NoError(c, err, "fetch export status")
		require.NotNil(c, resp.Payload, "empty response")

		status := resp.Payload.Status
		require.Equalf(c, "CANCELED", status, "export status (error: %s)", resp.Payload.Error)
	}, deadline, interval, "export %s not canceled after %s", exportID, deadline)
}
