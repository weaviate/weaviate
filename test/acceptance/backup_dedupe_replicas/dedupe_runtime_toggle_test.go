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

package backup_dedupe_replicas_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/client/backups"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/docker"
	"github.com/weaviate/weaviate/test/helper"
)

const (
	dedupeRuntimeOverridePath = "/etc/weaviate/runtime-overrides.yaml"
	dedupeRuntimeKey          = "backup_dedupe_enabled"
)

func writeDedupeRuntimeOverride(ctx context.Context, t *testing.T, container testcontainers.Container, contents string) {
	t.Helper()
	exitCode, _, err := container.Exec(ctx, []string{
		"sh", "-c", fmt.Sprintf("cat > %s <<'EOF'\n%s\nEOF", dedupeRuntimeOverridePath, contents),
	})
	require.NoError(t, err)
	require.Equal(t, 0, exitCode)
}

// probeDedupeGate sends one dedupe create and reports whether the gate let it through; a busy refusal counts, since the slot is taken after the gate.
func probeDedupeGate(t *testing.T, className, backupID string) bool {
	t.Helper()
	_, err := helper.CreateBackup(t, dedupeBackupConfig(), className, "filesystem", backupID)
	if err == nil {
		helper.ExpectBackupEventuallyCreated(t, backupID, "filesystem", nil, helper.WithDeadline(time.Minute))
		return true
	}
	var uerr *backups.BackupsCreateUnprocessableEntity
	require.True(t, errors.As(err, &uerr), "want 422 or success, got %T: %v", err, err)
	msg := errorMessages(uerr.Payload)
	if strings.Contains(msg, "already in progress") {
		return true
	}
	require.Contains(t, msg, dedupeRuntimeKey, "422 for another reason: %s", msg)
	return false
}

// awaitDedupeGate probes until the gate reflects a reloaded runtime override.
func awaitDedupeGate(t *testing.T, className, idPrefix string, wantOn bool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for attempt := 0; time.Now().Before(deadline); attempt++ {
		if probeDedupeGate(t, className, fmt.Sprintf("%s-%d", idPrefix, attempt)) == wantOn {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("dedupe gate never turned on=%v", wantOn)
}

// startRuntimeToggleNode starts one licensed node that reloads runtime overrides every second; envFlag "" leaves BACKUP_DEDUPE_ENABLED unset.
func startRuntimeToggleNode(ctx context.Context, t *testing.T, envFlag string) (*docker.DockerCompose, testcontainers.Container) {
	t.Helper()
	builder := docker.New().
		WithBackendFilesystem().
		WithWeaviate().
		WithWeaviateLicense().
		WithWeaviateEnv("RUNTIME_OVERRIDES_ENABLED", "true").
		WithWeaviateEnv("RUNTIME_OVERRIDES_PATH", dedupeRuntimeOverridePath).
		WithWeaviateEnv("RUNTIME_OVERRIDES_LOAD_INTERVAL", "1s").
		WithWeaviateFiles(testcontainers.ContainerFile{
			Reader:            strings.NewReader(""),
			ContainerFilePath: dedupeRuntimeOverridePath,
			FileMode:          0o644,
		})
	if envFlag != "" {
		builder = builder.WithWeaviateEnv("BACKUP_DEDUPE_ENABLED", envFlag)
	}
	compose, err := builder.Start(ctx)
	require.NoError(t, err)
	return compose, compose.GetWeaviateNode(1).Container()
}

// TestBackupDedupeRuntimeEnableFromDisabledStartup proves a licensed node started with the flag off can run a dedupe backup once the override turns it on.
func TestBackupDedupeRuntimeEnableFromDisabledStartup(t *testing.T) {
	ctx := context.Background()
	compose, container := startRuntimeToggleNode(ctx, t, "")
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()
	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	const className = "RuntimeEnableArticles"
	helper.CreateClass(t, &models.Class{Class: className, Vectorizer: "none"})
	defer helper.DeleteClass(t, className)

	require.False(t, probeDedupeGate(t, className, "startup-off"))

	writeDedupeRuntimeOverride(ctx, t, container, dedupeRuntimeKey+": true")
	awaitDedupeGate(t, className, "runtime-on", true)
}

// TestBackupDedupeRuntimeToggle proves backup_dedupe_enabled flips the dedupe gate without a restart and never gates restores.
func TestBackupDedupeRuntimeToggle(t *testing.T) {
	ctx := context.Background()
	compose, container := startRuntimeToggleNode(ctx, t, "true")
	defer func() {
		require.NoError(t, compose.Terminate(ctx))
	}()

	helper.SetupClient(compose.GetWeaviate().URI())
	defer helper.ResetClient()

	const className = "RuntimeToggleArticles"
	helper.CreateClass(t, &models.Class{
		Class:      className,
		Vectorizer: "none",
		Properties: []*models.Property{{Name: "contents", DataType: []string{"text"}}},
	})
	defer helper.DeleteClass(t, className)
	ids := []strfmt.UUID{
		"1c8f6a3e-0b0e-4a43-9a5e-6c3c1f2f6a01",
		"1c8f6a3e-0b0e-4a43-9a5e-6c3c1f2f6a02",
		"1c8f6a3e-0b0e-4a43-9a5e-6c3c1f2f6a03",
	}
	for _, id := range ids {
		require.NoError(t, helper.CreateObject(t, &models.Object{
			Class: className, ID: id, Properties: map[string]any{"contents": string(id)},
		}))
	}

	const envOnBackup = "env-on"
	t.Run("env value applies with no override", func(t *testing.T) {
		_, err := helper.CreateBackup(t, dedupeBackupConfig(), className, "filesystem", envOnBackup)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyCreated(t, envOnBackup, "filesystem", nil, helper.WithDeadline(time.Minute))
	})

	t.Run("override turns it off", func(t *testing.T) {
		writeDedupeRuntimeOverride(ctx, t, container, dedupeRuntimeKey+": false")
		awaitDedupeGate(t, className, "override-off", false)
	})

	t.Run("restore is not gated while off", func(t *testing.T) {
		helper.DeleteClass(t, className)
		_, err := helper.RestoreBackup(t, helper.DefaultRestoreConfig(), className, "filesystem", envOnBackup, nil, false)
		require.NoError(t, err)
		helper.ExpectBackupEventuallyRestored(t, envOnBackup, "filesystem", nil, helper.WithDeadline(time.Minute))
		for _, id := range ids {
			_, err := helper.GetObject(t, className, id)
			require.NoError(t, err)
		}
	})

	t.Run("override turns it back on", func(t *testing.T) {
		writeDedupeRuntimeOverride(ctx, t, container, dedupeRuntimeKey+": true")
		awaitDedupeGate(t, className, "override-on", true)
	})

	t.Run("removing the key falls back to the env value", func(t *testing.T) {
		writeDedupeRuntimeOverride(ctx, t, container, dedupeRuntimeKey+": false")
		awaitDedupeGate(t, className, "override-off-again", false)
		writeDedupeRuntimeOverride(ctx, t, container, "")
		awaitDedupeGate(t, className, "env-fallback", true)
	})
}
