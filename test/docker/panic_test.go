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

package docker

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/weaviate/weaviate/test/docker/serverlog"
)

type fakeContainer struct {
	testcontainers.Container
	logs       string
	logsErr    error
	stopLogs   string // logged when the container stops
	stopErr    error
	terminated bool
}

func (f *fakeContainer) Stop(context.Context, *time.Duration) error {
	f.logs += f.stopLogs
	return f.stopErr
}

func (f *fakeContainer) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(f.logs)), f.logsErr
}

func (f *fakeContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	f.terminated = true
	return nil
}

func TestTerminateReportsPanicAndRace(t *testing.T) {
	const jsonLine = `{"level":"info","msg":"serving"}` + "\n"
	const trace = "panic: boom\n\ngoroutine 7 [running]:\n"
	const race = "==================\nWARNING: DATA RACE\nRead at 0x00c0 by goroutine 7:\n  main.read()\n"
	errLogs := errors.New("logs unavailable")
	errStop := errors.New("stop failed")

	tests := []struct {
		name      string
		container string // defaults to the last node of the cluster
		logs      string
		logsErr   error
		stopLogs  string
		stopErr   error
		wantErr   error
		wantText  string
	}{
		{name: "clean log", logs: jsonLine},
		{name: "panic", logs: jsonLine + trace, wantErr: serverlog.ErrPanic, wantText: trace},
		{name: "data race", logs: jsonLine + race, wantErr: serverlog.ErrDataRace, wantText: "main.read"},
		{name: "fatal error", logs: "fatal error: concurrent map writes\n", wantErr: serverlog.ErrPanic, wantText: "concurrent map writes"},
		{name: "last line without a newline", logs: jsonLine + "panic: boom", wantErr: serverlog.ErrPanic, wantText: "panic: boom"},
		{name: "recovered panic inside a log entry", logs: `{"level":"error","msg":"Recovered from panic: boom"}` + "\n"},
		{name: "panic in another container", container: MinIO, logs: trace},
		{name: "unreadable log", logsErr: errLogs, wantErr: errLogs},
		{name: "panic while stopping", logs: jsonLine, stopLogs: trace, wantErr: serverlog.ErrPanic, wantText: trace},
		{name: "failed stop", logs: jsonLine, stopErr: errStop, wantErr: errStop},
		{name: "panic and a failed stop", logs: trace, stopErr: errStop, wantErr: errStop, wantText: trace},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name := tt.container
			if name == "" {
				name = Weaviate2
			}
			healthy := &fakeContainer{logs: jsonLine}
			subject := &fakeContainer{logs: tt.logs, logsErr: tt.logsErr, stopLogs: tt.stopLogs, stopErr: tt.stopErr}
			d := &DockerCompose{containers: []*DockerContainer{
				{name: Weaviate0, container: healthy},
				{name: name, container: subject},
			}}

			err := d.Terminate(t.Context())

			require.True(t, healthy.terminated)
			require.True(t, subject.terminated)
			if tt.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorContains(t, err, name)
			require.ErrorContains(t, err, tt.wantText)
		})
	}
}

func TestReplaceNodeWithEnvReportsRace(t *testing.T) {
	t.Setenv("TEST_WEAVIATE_IMAGE", "unused")
	old := &fakeContainer{logs: "WARNING: DATA RACE\nRead at 0x00c0 by goroutine 7:\n  main.read()\n"}
	d := &DockerCompose{dataVolumes: true, containers: []*DockerContainer{{name: Weaviate0, container: old}}}

	err := d.ReplaceNodeWithEnv(t.Context(), 0, nil)
	require.ErrorIs(t, err, serverlog.ErrDataRace)
	require.False(t, old.terminated)
}
