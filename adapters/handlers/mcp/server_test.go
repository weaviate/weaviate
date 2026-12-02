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

package mcp

import (
	"context"
	"encoding/json"
	"testing"

	mcplib "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

func TestOperationalModeCheck(t *testing.T) {
	const allowed = `"text":"ok"`

	tests := []struct {
		mode      string
		wantWrite string
		wantRead  string
	}{
		{mode: config.READ_WRITE, wantWrite: allowed, wantRead: allowed},
		{mode: config.READ_ONLY, wantWrite: config.ErrReadOnlyModeEnabled.Error(), wantRead: allowed},
		{mode: config.SCALE_OUT, wantWrite: config.ErrScaleOutModeEnabled.Error(), wantRead: allowed},
		{mode: config.WRITE_ONLY, wantWrite: allowed, wantRead: config.ErrWriteOnlyModeEnabled.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.mode, func(t *testing.T) {
			s := &MCPServer{
				server:         server.NewMCPServer("test", "0.0.0", server.WithToolCapabilities(true)),
				writeToolNames: map[string]bool{"write-tool": true},
			}
			ok := func(context.Context, mcplib.CallToolRequest) (*mcplib.CallToolResult, error) {
				return mcplib.NewToolResultText("ok"), nil
			}
			s.server.AddTool(mcplib.NewTool("write-tool"), ok)
			s.server.AddTool(mcplib.NewTool("read-tool"), ok)
			s.registerOperationalModeCheck(runtime.NewDynamicValue(tt.mode))

			call := func(name string) string {
				msg := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + name + `","arguments":{}}}`
				resp, err := json.Marshal(s.server.HandleMessage(context.Background(), json.RawMessage(msg)))
				require.NoError(t, err)
				return string(resp)
			}
			require.Contains(t, call("write-tool"), tt.wantWrite)
			require.Contains(t, call("read-tool"), tt.wantRead)
		})
	}
}
