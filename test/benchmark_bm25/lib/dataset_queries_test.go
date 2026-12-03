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

package lib

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseQueriesLimit(t *testing.T) {
	oversized := `{"text":"` + strings.Repeat("x", 70*1024) + `"}`

	tests := []struct {
		name    string
		lines   []string
		limit   int
		want    []string
		wantErr string
	}{
		{name: "no limit reads all", lines: []string{`{"text":"a"}`, `{"text":"b"}`}, limit: 0, want: []string{"a", "b"}},
		{name: "limit below count", lines: []string{`{"text":"a"}`, `{"text":"b"}`}, limit: 1, want: []string{"a"}},
		{name: "limit above count", lines: []string{`{"text":"a"}`}, limit: 5, want: []string{"a"}},
		{name: "oversized line after the limit is not read", lines: []string{`{"text":"a"}`, oversized}, limit: 1, want: []string{"a"}},
		{name: "malformed line after the limit is not read", lines: []string{`{"text":"a"}`, `{not json`}, limit: 1, want: []string{"a"}},
		{name: "oversized line within the limit is an error", lines: []string{`{"text":"a"}`, oversized}, limit: 2, wantErr: "token too long"},
		{name: "oversized line without a limit is an error", lines: []string{`{"text":"a"}`, oversized}, limit: 0, wantErr: "token too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "queries.jsonl"),
				[]byte(strings.Join(tt.lines, "\n")+"\n"), 0o644))

			ds := Dataset{Path: dir}
			ds.Queries.Property = "text"
			got, err := ParseQueries(ds, tt.limit)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			texts := make([]string, len(got))
			for i, q := range got {
				texts[i] = q.Query
			}
			require.Equal(t, tt.want, texts)
		})
	}
}
