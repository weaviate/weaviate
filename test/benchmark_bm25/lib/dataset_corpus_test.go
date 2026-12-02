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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCorpiNextMultiply(t *testing.T) {
	tests := []struct {
		name     string
		multiply int
		objects  int
		batch    int
		// badLine, when non-zero, is the 1-based line replaced by invalid JSON.
		badLine int
	}{
		{name: "no copies", multiply: 1, objects: 50, batch: 20},
		{name: "copies outnumber batch so far", multiply: 8, objects: 50, batch: 20},
		{name: "many copies", multiply: 32, objects: 300, batch: 100},
		{name: "malformed line is an error, not the end", multiply: 1, objects: 50, batch: 20, badLine: 30},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			var sb strings.Builder
			for i := 0; i < tt.objects; i++ {
				if i+1 == tt.badLine {
					sb.WriteString("{not json\n")
					continue
				}
				fmt.Fprintf(&sb, `{"_id":"%d","title":"title %d","text":"text %d"}`+"\n", i, i, i)
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, "corpus.jsonl"), []byte(sb.String()), 0o644))

			ds := Dataset{Path: dir}
			ds.Corpus.IndexedProperties = []string{"title", "text"}
			ds.Corpus.UnindexedProperties = []string{"_id"}
			c, err := ParseCorpi(ds, tt.multiply)
			require.NoError(t, err)

			seen := 0
			for {
				err := c.Next(tt.batch)
				seen += len(c.Data)
				for _, corp := range c.Data {
					require.Len(t, corp, 2*tt.multiply+1)
				}
				if err == nil {
					continue
				}
				if tt.badLine != 0 {
					require.False(t, errors.Is(err, io.EOF), "malformed line reported as end of corpus")
					return
				}
				require.ErrorIs(t, err, io.EOF)
				break
			}
			require.Equal(t, tt.objects, seen)
		})
	}
}
