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

package commitlog

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
)

// the commit after an oversized links commit must read back intact
func TestReplaceLinksAtLevel_OversizedLinksKeepFollowingCommitAligned(t *testing.T) {
	lengths := []int{0, 1, 7, 8, 9, 64, math.MaxUint16 - 1, math.MaxUint16, math.MaxUint16 + 1, math.MaxUint16 + 2, math.MaxUint16 + 100, 2 * (math.MaxUint16 + 1)}

	for _, length := range lengths {
		t.Run(fmt.Sprintf("%d", length), func(t *testing.T) {
			targets := make([]uint64, length)
			for i := range targets {
				targets[i] = uint64(i) + 1
			}

			path := filepath.Join(t.TempDir(), "log")
			l := NewLogger(path, fs)
			require.NoError(t, l.ReplaceLinksAtLevel(1, 0, targets))
			require.NoError(t, l.AddNode(77, 3))
			require.NoError(t, l.Flush())
			require.NoError(t, l.Close())

			written := min(length, math.MaxUint16)
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, int64(13+written*8+11), info.Size(), "count field and payload disagree")

			f, err := os.Open(path)
			require.NoError(t, err)
			defer f.Close()

			reader := compact.NewWALCommitReader(f, logrus.New())
			commit, err := reader.ReadNextCommit()
			require.NoError(t, err)
			replace, ok := commit.(*compact.ReplaceLinksAtLevelCommit)
			require.True(t, ok, "expected ReplaceLinksAtLevelCommit, got %T", commit)
			assert.Equal(t, targets[:min(length, 4096)], replace.Targets)

			commit, err = reader.ReadNextCommit()
			require.NoError(t, err)
			addNode, ok := commit.(*compact.AddNodeCommit)
			require.True(t, ok, "expected AddNodeCommit, got %T", commit)
			assert.Equal(t, uint64(77), addNode.ID)
			assert.Equal(t, uint16(3), addNode.Level)

			_, err = reader.ReadNextCommit()
			assert.ErrorIs(t, err, io.EOF)
		})
	}
}
