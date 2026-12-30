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

package testinghelpers

import (
	"encoding/binary"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv/segmentindex"
)

// CorruptSegmentRootChildPointers points the root children of every index in
// the segment at path past the end of the file, so a key lookup that descends
// below the root fails with an error. The data section stays intact.
func CorruptSegmentRootChildPointers(t testing.TB, path string) {
	t.Helper()

	contents, err := os.ReadFile(path)
	require.NoError(t, err)

	header, err := segmentindex.ParseHeader(contents[:segmentindex.HeaderSize])
	require.NoError(t, err)

	// with secondary indices the header points at their offset table, and the
	// primary index starts after it. Damage every index the segment carries, so
	// a read descending any of them meets the corruption.
	starts := []uint64{header.IndexStart}
	if header.SecondaryIndices > 0 {
		starts[0] = header.IndexStart + uint64(header.SecondaryIndices)*8
		for i := uint64(0); i < uint64(header.SecondaryIndices); i++ {
			starts = append(starts, binary.LittleEndian.Uint64(contents[header.IndexStart+i*8:]))
		}
	}

	past := uint64(len(contents)) + 1
	for _, start := range starts {
		// node layout: [keyLen:4][key:keyLen][start:8][end:8][left:8][right:8]
		keyLen := binary.LittleEndian.Uint32(contents[start:])
		childBase := start + 4 + uint64(keyLen) + 16
		require.Less(t, childBase+16, uint64(len(contents)), "root node past the file")
		binary.LittleEndian.PutUint64(contents[childBase:], past)
		binary.LittleEndian.PutUint64(contents[childBase+8:], past)
	}

	require.NoError(t, os.WriteFile(path, contents, 0o644))
}
