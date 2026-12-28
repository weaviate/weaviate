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

package db

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShardVersioner_ClosesItsFile(t *testing.T) {
	versionPath := filepath.Join(t.TempDir(), "version")
	_, err := newShardVersioner(versionPath, false)
	require.NoError(t, err)

	// a file left open would otherwise be closed by its finalizer
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	openFiles := func() int { return len(openDescriptorNames(t)) }

	before := openFiles()
	for range 20 {
		_, err := newShardVersioner(versionPath, true)
		require.NoError(t, err)
	}
	require.Equal(t, before, openFiles())
}

func TestShardVersioner_SyncsAVersionItWrites(t *testing.T) {
	tests := []struct {
		name         string
		existing     []byte
		dataPresent  bool
		failedBefore bool
		version      uint16
		synced       int
	}{
		{name: "a new shard", version: ShardCodeBaseVersion, synced: 1},
		{name: "a shard built before the versioner", dataPresent: true, version: 1, synced: 1},
		{name: "an empty file a crash left", existing: []byte{}, version: ShardCodeBaseVersion, synced: 1},
		{name: "a stored version is only read", existing: binary.LittleEndian.AppendUint16(nil, ShardCodeBaseVersion), dataPresent: true, version: ShardCodeBaseVersion},
		{name: "a retry after a failed sync", failedBefore: true, version: ShardCodeBaseVersion, synced: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			versionPath := filepath.Join(t.TempDir(), "version")
			if tc.existing != nil {
				require.NoError(t, os.WriteFile(versionPath, tc.existing, 0o644))
			}
			if tc.failedBefore {
				require.Error(t, (&shardVersioner{}).init(versionPath, tc.dataPresent, func(*os.File) error {
					return errors.New("sync failed")
				}))
				entries, err := os.ReadDir(filepath.Dir(versionPath))
				require.NoError(t, err)
				require.Empty(t, entries, "a version that failed to sync must not be published")
			}
			synced := 0
			sv := &shardVersioner{}
			require.NoError(t, sv.init(versionPath, tc.dataPresent, func(f *os.File) error {
				synced++
				return f.Sync()
			}))
			require.Equal(t, tc.version, sv.version)
			require.Equal(t, tc.synced, synced)
		})
	}
}
