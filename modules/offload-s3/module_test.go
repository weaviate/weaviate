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

package modsloads3

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func TestUpload_ConcurrentNoFlagRedefinedPanic(t *testing.T) {
	dataDir := t.TempDir()
	className := "TestClass"
	const tenants = 32

	for i := 0; i < tenants; i++ {
		shardDir := filepath.Join(dataDir, strings.ToLower(className), shardName(i))
		require.NoError(t, os.MkdirAll(shardDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(shardDir, "data.bin"), []byte("payload"), 0o644))
	}

	// Route the endpoint via the environment variable so every concurrent upload
	// uses the same unreachable endpoint without relying on command-line flags.
	const unreachable = "http://127.0.0.1:1"
	t.Setenv("OFFLOAD_S3_ENDPOINT", unreachable)

	logger, _ := test.NewNullLogger()
	m := New()
	m.logger = logger
	m.DataPath = dataDir
	m.Endpoint = unreachable
	m.Bucket = "weaviate-offload-test"
	m.timeout = 2 * time.Second

	var wg sync.WaitGroup
	panics := make(chan any, tenants)
	for i := 0; i < tenants; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					panics <- r
				}
			}()
			// We expect an error (unreachable endpoint), but never a panic.
			_ = m.Upload(context.Background(), className, shardName(i), "test-node")
		}()
	}
	wg.Wait()
	close(panics)

	for r := range panics {
		t.Errorf("Upload panicked: %v", r)
	}
}

func TestUploadArgs_SkipsScratchFiles(t *testing.T) {
	// Constructed directly: New() registers Prometheus collectors, and the
	// suite already has one module registered.
	m := &Module{
		Endpoint:    "http://127.0.0.1:1",
		Bucket:      "weaviate-offload-test",
		Concurrency: 4,
	}

	args := m.uploadArgs("/var/lib/weaviate/testclass/tenant-0", "TestClass", "tenant-0", "node1")

	// Exact argv, because position matters: s5cmd stops reading flags at the
	// first positional, so an --exclude placed after the source wildcard
	// becomes a third positional and cp fails with "expected source and
	// destination arguments".
	require.Equal(t, []string{
		"--endpoint-url=http://127.0.0.1:1",
		"cp",
		"--concurrency=4",
		"--exclude=*.tmp",
		"--exclude=*.deleteme",
		"--exclude=hashtree_uuid/*",
		"/var/lib/weaviate/testclass/tenant-0/*",
		"s3://weaviate-offload-test/testclass/tenant-0/node1/",
	}, args)
}

// A crash between a compaction marking its left segment and renaming the
// merged one leaves the .tmp as the only copy of the left's data, and a shard
// frozen without being loaded since still has it.
func TestUploadCommands_KeepAnInterruptedCompactionsMergedSegment(t *testing.T) {
	m := &Module{Endpoint: "http://127.0.0.1:1", Bucket: "weaviate-offload-test", Concurrency: 4}
	localPath := t.TempDir()
	objects := filepath.Join(localPath, "lsm", "objects")
	require.NoError(t, os.MkdirAll(objects, 0o755))
	for _, name := range []string{
		"segment-1.db.7.deleteme", "segment-2.db", "segment-1_2.l1.s0.db.tmp",
		"segment-2.bloom.tmp", "segment-3.db.tmp",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(objects, name), []byte("d"), 0o644))
	}
	// next to its left segment a merged segment is a leftover the load deletes
	property := filepath.Join(localPath, "lsm", "property_name")
	require.NoError(t, os.MkdirAll(property, 0o755))
	for _, name := range []string{"segment-1.db", "segment-3.db", "segment-1_2.db.tmp"} {
		require.NoError(t, os.WriteFile(filepath.Join(property, name), []byte("d"), 0o644))
	}

	cmds, err := m.uploadCommands(localPath, "TestClass", "tenant-0", "node1")
	require.NoError(t, err)
	require.Equal(t, [][]string{
		m.uploadArgs(localPath, "TestClass", "tenant-0", "node1"),
		{
			"--endpoint-url=http://127.0.0.1:1",
			"cp",
			"--concurrency=4",
			filepath.Join(objects, "segment-1_2.l1.s0.db.tmp"),
			"s3://weaviate-offload-test/testclass/tenant-0/node1/lsm/objects/",
		},
	}, cmds)
}

func shardName(i int) string {
	return fmt.Sprintf("tenant-%d", i)
}
