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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/usecases/monitoring"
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
		"--exclude=hashtree_uuid/*",
		"/var/lib/weaviate/testclass/tenant-0/*",
		"s3://weaviate-offload-test/testclass/tenant-0/node1/",
	}, args)
}

// TestUpload_ReplacesEarlierUpload: keys a failed freeze or a failed post-unfreeze delete left
// under the node's prefix must not come back on the next unfreeze next to the shard's current files.
func TestUpload_ReplacesEarlierUpload(t *testing.T) {
	const prefix = "s3://weaviate-offload-test/testclass/tenant-0/"
	cases := []struct {
		name  string
		stale map[string]string
		local map[string]string // nil: the node holds no shard directory
	}{
		{
			name: "segments compacted and a wal flushed since the earlier upload",
			stale: map[string]string{
				"lsm/objects/segment-1.l0.s0.db": "object k",
				"lsm/objects/segment-2.wal":      "writes before k was deleted",
			},
			local: map[string]string{
				"lsm/objects/segment-2.l1.s0.db": "segments 1 and 2 compacted, k and its tombstone dropped",
			},
		},
		{
			name:  "reused file name takes the new content",
			stale: map[string]string{"indexcount": "1"},
			local: map[string]string{"indexcount": "2"},
		},
		{
			name:  "shard without local data clears what the prefix held",
			stale: map[string]string{"lsm/objects/segment-1.db": "a deleted tenant of the same name"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			bucket := fakeBucket{
				prefix + "node10/keep": "another node",
				prefix + "node2/keep":  "another node",
			}
			for k, v := range tc.stale {
				bucket[prefix+"node1/"+k] = v
			}
			m := newFakeBucketModule(t, bucket)
			if tc.local != nil {
				require.NoError(t, writeTree(filepath.Join(m.DataPath, "testclass", "tenant-0"), tc.local))
			}

			require.NoError(t, m.Upload(ctx, "TestClass", "tenant-0", "node1"))

			dst := t.TempDir()
			require.NoError(t, m.DownloadToPath(ctx, "TestClass", "tenant-0", "node1", dst))
			got, err := readTree(dst)
			require.NoError(t, err)
			want := tc.local
			if want == nil {
				want = map[string]string{}
			}
			require.Equal(t, want, got)
			require.Equal(t, "another node", bucket[prefix+"node10/keep"])
			require.Equal(t, "another node", bucket[prefix+"node2/keep"])
		})
	}
}

// fakeBucket maps s3 URLs to content with s5cmd's semantics for the argv the module builds
// (flags ignored): cp adds or overwrites keys and never removes one, rm takes a trailing wildcard.
type fakeBucket map[string]string

func (b fakeBucket) run(_ context.Context, args []string) error {
	var pos []string
	for _, a := range args[2:] {
		if !strings.HasPrefix(a, "--") {
			pos = append(pos, a)
		}
	}
	src := strings.TrimSuffix(pos[0], "*")
	found := false
	switch {
	case args[1] == "rm":
		for k := range b {
			if strings.HasPrefix(k, src) {
				delete(b, k)
				found = true
			}
		}
	case strings.HasPrefix(src, "s3://"):
		for k, v := range b {
			if rel, ok := strings.CutPrefix(k, src); ok {
				if err := writeTree(pos[1], map[string]string{rel: v}); err != nil {
					return err
				}
				found = true
			}
		}
	default:
		files, err := readTree(src)
		if err != nil {
			return err
		}
		for rel, v := range files {
			b[pos[1]+rel] = v
			found = true
		}
	}
	if !found {
		return errors.New("no object found")
	}
	return nil
}

func newFakeBucketModule(t *testing.T, bucket fakeBucket) *Module {
	logger, _ := test.NewNullLogger()
	return &Module{
		Bucket:      "weaviate-offload-test",
		Concurrency: 1,
		DataPath:    t.TempDir(),
		logger:      logger,
		timeout:     10 * time.Second,
		metrics:     monitoring.NewTenantOffloadMetrics(monitoring.Config{}, prometheus.NewRegistry()),
		run:         bucket.run,
	}
}

func writeTree(dir string, files map[string]string) error {
	for rel, content := range files {
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func readTree(dir string) (map[string]string, error) {
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		files[filepath.ToSlash(rel)] = string(content)
		return err
	})
	return files, err
}

func shardName(i int) string {
	return fmt.Sprintf("tenant-%d", i)
}
