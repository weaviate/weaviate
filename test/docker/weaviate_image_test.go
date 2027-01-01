//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package docker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// fakeDocker numbers its builds. A build fails without testcontainers' labels or
// while the file "broken" exists, and "docker image inspect" finds the image
// while the file "image" exists.
const fakeDocker = `#!/bin/sh
cd "$FAKE_DOCKER_DIR" || exit 1
case "$1" in
image) test -e image ;;
build)
  case "$*" in *"--label org.testcontainers.sessionId="*) ;; *) echo "missing testcontainers labels" >&2; exit 1 ;; esac
  echo >> builds
  if [ -e broken ]; then echo "main.go:3:1: undefined: foo" >&2; exit 1; fi
  touch image
  while [ "$1" != --iidfile ]; do shift; done
  echo "sha256:build-$(grep -c '' builds)" > "$2" ;;
esac
`

func TestResolveWeaviateImage(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(fakeDocker), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "broken"), nil, 0o644))
	t.Setenv("FAKE_DOCKER_DIR", dir)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(envTestWeaviateImage, "")
	t.Cleanup(func() { builtWeaviateImage.id = "" })

	requireImage := func(want string) {
		t.Helper()
		got, err := resolveWeaviateImage(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	_, err := resolveWeaviateImage(t.Context())
	require.ErrorContains(t, err, "undefined: foo", "the error must carry the compiler output")

	// The failed build is not kept, and concurrent callers share the next one.
	require.NoError(t, os.Remove(filepath.Join(dir, "broken")))
	ids := make([]string, 4)
	var eg errgroup.Group
	for i := range ids {
		eg.Go(func() (err error) {
			ids[i], err = resolveWeaviateImage(t.Context())
			return err
		})
	}
	require.NoError(t, eg.Wait())
	require.Equal(t, []string{"sha256:build-2", "sha256:build-2", "sha256:build-2", "sha256:build-2"}, ids)

	// Ryuk deleted the image between two clusters.
	require.NoError(t, os.Remove(filepath.Join(dir, "image")))
	requireImage("sha256:build-3")

	t.Setenv(envTestWeaviateImage, "weaviate/test-server")
	requireImage("weaviate/test-server")
}
