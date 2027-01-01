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
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/testcontainers/testcontainers-go"
)

// builtWeaviateImage holds the ID of the image resolveWeaviateImage built.
var builtWeaviateImage struct {
	sync.Mutex
	id string
}

// resolveWeaviateImage returns the image named in TEST_WEAVIATE_IMAGE. If that
// variable is unset, it builds the repository's Dockerfile on the first call and
// returns that image to later calls in the same test process while it exists.
func resolveWeaviateImage(ctx context.Context) (string, error) {
	if image := os.Getenv(envTestWeaviateImage); image != "" {
		return image, nil
	}

	builtWeaviateImage.Lock()
	defer builtWeaviateImage.Unlock()

	// Testcontainers' Ryuk container deletes the image when this go test run has
	// had no container or network for 10 s, for example between two tests.
	if id := builtWeaviateImage.id; id != "" &&
		exec.CommandContext(ctx, "docker", "image", "inspect", id).Run() == nil {
		return id, nil
	}

	id, err := buildWeaviateImage(ctx)
	if err != nil {
		return "", fmt.Errorf("build Weaviate image: %w", err)
	}
	builtWeaviateImage.id = id
	return id, nil
}

// buildWeaviateImage runs the docker CLI because the Dockerfile needs BuildKit,
// which testcontainers cannot build with.
func buildWeaviateImage(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel", "--short", "HEAD").Output()
	if err != nil {
		return "", fmt.Errorf("find repository root and revision: %w", err)
	}
	repoRoot, revision, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")

	tmpDir, err := os.MkdirTemp("", "weaviate-image")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)
	idFile := filepath.Join(tmpDir, "id")

	args := []string{"build", "--progress=plain", "--iidfile", idFile, "--build-arg", "GIT_REVISION=" + revision}
	// Ryuk deletes only what carries these labels.
	for k, v := range testcontainers.GenericLabels() {
		args = append(args, "--label", k+"="+v)
	}
	fmt.Printf("%s is unset, building the Weaviate image from %s\n", envTestWeaviateImage, repoRoot)
	if out, err := exec.CommandContext(ctx, "docker", append(args, repoRoot)...).CombinedOutput(); err != nil {
		return "", fmt.Errorf("docker build: %w\n%s", errors.Join(err, ctx.Err()), out)
	}

	id, err := os.ReadFile(idFile)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(id)), nil
}
