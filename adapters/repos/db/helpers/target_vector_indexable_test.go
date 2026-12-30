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

package helpers

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/vectorindex"
)

func TestTargetVectorIndexable(t *testing.T) {
	const (
		hnsw    = vectorindex.VectorIndexTypeHNSW
		flat    = vectorindex.VectorIndexTypeFLAT
		dynamic = vectorindex.VectorIndexTypeDYNAMIC
		hfresh  = vectorindex.VectorIndexTypeHFresh
	)
	tests := []struct {
		name         string
		targetVector string
		indexType    string
		want         bool
	}{
		{name: "valid", targetVector: "vec", indexType: hnsw, want: true},
		{name: "dash", targetVector: "my-vec", indexType: hnsw, want: true},
		{name: "dot dot", targetVector: "..", indexType: hnsw, want: true},
		{name: "single dot", targetVector: ".", indexType: hnsw, want: true},
		// flat's metadata file for "." and ".." is the legacy vector's
		{name: "dot dot, flat", targetVector: "..", indexType: flat},
		{name: "single dot, flat", targetVector: ".", indexType: flat},
		{name: "dot dot, dynamic", targetVector: "..", indexType: dynamic},
		{name: "single dot, dynamic", targetVector: ".", indexType: dynamic},
		{name: "dot dot, hfresh", targetVector: "..", indexType: hfresh, want: true},
		{name: "dotted, flat", targetVector: "a.b", indexType: flat, want: true},
		{name: "backslash", targetVector: `a\b`, indexType: hnsw, want: true},
		{name: "empty", targetVector: "", indexType: hnsw},
		{name: "slash", targetVector: "a/b", indexType: hnsw},
		{name: "traversal", targetVector: "../../x", indexType: hnsw},
		{name: "NUL", targetVector: "a\x00b", indexType: hnsw},
		// hnsw's longest name is "vectors_<name>.hnsw.commitlog.d", 25 bytes over
		{name: "hnsw at the limit", targetVector: strings.Repeat("a", 230), indexType: hnsw, want: true},
		{name: "hnsw over the limit", targetVector: strings.Repeat("a", 231), indexType: hnsw},
		{name: "unknown type is hnsw", targetVector: strings.Repeat("a", 231), indexType: ""},
		{name: "dynamic is bounded by hnsw", targetVector: strings.Repeat("a", 231), indexType: dynamic},
		// flat's longest name is "vectors_compressed_<name>", 19 bytes over
		{name: "flat at the limit", targetVector: strings.Repeat("a", 236), indexType: flat, want: true},
		{name: "flat over the limit", targetVector: strings.Repeat("a", 237), indexType: flat},
		// hfresh's longest name is its centroid graph's commit log,
		// "vectors_<name>_centroids.hnsw.commitlog.d", 35 bytes over
		{name: "hfresh at the limit", targetVector: strings.Repeat("a", 220), indexType: hfresh, want: true},
		{name: "hfresh over the limit", targetVector: strings.Repeat("a", 221), indexType: hfresh},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, TargetVectorIndexable(tt.targetVector, tt.indexType))
		})
	}
}

func TestVectorIndexArtifactsFor_UnusableNames(t *testing.T) {
	for _, targetVector := range []string{"", "a/b", "../../x", "a\x00b"} {
		t.Run(targetVector, func(t *testing.T) {
			assert.Empty(t, VectorIndexArtifactsFor(targetVector, nil).All())
		})
	}

	t.Run("names too long to exist are left out", func(t *testing.T) {
		got := VectorIndexArtifactsFor(strings.Repeat("a", 230), nil).All()
		require.NotEmpty(t, got)
		for _, name := range got {
			assert.LessOrEqual(t, len(name), maxFileNameLen, name)
		}
		assert.Contains(t, got, GetHNSWCommitLogDirName(strings.Repeat("a", 230)))

		got = VectorIndexArtifactsForID(VectorIndexIDForTarget(strings.Repeat("a", 230)), nil).All()
		require.NotEmpty(t, got)
		for _, name := range got {
			assert.LessOrEqual(t, len(name), maxFileNameLen, name)
		}
	})
}

// No two targets share a shard directory, dotted names included.
func TestVectorIndexArtifactsFor_ShardDirsNeverCollide(t *testing.T) {
	targetVectors := []string{
		"a", "a.hnsw", "a.hnsw.commitlog", "a.hnsw.snapshot", "a.hfresh", "a.queue",
		"a.hnsw.commitlog.d", "a.queue.d", "a_centroids", "compressed", ".", "..",
	}
	owner := map[string]string{}
	for _, targetVector := range targetVectors {
		for _, dir := range VectorIndexArtifactsFor(targetVector, nil).ShardDirs {
			if other, ok := owner[dir]; ok {
				t.Fatalf("%q and %q both own shard dir %q", other, targetVector, dir)
			}
			owner[dir] = targetVector
		}
	}
}

// "." and ".." derive the legacy vector's flat metadata file name; a drop of
// either must not list it.
func TestVectorIndexArtifacts_LeaveTheLegacyFlatMetadataFile(t *testing.T) {
	legacy := FlatMetadataFileName("")
	for _, targetVector := range []string{".", ".."} {
		t.Run(targetVector, func(t *testing.T) {
			assert.NotContains(t, VectorIndexArtifactsFor(targetVector, nil).All(), legacy)
			assert.NotContains(t, VectorIndexArtifactNamesForID(VectorIndexIDForTarget(targetVector)).All(), legacy)
			assert.NotContains(t, VectorIndexArtifactsForID(VectorIndexIDForTarget(targetVector), nil).All(), legacy)
		})
	}
	assert.Contains(t, VectorIndexArtifactNamesForID("main").All(), legacy, "the legacy vector still owns it")
	assert.Contains(t, VectorIndexArtifactsFor("a.b", nil).All(), FlatMetadataFileName("a.b"))
}

func TestDropTaskAcceptsTargetVector(t *testing.T) {
	for targetVector, want := range map[string]bool{
		"vec": true, "my-vec": true, "a.b": true, ".": true,
		"": false, "..": false, "a..b": false, "a/b": false, `a\b`: false,
	} {
		assert.Equal(t, want, DropTaskAcceptsTargetVector(targetVector), targetVector)
	}
}

// TargetVectorIndexable runs on every client write, once per named vector.
func TestTargetVectorIndexableDoesNotAllocate(t *testing.T) {
	for _, indexType := range []string{
		vectorindex.VectorIndexTypeHNSW, vectorindex.VectorIndexTypeFLAT,
		vectorindex.VectorIndexTypeDYNAMIC, vectorindex.VectorIndexTypeHFresh,
	} {
		allocs := testing.AllocsPerRun(100, func() {
			_ = TargetVectorIndexable("title_vector", indexType)
		})
		assert.Zero(t, allocs, indexType)
	}
}

func TestMaxTargetVectorNameLen(t *testing.T) {
	for indexType, want := range map[string]int{
		vectorindex.VectorIndexTypeHNSW:    230,
		vectorindex.VectorIndexTypeDYNAMIC: 230,
		vectorindex.VectorIndexTypeFLAT:    236,
		vectorindex.VectorIndexTypeHFresh:  220,
		"":                                 230,
	} {
		assert.Equal(t, want, MaxTargetVectorNameLen(indexType), indexType)
	}
}
