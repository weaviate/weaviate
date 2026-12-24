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
	"context"
	"fmt"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	"github.com/weaviate/weaviate/entities/searchparams"
)

// VectorIndex is anything that indexes vectors efficiently. For an example
// look at ./vector/hnsw/index.go
type VectorIndex interface {
	Type() common.IndexType
	Add(ctx context.Context, id uint64, vector []float32) error
	AddBatch(ctx context.Context, ids []uint64, vector [][]float32) error
	Delete(id ...uint64) error
	SearchByVector(ctx context.Context, vector []float32, k int, allow helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	SearchByVectorDistance(ctx context.Context, vector []float32, dist float32,
		maxLimit int64, allow helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	UpdateUserConfig(updated schemaConfig.VectorIndexConfig, callback func()) error
	Drop(ctx context.Context) error
	Shutdown(ctx context.Context) error
	Flush() error
	PrepareForBackup(ctx context.Context) error
	ResumeAfterBackup(ctx context.Context) error
	ListFiles(ctx context.Context, basePath string) ([]string, error)
	// SnapshotMutableFiles copies each file this index owns and mutates in
	// place to dstFor(relPath) and returns those relPaths, relative to basePath.
	SnapshotMutableFiles(ctx context.Context, basePath string, dstFor func(relPath string) string) ([]string, error)
	PostStartup(ctx context.Context)
	Compressed() bool
	Multivector() bool
	ValidateBeforeInsert(vector []float32) error
	// ContainsDoc returns true if the index has indexed document with a given id.
	// It must return false if the document does not exist, or has a tombstone.
	ContainsDoc(docID uint64) bool
	Preload(id uint64, vector []float32)
	// Iterate over all indexed document ids in the index.
	// Consistency or order is not guaranteed, as the index may be concurrently modified.
	// If the callback returns false, the iteration will stop.
	Iterate(fn func(docID uint64) bool)
	QueryVectorDistancer(queryVector []float32) common.QueryVectorDistancer
	// CompressionStats returns the compression statistics for this index
	CompressionStats() compressionhelpers.CompressionStats
}

// checkVectorKind refuses a payload whose shape does not match what the
// target's index is configured for. Every hnsw implements VectorIndexMulti,
// so the configured capability is what counts; a mismatch that slips past
// here is only caught after the object is stored, or never with async
// indexing. The noop index stands in for skipped indexing and takes anything.
func checkVectorKind(index VectorIndex, targetVector string, multi bool) error {
	if index.Type() == common.IndexTypeNoop || index.Multivector() == multi {
		return nil
	}
	if multi {
		return fmt.Errorf("target vector %q: %s index does not support multi-vectors", targetVector, index.Type())
	}
	return fmt.Errorf("target vector %q: %s index is configured for multi-vectors and does not accept single vectors",
		targetVector, index.Type())
}

// validateQueryVectors checks the shape of a query vector against the index
// before a search runs. The index compares vector lengths only while it
// compares candidates, so a filter that matches no objects skips that check
// entirely and the query silently returns an empty result instead of an error.
func validateQueryVectors(index VectorIndex, targetVector string, query any) error {
	switch v := query.(type) {
	case []float32:
		if err := index.ValidateBeforeInsert(v); err != nil {
			return fmt.Errorf("vector search for target vector %q: %w", targetVector, err)
		}
	case [][]float32:
		for _, vector := range v {
			if err := index.ValidateBeforeInsert(vector); err != nil {
				return fmt.Errorf("multi vector search for target vector %q: %w", targetVector, err)
			}
		}
	}
	return nil
}

// asMultiVectorIndex is checkVectorKind for a multi-vector operation, also
// guarding the type assertion for indexes that never implement the interface.
func asMultiVectorIndex(index VectorIndex, targetVector string) (VectorIndexMulti, error) {
	err := checkVectorKind(index, targetVector, true)
	if err != nil {
		return nil, err
	}
	multiIndex, ok := index.(VectorIndexMulti)
	if !ok {
		return nil, fmt.Errorf("target vector %q: %s index does not support multi-vectors", targetVector, index.Type())
	}
	return multiIndex, nil
}

// VectorIndexMulti is a VectorIndex that supports multi-vector indexing.
type VectorIndexMulti interface {
	AddMulti(ctx context.Context, docId uint64, vector [][]float32) error
	AddMultiBatch(ctx context.Context, docIds []uint64, vectors [][][]float32) error
	DeleteMulti(id ...uint64) error
	SearchByMultiVector(ctx context.Context, vector [][]float32, k int, allow helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	SearchByMultiVectorDistance(ctx context.Context, vector [][]float32, dist float32,
		maxLimit int64, allow helpers.AllowList, params *searchparams.VectorIndexParams) ([]uint64, []float32, error)
	QueryMultiVectorDistancer(queryVector [][]float32) common.QueryVectorDistancer
	ValidateMultiBeforeInsert(vector [][]float32) error
}
