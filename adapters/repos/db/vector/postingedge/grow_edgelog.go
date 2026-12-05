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

package postingedge

import "time"

// The log of the changes to the lists of an index in memory laid out by
// posting, with checkpoints (bench-report.md, "Propuesta: volcar sin
// reescribir postings enteros", option A). Not written yet: what follows is
// what its tests (persistent_edgelog_test.go) are written against.

// growEdgeLogMeta is where the log of the lists of an index stands, in its
// meta.
type growEdgeLogMeta struct {
	// Checkpoint is the generation of the last checkpoint that is whole, 0
	// while the index has none, and CheckpointBytes its size.
	Checkpoint      int   `json:"checkpoint,omitempty"`
	CheckpointBytes int64 `json:"checkpointBytes,omitempty"`
	// Segment is the generation of the segment of the log the index appends
	// to, 0 for an index that keeps no log, and Bytes how much of it is the
	// index.
	Segment int   `json:"segment,omitempty"`
	Bytes   int64 `json:"bytes,omitempty"`
	// Sealed is how much of the segment of the generation of the checkpoint
	// is the index, while the one after it is being written.
	Sealed int64 `json:"sealed,omitempty"`
}

// growEdgeLogStats counts what an index wrote to the log of its lists and to
// its checkpoints since it opened.
type growEdgeLogStats struct {
	Frames  int64 `json:"frames"`
	Sets    int64 `json:"sets"`
	Inserts int64 `json:"inserts"`
	Gones   int64 `json:"gones"`
	Bytes   int64 `json:"bytes"`
	// Checkpoints is those that ended; their postings, their lists, their
	// bytes, what they took, and of it what they held the index.
	Checkpoints        int64         `json:"checkpoints"`
	CheckpointBlocks   int64         `json:"checkpointBlocks"`
	CheckpointLists    int64         `json:"checkpointLists"`
	CheckpointBytes    int64         `json:"checkpointBytes"`
	CheckpointTime     time.Duration `json:"checkpointTimeNs"`
	CheckpointLockTime time.Duration `json:"checkpointLockTimeNs"`
}
