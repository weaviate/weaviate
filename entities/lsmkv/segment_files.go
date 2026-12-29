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

package lsmkv

import (
	"path/filepath"
	"strings"
)

// InterruptedCompactions returns which of names, one bucket directory's
// entries, are compaction merged segments whose left segment is gone: a crash
// or a failed switch left each between marking the segments it merged for
// deletion and renaming it. Until a load adopts one it holds the left segment's
// only copy, so a copy of the bucket must keep it. Next to its left segment it
// is a leftover that a load deletes, or refuses if the right one is gone too,
// so copies skip it. Mirrors the load's rule (newSegmentGroup).
func InterruptedCompactions(names []string) map[string]bool {
	held := map[string]bool{}
	for _, name := range names {
		if ok, _ := filepath.Match("segment-*_*.db.tmp", name); !ok {
			continue
		}
		id, _, _ := strings.Cut(strings.TrimPrefix(name, "segment-"), ".")
		ids := strings.Split(id, "_")
		if len(ids) == 2 && !hasSegment(names, ids[0]) {
			held[name] = true
		}
	}
	return held
}

func hasSegment(names []string, id string) bool {
	prefix := "segment-" + id + "."
	for _, name := range names {
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".db") {
			return true
		}
	}
	return false
}
