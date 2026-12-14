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

package hnsw

import (
	"fmt"
	"strings"
)

// QuantizerNone is what EnabledQuantizer returns for a config that enables no
// quantizer.
const QuantizerNone = "none"

// EnabledQuantizer names the quantizer a config enables. A valid config
// enables at most one; several are joined so that such a config never compares
// equal to a valid one.
func EnabledQuantizer(c UserConfig) string {
	var enabled []string
	if c.PQ.Enabled {
		enabled = append(enabled, "pq")
	}
	if c.SQ.Enabled {
		enabled = append(enabled, "sq")
	}
	if c.RQ.Enabled {
		enabled = append(enabled, "rq")
	}
	if c.BQ.Enabled {
		enabled = append(enabled, "bq")
	}
	if len(enabled) == 0 {
		return QuantizerNone
	}
	return strings.Join(enabled, "+")
}

// ValidateQuantizerUnchanged freezes which quantizer an index uses once one is
// enabled: it can neither be swapped for another one nor disabled. The
// compressed vectors and the commit log on disk belong to the quantizer that
// built them, and nothing re-encodes them, so a config that names a different
// one (or none) no longer describes the index it is loaded against. Enabling a
// quantizer on an uncompressed index stays allowed, that is the deferred
// upgrade path.
//
// This is a check for a class update a user sends, to run before the update is
// proposed. It must not run when an update is applied: the RAFT log of a
// cluster that ran a version without this check can hold such a change, and a
// node replaying its log has to apply it again.
func ValidateQuantizerUnchanged(initial, updated UserConfig) error {
	oldQuantizer := EnabledQuantizer(initial)
	if oldQuantizer == QuantizerNone {
		return nil
	}
	if newQuantizer := EnabledQuantizer(updated); newQuantizer != oldQuantizer {
		return fmt.Errorf("quantizer is immutable once enabled: attempted change from \"%v\" to \"%v\"",
			oldQuantizer, newQuantizer)
	}
	return nil
}
