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

import "context"

// edgeLogCounts returns what the index wrote to the log of its lists since it
// opened, where the log stands, and whether it keeps one. Not written yet:
// no index keeps one.
func (p *Persistent) edgeLogCounts() (growEdgeLogStats, growEdgeLogMeta, bool) {
	return growEdgeLogStats{}, growEdgeLogMeta{}, false
}

// checkpointNow writes a checkpoint of the lists now. Not written yet: it
// writes none.
func (p *Persistent) checkpointNow(context.Context) error { return nil }
