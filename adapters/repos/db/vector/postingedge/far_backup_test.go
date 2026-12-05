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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The file of the list of far vectors is no file a backup holds. An index a
// backup restores opens without it and makes its list again with a pass over
// its postings in the background (persistent_far.go), the far vectors that
// came while the backup held the index among them, and every far vector
// finds itself; opened again, its list is that of its file.
//
// Not parallel: it lifts the limit of loads (checkFar).
func TestPersistentFarVectorsOfABackup(t *testing.T) {
	for _, mode := range cacheModes {
		t.Run(mode, func(t *testing.T) {
			const (
				n      = 1300
				before = 1250
				count  = 4
			)
			f := newPersistentFixtureMode(t, n, mode, nil)
			farIDs := plantFar(f, persistentDims, 53, count, 1200, 1270)
			f.add(t, 0, before)
			cut := f.backup(t, 10, func() { f.add(t, before, n) }, nil)

			c := f.restored(t, cut)
			require.NoError(t, c.index.rebuildFar(persistentCtx()))
			checkFar(t, c, farIDs, map[uint64]bool{}, "restored", farFromPass)
			c.restart(t)
			checkFar(t, c, farIDs, map[uint64]bool{}, "restored and opened again", farFromFile)
		})
	}
}
