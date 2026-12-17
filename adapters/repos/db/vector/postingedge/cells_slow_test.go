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

//go:build integrationTestSlow

package postingedge

import (
	"testing"
)

// The cells of tables of the unit tests that the unit job of the CI does not
// run: with the race detector and the coverage of all the package, the
// package did not fit in the ten minutes the job gives it. Each test here
// runs the whole table of a unit test, of which the unit test keeps some
// cells, said at the unit test.
//
// # How to run them
//
// They are under the tag of the slow integration tests, integrationTestSlow,
// which no job of the CI runs with this package: they run by hand, from the
// root of the repository, and whoever changes what a test of them pins runs
// them before the change goes in:
//
//	go test -count 1 -race -tags integrationTestSlow -run 'InEveryCell$' ./adapters/repos/db/vector/postingedge/
//
// The tag adds these tests to those of the package and takes none away, so
// -run is what keeps the rest from running. They take 17 seconds on a laptop
// of 10 cores with the race detector.
//
// Why not the plain integration tag: under integrationTest the job of the
// integration tests of the vector packages would run this whole package, as
// it runs every package whose test files change with the tag, with the race
// detector and the coverage of all of adapters/repos.

// TestPersistentBackupRestoresTheIndexItTook with every backup in both ways
// of keeping the codes (persistent_backup_restore_test.go).
func TestPersistentBackupRestoresTheIndexItTookInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentBackupRestoresTheIndexItTook)
}

// The tests of the list of far vectors on disk with both ways of keeping the
// codes, of which the unit tests run those with the routing codes in memory
// alone (farUnitModes, far_test.go).
func TestPersistentFarVectorsFindThemselvesInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentFarVectorsFindThemselves)
}

func TestPersistentFarVectorsOfBeforeTheHistogramTellsInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentFarVectorsOfBeforeTheHistogramTells)
}

func TestPersistentFarVectorsAfterACrashInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentFarVectorsAfterACrash)
}

func TestPersistentFarListMadeAgainInTheBackgroundInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentFarListMadeAgainInTheBackground)
}

func TestPersistentFarListMadeAgainNextToFlushesInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, persistentFarListMadeAgainNextToFlushes)
}

func TestFarVectorsOutOfAFilterInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, farVectorsOutOfAFilterOnDisk)
}

// TestPersistentLaysOutOnlyWithRoomOnTheDisk with every case of room on the
// disk (persistent_layout_room_test.go).
func TestPersistentLaysOutOnlyWithRoomOnTheDiskInEveryCell(t *testing.T) {
	t.Parallel()
	persistentLaysOutOnlyWithRoomOnTheDisk(t, true)
}

// TestPersistentCleansWhatABuildLeft with every case in both ways of keeping
// the codes (persistent_meta_test.go).
func TestPersistentCleansWhatABuildLeftInEveryCell(t *testing.T) {
	t.Parallel()
	runModes(t, cacheModes, func(t *testing.T, cacheMode string) {
		persistentCleansWhatABuildLeft(t, cacheMode, true)
	})
}
