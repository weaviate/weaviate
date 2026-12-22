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
	"context"
	"os"
	"path/filepath"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/diskio"
)

// The mark of a drop, and what reaches the disk before an index lets go of
// what it could be built again from.
//
// Files and buckets of an index with no meta are one of three things:
//
//   - a base whose build did not end: the build left the list of what it
//     creates before it wrote any of it (persistent_build.go), and whoever
//     opens the index removes what the list names;
//   - an index whose drop did not end: the drop left its mark before it
//     removed anything, and whoever opens the index removes the rest of it
//     and opens a new one;
//   - an index that has lost its meta: nothing of it is removed, and it does
//     not open (openWithoutMeta).
//
// The mark of a drop is an empty file in the directory of the index, handed
// to the disk with the directory that names it, and the last thing a drop
// removes.
const dropMarkFile = "index.dropping"

// syncPath hands a file or a directory to the disk.
func (p *Persistent) syncPath(path string) error {
	if p.cfg.fsync != nil {
		return p.cfg.fsync(path)
	}
	return diskio.Fsync(path)
}

// putMark leaves a mark in the directory of the index, and returns once the
// disk has it under its name.
func (p *Persistent) putMark(name string) error {
	path := filepath.Join(p.dir, name)
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		return err
	}
	if err := p.syncPath(path); err != nil {
		return err
	}
	return p.syncPath(p.dir)
}

// hasMark tells whether a mark is in the directory of the index. A directory
// that is not there has none.
func (p *Persistent) hasMark(name string) (bool, error) {
	_, err := os.Stat(filepath.Join(p.dir, name))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, errors.Wrapf(err, "look for the mark %s of the index", name)
}

// removeAll removes everything of the index, which is closed and marked as
// being dropped: its buckets, the vectors kept aside and the codes of the
// centroid graph with them, the directory of a build of the base, which a
// build that failed and could not remove what it wrote leaves with its list,
// and its directory, the mark of the drop the last thing in it.
func (p *Persistent) removeAll(ctx context.Context) error {
	buckets := append(p.baseBucketNames(), p.stagingName(), helpers.PostingEdgeCentroidCodesBucketName(p.cfg.ID))
	for _, name := range buckets {
		if err := shutdownBucket(ctx, p.store, name); err != nil {
			return errors.Wrapf(err, "close the bucket %s", name)
		}
		if err := os.RemoveAll(filepath.Join(p.store.GetDir(), name)); err != nil {
			return errors.Wrapf(err, "remove the bucket %s", name)
		}
	}
	if err := os.RemoveAll(p.buildDir); err != nil {
		return errors.Wrap(err, "remove the directory of a build of the base")
	}
	entries, err := os.ReadDir(p.dir)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "read the directory of the index")
	}
	for _, entry := range entries {
		if entry.Name() == dropMarkFile {
			continue
		}
		if err := os.RemoveAll(filepath.Join(p.dir, entry.Name())); err != nil {
			return errors.Wrap(err, "remove the directory of the index")
		}
	}
	return errors.Wrap(os.RemoveAll(p.dir), "remove the directory of the index")
}

// syncFirstMeta hands the first meta of the index to the disk, its file and
// the directory that names it: from here on the base is the index for whoever
// opens it, a machine that went down included. The caller holds none of the
// locks of the index.
func (p *Persistent) syncFirstMeta() error {
	if err := p.syncPath(filepath.Join(p.dir, diskMetaFile)); err != nil {
		return errors.Wrap(err, "sync the first meta of the index")
	}
	return errors.Wrap(p.syncPath(p.dir), "sync the directory of the first meta of the index")
}

// buildListThere tells whether the list of a build of the base is on disk.
func (p *Persistent) buildListThere() (bool, error) {
	_, err := os.Stat(filepath.Join(p.buildDir, buildListFile))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, errors.Wrap(err, "look for the list of a build of the base")
}
