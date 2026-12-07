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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/pkg/errors"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/entities/diskio"
)

// The marks of an index, which tell what there is on disk of one that has no
// meta.
//
// The meta is the last thing the build of a base writes, and what makes the
// base the index. Files and buckets of an index with no meta are one of three
// things, and nothing but a mark tells them apart:
//
//   - a base whose build did not end: it is removed, and built again from the
//     vectors it was built from, which are still kept aside;
//   - an index whose drop did not end: the rest of it is removed, and what
//     opens is a new index;
//   - an index that has lost its meta: nothing of it is removed, since it may
//     be all there is of its vectors, and it does not open.
//
// So the build of a base leaves a mark before it writes anything and takes
// it away once the first meta has reached the disk, and a drop leaves another
// before it removes anything, which is the last thing it removes. Both are
// empty files in the directory of the index, handed to the disk with the
// directory that names them. With neither mark and no meta, an index of which
// anything is left is refused (Open).
const (
	// buildMarkFile is there while the first base of the index is written.
	buildMarkFile = "base.building"
	// dropMarkFile is there while the index is dropped.
	dropMarkFile = "index.dropping"
)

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

// takeMark takes a mark away, if it is there.
func (p *Persistent) takeMark(name string) error {
	err := os.Remove(filepath.Join(p.dir, name))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// baseBuckets lists the buckets of the index in the store but the one of the
// vectors kept aside: those a base is written to.
func (p *Persistent) baseBuckets() []string {
	all := helpers.PostingEdgeBucketNames(p.cfg.ID)
	names := make([]string, 0, len(all))
	for _, name := range all {
		if name != p.stagingName() {
			names = append(names, name)
		}
	}
	return names
}

// leftOfABase lists what there is on disk of a base: what the directory of
// the index holds, but its marks, and the directories of its buckets. It
// opens and changes nothing.
func (p *Persistent) leftOfABase() ([]string, error) {
	var left []string
	entries, err := os.ReadDir(p.dir)
	if err != nil && !os.IsNotExist(err) {
		return nil, errors.Wrap(err, "read the directory of the index")
	}
	for _, entry := range entries {
		if name := entry.Name(); name != buildMarkFile && name != dropMarkFile {
			left = append(left, filepath.Join(p.dir, name))
		}
	}
	for _, name := range p.baseBuckets() {
		path := filepath.Join(p.store.GetDir(), name)
		if _, err := os.Stat(path); err == nil {
			left = append(left, path)
		} else if !os.IsNotExist(err) {
			return nil, errors.Wrapf(err, "look for the bucket %s", name)
		}
	}
	return left, nil
}

// refuseWithoutMeta is the error of an index that has no meta, was neither
// being built nor being dropped, and has something left on disk. It names the
// meta and what is left, and nothing was opened, removed or created.
func (p *Persistent) refuseWithoutMeta(left []string) error {
	const shown = 4
	names := left
	more := ""
	if len(names) > shown {
		names, more = names[:shown], ", ..."
	}
	return errors.Errorf("the index has no meta (%s is not there) and was neither being built nor being dropped, "+
		"and %d files or directories of it are left: %s%s. It is not opened, and nothing of it was removed or "+
		"changed: an index is its meta and what the meta tells of, and without it what is left cannot be told from "+
		"another index. Give it its meta back, or remove what is left of it for the index to start empty",
		filepath.Join(p.dir, diskMetaFile), len(left), strings.Join(names, ", "), more)
}

// discardBase removes what there is of a base without a meta, in the
// directory of the index and in the store: the buckets of the index, which
// must not be open, with everything in them. The mark of the build goes the
// last: a process that dies before the end leaves it, and whoever opens the
// index goes on from here.
func (p *Persistent) discardBase(ctx context.Context) error {
	// The meta first, where a base that was written whole is discarded: with
	// its meta and without the rest it would be taken for the index.
	if err := os.Remove(filepath.Join(p.dir, diskMetaFile)); err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "remove the meta of a base that is discarded")
	}
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return errors.Wrap(err, "read the directory of the index")
	}
	for _, entry := range entries {
		if entry.Name() == buildMarkFile {
			continue
		}
		if err := os.RemoveAll(filepath.Join(p.dir, entry.Name())); err != nil {
			return errors.Wrap(err, "remove what a build left")
		}
	}
	for _, name := range p.baseBuckets() {
		if err := shutdownBucket(ctx, p.store, name); err != nil {
			return errors.Wrapf(err, "close the bucket %s", name)
		}
		if err := os.RemoveAll(filepath.Join(p.store.GetDir(), name)); err != nil {
			return errors.Wrapf(err, "remove the bucket %s", name)
		}
	}
	return errors.Wrap(p.takeMark(buildMarkFile), "take away the mark of the build of the base")
}

// removeAll removes everything of the index, which is closed and marked as
// being dropped: its buckets, the vectors kept aside with them, what a build
// left, and its directory, the mark of the drop the last thing in it.
func (p *Persistent) removeAll(ctx context.Context) error {
	for _, name := range helpers.PostingEdgeBucketNames(p.cfg.ID) {
		if err := shutdownBucket(ctx, p.store, name); err != nil {
			return errors.Wrapf(err, "close the bucket %s", name)
		}
		if err := os.RemoveAll(filepath.Join(p.store.GetDir(), name)); err != nil {
			return errors.Wrapf(err, "remove the bucket %s", name)
		}
	}
	if err := os.RemoveAll(p.buildDir); err != nil {
		return errors.Wrap(err, "remove what a build left")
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

// markBuild leaves the mark of the build of the base, before anything of the
// base is written.
func (p *Persistent) markBuild() error {
	return errors.Wrap(p.putMark(buildMarkFile), "mark the build of the base")
}

// baseBuilt hands the first meta of the index to the disk, its file and the
// directory that names it, and takes the mark of the build away: from here on
// the base is the index for whoever opens it, a machine that went down
// included. The caller holds none of the locks of the index. An index that
// opens with its meta and the mark, of a build that died between the two,
// does the same before it lets go of the vectors the base was built from.
func (p *Persistent) baseBuilt() error {
	if err := p.syncPath(filepath.Join(p.dir, diskMetaFile)); err != nil {
		return errors.Wrap(err, "sync the first meta of the index")
	}
	if err := p.syncPath(p.dir); err != nil {
		return errors.Wrap(err, "sync the directory of the first meta of the index")
	}
	return errors.Wrap(p.takeMark(buildMarkFile), "take away the mark of the build of the base")
}

// listsOnDisk tells whether the index under dir is one in memory laid out by
// posting that has its lists on disk, and where: in the log of its lists,
// from its last checkpoint, or dumped to its rows; and how many vectors it
// holds. It reads the meta as an index that opens has it: the one of the last
// record of the journal, if the journal holds one, and the file otherwise.
//
// It answers no for whatever is not such an index: one with no meta, one that
// is being dropped, one whose meta or journal cannot be read, which whoever
// opens it refuses with its own error, one in rows, and one in memory whose
// lists are in pages by doc id, which has none on disk.
func listsOnDisk(dir string) (had string, vectors int) {
	if _, err := os.Stat(filepath.Join(dir, dropMarkFile)); err == nil {
		return "", 0
	}
	raw, err := os.ReadFile(filepath.Join(dir, diskMetaFile))
	if err != nil {
		return "", 0
	}
	var meta growMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return "", 0
	}
	journaled, err := readGrowJournal(filepath.Join(dir, growJournalFile))
	if err != nil {
		return "", 0
	}
	if len(journaled) > 0 {
		meta = growMeta{}
		if err := json.Unmarshal(journaled[len(journaled)-1].meta, &meta); err != nil {
			return "", 0
		}
	}
	switch {
	case !meta.MemEdges:
		return "", 0
	case meta.EdgeLog.Checkpoint > 0:
		return "the log of its lists and its last checkpoint", meta.Live
	case meta.EdgesDumped:
		return "the dump of its lists in its rows", meta.Live
	}
	return "", 0
}
