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

package vectormanifest

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
)

// Rebuild is one attempt at replacing a vector's index with a candidate built
// next to it, which takes over the source's queue.
type Rebuild struct {
	TaskID      string
	TaskVersion uint64
	// CandidateID is the candidate's physical ID, a generated one.
	CandidateID string
	// Config is what the candidate is built with. Its index type may differ
	// from the source's, but a load builds the index the schema names and
	// refuses one the record gives another type, so a shard restarted during
	// such a rebuild opens only once the schema has the record's type.
	Config schemaConfig.VectorIndexConfig
}

func (r Rebuild) candidate() taskIndex {
	return taskIndex{PhysicalID: r.CandidateID, IndexType: r.Config.IndexType()}
}

// isTask reports whether task is the one r's BeginRebuild wrote.
func (r Rebuild) isTask(task rebuildTask) bool {
	return task.TaskID == r.TaskID && task.TaskVersion == r.TaskVersion && task.Candidate == r.candidate()
}

// BeginRebuild records that name's index is being rebuilt as r's candidate,
// before any of the candidate's files exist: a crash from here on is resolved
// by the next load. It returns where the source and the candidate live.
func (m *Manifest) BeginRebuild(name string, r Rebuild) (source, candidate Entry, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	err = m.beginRebuild(name, r)
	if err != nil {
		return Entry{}, Entry{}, fmt.Errorf("begin the rebuild of vector %q: %w", name, err)
	}
	rec, _, err := m.records.Get(name)
	if err != nil {
		return Entry{}, Entry{}, err
	}
	candidate = Entry{
		Name:      name,
		StorageID: storageIDFor(r.CandidateID),
		QueueID:   rec.queueIDOrDefault(),
		IndexType: r.Config.IndexType(),
		Config:    r.Config,
	}
	return entryOf(name, rec, rec.Config), candidate, nil
}

func (m *Manifest) beginRebuild(name string, r Rebuild) error {
	if r.Config == nil {
		return errors.New("no config for the candidate")
	}
	// a name-derived ID would be the files of whichever vector the name gets
	if !isGeneratedID(r.CandidateID) {
		return fmt.Errorf("candidate ID %q is not a generated ID", r.CandidateID)
	}
	c, err := m.load()
	if err != nil {
		return err
	}
	rec, ok := c.records[name]
	if !ok {
		return errors.New("no mapping record")
	}
	if rec.State != stateReady {
		return fmt.Errorf("the index is %s, not %s", rec.State, stateReady)
	}
	if task, ok := c.tasks[name]; ok {
		return fmt.Errorf("rebuild task %q is in progress", task.TaskID)
	}
	task := rebuildTask{
		TaskID:      r.TaskID,
		TaskVersion: r.TaskVersion,
		Source:      indexOf(rec),
		Candidate:   r.candidate(),
	}
	err = task.validate()
	if err != nil {
		return err
	}
	err = c.refuseCandidateFiles(task.Candidate)
	if err != nil {
		return err
	}
	// an index opening over leftovers, a snapshot or a bucket, would keep them
	leftover, err := m.existingArtifact(task.Candidate.storageID())
	if err != nil {
		return err
	}
	if leftover != "" {
		return fmt.Errorf("the candidate %q already has %q on disk", r.CandidateID, leftover)
	}
	return m.tasks.Put(name, task)
}

// existingArtifact is the first file an index at id would own that exists, or
// "" when there is none.
func (m *Manifest) existingArtifact(id string) (string, error) {
	names := helpers.VectorIndexArtifactNamesForID(id)
	var paths []string
	for _, bucket := range names.LSMBuckets {
		paths = append(paths, filepath.Join(m.shardDir, "lsm", bucket))
	}
	for _, file := range names.ShardDirs {
		paths = append(paths, filepath.Join(m.shardDir, file))
	}
	for _, path := range paths {
		_, err := os.Lstat(path)
		if err == nil {
			return path, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
	}
	return "", nil
}

// refuseCandidateFiles fails when candidate would own a file that a recorded
// vector, its queue, or another rebuild's index owns.
func (c contents) refuseCandidateFiles(candidate taskIndex) error {
	owned := map[string]string{}
	for name, rec := range c.records {
		for _, file := range ownerOf(rec).names() {
			owned[file] = name
		}
	}
	for name, task := range c.tasks {
		for _, index := range []taskIndex{task.Source, task.Candidate} {
			for _, file := range helpers.VectorIndexArtifactNamesForID(index.storageID()).All() {
				owned[file] = name
			}
		}
	}
	for _, file := range helpers.VectorIndexArtifactNamesForID(candidate.storageID()).All() {
		if other, ok := owned[file]; ok {
			return fmt.Errorf("the candidate %q would share %q with vector %q", candidate.recordedID(), file, other)
		}
	}
	return nil
}

// SwitchRebuild makes name's record name r's candidate, with the source's
// queue, once its directories are durable. It refuses unless the record still
// names the source and the task is still r's.
func (m *Manifest) SwitchRebuild(name string, r Rebuild) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.switchRebuild(name, r)
	if err != nil {
		return fmt.Errorf("switch vector %q to its rebuilt index: %w", name, err)
	}
	return nil
}

func (m *Manifest) switchRebuild(name string, r Rebuild) error {
	c, err := m.load()
	if err != nil {
		return err
	}
	task, ok := c.tasks[name]
	if !ok {
		return errors.New("no rebuild task")
	}
	if !r.isTask(task) {
		return fmt.Errorf("the rebuild task is %q version %d, another attempt", task.TaskID, task.TaskVersion)
	}
	rec, ok := c.records[name]
	if !ok {
		return errors.New("no mapping record")
	}
	if rec.State != stateReady {
		return fmt.Errorf("the index is %s, not %s", rec.State, stateReady)
	}
	if rec.storageID() != task.Source.storageID() {
		return fmt.Errorf("the mapping names %q, not the source %q", rec.recordedID(), task.Source.recordedID())
	}
	switched := record{
		PhysicalID: r.CandidateID,
		IndexType:  task.Candidate.IndexType,
		State:      stateReady,
		QueueID:    rec.queueIDOrDefault(),
		Config:     r.Config,
	}
	err = m.syncStorage(name, switched)
	if err != nil {
		return err
	}
	return m.records.Put(name, switched)
}

// FinishRebuild ends r: it deletes the index name's record does not name, the
// source after a switch and the candidate otherwise, then the task. A failed
// run keeps the task, so a retry or the next load finishes it. A task already
// gone, or left to a drop in progress, needs nothing.
func (m *Manifest) FinishRebuild(ctx context.Context, name string, r Rebuild) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	err := m.finishRebuild(ctx, name, r)
	if err != nil {
		return fmt.Errorf("finish the rebuild of vector %q: %w", name, err)
	}
	return nil
}

func (m *Manifest) finishRebuild(ctx context.Context, name string, r Rebuild) error {
	c, err := m.load()
	if err != nil {
		return err
	}
	task, ok := c.tasks[name]
	if !ok {
		return nil
	}
	if !r.isTask(task) {
		return fmt.Errorf("the rebuild task is %q version %d, another attempt", task.TaskID, task.TaskVersion)
	}
	rec, recorded := c.records[name]
	if recorded && rec.State == stateDropping {
		return nil
	}
	retired, err := task.retired(rec, recorded)
	if err != nil {
		return err
	}
	return m.resolveRebuild(ctx, name, retired, c)
}

// UnrecordedIndexFiles lists the files of the indexes a rebuild task names and
// no record names: the candidate before its switch, the retired source after
// it. They are what the end of the rebuild deletes, so a copy of the shard
// leaves them out.
func (m *Manifest) UnrecordedIndexFiles() (helpers.VectorIndexArtifacts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	c, err := m.load()
	if err != nil {
		return helpers.VectorIndexArtifacts{}, err
	}
	return c.unrecordedArtifacts()
}

func (c contents) unrecordedArtifacts() (helpers.VectorIndexArtifacts, error) {
	// a task naming another vector's index would leave that vector's files out
	err := c.refuseSharedFiles()
	if err != nil {
		return helpers.VectorIndexArtifacts{}, err
	}
	var all helpers.VectorIndexArtifacts
	for _, name := range slices.Sorted(maps.Keys(c.tasks)) {
		task := c.tasks[name]
		rec, recorded := c.records[name]
		retired, err := task.retired(rec, recorded)
		if err != nil {
			return helpers.VectorIndexArtifacts{}, refuseTask(name, task, err)
		}
		kept := c.keptStorageIDs(name)
		for _, index := range retired {
			a := helpers.VectorIndexArtifactsForID(index.storageID(), kept)
			all.LSMBuckets = append(all.LSMBuckets, a.LSMBuckets...)
			all.ShardDirs = append(all.ShardDirs, a.ShardDirs...)
		}
	}
	return all, nil
}
