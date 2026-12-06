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
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/cyclemanager"
)

// codesWALRecord is one record of the log of the bucket of the codes of the
// centroid graph, as lsmkv writes it for a bucket of strategy Replace: a
// type, a version and the length of the node, the node (a tombstone byte,
// the length of the value, the value, the length of the key, the key) and a
// checksum.
type codesWALRecord struct {
	start, end int
	posting    uint64
	tombstone  bool
}

// parseCodesWAL reads the records of a log that holds only whole ones.
func parseCodesWAL(t *testing.T, raw []byte) []codesWALRecord {
	t.Helper()
	var records []codesWALRecord
	for at := 0; at < len(raw); {
		require.GreaterOrEqual(t, len(raw)-at, 6, "a head of a record at %d", at)
		size := int(binary.LittleEndian.Uint32(raw[at+2:]))
		end := at + 6 + size + 4
		require.LessOrEqual(t, end, len(raw), "a record at %d of %d bytes", at, size)
		node := raw[at+6 : at+6+size]
		valueLen := int(binary.LittleEndian.Uint64(node[1:9]))
		keyAt := 9 + valueLen
		keyLen := int(binary.LittleEndian.Uint32(node[keyAt:]))
		require.Equal(t, 8, keyLen, "the key of a code is a posting id")
		key := node[keyAt+4 : keyAt+4+keyLen]
		records = append(records, codesWALRecord{
			start: at, end: end, posting: binary.BigEndian.Uint64(key), tombstone: node[0] == 1,
		})
		at = end
	}
	return records
}

// codesBucketDir is where the store under root keeps the codes of the
// centroid graph of the index.
func codesBucketDir(root, id string) string {
	return filepath.Join(root, "lsm", helpers.PostingEdgeCentroidCodesBucketName(id))
}

// codesWAL is the one log of the bucket of the codes under root. The bucket
// has no segment: the log is all of it.
func codesWAL(t *testing.T, root, id string) string {
	t.Helper()
	entries, err := os.ReadDir(codesBucketDir(root, id))
	require.NoError(t, err)
	var wals []string
	for _, entry := range entries {
		require.False(t, strings.HasSuffix(entry.Name(), ".db"), "the bucket of the codes has a segment: %s", entry.Name())
		if strings.HasSuffix(entry.Name(), ".wal") {
			wals = append(wals, filepath.Join(codesBucketDir(root, id), entry.Name()))
		}
	}
	require.Len(t, wals, 1, "the logs of the bucket of the codes")
	return wals[0]
}

// codesHeld opens the bucket of the codes of a copy of root as lsmkv opens it
// and tells which of the given postings have a code there, and whether lsmkv
// said the log ended in the middle of a record.
func codesHeld(t *testing.T, root, id string, postings []uint64) (held map[uint64]bool, torn bool) {
	t.Helper()
	probe := t.TempDir()
	require.NoError(t, os.CopyFS(probe, os.DirFS(root)))
	logger, hook := logrustest.NewNullLogger()
	store, err := lsmkv.New(filepath.Join(probe, "lsm"), probe, logger, nil, nil,
		cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop(), cyclemanager.NewCallbackGroupNoop())
	require.NoError(t, err)
	name := helpers.PostingEdgeCentroidCodesBucketName(id)
	require.NoError(t, store.CreateOrLoadBucket(context.Background(), name, lsmkv.WithStrategy(lsmkv.StrategyReplace)))
	held = make(map[uint64]bool)
	for _, p := range postings {
		key := binary.BigEndian.AppendUint64(nil, p)
		value, err := store.Bucket(name).Get(key)
		require.NoError(t, err)
		held[p] = value != nil
	}
	require.NoError(t, store.Shutdown(context.Background()))
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "write-ahead-log ended abruptly") {
			torn = true
		}
	}
	return held, torn
}

// copyOf copies the files of root, as they are now, to a new directory.
func copyOf(t *testing.T, root string) string {
	t.Helper()
	out := t.TempDir()
	require.NoError(t, os.CopyFS(out, os.DirFS(root)))
	return out
}

// openedClosing is openedAt, with the index closed when the test ends.
func (f *persistentFixture) openedClosing(t *testing.T, root string) *persistentFixture {
	t.Helper()
	c := f.openedAt(t, root)
	t.Cleanup(func() {
		if c.index != nil {
			c.close(t)
		}
	})
	return c
}

// postingsWithMembers are the postings of the index that have members, and
// how many posting ids it gave out.
func (f *persistentFixture) postingsWithMembers(t *testing.T) (live []uint64, postings int) {
	t.Helper()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	require.NotNil(t, g)
	for p, size := range g.size {
		if size > 0 {
			live = append(live, uint64(p))
		}
	}
	return live, g.meta.Postings
}

// centroidsReachable checks every live posting of the index: the graph
// decodes from its code the centroid the file holds for it, nearer to it than
// to that of any other live posting, returns it for a query at its centroid,
// and its code is in the bucket of the codes once the graph has read it.
func (f *persistentFixture) centroidsReachable(t *testing.T, at string) {
	t.Helper()
	ctx := context.Background()
	f.index.writeMu.Lock()
	defer f.index.writeMu.Unlock()
	f.index.mu.RLock()
	defer f.index.mu.RUnlock()
	g := f.index.g
	require.NotNil(t, g, at)
	centroids := g.st.centroids
	require.True(t, centroids.codes, "%s: the centroid graph keeps codes", at)
	var live []uint64
	file := make(map[uint64][]float32)
	for p, size := range g.size {
		if size == 0 {
			continue
		}
		vec, err := centroids.publishedVector(ctx, uint64(p))
		require.NoError(t, err, "%s: the centroid of posting %d in its file", at, p)
		live = append(live, uint64(p))
		file[uint64(p)] = vec
	}
	require.NotEmpty(t, live, at)
	l2 := func(a, b []float32) float64 {
		var sum float64
		for i := range a {
			d := float64(a[i] - b[i])
			sum += d * d
		}
		return sum
	}
	for _, p := range live {
		decoded, err := centroids.vector(uint32(p))
		require.NoError(t, err, "%s: posting %d", at, p)
		// Decoded in the space of the centroids, padded to the dimensions of
		// the rotation.
		require.GreaterOrEqual(t, len(decoded), len(file[p]), at)
		decoded = decoded[:len(file[p])]
		nearest, best := uint64(math.MaxUint64), math.Inf(1)
		for _, q := range live {
			if d := l2(decoded, file[q]); d < best {
				nearest, best = q, d
			}
		}
		require.Equal(t, p, nearest, "%s: the code of posting %d decodes nearest to the centroid of another", at, p)
		ids, err := centroids.nearest(ctx, file[p], 2)
		require.NoError(t, err, at)
		require.Contains(t, ids, p, "%s: the graph does not return posting %d for its own centroid", at, p)
		code, err := centroids.store.Bucket(centroids.bucket).Get(binary.BigEndian.AppendUint64(nil, p))
		require.NoError(t, err, at)
		require.NotNil(t, code, "%s: no code of posting %d in the bucket", at, p)
	}
}

// selfFound checks that every doc the index holds is found by a search for
// its own vector.
func (f *persistentFixture) selfFound(t *testing.T, n int, at string) {
	t.Helper()
	ctx := persistentCtx()
	for id := range uint64(n) {
		if !f.index.ContainsDoc(id) {
			continue
		}
		ids, _, err := f.index.SearchByVector(ctx, f.vectors[id], 10, nil)
		require.NoError(t, err, "%s: doc %d", at, id)
		require.Contains(t, ids, id, "%s: a search for doc %d does not find it", at, id)
	}
}

// After a SIGKILL, the log of the bucket of the codes of the centroid graph
// can end in the middle of a record, or before records of centroids the
// commit log of the graph holds: lsmkv logs that the log ended abruptly and
// opens the bucket without them. A flush of the index (sync) writes the
// commit log of the graph and takes the mark of a changed graph away, and
// does not write the log of that bucket: the codes of the postings the last
// splits made, and those of the base, can be in the buffer of the process
// when it dies. Every posting the index opens with must still be an entry of
// the graph, with its centroid, and every one of its members found.
func TestPersistentCentroidCodesTornWAL(t *testing.T) {
	t.Parallel()
	const (
		k     = 10
		total = persistentBase + 1000
		grown = persistentBase + 250
	)
	type cut struct {
		at func(records []codesWALRecord, postings int) int
		// torn tells that the cut is inside a record, and lsmkv must say so.
		torn bool
	}
	lastRecord := func(records []codesWALRecord) codesWALRecord { return records[len(records)-1] }
	firstOf := func(records []codesWALRecord, from uint64) int {
		for _, record := range records {
			if record.posting >= from && !record.tombstone {
				return record.start
			}
		}
		t.Fatalf("no code of a posting from %d in the log", from)
		return 0
	}
	tests := []struct {
		name string
		// flush has the index flushed after its last split, before it dies.
		flush bool
		// writeCodes writes the log of the bucket of the codes to the system
		// before the copy, so that the cut decides what is in it.
		writeCodes bool
		cut        *cut
		// splitCrash kills the index in the step of the first split after the
		// flush, before its record is in the journal, with the codes of the
		// halves in the log of their bucket: the bucket is ahead of the
		// journal, and the ids of those halves are given out again.
		splitCrash bool
		// again kills the index opened from the cut copy as soon as it opened,
		// and opens what that left.
		again bool
	}{
		{name: "after a flush, the log as its buffer left it", flush: true},
		{
			name: "torn inside the last record", flush: true, writeCodes: true,
			cut: &cut{torn: true, at: func(records []codesWALRecord, _ int) int {
				last := lastRecord(records)
				return last.start + (last.end-last.start)/2
			}},
		},
		{
			name: "torn inside the checksum of the last record", flush: true, writeCodes: true,
			cut: &cut{torn: true, at: func(records []codesWALRecord, _ int) int { return lastRecord(records).end - 2 }},
		},
		{
			name: "the last record dropped whole", flush: true, writeCodes: true,
			cut: &cut{at: func(records []codesWALRecord, _ int) int { return lastRecord(records).start }},
		},
		{
			name: "the codes of the last split dropped", flush: true, writeCodes: true,
			cut: &cut{at: func(records []codesWALRecord, postings int) int { return firstOf(records, uint64(postings-2)) }},
		},
		{
			name: "the codes of the last two splits dropped", flush: true, writeCodes: true,
			cut: &cut{at: func(records []codesWALRecord, postings int) int { return firstOf(records, uint64(postings-4)) }},
		},
		{
			name: "from the second centroid of the base on", flush: true, writeCodes: true,
			cut: &cut{at: func(records []codesWALRecord, _ int) int { return firstOf(records, 1) }},
		},
		{
			name: "empty", flush: true, writeCodes: true,
			cut: &cut{at: func([]codesWALRecord, int) int { return 0 }},
		},
		{
			name: "empty, and killed again right after the open", flush: true, writeCodes: true, again: true,
			cut: &cut{at: func([]codesWALRecord, int) int { return 0 }},
		},
		{name: "no flush after the last split", flush: false},
		{
			name: "no flush after the last split, its codes written, torn", flush: false, writeCodes: true,
			cut: &cut{torn: true, at: func(records []codesWALRecord, _ int) int {
				last := lastRecord(records)
				return last.start + (last.end-last.start)/2
			}},
		},
		{name: "killed in a split before its record, the codes of its halves in the log", splitCrash: true},
		{name: "no flush, killed again right after the open rebuilt the graph", flush: false, again: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newPersistentFixture(t, total)
			f.add(t, 0, grown)
			require.NoError(t, f.index.Flush())
			_, before := f.postingsWithMembers(t)
			splits := func() int {
				f.index.mu.RLock()
				defer f.index.mu.RUnlock()
				return f.index.g.meta.Splits
			}
			flushedSplits := splits()
			var snap string
			var halves []uint64
			if tt.splitCrash {
				f.index.mu.Lock()
				g := f.index.g
				g.journal.crash = func(point string, _ int) {
					if point != "before its record" || snap != "" || g.meta.Splits == flushedSplits {
						return
					}
					// The buffer of the log of the codes reached the system with
					// the codes of the halves, and the record of the step did not.
					require.NoError(t, f.store.Bucket(helpers.PostingEdgeCentroidCodesBucketName(f.cfg.ID)).WriteWAL())
					halves = []uint64{uint64(g.meta.Postings - 2), uint64(g.meta.Postings - 1)}
					snap = copyOf(t, f.root)
				}
				f.index.mu.Unlock()
			}
			// Grow until a posting splits after the flush.
			n := grown
			for n < total && splits() == flushedSplits {
				f.add(t, n, n+50)
				n += 50
			}
			if tt.splitCrash {
				f.index.mu.Lock()
				f.index.g.journal.crash = nil
				f.index.mu.Unlock()
				require.NotEmpty(t, snap, "no crash in the split")
			}
			require.Greater(t, splits(), flushedSplits, "no split after the flush")
			require.GreaterOrEqual(t, splits(), 2, "the last two splits")
			if tt.flush {
				require.NoError(t, f.index.Flush())
			}
			live, postings := f.postingsWithMembers(t)
			require.Greater(t, postings, before)
			if tt.writeCodes {
				require.NoError(t, f.store.Bucket(helpers.PostingEdgeCentroidCodesBucketName(f.cfg.ID)).WriteWAL())
			}
			// What a process that dies now leaves on disk, before and after the
			// cut.
			if snap == "" {
				snap = copyOf(t, f.root)
			}
			control := f.openedClosing(t, copyOf(t, snap))

			if tt.cut != nil {
				wal := codesWAL(t, snap, f.cfg.ID)
				raw, err := os.ReadFile(wal)
				require.NoError(t, err)
				records := parseCodesWAL(t, raw)
				require.NotEmpty(t, records)
				size := tt.cut.at(records, postings)
				// The live postings whose code the cut takes out of the log.
				var gone []uint64
				for _, p := range live {
					coded := false
					for _, record := range records {
						if record.posting == p && !record.tombstone && record.end <= size {
							coded = true
						}
					}
					if !coded {
						gone = append(gone, p)
					}
				}
				require.NotEmpty(t, gone, "the cut takes no code of a live posting out")
				require.NoError(t, os.Truncate(wal, int64(size)))
				held, torn := codesHeld(t, snap, f.cfg.ID, live)
				for _, p := range live {
					assert.Equal(t, !slices.Contains(gone, p), held[p], "the bucket holds the code of posting %d", p)
				}
				assert.Equal(t, tt.cut.torn, torn, "lsmkv says the log ended abruptly")
				t.Logf("cut the log of the codes at %d of %d bytes: %d of %d live postings without a code (%v)",
					size, len(raw), len(gone), len(live), gone)
			} else {
				held, _ := codesHeld(t, snap, f.cfg.ID, live)
				var gone []uint64
				for _, p := range live {
					if !held[p] {
						gone = append(gone, p)
					}
				}
				t.Logf("as left: %d of %d live postings without a code in the log (%v)", len(gone), len(live), gone)
			}
			if tt.splitCrash {
				// The codes of the halves are in the bucket, and the posting ids
				// they are of are not of the index the journal tells.
				held, _ := codesHeld(t, snap, f.cfg.ID, halves)
				for _, p := range halves {
					require.True(t, held[p], "the bucket holds the code of posting %d of the lost split", p)
				}
			}

			c := f.openedClosing(t, snap)
			if !tt.flush || tt.splitCrash {
				c.index.mu.RLock()
				rebuilt := c.index.g.recovered.GraphRebuilt
				c.index.mu.RUnlock()
				require.True(t, rebuilt, "an index killed with its graph changed builds it again")
			}
			if tt.again {
				c = f.openedClosing(t, copyOf(t, c.root))
			}
			c.centroidsReachable(t, "opened from the cut")
			c.covered(t, "opened from the cut")
			c.vectorsIntact(t, "opened from the cut")
			c.selfFound(t, n, "opened from the cut")
			control.selfFound(t, n, "the control")
			held := func(id uint64) bool { return c.index.ContainsDoc(id) }
			for id := range uint64(n) {
				require.Equal(t, control.index.ContainsDoc(id), c.index.ContainsDoc(id), "doc %d", id)
			}
			want := control.recall(t, n, k, func(id uint64) bool { return control.index.ContainsDoc(id) })
			got := c.recall(t, n, k, held)
			if tt.flush && !tt.again {
				// The same commit log and the same codes, those taken out
				// encoded again from the same centroids: the same answers.
				assert.Equal(t, control.answers(t, k), c.answers(t, k), "the same answers as the uncut copy")
			}
			assert.InDelta(t, want, got, 0.02, "recall against the uncut copy")
			t.Logf("recall %.4f, uncut %.4f", got, want)

			// And it goes on: its postings split again, with posting ids that a
			// split lost in the crash gave out already.
			c.index.mu.RLock()
			reopened := c.index.g.meta.Splits
			if tt.splitCrash {
				require.Equal(t, uint64(c.index.g.meta.Postings), halves[0], "the ids of the halves are given out again")
			}
			c.index.mu.RUnlock()
			c.add(t, n, total)
			c.index.mu.RLock()
			require.Greater(t, c.index.g.meta.Splits, reopened, "no split after the reopen")
			c.index.mu.RUnlock()
			c.centroidsReachable(t, "grown after the reopen")
			c.covered(t, "grown after the reopen")
			c.selfFound(t, total, "grown after the reopen")
		})
	}
}
