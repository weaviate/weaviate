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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func rowVersionsFormat(journal bool) growConfig {
	return growConfig{consolidate: 4, rowsWithMembers: true, open: growOpen{journal: journal}}
}

// rewritten returns row with its last byte set to i: another row of the same
// length.
func rewritten(row []byte, i int) []byte {
	out := slices.Clone(row)
	out[len(out)-1] = byte(i)
	return out
}

// requireRowVersions checks that posting p reads want at version cur, that
// its key holds it once, and, with dropped, that the store holds nothing of
// the versions before cur.
func requireRowVersions(t *testing.T, g *growIndex, p, cur uint32, want []byte, dropped bool) {
	t.Helper()
	require.Equal(t, cur, g.rowVerOf(p))
	got, err := g.getRow(p)
	require.NoError(t, err)
	require.Equal(t, want, got)
	values, err := g.postings.Bucket.SetRawList(rowKey(p, cur))
	require.NoError(t, err)
	require.Len(t, values, 1, "version %d of posting %d", cur, p)
	values, err = g.postings.Bucket.SetRawList(diskKey(p, diskBlockEdges))
	require.NoError(t, err)
	require.Empty(t, values, "nothing under the key of the row without a version")
	if !dropped {
		return
	}
	for v := uint32(1); v < cur; v++ {
		values, err := g.postings.Bucket.SetRawList(rowKey(p, v))
		require.NoError(t, err)
		require.Empty(t, values, "version %d of posting %d was dropped", v, p)
	}
}

func TestGrowRowVersionsRewrite(t *testing.T) {
	t.Parallel()
	for _, journal := range []bool{false, true} {
		name := "no journal"
		if journal {
			name = "journal"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const total, base, dims = 330, 300, 32
			f := newSmallGrowFixture(t, total, base, dims, false, 64, 30, rowVersionsFormat(journal))
			g := f.g
			require.Equal(t, growFormatRowVersions, g.meta.Version)
			require.True(t, g.meta.RowVersions)

			p := uint32(0)
			first, err := g.getRow(p)
			require.NoError(t, err)
			require.NotNil(t, first)
			requireRowVersions(t, g, p, 1, first, false)
			require.NoError(t, g.putRow(p, first, first), "the same row written again writes nothing")
			require.Equal(t, uint32(1), g.rowVerOf(p))

			var entries []growEntry
			if journal {
				g.journal.crash = func(point string, _ int) {
					if point == "before its record" {
						entries = append(entries, g.journal.entries...)
					}
				}
			}
			prev := first
			const rewrites = 6
			for i := 1; i <= rewrites; i++ {
				next := rewritten(first, i)
				require.NoError(t, g.step(func() error { return g.putRow(p, prev, next) }))
				requireRowVersions(t, g, p, uint32(1+i), next, false)
				prev = next
			}
			cur := uint32(1 + rewrites)
			if journal {
				g.journal.crash = nil
				require.Len(t, entries, 2*rewrites)
				for i, entry := range entries {
					require.NotEqual(t, growEntrySetDelete, entry.kind, "entry %d", i)
				}
				require.Equal(t, rowKey(p, 2), entries[0].key)
				require.Equal(t, growTargetRowVersions, entries[1].target)
			}

			_, err = g.compactAll()
			require.NoError(t, err)
			requireRowVersions(t, g, p, cur, prev, true)

			// Back to the row the twin has, as a version of its own.
			require.NoError(t, g.step(func() error { return g.putRow(p, prev, first) }))
			cur++
			requireRowVersions(t, g, p, cur, first, false)
			f.same(t, "with the row of a posting written again")

			f.reopen(t)
			g = f.g
			requireRowVersions(t, g, p, cur, first, false)
			require.Equal(t, cur, g.rowKept[p])
			require.NoError(t, g.step(func() error { return g.putRow(p, first, prev) }))
			require.NoError(t, g.step(func() error { return g.putRow(p, prev, first) }))
			cur += 2
			_, err = g.compactAll()
			require.NoError(t, err)
			requireRowVersions(t, g, p, cur, first, true)
			f.same(t, "reopened")

			// Inserts, with their splits, written and read with versions.
			f.growAll(t, total)
			_, err = g.compactAll()
			require.NoError(t, err)
			f.same(t, "after the inserts")
			f.reopen(t)
			f.same(t, "after the inserts, reopened")
		})
	}

	stops := []struct {
		name  string
		after func(t *testing.T, f *growFixture, first []byte)
		err   string
	}{
		{name: "the current key dropped", err: "STOP: the store holds no row of edges for posting 0 at version 1", after: func(t *testing.T, f *growFixture, _ []byte) {
			// A second segment, for the compaction to have one to merge.
			other, err := f.g.getRow(1)
			require.NoError(t, err)
			require.NoError(t, f.g.putRow(1, other, rewritten(other, 1)))
			f.g.keepRowVersion(0, 2)
			_, err = f.g.compactAll()
			require.NoError(t, err)
		}},
		{name: "a second, different value", err: "STOP: the store holds 2 rows of edges for posting 0 at version 1, not one", after: func(t *testing.T, f *growFixture, first []byte) {
			require.NoError(t, f.g.postings.SetAdd(rowKey(0, 1), [][]byte{rewritten(first, 1)}))
		}},
		{name: "the same value twice", after: func(t *testing.T, f *growFixture, first []byte) {
			require.NoError(t, f.g.postings.SetAdd(rowKey(0, 1), [][]byte{first}))
		}},
	}
	for _, tt := range stops {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newSmallGrowFixture(t, 310, 300, 32, false, 64, 30, rowVersionsFormat(false))
			first, err := f.g.getRow(0)
			require.NoError(t, err)
			tt.after(t, f, first)
			got, err := f.g.getRow(0)
			var dp diskPosting
			fetched := f.g.fetchLists(0, &dp)
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				require.ErrorContains(t, fetched, tt.err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, fetched)
			require.Equal(t, first, got)
		})
	}
}

// A row of edges past the last version a key has room for is not written.
func TestGrowRowVersionsLast(t *testing.T) {
	t.Parallel()
	f := newSmallGrowFixture(t, 310, 300, 32, false, 64, 30, rowVersionsFormat(false))
	g := f.g
	first, err := g.getRow(0)
	require.NoError(t, err)
	g.rowVer[0] = math.MaxUint32
	require.ErrorContains(t, g.putRow(0, first, rewritten(first, 1)), "the last version a key has room for")
	require.Equal(t, uint32(math.MaxUint32), g.rowVerOf(0))
	values, err := g.postings.Bucket.SetRawList(rowKey(0, 0))
	require.NoError(t, err)
	require.Empty(t, values)
}

// A flush or a compaction drops the versions of a row before the one the
// store keeps, which moves on only once the record of the new version is in
// the journal: a process that dies before that record finds the old row, one
// that dies after it the new.
func TestGrowRowVersionsCrash(t *testing.T) {
	t.Parallel()
	for _, point := range []string{"before its record", "after its record"} {
		t.Run(point, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			const total, base, dims = 310, 300, 32
			f := newSmallGrowFixture(t, total, base, dims, false, 64, 30, rowVersionsFormat(true))
			g := f.g
			p := uint32(0)
			first, err := g.getRow(p)
			require.NoError(t, err)
			old := rewritten(first, 1)
			require.NoError(t, g.step(func() error { return g.putRow(p, first, old) }))
			// The journal no longer holds the old row: only the store does.
			require.NoError(t, g.sync())
			require.Zero(t, g.journal.size)
			next := rewritten(first, 2)

			var dir string
			g.journal.crash = func(at string, _ int) {
				if at != point {
					return
				}
				dir = compactedCopy(t, f)
			}
			require.NoError(t, g.step(func() error { return g.putRow(p, old, next) }))
			g.journal.crash = nil
			require.NotEmpty(t, dir, "nothing was compacted at the crash point")

			c, err := openGrowIndex(ctx, testLogger(), dir, f.provider, f.uc, f.how)
			require.NoError(t, err)
			defer func() { require.NoError(t, c.release(ctx)) }()
			want, ver := old, uint32(2)
			if point == "after its record" {
				want, ver = next, 3
			}
			require.Equal(t, ver, c.rowVerOf(p))
			got, err := c.getRow(p)
			require.NoError(t, err)
			require.Equal(t, want, got)
			_, err = c.compactAll()
			require.NoError(t, err)
			got, err = c.getRow(p)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestGrowRowVersionsSkipKey(t *testing.T) {
	t.Parallel()
	g := &growIndex{droppable: []bool{false, true, false}, rowKept: []uint32{3, 3, 0}}
	odd := rowKey(0, 1)
	odd[4] = diskBlockMembers
	tests := []struct {
		name string
		key  []byte
		skip bool
		err  bool
	}{
		{name: "members", key: diskKey(0, diskBlockMembers)},
		{name: "edges without a version", key: diskKey(0, diskBlockEdges)},
		{name: "halo", key: diskKey(0, diskBlockHalo)},
		{name: "members of a retired posting", key: diskKey(1, diskBlockMembers), skip: true},
		{name: "version before the kept one", key: rowKey(0, 2), skip: true},
		{name: "the kept version", key: rowKey(0, 3)},
		{name: "a version after the kept one", key: rowKey(0, 4)},
		{name: "a version of a retired posting", key: rowKey(1, 5), skip: true},
		{name: "nothing kept yet", key: rowKey(2, 1)},
		{name: "a posting past the kept ones", key: rowKey(9, 1)},
		{name: "9 bytes of another block", key: odd, err: true},
		{name: "7 bytes", key: make([]byte, 7), err: true},
		{name: "no bytes", key: nil, err: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			skip, err := g.skipKey(tt.key, context.Background())
			if tt.err {
				require.Error(t, err)
				require.False(t, skip)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.skip, skip)
		})
	}
	g.keepRowVersion(5, 2)
	g.keepRowVersion(5, 1)
	require.Equal(t, []uint32{3, 3, 0, 0, 0, 2}, g.rowKept, "grows, and never goes back")
}

// An index with its rows of edges next to the members is of format version 2,
// under keys of their versions, and one with them apart of version 1: a
// reader refuses any other meta.
func TestGrowRowVersionsFormatGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const total, base, dims = 310, 300, 32
	next := newSmallGrowFixture(t, total, base, dims, false, 64, 30, growConfig{consolidate: 4, rowsWithMembers: true})
	require.Equal(t, 2, next.g.meta.Version)
	require.True(t, next.g.meta.RowVersions)
	require.Nil(t, next.g.edges)
	require.NoDirExists(t, filepath.Join(next.dir, diskStoreDir, growBucketEdges))
	raw, err := os.ReadFile(filepath.Join(next.dir, growRowVersionsFile))
	require.NoError(t, err)
	require.Len(t, raw, 4*next.g.meta.Postings)
	for p := range next.g.meta.Postings {
		require.Equal(t, uint32(1), binary.LittleEndian.Uint32(raw[4*p:]), "posting %d", p)
	}
	apart := newSmallGrowFixture(t, total, base, dims, false, 64, 30, growConfig{consolidate: 4})
	require.Equal(t, 1, apart.g.meta.Version)
	require.False(t, apart.g.meta.RowVersions)
	_, err = os.Stat(filepath.Join(apart.dir, growRowVersionsFile))
	require.True(t, os.IsNotExist(err))
	require.Nil(t, apart.g.rowVers)

	tests := []struct {
		name   string
		f      *growFixture
		change map[string]any
	}{
		{name: "an unknown version", f: next, change: map[string]any{"version": 3}},
		{name: "an unknown version, rows apart", f: apart, change: map[string]any{"version": 3}},
		{name: "version 1 with the rows next to the members", f: next, change: map[string]any{"version": 1, "rowVersions": false}},
		{name: "version 2 without versions", f: next, change: map[string]any{"rowVersions": false}},
		{name: "version 1 with versions", f: next, change: map[string]any{"version": 1}},
		{name: "version 2 with the rows apart", f: apart, change: map[string]any{"version": 2}},
		{name: "versions with the rows apart", f: apart, change: map[string]any{"rowVersions": true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := tt.f.copyNow(t)
			path := filepath.Join(dir, diskMetaFile)
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			meta := map[string]any{}
			require.NoError(t, json.Unmarshal(raw, &meta))
			for k, v := range tt.change {
				meta[k] = v
			}
			raw, err = json.Marshal(meta)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0o644))
			_, err = openGrowIndex(ctx, testLogger(), dir, tt.f.provider, tt.f.uc, tt.f.how)
			require.ErrorContains(t, err, "format version")
		})
	}
}

// The open checks the file of versions against the store and refuses one that
// disagrees, before the store can drop a version on its word.
func TestGrowRowVersionsCheckedAtOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const total, base, dims = 310, 300, 32
	f := newSmallGrowFixture(t, total, base, dims, false, 64, 30, rowVersionsFormat(true))
	g := f.g
	p := uint32(0)
	first, err := g.getRow(p)
	require.NoError(t, err)
	// Version 1 in a segment of its own, and version 2 dropped by the flush
	// that keeps 3: the store holds 1 and 3.
	require.NoError(t, g.flushAll())
	second, third := rewritten(first, 1), rewritten(first, 2)
	require.NoError(t, g.step(func() error { return g.putRow(p, first, second) }))
	require.NoError(t, g.step(func() error { return g.putRow(p, second, third) }))
	require.NoError(t, g.sync())
	require.NoError(t, g.flushAll())
	for ver, held := range map[uint32]bool{1: true, 2: false, 3: true} {
		values, err := g.postings.Bucket.SetRawList(rowKey(p, ver))
		require.NoError(t, err)
		require.Equal(t, held, len(values) > 0, "version %d", ver)
	}

	var replay string
	g.journal.crash = func(at string, _ int) {
		if at == "after its record" {
			replay = f.copyNow(t)
		}
	}
	other, err := g.getRow(1)
	require.NoError(t, err)
	require.NoError(t, g.step(func() error { return g.putRow(1, other, rewritten(other, 1)) }))
	g.journal.crash = nil
	require.NotEmpty(t, replay)
	clean := f.copyNow(t)

	setEntry := func(ver uint32) func(raw []byte) []byte {
		return func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[4*p:], ver)
			return raw
		}
	}
	tests := []struct {
		name   string
		dir    string
		change func(raw []byte) []byte
		err    string
	}{
		{name: "clean", dir: clean},
		{name: "a journal to replay", dir: replay},
		{name: "rewound", dir: clean, change: setEntry(2), err: "posting 0: rowver.u32 names version 2 of its row of edges, the newest the store holds is 3"},
		{name: "rewound to a version the store still holds", dir: clean, change: setEntry(1), err: "names version 1 of its row of edges, the newest the store holds is 3"},
		{name: "raised", dir: clean, change: setEntry(4), err: "names version 4 of its row of edges, the newest the store holds is 3"},
		{name: "cut by one entry", dir: clean, err: "rowver.u32 holds", change: func(raw []byte) []byte {
			return raw[:len(raw)-4]
		}},
		{name: "cut inside an entry", dir: clean, err: "rowver.u32 holds", change: func(raw []byte) []byte {
			return raw[:len(raw)-1]
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.CopyFS(dir, os.DirFS(tt.dir)))
			path := filepath.Join(dir, growRowVersionsFile)
			good, err := os.ReadFile(path)
			require.NoError(t, err)
			if tt.change != nil {
				require.NoError(t, os.WriteFile(path, tt.change(slices.Clone(good)), 0o644))
			}
			c, err := openGrowIndex(ctx, testLogger(), dir, f.provider, f.uc, f.how)
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				require.NoError(t, os.WriteFile(path, good, 0o644))
				c, err = openGrowIndex(ctx, testLogger(), dir, f.provider, f.uc, f.how)
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, c.release(ctx)) }()
			_, err = c.compactAll()
			require.NoError(t, err)
			requireRowVersions(t, c, p, 3, third, true)
			if tt.dir == replay {
				requireRowVersions(t, c, 1, 2, rewritten(other, 1), true)
			}
		})
	}
}
