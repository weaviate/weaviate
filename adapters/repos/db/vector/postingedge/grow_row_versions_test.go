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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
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

// rowVersionsStore is an index whose posting 0 has its row of edges at version
// 4, and whose store holds versions 1, 3 and 4 of it, each in a segment of
// its own: 2 was dropped by the flush that kept 3. clean is a copy of it, and
// replay a copy with a journal to read again, which writes version 2 of the
// row of posting 1. rows has the rows of posting 0 by version, and other the
// row of posting 1 at version 2.
type rowVersionsStore struct {
	f      *growFixture
	clean  string
	replay string
	rows   map[uint32][]byte
	other  []byte
}

func newRowVersionsStore(t *testing.T) *rowVersionsStore {
	t.Helper()
	const total, base, dims = 310, 300, 32
	f := newSmallGrowFixture(t, total, base, dims, false, 64, 30, rowVersionsFormat(true))
	g := f.g
	p := uint32(0)
	first, err := g.getRow(p)
	require.NoError(t, err)
	require.NoError(t, g.flushAll())
	rows := map[uint32][]byte{1: first, 2: rewritten(first, 1), 3: rewritten(first, 2), 4: rewritten(first, 3)}
	require.NoError(t, g.step(func() error { return g.putRow(p, rows[1], rows[2]) }))
	require.NoError(t, g.step(func() error { return g.putRow(p, rows[2], rows[3]) }))
	require.NoError(t, g.sync())
	require.NoError(t, g.flushAll())
	require.NoError(t, g.step(func() error { return g.putRow(p, rows[3], rows[4]) }))
	require.NoError(t, g.sync())
	require.NoError(t, g.flushAll())
	delete(rows, 2)
	requireRowsHeld(t, g, p, rows)

	s := &rowVersionsStore{f: f, rows: rows}
	g.journal.crash = func(at string, _ int) {
		if at == "after its record" {
			s.replay = f.copyNow(t)
		}
	}
	other, err := g.getRow(1)
	require.NoError(t, err)
	s.other = rewritten(other, 1)
	require.NoError(t, g.step(func() error { return g.putRow(1, other, s.other) }))
	g.journal.crash = nil
	require.NotEmpty(t, s.replay)
	s.clean = f.copyNow(t)
	return s
}

// open opens a copy of the store whose file of versions change turns into
// another, unchanged if nil.
func (s *rowVersionsStore) open(t *testing.T, from string, change func(raw []byte) []byte) (*growIndex, error) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS(from)))
	if change != nil {
		path := filepath.Join(dir, growRowVersionsFile)
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, change(raw), 0o644))
	}
	return openGrowIndex(context.Background(), testLogger(), dir, s.f.provider, s.f.uc, s.f.how)
}

// setRowVersion has the file of versions name ver for posting 0.
func setRowVersion(ver uint32) func(raw []byte) []byte {
	return func(raw []byte) []byte {
		binary.LittleEndian.PutUint32(raw, ver)
		return raw
	}
}

// requireRowsHeld checks that the store holds, of the row of edges of posting
// p, the given versions once each and no other from 1 to 8.
func requireRowsHeld(t *testing.T, g *growIndex, p uint32, want map[uint32][]byte) {
	t.Helper()
	for ver := uint32(1); ver <= 8; ver++ {
		values, err := g.postings.Bucket.SetRawList(rowKey(p, ver))
		require.NoError(t, err)
		if row, held := want[ver]; held {
			require.Equal(t, [][]byte{row}, values, "version %d of posting %d", ver, p)
		} else {
			require.Empty(t, values, "version %d of posting %d", ver, p)
		}
	}
}

// The open takes the file of versions as it is, if it has one entry per
// posting, and the first read of a posting checks its entry against the store:
// one that disagrees fails every read of the posting, and the store drops
// nothing of it on the word of the file.
func TestGrowRowVersionsCheckedAtFirstUse(t *testing.T) {
	t.Parallel()
	s := newRowVersionsStore(t)
	p := uint32(0)
	tests := []struct {
		name    string
		dir     string
		change  func(raw []byte) []byte
		openErr string
		readErr string
	}{
		{name: "clean", dir: s.clean},
		{name: "a journal to replay", dir: s.replay},
		{name: "cut by one entry", dir: s.clean, openErr: "rowver.u32 holds", change: func(raw []byte) []byte {
			return raw[:len(raw)-4]
		}},
		{name: "cut inside an entry", dir: s.clean, openErr: "rowver.u32 holds", change: func(raw []byte) []byte {
			return raw[:len(raw)-1]
		}},
		{
			name: "ahead of the store", dir: s.clean, change: setRowVersion(5),
			readErr: "STOP: the store holds no row of edges for posting 0 at version 5",
		},
		{
			name: "behind, at a version the store dropped", dir: s.clean, change: setRowVersion(2),
			readErr: "STOP: the store holds no row of edges for posting 0 at version 2",
		},
		{
			name: "behind, the next version in the store", dir: s.clean, change: setRowVersion(3),
			readErr: "STOP: rowver.u32 names version 3 of the row of edges of posting 0, the store holds version 4",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			c, err := s.open(t, tt.dir, tt.change)
			if tt.openErr != "" {
				require.ErrorContains(t, err, tt.openErr)
				return
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, c.release(ctx)) }()
			if tt.readErr == "" {
				// Read first: the store drops nothing of a posting not yet checked.
				for q, want := range map[uint32][]byte{p: s.rows[4], 1: s.other} {
					got, err := c.getRow(q)
					require.NoError(t, err)
					require.Equal(t, want, got, "posting %d", q)
				}
				_, err = c.compactAll()
				require.NoError(t, err)
				requireRowVersions(t, c, p, 4, s.rows[4], true)
				requireRowVersions(t, c, 1, 2, s.other, true)
				return
			}
			for range 2 {
				_, err := c.getRow(p)
				require.ErrorContains(t, err, tt.readErr)
				var dp diskPosting
				require.ErrorContains(t, c.fetchLists(p, &dp), tt.readErr)
			}
			_, err = c.compactAll()
			require.NoError(t, err)
			requireRowsHeld(t, c, p, s.rows)
		})
	}
}

// The limit of the check at the first use: a file behind the store, whose
// next version is not in the store but a later one is, is not seen. The
// posting reads its old row, and the writes that follow go under the versions
// after it until one reaches a version the store holds: from then on the key
// holds two rows, and its reads stop.
func TestGrowRowVersionsBehindPastAGapIsNotSeen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newRowVersionsStore(t)
	p := uint32(0)
	c, err := s.open(t, s.clean, setRowVersion(1))
	require.NoError(t, err)
	defer func() { require.NoError(t, c.release(ctx)) }()

	got, err := c.getRow(p)
	require.NoError(t, err, "version 2 is not in the store")
	require.Equal(t, s.rows[1], got, "the old row")

	second := rewritten(s.rows[1], 7)
	require.NoError(t, c.step(func() error { return c.putRow(p, got, second) }))
	got, err = c.getRow(p)
	require.NoError(t, err)
	require.Equal(t, second, got)

	third := rewritten(s.rows[1], 8)
	require.NotEqual(t, s.rows[3], third)
	require.NoError(t, c.step(func() error { return c.putRow(p, second, third) }))
	require.Equal(t, uint32(3), c.rowVerOf(p))
	_, err = c.getRow(p)
	require.ErrorContains(t, err, "STOP: the store holds 2 rows of edges for posting 0 at version 3, not one")
}

// A posting nobody used since the open keeps every version the store holds of
// its row: the store drops the versions before its own once a read checked it.
func TestGrowRowVersionsUncheckedAreKept(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newRowVersionsStore(t)
	p := uint32(0)
	c, err := s.open(t, s.clean, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, c.release(ctx)) }()
	_, err = c.compactAll()
	require.NoError(t, err)
	requireRowsHeld(t, c, p, s.rows)

	got, err := c.getRow(p)
	require.NoError(t, err)
	require.Equal(t, s.rows[4], got)
	// Another segment, for the compaction to have two to merge.
	other, err := c.getRow(2)
	require.NoError(t, err)
	require.NoError(t, c.step(func() error { return c.putRow(2, other, rewritten(other, 1)) }))
	_, err = c.compactAll()
	require.NoError(t, err)
	requireRowsHeld(t, c, p, map[uint32][]byte{4: s.rows[4]})
}

// A write of the row of a posting nobody read since the open checks the
// version the file names before it writes the next one.
func TestGrowRowVersionsCheckedAtFirstWrite(t *testing.T) {
	t.Parallel()
	s := newRowVersionsStore(t)
	p := uint32(0)
	tests := []struct {
		name string
		ver  uint32
		err  string
	}{
		{name: "clean", ver: 4},
		{name: "ahead of the store", ver: 5, err: "STOP: the store holds no row of edges for posting 0 at version 5"},
		{name: "behind, at a version the store dropped", ver: 2, err: "STOP: the store holds no row of edges for posting 0 at version 2"},
		{name: "behind, the next version in the store", ver: 3, err: "STOP: rowver.u32 names version 3 of the row of edges of posting 0, the store holds version 4"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			c, err := s.open(t, s.clean, setRowVersion(tt.ver))
			require.NoError(t, err)
			defer func() { require.NoError(t, c.release(ctx)) }()
			next := rewritten(s.rows[1], 9)
			err = c.step(func() error { return c.putRow(p, nil, next) })
			if tt.err == "" {
				require.NoError(t, err)
				requireRowVersions(t, c, p, 5, next, false)
				return
			}
			require.ErrorContains(t, err, tt.err)
			require.Equal(t, tt.ver, c.rowVerOf(p), "nothing written")
			requireRowsHeld(t, c, p, s.rows)
		})
	}
}

// Readers of a posting nobody used since the open check it at once.
func TestGrowRowVersionsCheckedByConcurrentReaders(t *testing.T) {
	t.Parallel()
	s := newRowVersionsStore(t)
	p := uint32(0)
	tests := []struct {
		name string
		ver  uint32
		err  string
	}{
		{name: "clean", ver: 4},
		{name: "behind, the next version in the store", ver: 3, err: "the store holds version 4"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			c, err := s.open(t, s.clean, setRowVersion(tt.ver))
			require.NoError(t, err)
			defer func() { require.NoError(t, c.release(ctx)) }()
			const readers = 8
			var wg sync.WaitGroup
			errs := make([]error, readers)
			rows := make([][]byte, readers)
			for i := range readers {
				wg.Add(1)
				enterrors.GoWrapper(func() {
					defer wg.Done()
					rows[i], errs[i] = c.getRow(p)
				}, testLogger())
			}
			wg.Wait()
			for i := range readers {
				if tt.err != "" {
					require.ErrorContains(t, errs[i], tt.err, "reader %d", i)
					continue
				}
				require.NoError(t, errs[i], "reader %d", i)
				require.Equal(t, s.rows[tt.ver], rows[i], "reader %d", i)
			}
			if tt.err != "" {
				require.Zero(t, c.rowChecked[p])
				require.Zero(t, c.rowKept[p])
				return
			}
			require.EqualValues(t, 1, c.rowChecked[p])
			require.Equal(t, tt.ver, c.rowKept[p])
		})
	}
}
