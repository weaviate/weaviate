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
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// How the log of the lists tells that a list changed (edgeListChange): not at
// all, by the one edge that entered it, or whole; and what it tells gives the
// list back.
func TestEdgeListChange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		old      []uint32
		oldDists []float32
		edges    []uint32
		dists    []float32
		at       int
		change   int
	}{
		{name: "a first list", edges: []uint32{4, 9}, dists: []float32{1, 2}, change: edgeChangeSet},
		{name: "an empty list for a vector with none", change: edgeChangeSet},
		{
			name: "the same list", old: []uint32{4, 9}, oldDists: []float32{1, 2},
			edges: []uint32{4, 9}, dists: []float32{1, 2}, change: edgeChangeNone,
		},
		{
			name: "an edge that enters first", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{5, 4, 9}, dists: []float32{0.5, 1, 2}, change: edgeChangeInsert,
		},
		{
			name: "an edge that enters in the middle", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{4, 5, 9}, dists: []float32{1, 1.5, 2}, at: 1, change: edgeChangeInsert,
		},
		{
			name: "an edge in the place of the last", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{4, 9, 5}, dists: []float32{1, 2, 2.5}, at: 2, change: edgeChangeInsert,
		},
		{
			name: "the one edge of a list", old: []uint32{4}, oldDists: []float32{1},
			edges: []uint32{5}, dists: []float32{0.5}, change: edgeChangeInsert,
		},
		{
			name: "the same edge at another distance", old: []uint32{4, 9}, oldDists: []float32{1, 2},
			edges: []uint32{4, 9}, dists: []float32{1, 2.5}, at: 1, change: edgeChangeInsert,
		},
		{
			name: "another degree", old: []uint32{4, 9}, oldDists: []float32{1, 2},
			edges: []uint32{4, 9, 7}, dists: []float32{1, 2, 3}, change: edgeChangeSet,
		},
		{
			name: "an edge fewer", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{4, 7}, dists: []float32{1, 3}, change: edgeChangeSet,
		},
		{
			name: "two edges that entered", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{5, 6, 4}, dists: []float32{0.25, 0.5, 1}, change: edgeChangeSet,
		},
		{
			name: "an edge that left in the middle", old: []uint32{4, 9, 7}, oldDists: []float32{1, 2, 3},
			edges: []uint32{4, 7, 8}, dists: []float32{1, 3, 4}, change: edgeChangeSet,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			at, change := edgeListChange(tt.old, tt.oldDists, tt.edges, tt.dists)
			require.Equal(t, tt.change, change, "the change")
			if change != edgeChangeInsert {
				return
			}
			require.Equal(t, tt.at, at, "where the edge entered")
			// As the open applies it: the edge at its place, the last one out.
			list, dists := slices.Clone(tt.old), slices.Clone(tt.oldDists)
			n := len(list)
			copy(list[at+1:], list[at:n-1])
			copy(dists[at+1:], dists[at:n-1])
			list[at], dists[at] = tt.edges[at], tt.dists[at]
			require.Equal(t, tt.edges, list, "the list the change gives")
			require.Equal(t, tt.dists, dists, "its distances")
		})
	}
}

// edgeOpSeen is a change of the log as decodeEdgeOps gives it.
type edgeOpSeen struct {
	kind  int
	docID uint32
	at    int
	edges []uint32
	dists []float32
}

func edgeOpsOf(payload []byte) ([]edgeOpSeen, bool) {
	var seen []edgeOpSeen
	whole := decodeEdgeOps(payload, func(kind int, docID uint32, at int, edges []uint32, dists []float32) {
		seen = append(seen, edgeOpSeen{kind, docID, at, slices.Clone(edges), slices.Clone(dists)})
	})
	return seen, whole
}

// The changes of a frame come back as they were logged, in their order, and
// a payload that is cut anywhere, or that starts with a kind there is not, is
// not whole.
func TestEdgeLogOps(t *testing.T) {
	t.Parallel()
	full := make([]uint32, memDegree)
	fullDists := make([]float32, memDegree)
	for i := range full {
		full[i], fullDists[i] = uint32(1000+i), float32(i)/4
	}
	var payload []byte
	payload = appendEdgeSet(payload, 7, []uint32{3, 11}, []float32{0.5, 0.75})
	payload = appendEdgeInsert(payload, 3, memDegree-1, 7, 0.5)
	payload = appendEdgeGone(payload, 11)
	payload = appendEdgeSet(payload, 12, nil, nil)
	payload = appendEdgeSet(payload, 13, full, fullDists)
	payload = appendEdgeInsert(payload, 13, 0, 12, 0.125)
	want := []edgeOpSeen{
		{edgeOpSet, 7, 0, []uint32{3, 11}, []float32{0.5, 0.75}},
		{edgeOpInsert, 3, memDegree - 1, []uint32{7}, []float32{0.5}},
		{edgeOpGone, 11, 0, nil, nil},
		{edgeOpSet, 12, 0, []uint32{}, []float32{}},
		{edgeOpSet, 13, 0, full, fullDists},
		{edgeOpInsert, 13, 0, []uint32{12}, []float32{0.125}},
	}
	seen, whole := edgeOpsOf(payload)
	require.True(t, whole)
	require.Equal(t, want, seen)

	for cut := 1; cut < len(payload); cut++ {
		seen, whole := edgeOpsOf(payload[:cut])
		if whole {
			// Cut between two changes: those before it, and nothing else.
			require.Equal(t, want[:len(seen)], seen, "cut at %d", cut)
			require.Less(t, len(seen), len(want), "cut at %d", cut)
		}
	}
	_, whole = edgeOpsOf([]byte{0, 1, 2, 3, 4})
	require.False(t, whole, "a kind there is not")
	_, whole = edgeOpsOf(appendEdgeSet(nil, 1, nil, nil)[:3])
	require.False(t, whole, "a change with no doc id")
}

// edgeFrame is a frame of the log as it is written: the length of its
// payload, its checksum and the payload.
func edgeFrame(payload []byte) []byte {
	frame := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	frame = binary.LittleEndian.AppendUint32(frame, crc32.ChecksumIEEE(payload))
	return append(frame, payload...)
}

// A segment of the log is read up to what its meta says is the index, frame
// by frame, with where each starts. Bytes past that are of a step that never
// happened and are not read; bytes short of it, a frame cut or one whose
// checksum fails, and the segment is not whole.
func TestEdgeLogRead(t *testing.T) {
	t.Parallel()
	first := edgeFrame(appendEdgeSet(nil, 7, []uint32{3}, []float32{0.5}))
	second := edgeFrame(appendEdgeGone(appendEdgeInsert(nil, 3, 0, 7, 0.5), 9))
	both := append(slices.Clone(first), second...)
	damaged := slices.Clone(both)
	damaged[len(first)+9] ^= 0x40
	tests := []struct {
		name string
		// file is what the segment holds, nil for one that is not there, and
		// bytes how much of it the meta says is the index.
		file   []byte
		bytes  int64
		whole  bool
		frames []int64
	}{
		{name: "both frames", file: both, bytes: int64(len(both)), whole: true, frames: []int64{0, int64(len(first))}},
		{name: "the first frame, the second of a step that never happened", file: both, bytes: int64(len(first)), whole: true, frames: []int64{0}},
		{name: "nothing of it", file: both, whole: true},
		{name: "no segment and nothing of it", whole: true},
		{name: "no segment", bytes: int64(len(first))},
		{name: "a frame cut by the meta", file: both, bytes: int64(len(both) - 3), frames: []int64{0}},
		{name: "a file shorter than the meta says", file: both[:len(both)-3], bytes: int64(len(both)), frames: []int64{0}},
		{name: "a frame whose checksum fails", file: damaged, bytes: int64(len(both)), frames: []int64{0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), edgeLogName(1))
			if tt.file != nil {
				require.NoError(t, os.WriteFile(path, tt.file, 0o644))
			}
			var frames []int64
			whole, err := readEdgeLog(path, tt.bytes, func(offset int64, payload []byte) bool {
				frames = append(frames, offset)
				_, ok := edgeOpsOf(payload)
				return ok
			})
			require.NoError(t, err)
			require.Equal(t, tt.whole, whole)
			require.Equal(t, tt.frames, frames, "where the frames that were read start")
		})
	}
}

// A checkpoint as the index writes it, read back: every list of every
// posting, with the LSN its posting was read at. One of another generation,
// cut anywhere, with a byte changed, or without the frame that counts the
// others, is not whole, whatever of it was read before that showed.
func TestEdgeCheckpointRead(t *testing.T) {
	t.Parallel()
	const gen = 3
	type list struct {
		block int
		lsn   int64
		docID uint32
		edges []uint32
		dists []float32
	}
	blocks := [][]list{
		{{0, 40, 5, []uint32{8, 9}, []float32{0.25, 0.5}}, {0, 40, 6, nil, nil}},
		{{1, 72, 8, []uint32{5}, []float32{0.25}}},
	}
	file := binary.LittleEndian.AppendUint32(nil, edgeCkptMagic)
	file = binary.LittleEndian.AppendUint32(file, edgeCkptVersion)
	file = binary.LittleEndian.AppendUint64(file, gen)
	var want []list
	for p, members := range blocks {
		b := &memBlock{}
		for _, member := range members {
			b.push(uint64(member.docID), []uint64{0}, member.edges, member.dists, 1)
			member.edges, member.dists = slices.Clone(member.edges), slices.Clone(member.dists)
			if member.edges == nil {
				member.edges, member.dists = []uint32{}, []float32{}
			}
			want = append(want, member)
		}
		file = b.checkpoint(file, uint32(10+p), members[0].lsn)
	}
	body := len(file)
	foot := binary.LittleEndian.AppendUint64(nil, uint64(len(blocks)))
	foot = binary.LittleEndian.AppendUint64(foot, uint64(len(want)))
	file = binary.LittleEndian.AppendUint32(file, edgeCkptEnd)
	file = binary.LittleEndian.AppendUint32(file, crc32.ChecksumIEEE(foot))
	file = append(file, foot...)

	read := func(t *testing.T, raw []byte, generation int) (bool, []list, int64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), edgeCkptName(generation))
		if raw != nil {
			require.NoError(t, os.WriteFile(path, raw, 0o644))
		}
		var seen []list
		whole, _, bytes, err := readEdgeCheckpoint(path, generation,
			func(block int, lsn int64, docID uint32, edges []uint32, dists []float32) {
				seen = append(seen, list{block, lsn, docID, append([]uint32{}, edges...), append([]float32{}, dists...)})
			})
		require.NoError(t, err)
		return whole, seen, bytes
	}

	whole, seen, bytes := read(t, file, gen)
	require.True(t, whole)
	require.Equal(t, want, seen)
	require.EqualValues(t, len(file), bytes)

	whole, _, _ = read(t, nil, gen)
	require.False(t, whole, "no checkpoint")
	whole, _, _ = read(t, file, gen+1)
	require.False(t, whole, "the checkpoint of another generation")
	whole, _, _ = read(t, file[:body], gen)
	require.False(t, whole, "without the frame that counts the others")
	for cut := 0; cut < len(file); cut += 7 {
		whole, _, _ := read(t, file[:cut], gen)
		require.False(t, whole, "cut at %d", cut)
	}
	for at := 16; at < len(file); at += 5 {
		damaged := slices.Clone(file)
		damaged[at] ^= 0x10
		whole, _, _ := read(t, damaged, gen)
		require.False(t, whole, "a byte changed at %d", at)
	}
}
