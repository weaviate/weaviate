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

package backup

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExcludeClasses(t *testing.T) {
	tests := []struct {
		in  BackupDescriptor
		xs  []string
		out []string
	}{
		{in: BackupDescriptor{}, xs: []string{}, out: []string{}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "a"}}}, xs: []string{}, out: []string{"a"}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "a"}}}, xs: []string{"a"}, out: []string{}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "1"}, {Name: "2"}, {Name: "3"}, {Name: "4"}}}, xs: []string{"2", "3"}, out: []string{"1", "4"}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "1"}, {Name: "2"}, {Name: "3"}}}, xs: []string{"1", "3"}, out: []string{"2"}},

		// {in: []BackupDescriptor{"1", "2", "3", "4"}, xs: []string{"2", "3"}, out: []string{"1", "4"}},
		// {in: []BackupDescriptor{"1", "2", "3"}, xs: []string{"1", "3"}, out: []string{"2"}},
	}
	for _, tc := range tests {
		tc.in.Exclude(tc.xs)
		lst := tc.in.List()
		assert.Equal(t, tc.out, lst)
	}
}

func TestIncludeClasses(t *testing.T) {
	tests := []struct {
		in  BackupDescriptor
		xs  []string
		out []string
	}{
		{in: BackupDescriptor{}, xs: []string{}, out: []string{}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "a"}}}, xs: []string{}, out: []string{"a"}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "a"}}}, xs: []string{"a"}, out: []string{"a"}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "1"}, {Name: "2"}, {Name: "3"}, {Name: "4"}}}, xs: []string{"2", "3"}, out: []string{"2", "3"}},
		{in: BackupDescriptor{Classes: []ClassDescriptor{{Name: "1"}, {Name: "2"}, {Name: "3"}}}, xs: []string{"1", "3"}, out: []string{"1", "3"}},
	}
	for _, tc := range tests {
		tc.in.Include(tc.xs)
		lst := tc.in.List()
		assert.Equal(t, tc.out, lst)
	}
}

// GetClassDescriptor drives per-class incremental dedup: a class found in the
// base is deduplicated against it, a class absent from the base (added since)
// returns nil and is uploaded in full.
func TestGetClassDescriptor(t *testing.T) {
	base := BaseBackupDescriptor{Classes: []BaseClassDescriptor{{Name: "A"}, {Name: "B"}}}
	tests := []struct {
		name      string
		in        BaseBackupDescriptor
		query     string
		wantClass string // "" means expect nil (full upload)
	}{
		{name: "ExistingClassDedups", in: base, query: "A", wantClass: "A"},
		{name: "OtherExistingClassDedups", in: base, query: "B", wantClass: "B"},
		{name: "NewClassNotInBase", in: base, query: "C", wantClass: ""},
		{name: "EmptyBase", in: BaseBackupDescriptor{}, query: "A", wantClass: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.in.GetClassDescriptor(tc.query)
			if tc.wantClass == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.wantClass, got.Name)
		})
	}
}

// GetShardDescriptor picks the base shard whose big files FillFileInfo reuses. A
// shard absent from the base (created since) returns nil and is uploaded in full.
func TestGetShardDescriptor(t *testing.T) {
	base := BaseClassDescriptor{Shards: []BaseShardDescriptor{{Name: "s1"}, {Name: "s2"}}}
	tests := []struct {
		name      string
		in        BaseClassDescriptor
		query     string
		wantShard string // "" means expect nil (full upload)
	}{
		{name: "ExistingShardDedups", in: base, query: "s1", wantShard: "s1"},
		{name: "OtherExistingShardDedups", in: base, query: "s2", wantShard: "s2"},
		{name: "NewShardNotInBase", in: base, query: "s3", wantShard: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.in.GetShardDescriptor(tc.query)
			if tc.wantShard == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.wantShard, got.Name)
		})
	}
}

func TestAllExist(t *testing.T) {
	x := BackupDescriptor{Classes: []ClassDescriptor{{Name: "a"}}}
	if y := x.AllExist(nil); y != "" {
		t.Errorf("x.AllExists(nil) got=%v want=%v", y, "")
	}
	if y := x.AllExist([]string{"a"}); y != "" {
		t.Errorf("x.AllExists(['a']) got=%v want=%v", y, "")
	}
	if y := x.AllExist([]string{"b"}); y != "b" {
		t.Errorf("x.AllExists(['a']) got=%v want=%v", y, "b")
	}
}

func TestValidateBackup(t *testing.T) {
	timept := time.Now().UTC()
	bytes := []byte("hello")
	tests := []struct {
		desc    BackupDescriptor
		success bool
	}{
		// first level check
		{desc: BackupDescriptor{}},
		{desc: BackupDescriptor{ID: "1"}},
		{desc: BackupDescriptor{ID: "1", Version: "1"}},
		{desc: BackupDescriptor{ID: "1", Version: "1", ServerVersion: "1"}},
		{
			desc:    BackupDescriptor{ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept},
			success: true,
		},
		{desc: BackupDescriptor{ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept, Error: "err"}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{Name: "n"}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{Name: "N", Schema: bytes}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{Name: "N", Schema: bytes, ShardingState: bytes}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{Name: "ns1:Movies", Schema: bytes, ShardingState: bytes}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{Name: "../../../../bin", Schema: bytes, ShardingState: bytes}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{Name: ""}},
			}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{Name: "n", Node: ""}},
			}},
		}},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{Name: "n", Node: "n"}},
			}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{
					Name: "n", Node: "n",
					PropLengthTrackerPath: "n", DocIDCounterPath: "n", ShardVersionPath: "n",
				}},
			}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{
					Name: "n", Node: "n",
					PropLengthTrackerPath: "n", DocIDCounterPath: "n", ShardVersionPath: "n",
					Files: []string{"file"},
				}},
			}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{
					Name: "n", Node: "n",
					PropLengthTrackerPath: "n", DocIDCounterPath: "n", ShardVersionPath: "n",
					DocIDCounter: bytes, Files: []string{"file"},
				}},
			}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{
					Name: "n", Node: "n",
					PropLengthTrackerPath: "n", DocIDCounterPath: "n", ShardVersionPath: "n",
					DocIDCounter: bytes, Version: bytes, PropLengthTracker: bytes, Files: []string{""},
				}},
			}},
		}, success: true},
		{desc: BackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Classes: []ClassDescriptor{{
				Name: "N", Schema: bytes, ShardingState: bytes,
				Shards: []*ShardDescriptor{{
					Name: "n", Node: "n",
					PropLengthTrackerPath: "n", DocIDCounterPath: "n", ShardVersionPath: "n",
					DocIDCounter: bytes, Version: bytes, PropLengthTracker: bytes, Files: []string{"file"},
				}},
			}},
		}, success: true},
	}
	for i, tc := range tests {
		err := tc.desc.Validate()
		if got := err == nil; got != tc.success {
			t.Errorf("%d. validate(%+v): want=%v got=%v err=%v", i, tc.desc, tc.success, got, err)
		}
	}
}

func TestDistributedBackup(t *testing.T) {
	d := DistributedBackupDescriptor{
		Nodes: map[string]*NodeDescriptor{
			"N1": {Classes: []string{"1", "2"}},
			"N2": {Classes: []string{"3", "4"}},
		},
	}
	if n := d.Len(); n != 2 {
		t.Errorf("#nodes got:%v want:%v", n, 2)
	}
	if n := d.Count(); n != 4 {
		t.Errorf("#classes got:%v want:%v", n, 4)
	}
	d.Exclude([]string{"3", "4"})
	d.RemoveEmpty()
	if n := d.Len(); n != 1 {
		t.Errorf("#nodes got:%v want:%v", n, 2)
	}
	if n := d.Count(); n != 2 {
		t.Errorf("#classes got:%v want:%v", n, 4)
	}
}

func TestDistributedBackupExcludeClasses(t *testing.T) {
	tests := []struct {
		in  DistributedBackupDescriptor
		xs  []string
		out []string
	}{
		{
			in:  DistributedBackupDescriptor{},
			xs:  []string{},
			out: []string{},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"a"}},
				},
			},
			xs:  []string{},
			out: []string{"a"},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"a"}},
				},
			},
			xs:  []string{"a"},
			out: []string{},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"1", "2"}},
					"N2": {Classes: []string{"3", "4"}},
				},
			},
			xs:  []string{"2", "3"},
			out: []string{"1", "4"},
		},

		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"1", "2"}},
					"N2": {Classes: []string{"3"}},
				},
			},
			xs:  []string{"1", "3"},
			out: []string{"2"},
		},
	}

	for _, tc := range tests {
		tc.in.Exclude(tc.xs)
		lst := tc.in.Classes()
		sort.Strings(lst)
		assert.Equal(t, tc.out, lst)
	}
}

func TestDistributedBackupIncludeClasses(t *testing.T) {
	tests := []struct {
		in  DistributedBackupDescriptor
		xs  []string
		out []string
	}{
		{
			in:  DistributedBackupDescriptor{},
			xs:  []string{},
			out: []string{},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"a"}},
				},
			},
			xs:  []string{},
			out: []string{"a"},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"a"}},
				},
			},
			xs:  []string{"a"},
			out: []string{"a"},
		},
		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"1", "2"}},
					"N2": {Classes: []string{"3", "4"}},
				},
			},
			xs:  []string{"2", "3"},
			out: []string{"2", "3"},
		},

		{
			in: DistributedBackupDescriptor{
				Nodes: map[string]*NodeDescriptor{
					"N1": {Classes: []string{"1", "2"}},
					"N2": {Classes: []string{"3"}},
				},
			},
			xs:  []string{"1", "3"},
			out: []string{"1", "3"},
		},
	}
	for _, tc := range tests {
		tc.in.Include(tc.xs)
		lst := tc.in.Classes()
		sort.Strings(lst)
		assert.Equal(t, tc.out, lst)
	}
}

func TestDistributedBackupAllExist(t *testing.T) {
	x := DistributedBackupDescriptor{Nodes: map[string]*NodeDescriptor{"N1": {Classes: []string{"a"}}}}
	if y := x.AllExist(nil); y != "" {
		t.Errorf("x.AllExists(nil) got=%v want=%v", y, "")
	}
	if y := x.AllExist([]string{"a"}); y != "" {
		t.Errorf("x.AllExists(['a']) got=%v want=%v", y, "")
	}
	if y := x.AllExist([]string{"b"}); y != "b" {
		t.Errorf("x.AllExists(['a']) got=%v want=%v", y, "b")
	}
}

func TestDistributedBackupValidate(t *testing.T) {
	timept := time.Now().UTC()
	tests := []struct {
		desc    DistributedBackupDescriptor
		success bool
	}{
		// first level check
		{desc: DistributedBackupDescriptor{}},
		{desc: DistributedBackupDescriptor{ID: "1"}},
		{desc: DistributedBackupDescriptor{ID: "1", Version: "1"}},
		{desc: DistributedBackupDescriptor{ID: "1", Version: "1", ServerVersion: "1"}},
		{desc: DistributedBackupDescriptor{ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept, Error: "err"}},
		{desc: DistributedBackupDescriptor{ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept}},
		{desc: DistributedBackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Nodes: map[string]*NodeDescriptor{"N": {}},
		}, success: true},
		{desc: DistributedBackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Nodes: map[string]*NodeDescriptor{"N": {Classes: []string{"ns1:Movies"}}},
		}, success: true},
		{desc: DistributedBackupDescriptor{
			ID: "1", Version: "1", ServerVersion: "1", StartedAt: timept,
			Nodes: map[string]*NodeDescriptor{"N": {Classes: []string{"Movies", "../../../../bin"}}},
		}},
	}
	for i, tc := range tests {
		err := tc.desc.Validate()
		if got := err == nil; got != tc.success {
			t.Errorf("%d. validate(%+v): want=%v got=%v err=%v", i, tc.desc, tc.success, got, err)
		}
	}
}

func TestTestDistributedBackupResetStatus(t *testing.T) {
	begin := time.Now().UTC().Add(-2)
	desc := DistributedBackupDescriptor{
		StartedAt:     begin,
		CompletedAt:   begin.Add(2),
		ID:            "1",
		Version:       "1",
		ServerVersion: "1",
		Nodes: map[string]*NodeDescriptor{
			"1": {},
			"2": {Status: Success},
			"3": {Error: "error"},
		},
		Error: "error",
	}

	desc.ResetStatus()
	if !desc.StartedAt.After(begin) {
		t.Fatalf("!desc.StartedAt.After(begin)")
	}
	want := DistributedBackupDescriptor{
		StartedAt:     desc.StartedAt,
		ID:            "1",
		Version:       "1",
		ServerVersion: "1",
		Nodes: map[string]*NodeDescriptor{
			"1": {Status: Started},
			"2": {Status: Started},
			"3": {Status: Started, Error: ""},
		},
		Status: Started,
	}
	assert.Equal(t, want, desc)
}

// TestDistributedBackupDescriptor_AttemptIDJSON pins the attemptId wire name and its omission when empty.
func TestDistributedBackupDescriptor_AttemptIDJSON(t *testing.T) {
	tests := []struct {
		name      string
		attemptID string
		wantKey   bool
	}{
		{name: "set", attemptID: "a1", wantKey: true},
		{name: "empty", attemptID: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(DistributedBackupDescriptor{ID: "b1", Status: Success, AttemptID: tc.attemptID})
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			_, has := fields["attemptId"]
			require.Equal(t, tc.wantKey, has)

			var got DistributedBackupDescriptor
			require.NoError(t, json.Unmarshal(raw, &got))
			require.Equal(t, tc.attemptID, got.AttemptID)
			require.Equal(t, Success, got.Status)
		})
	}
}

// TestDistributedBackupDescriptor_AttemptIDFromOlderWriter pins that a descriptor without attemptId decodes with an empty one.
func TestDistributedBackupDescriptor_AttemptIDFromOlderWriter(t *testing.T) {
	var got DistributedBackupDescriptor
	require.NoError(t, json.Unmarshal([]byte(`{"id":"b1","status":"FAILED","nodes":{}}`), &got))
	require.Empty(t, got.AttemptID)
	require.Equal(t, Failed, got.Status)
}

func TestDistributedBackupDescriptor_UserList(t *testing.T) {
	tests := []struct {
		name string
		in   []string
		want []string
	}{
		{name: "nil", in: nil, want: []string{}},
		{name: "empty", in: []string{}, want: []string{}},
		{name: "single", in: []string{"ns1:alice"}, want: []string{"ns1:alice"}},
		{name: "many", in: []string{"ns1:alice", "ns1:bob"}, want: []string{"ns1:alice", "ns1:bob"}},
		{name: "dedupes", in: []string{"ns1:alice", "ns1:alice", "ns1:bob"}, want: []string{"ns1:alice", "ns1:bob"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := DistributedBackupDescriptor{Users: tc.in}
			got := d.UserList()
			sort.Strings(got)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("json round-trip omits absent users", func(t *testing.T) {
		// A pre-change artefact carries no "users" key; it must unmarshal to no users.
		old := `{"id":"1","version":"1","serverVersion":"1"}`
		var d DistributedBackupDescriptor
		require.NoError(t, json.Unmarshal([]byte(old), &d))
		assert.Empty(t, d.UserList())

		// omitempty: a descriptor with no users marshals without the key, keeping the
		// on-disk shape identical to a pre-change backup.
		b, err := json.Marshal(DistributedBackupDescriptor{ID: "1"})
		require.NoError(t, err)
		assert.NotContains(t, string(b), `"users"`)
	})

	t.Run("json round-trip preserves users", func(t *testing.T) {
		d := DistributedBackupDescriptor{ID: "1", Users: []string{"ns1:alice"}}
		b, err := json.Marshal(d)
		require.NoError(t, err)
		assert.Contains(t, string(b), `"users":["ns1:alice"]`)

		var back DistributedBackupDescriptor
		require.NoError(t, json.Unmarshal(b, &back))
		assert.Equal(t, []string{"ns1:alice"}, back.UserList())
	})

	// Persistence fidelity: the Users field and the per-node UserBackups blob are
	// persisted on different paths and only the field drives restore authz. Pin that
	// Users survives both the in-place ResetStatus reset and a marshal→unmarshal cycle,
	// so a future hand-written copy/reset that rebuilds the struct can't silently drop
	// it and disable authz on a backup that included users.
	t.Run("users survive ResetStatus and marshal cycle", func(t *testing.T) {
		d := DistributedBackupDescriptor{
			ID:            "1",
			Version:       "1",
			ServerVersion: "1",
			Status:        Success,
			Nodes:         map[string]*NodeDescriptor{"N1": {Status: Success}},
			Users:         []string{"ns1:alice", "ns1:bob"},
		}

		d.ResetStatus()
		got := d.UserList()
		sort.Strings(got)
		assert.Equal(t, []string{"ns1:alice", "ns1:bob"}, got)
		assert.Equal(t, Started, d.Status, "ResetStatus must still reset status")

		b, err := json.Marshal(&d)
		require.NoError(t, err)
		require.True(t, strings.Contains(string(b), `"users"`), "marshalled meta must carry users")

		var back DistributedBackupDescriptor
		require.NoError(t, json.Unmarshal(b, &back))
		got = back.UserList()
		sort.Strings(got)
		assert.Equal(t, []string{"ns1:alice", "ns1:bob"}, got)
	})
}

func TestShardDescriptorClear(t *testing.T) {
	s := ShardDescriptor{
		Name:                  "name",
		Node:                  "node",
		PropLengthTrackerPath: "a/b",
		PropLengthTracker:     []byte{1},
		DocIDCounterPath:      "a/c",
		DocIDCounter:          []byte{2},
		ShardVersionPath:      "a/d",
		Version:               []byte{3},
		Files:                 []string{"file"},
	}

	want := ShardDescriptor{
		Name:  "name",
		Node:  "node",
		Files: []string{"file"},
	}
	s.ClearTemporary()
	assert.Equal(t, want, s)
}

func TestShardDescriptorTrackBigFileChunk(t *testing.T) {
	t.Run("initialises map on first call", func(t *testing.T) {
		sd := ShardDescriptor{Name: "shard1"}
		now := time.Now().Truncate(time.Second)

		sd.TrackBigFileChunk("file.db", 1000, now, "chunk-1")

		require.NotNil(t, sd.BigFilesChunk)
		info, ok := sd.BigFilesChunk["file.db"]
		require.True(t, ok)
		assert.Equal(t, int64(1000), info.Size)
		assert.Equal(t, now, info.ModifiedAt)
		assert.Equal(t, []string{"chunk-1"}, info.ChunkKeys)
	})

	t.Run("appends chunk keys for same file", func(t *testing.T) {
		sd := ShardDescriptor{Name: "shard1"}
		now := time.Now().Truncate(time.Second)

		sd.TrackBigFileChunk("big.db", 5000, now, "chunk-1")
		sd.TrackBigFileChunk("big.db", 5000, now, "chunk-2")
		sd.TrackBigFileChunk("big.db", 5000, now, "chunk-3")

		info := sd.BigFilesChunk["big.db"]
		assert.Equal(t, int64(5000), info.Size)
		assert.Equal(t, now, info.ModifiedAt)
		assert.Equal(t, []string{"chunk-1", "chunk-2", "chunk-3"}, info.ChunkKeys)
	})

	t.Run("tracks multiple files independently", func(t *testing.T) {
		sd := ShardDescriptor{Name: "shard1"}
		now := time.Now().Truncate(time.Second)

		sd.TrackBigFileChunk("a.db", 100, now, "chunk-1")
		sd.TrackBigFileChunk("b.db", 200, now, "chunk-2")
		sd.TrackBigFileChunk("a.db", 100, now, "chunk-3")

		assert.Len(t, sd.BigFilesChunk, 2)
		assert.Equal(t, []string{"chunk-1", "chunk-3"}, sd.BigFilesChunk["a.db"].ChunkKeys)
		assert.Equal(t, []string{"chunk-2"}, sd.BigFilesChunk["b.db"].ChunkKeys)
	})
}

func TestShardDescriptorFillFileInfo(t *testing.T) {
	// Setup: create a temporary directory with test files
	tempDir := t.TempDir()

	testFile1 := filepath.Join(tempDir, "file1.db")
	testFile2 := filepath.Join(tempDir, "file2.db")
	testFile3 := filepath.Join(tempDir, "file3.db")
	unchangedFile := filepath.Join(tempDir, "unchanged.db")
	modifiedFile := filepath.Join(tempDir, "modified.db")

	// Create test files with specific content and timestamps
	require.NoError(t, os.WriteFile(testFile1, []byte("content1"), 0o644))
	require.NoError(t, os.WriteFile(testFile2, []byte("content2"), 0o644))
	require.NoError(t, os.WriteFile(testFile3, []byte("content3"), 0o644))
	require.NoError(t, os.WriteFile(unchangedFile, []byte("unchanged"), 0o644))
	require.NoError(t, os.WriteFile(modifiedFile, []byte("modified content"), 0o644))

	// Get actual file info for unchanged file
	unchangedInfo, err := os.Stat(unchangedFile)
	require.NoError(t, err)

	tests := []struct {
		name              string
		files             []string
		shardBaseDescrs   []ShardAndID
		expectedFiles     []string
		expectedIncreInfo IncrementalBackupInfos
		errorContains     string
	}{
		{
			name:              "nil base descriptor - all files added",
			files:             []string{"file1.db", "file2.db", "file3.db"},
			shardBaseDescrs:   nil,
			expectedFiles:     []string{"file1.db", "file2.db", "file3.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:            "empty files list with nil base",
			files:           []string{},
			shardBaseDescrs: nil,
			expectedFiles:   []string{},
		},
		{
			name:  "no matching files in base descriptor",
			files: []string{"file1.db", "file2.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"other.db": {
								ChunkKeys:  []string{"chunk1"},
								Size:       100,
								ModifiedAt: time.Now().Add(-1 * time.Hour),
							},
						},
					},
				},
			},
			expectedFiles:     []string{"file1.db", "file2.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:  "file different time - newly backed up",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup3",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk1", "chunk2"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: time.Now().Add(-2 * time.Hour), // Different time, same size
							},
						},
					},
				},
			},
			expectedFiles:     []string{"unchanged.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:  "file different size - newly backed up",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup4",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk3", "chunk4"},
								Size:       1000, // Different size, same modified time
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
			},
			expectedFiles:     []string{"unchanged.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:  "both changed - newly backed up",
			files: []string{"modified.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup5",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"modified.db": {
								ChunkKeys:  []string{"chunk5"},
								Size:       100,                            // Different from actual
								ModifiedAt: time.Now().Add(-3 * time.Hour), // Different from actual
							},
						},
					},
				},
			},
			expectedFiles:     []string{"modified.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:  "multiple backups in incremental info",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup7",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk8"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
			},
			expectedFiles: nil,
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup7": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk8"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size(),
				NumFilesSkipped: 1,
			},
		},
		{
			name:  "file not found - error",
			files: []string{"nonexistent.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup8",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"nonexistent.db": {
								ChunkKeys:  []string{"chunk9"},
								Size:       100,
								ModifiedAt: time.Now(),
							},
						},
					},
				},
			},
			errorContains: "stat big file",
		},
		{
			name:  "invalid path - sanitization error",
			files: []string{"../../../etc/passwd"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup9",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"../../../etc/passwd": {
								ChunkKeys:  []string{"chunk10"},
								Size:       100,
								ModifiedAt: time.Now(),
							},
						},
					},
				},
			},
			errorContains: "sanitize file path",
		},
		{
			name:  "empty big files chunk map",
			files: []string{"file1.db", "file2.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup10",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{},
					},
				},
			},
			expectedFiles:     []string{"file1.db", "file2.db"},
			expectedIncreInfo: IncrementalBackupInfos{},
		},
		{
			name:  "multiple base backups - file unchanged in first",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup_base1",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk1", "chunk2"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
				{
					BackupID: "backup_base2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"other.db": {
								ChunkKeys:  []string{"chunk3"},
								Size:       100,
								ModifiedAt: time.Now().Add(-1 * time.Hour),
							},
						},
					},
				},
			},
			expectedFiles: nil,
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup_base1": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk1", "chunk2"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size(),
				NumFilesSkipped: 1,
			},
		},
		{
			name:  "multiple base backups - file unchanged in second",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup_base1",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"other.db": {
								ChunkKeys:  []string{"chunk1"},
								Size:       100,
								ModifiedAt: time.Now().Add(-1 * time.Hour),
							},
						},
					},
				},
				{
					BackupID: "backup_base2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk2", "chunk3"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
			},
			expectedFiles: nil,
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup_base2": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk2", "chunk3"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size(),
				NumFilesSkipped: 1,
			},
		},
		{
			name:  "multiple base backups - different files unchanged in different backups",
			files: []string{"unchanged.db", "modified.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup_base1",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk1", "chunk2"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
				{
					BackupID: "backup_base2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"modified.db": {
								ChunkKeys: []string{"chunk3", "chunk4"},
								Size:      int64(len("modified content")),
								ModifiedAt: func() time.Time {
									info, _ := os.Stat(filepath.Join(tempDir, "modified.db"))
									return info.ModTime()
								}(),
							},
						},
					},
				},
			},
			expectedFiles: nil,
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup_base1": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk1", "chunk2"},
						},
					},
					"backup_base2": {
						{
							File:      "modified.db",
							ChunkKeys: []string{"chunk3", "chunk4"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size() + int64(len("modified content")),
				NumFilesSkipped: 2,
			},
		},
		{
			name:  "multiple base backups - some files changed, some unchanged",
			files: []string{"unchanged.db", "file1.db", "file2.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup_base1",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk1", "chunk2"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
							"file1.db": {
								ChunkKeys:  []string{"old_chunk1"},
								Size:       100, // Different size, will be re-backed up
								ModifiedAt: time.Now().Add(-2 * time.Hour),
							},
						},
					},
				},
				{
					BackupID: "backup_base2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"file2.db": {
								ChunkKeys:  []string{"old_chunk2"},
								Size:       200, // Different size, will be re-backed up
								ModifiedAt: time.Now().Add(-3 * time.Hour),
							},
						},
					},
				},
			},
			expectedFiles: []string{"file1.db", "file2.db"},
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup_base1": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk1", "chunk2"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size(),
				NumFilesSkipped: 1,
			},
		},
		{
			name:  "multiple base backups - file exists in both, unchanged in first",
			files: []string{"unchanged.db"},
			shardBaseDescrs: []ShardAndID{
				{
					BackupID: "backup_base1",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk1", "chunk2"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
				{
					BackupID: "backup_base2",
					ShardDesc: &BaseShardDescriptor{
						BigFilesChunk: map[string]BigFileInfo{
							"unchanged.db": {
								ChunkKeys:  []string{"chunk3", "chunk4"},
								Size:       unchangedInfo.Size(),
								ModifiedAt: unchangedInfo.ModTime(),
							},
						},
					},
				},
			},
			expectedFiles: nil,
			expectedIncreInfo: IncrementalBackupInfos{
				FilesPerBackup: map[string][]IncrementalBackupInfo{
					"backup_base1": {
						{
							File:      "unchanged.db",
							ChunkKeys: []string{"chunk1", "chunk2"},
						},
					},
				},
				TotalSize:       unchangedInfo.Size(),
				NumFilesSkipped: 1,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &ShardDescriptor{
				Name: "test-shard",
				Node: "test-node",
			}

			err := s.FillFileInfo(tc.files, tc.shardBaseDescrs, tempDir)

			if tc.errorContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.errorContains)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expectedFiles, s.Files, "Files list should match expected")
				assert.Equal(t, tc.expectedIncreInfo.FilesPerBackup, s.IncrementalBackupInfo.FilesPerBackup, "IncrementalBackupInfo.FilesPerBackup should match expected")
				assert.Equal(t, tc.expectedIncreInfo.TotalSize, s.IncrementalBackupInfo.TotalSize, "IncrementalBackupInfo.TotalSize should match expected")
				assert.Equal(t, tc.expectedIncreInfo.NumFilesSkipped, s.IncrementalBackupInfo.NumFilesSkipped, "IncrementalBackupInfo.NumFilesSkipped should match expected")
			}
		})
	}
}

func TestFileListPeekAt(t *testing.T) {
	t.Run("nil FileList", func(t *testing.T) {
		var f *FileList
		assert.Equal(t, "", f.PeekAt(0))
	})

	t.Run("empty FileList", func(t *testing.T) {
		f := &FileList{Files: []string{}}
		assert.Equal(t, "", f.PeekAt(0))
	})

	t.Run("basic access", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c", "d"}}
		assert.Equal(t, "a", f.PeekAt(0))
		assert.Equal(t, "b", f.PeekAt(1))
		assert.Equal(t, "c", f.PeekAt(2))
		assert.Equal(t, "d", f.PeekAt(3))
		assert.Equal(t, "", f.PeekAt(4))
		assert.Equal(t, "", f.PeekAt(-1))
	})

	t.Run("after PopFront", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c", "d"}}
		f.PopFront() // removes "a"
		assert.Equal(t, "b", f.PeekAt(0))
		assert.Equal(t, "c", f.PeekAt(1))
		assert.Equal(t, "d", f.PeekAt(2))
		assert.Equal(t, "", f.PeekAt(3))
	})
}

func TestFileListRemoveIndices(t *testing.T) {
	t.Run("nil FileList", func(t *testing.T) {
		var f *FileList
		f.RemoveIndices([]int{0}) // should not panic
	})

	t.Run("empty indices", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c"}}
		f.RemoveIndices(nil)
		assert.Equal(t, 3, f.Len())
	})

	t.Run("remove single element", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c", "d"}}
		f.RemoveIndices([]int{1})
		assert.Equal(t, 3, f.Len())
		assert.Equal(t, "a", f.PeekAt(0))
		assert.Equal(t, "c", f.PeekAt(1))
		assert.Equal(t, "d", f.PeekAt(2))
	})

	t.Run("remove multiple elements", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c", "d", "e"}}
		f.RemoveIndices([]int{0, 2, 4})
		assert.Equal(t, 2, f.Len())
		assert.Equal(t, "b", f.PeekAt(0))
		assert.Equal(t, "d", f.PeekAt(1))
	})

	t.Run("remove after PopFront", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c", "d", "e"}}
		f.PopFront() // removes "a", start=1
		// Now indices are relative to start: 0=b, 1=c, 2=d, 3=e
		f.RemoveIndices([]int{1, 3}) // removes c and e
		assert.Equal(t, 2, f.Len())
		assert.Equal(t, "b", f.PeekAt(0))
		assert.Equal(t, "d", f.PeekAt(1))
	})

	t.Run("out of range indices ignored", func(t *testing.T) {
		f := &FileList{Files: []string{"a", "b", "c"}}
		f.RemoveIndices([]int{5, 10})
		assert.Equal(t, 3, f.Len())
	})
}

// TestNewErrRestoreClassNotSubmitted pins that the marker matches the sentinel and the cause while keeping the cause's message.
func TestNewErrRestoreClassNotSubmitted(t *testing.T) {
	cause := errors.New("class name Movies already exists")
	err := fmt.Errorf("restore: %w", NewErrRestoreClassNotSubmitted(cause))

	require.Equal(t, "restore: class name Movies already exists", err.Error())
	require.ErrorIs(t, err, ErrRestoreClassNotSubmitted)
	require.ErrorIs(t, err, cause)
	require.NoError(t, NewErrRestoreClassNotSubmitted(nil))
}

// TestDistributedBackupDescriptor_FinishedAttemptIDJSON pins the finishedAttemptId wire name, its omission when empty and its absence from older writers.
func TestDistributedBackupDescriptor_FinishedAttemptIDJSON(t *testing.T) {
	tests := []struct {
		name     string
		finished string
		wantKey  bool
	}{
		{name: "set", finished: "a1", wantKey: true},
		{name: "empty"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(DistributedBackupDescriptor{ID: "b1", AttemptID: "a1", FinishedAttemptID: tc.finished})
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			_, has := fields["finishedAttemptId"]
			require.Equal(t, tc.wantKey, has)

			var got DistributedBackupDescriptor
			require.NoError(t, json.Unmarshal(raw, &got))
			require.Equal(t, tc.finished, got.FinishedAttemptID)
			require.Equal(t, "a1", got.AttemptID)
		})
	}
	var old DistributedBackupDescriptor
	require.NoError(t, json.Unmarshal([]byte(`{"id":"b1","attemptId":"a1","status":"CANCELED"}`), &old))
	require.Empty(t, old.FinishedAttemptID)
}
