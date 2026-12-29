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
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/backup"
)

type fakeSchemaManger struct {
	// Left unset: only ClassEqual is expected of it.
	local.ClassReader
	errRestoreClass     error
	nodeName            string
	lastNodeMapping     map[string]string
	lastStripNamespaces bool
	lastAttemptID       string
	namespacesEnabled   bool
	liveEntities        []string
	restoreClassCalls   atomic.Int32
}

func (f *fakeSchemaManger) RestoreClass(ctx context.Context, desc *backup.ClassDescriptor, nodeMapping map[string]string, overwriteAlias bool, stripNamespaces bool, attemptID string) error {
	f.restoreClassCalls.Add(1)
	f.lastNodeMapping = nodeMapping
	f.lastStripNamespaces = stripNamespaces
	f.lastAttemptID = attemptID
	return f.errRestoreClass
}

func (f *fakeSchemaManger) NamespacesEnabled() bool {
	return f.namespacesEnabled
}

func (f *fakeSchemaManger) ClassEqual(name string) string {
	for _, n := range f.liveEntities {
		if strings.EqualFold(n, name) {
			return n
		}
	}
	return ""
}

func TestFilterClasses(t *testing.T) {
	tests := []struct {
		in  []string
		xs  []string
		out []string
	}{
		{in: []string{}, xs: []string{}, out: []string{}},
		{in: []string{"a"}, xs: []string{}, out: []string{"a"}},
		{in: []string{"a"}, xs: []string{"a"}, out: []string{}},
		{in: []string{"1", "2", "3", "4"}, xs: []string{"2", "3"}, out: []string{"1", "4"}},
		{in: []string{"1", "2", "3"}, xs: []string{"1", "3"}, out: []string{"2"}},
		{in: []string{"1", "2", "1", "3", "1", "3"}, xs: []string{"2"}, out: []string{"1", "3"}},
	}
	for _, tc := range tests {
		got := filterClasses(tc.in, tc.xs)
		assert.ElementsMatch(t, tc.out, got)
	}
}

func TestServerVersionOlderThan(t *testing.T) {
	tests := []struct {
		serverVersion string
		want          bool
		wantErr       bool
	}{
		{serverVersion: "1.9", want: true},
		{serverVersion: "1.100", want: false},
		{serverVersion: "1.22.3", want: true},
		{serverVersion: "1.23", want: false},
		{serverVersion: "1.23.0", want: false},
		{serverVersion: "1.16", want: true},
		{serverVersion: "2.0", want: false},
		{serverVersion: "0.9", want: true},
		// Release builds write the version from the OpenAPI spec, suffixes included.
		{serverVersion: "1.38.24", want: false},
		{serverVersion: "1.23.0-rc.0", want: false},
		{serverVersion: "1.38.0-dev", want: false},
		{serverVersion: "1.25.0-raft", want: false},
		{serverVersion: "1.22.0-rc.0", want: true},
		{serverVersion: "", wantErr: true},
		{serverVersion: "garbage", wantErr: true},
		{serverVersion: "1", wantErr: true},
		{serverVersion: "1.x", wantErr: true},
		{serverVersion: "v1.22", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("%q", tc.serverVersion), func(t *testing.T) {
			got, err := serverVersionOlderThan(tc.serverVersion, 1, 23)
			if tc.wantErr {
				require.ErrorIs(t, err, errUnreadableServerVersion)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCheckRestorableVersion(t *testing.T) {
	const current = "1.23"
	tests := []struct {
		version       string
		serverVersion string
		wantErr       error
		wantMsg       string
	}{
		{version: "1.0", serverVersion: current, wantErr: errLegacyUncompressed},
		{version: "1", serverVersion: current, wantErr: errLegacyUncompressed},
		{version: "0.9", serverVersion: current, wantErr: errLegacyUncompressed},
		{version: "2.0", serverVersion: current},
		{version: "2.1", serverVersion: current},
		{version: "2.9", serverVersion: current},
		{version: "3.0", serverVersion: current},
		// A structure version may omit the minor; the major still decides.
		{version: "3", serverVersion: current},
		{version: "4.0", serverVersion: current, wantMsg: errMsgHigherVersion},
		{version: "4", serverVersion: current, wantMsg: errMsgHigherVersion},
		{version: "10", serverVersion: current, wantMsg: errMsgHigherVersion},
		// A byte compare read this as older than "2.1" and wrongly accepted it.
		{version: "10.0", serverVersion: current, wantMsg: errMsgHigherVersion},
		// A corrupt descriptor is reported by Validate, not refused as an old format.
		{version: "", serverVersion: current},
		// An unparseable version must refuse, not skip every gate.
		{version: "x.0", serverVersion: current, wantMsg: "unrecognized structure version"},
		{version: "garbage", serverVersion: current, wantMsg: "unrecognized structure version"},
		// The versions this build writes must stay restorable by it.
		{version: Version, serverVersion: current},
		{version: VersionDedupeReplicas, serverVersion: current},

		{version: Version, serverVersion: "1.22", wantErr: errLegacyFlatFS},
		{version: Version, serverVersion: "1.16", wantErr: errLegacyFlatFS},
		// A lexical compare read "1.100" as older than "1.23" and would have refused it.
		{version: Version, serverVersion: "1.100"},
		{version: Version, serverVersion: "2.0"},
		{version: Version, serverVersion: "1.38.0-rc.0"},
		// A server version that does not parse is refused, not restored as a current format.
		{version: Version, serverVersion: "1", wantErr: errUnreadableServerVersion},
		{version: Version, serverVersion: "", wantErr: errUnreadableServerVersion},
		{version: Version, serverVersion: "garbage", wantErr: errUnreadableServerVersion},
		// Both clauses match; the format the version names is reported first.
		{version: "1.0", serverVersion: "1.16", wantErr: errLegacyUncompressed},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("%q/%q", tc.version, tc.serverVersion), func(t *testing.T) {
			err := checkRestorableVersion(tc.version, tc.serverVersion)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.wantMsg != "":
				require.ErrorContains(t, err, tc.wantMsg)
			default:
				require.NoError(t, err)
			}
		})
	}
}

// TestDedupeVersionRefusedByOldReleases pins the refusal predicates old builds apply to VersionDedupeReplicas.
func TestDedupeVersionRefusedByOldReleases(t *testing.T) {
	require.Greater(t, VersionDedupeReplicas[0], Version[0])
	major, ok := parseMajor(VersionDedupeReplicas)
	require.True(t, ok)
	require.Greater(t, major, 2)
}

func TestHandlerValidateCoordinationOperation(t *testing.T) {
	var (
		ctx = context.Background()
		bm  = createManager(nil, nil, nil, nil)
	)

	{ // OnCanCommit
		req := Request{
			Method:   "Unknown",
			ID:       "1",
			Classes:  []string{"class1"},
			Backend:  "s3",
			Duration: time.Millisecond * 20,
			Bucket:   "bucket",
			Path:     "path",
		}
		resp := bm.OnCanCommit(ctx, &req)
		assert.Contains(t, resp.Err, "unknown backup operation")
		assert.Equal(t, resp.Timeout, time.Duration(0))
	}

	{ // OnCommit
		req := StatusRequest{
			Method:  "Unknown",
			ID:      "1",
			Backend: "s3",
		}
		err := bm.OnCommit(ctx, &req)
		assert.NotNil(t, err)
		assert.ErrorIs(t, err, errUnknownOp)
	}

	{ // OnAbort
		req := AbortRequest{
			Method: "Unknown",
			ID:     "1",
		}
		err := bm.OnAbort(ctx, &req)
		assert.NotNil(t, err)
		assert.ErrorIs(t, err, errUnknownOp)
	}
	{ // OnStatus
		req := StatusRequest{
			Method: "Unknown",
			ID:     "1",
		}
		ret := bm.OnStatus(ctx, &req)
		assert.Contains(t, ret.Err, errUnknownOp.Error())
	}
}

type recordingCanceller struct {
	method  Op
	id, att string
	calls   int
	over    bool
}

func (r *recordingCanceller) cancelCoordinatorOp(method Op, id, attemptID string) bool {
	r.method, r.id, r.att = method, id, attemptID
	r.calls++
	return true
}

func (r *recordingCanceller) restoreAttemptOver(string) bool { return r.over }

func TestOnAbortReachesCoordinatorCanceller(t *testing.T) {
	ctx := context.Background()
	bm := createManager(nil, nil, nil, nil)
	rc := &recordingCanceller{}
	bm.SetCoordinatorCanceller(rc)
	require.NoError(t, bm.OnAbort(ctx, &AbortRequest{Method: OpCreate, ID: "b1", AttemptID: "a1"}))
	require.Equal(t, 1, rc.calls)
	require.Equal(t, OpCreate, rc.method)
	require.Equal(t, "b1", rc.id)
	require.Equal(t, "a1", rc.att)
	require.NoError(t, bm.OnAbort(ctx, &AbortRequest{Method: OpRestore, ID: "b2"}))
	require.Equal(t, 2, rc.calls)
	require.Equal(t, OpRestore, rc.method)
}

func TestSetCoordinatorCancellerConcurrentWithOnAbort(t *testing.T) {
	ctx := context.Background()
	bm := createManager(nil, nil, nil, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 500; i++ {
			err := bm.OnAbort(ctx, &AbortRequest{Method: Op("bogus"), ID: "b1"})
			assert.ErrorIs(t, err, errUnknownOp)
		}
	}()
	rc := &recordingCanceller{}
	for i := 0; i < 500; i++ {
		bm.SetCoordinatorCanceller(rc)
	}
	<-done
	require.NoError(t, bm.OnAbort(ctx, &AbortRequest{Method: OpCreate, ID: "b1"}))
	require.GreaterOrEqual(t, rc.calls, 1)
}

// TestCanCommitResponse_PreservesInFlightReindexErrorKind verifies that when
// the local sourcer (DB.Backupable) refuses with the
// "backup blocked: runtime-reindex in flight on this shard" sentinel
// message, OnCanCommit stamps CanCommitErrInFlightReindex on the response so
// the coordinator can promote it back to a typed error. Other refusal
// reasons must keep falling back to CanCommitErrCannotCommit.
func TestCanCommitResponse_PreservesInFlightReindexErrorKind(t *testing.T) {
	ctx := context.Background()
	backendName := "s3"

	tests := []struct {
		name        string
		backupErr   error
		wantContain string
		wantKind    CanCommitErrorKind
	}{
		{
			name: "in-flight reindex sentinel surfaces as CanCommitErrInFlightReindex",
			// Shape this exactly like reindexInFlightError() in
			// adapters/repos/db/reindex_inflight.go: wrap the shared
			// backup.ErrBackupBlockedByInFlightReindex sentinel so the
			// errors.Is-based classifier in classifyCanCommitErr matches.
			backupErr: fmt.Errorf("Node-1/MyClass: %w: shard %q has 1 active tracker(s): ...; retry after the migration finishes",
				backup.ErrBackupBlockedByInFlightReindex, "shard-a"),
			wantContain: backup.ErrBackupBlockedByInFlightReindex.Error(),
			wantKind:    CanCommitErrInFlightReindex,
		},
		{
			name: "in-flight sentinel inside errors.Join is still classified (mirrors DB.Backupable shape)",
			// DB.Backupable accumulates per-class refusals via errors.Join.
			// errors.Is must walk the joined graph; substring matching would
			// trip on this realistic case.
			backupErr: errors.Join(
				fmt.Errorf("Node-1/ClassA: %w: shard %q (collection %q): ...",
					backup.ErrBackupBlockedByInFlightReindex, "shard-a", "ClassA"),
				fmt.Errorf("Node-1/ClassB: %w: shard %q (collection %q): ...",
					backup.ErrBackupBlockedByInFlightReindex, "shard-b", "ClassB"),
			),
			wantContain: backup.ErrBackupBlockedByInFlightReindex.Error(),
			wantKind:    CanCommitErrInFlightReindex,
		},
		{
			name:        "generic refusal falls back to CanCommitErrCannotCommit",
			backupErr:   errors.New("unrelated boom"),
			wantContain: "unrelated boom",
			wantKind:    CanCommitErrCannotCommit,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			backend := &fakeBackend{}
			backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return("bucket/backups/1")
			backend.On("GetObject", ctx, mock.Anything, BackupFile).Return(nil, errNotFound).Maybe()

			sourcer := &fakeSourcer{}
			sourcer.On("Backupable", ctx, mock.Anything).Return(tc.backupErr)

			bm := createManager(sourcer, nil, backend, nil)

			req := Request{
				Method:   OpCreate,
				ID:       "1",
				Classes:  []string{"MyClass"},
				Backend:  backendName,
				Duration: time.Millisecond * 20,
				Bucket:   "bucket",
				Path:     "path",
			}
			resp := bm.OnCanCommit(ctx, &req)

			assert.Contains(t, resp.Err, tc.wantContain)
			assert.Equal(t, tc.wantKind, resp.ErrKind)
			assert.Equal(t, time.Duration(0), resp.Timeout)
		})
	}
}
