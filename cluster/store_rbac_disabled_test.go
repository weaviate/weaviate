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

package cluster

import (
	"bytes"
	"encoding/json"
	"io"
	"slices"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/fsm"
	"github.com/weaviate/weaviate/cluster/mocks"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/usecases/auth/authentication"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	"github.com/weaviate/weaviate/usecases/build"
	"github.com/weaviate/weaviate/usecases/config"
)

// TestRevokeWithRBACDisabledReachesEveryNode revokes a deleted user's role while
// RBAC is disabled. Every node must lose the role, whether it applied the entry
// with RBAC on or off, or was down and caught up from the log or a snapshot.
func TestRevokeWithRBACDisabledReachesEveryNode(t *testing.T) {
	const roleName = "custom"

	// Init writes this version next to the policy file and parses it on restart.
	oldVersion := build.Version
	build.Version = "1.40.0"
	t.Cleanup(func() { build.Version = oldVersion })

	entry := func(index uint64, typ api.ApplyRequest_Type, sub any) *raft.Log {
		subCommand, err := json.Marshal(sub)
		require.NoError(t, err)
		data, err := proto.Marshal(&api.ApplyRequest{Type: typ, SubCommand: subCommand})
		require.NoError(t, err)
		return &raft.Log{Index: index, Type: raft.LogCommand, Data: data}
	}
	assign := func(index uint64, user string) *raft.Log {
		return entry(index, api.ApplyRequest_TYPE_ADD_ROLES_FOR_USER, api.AddRolesForUsersRequest{
			User: user, Roles: []string{roleName}, Version: api.RBACAssignRevokeLatestCommandPolicyVersion,
		})
	}
	setup := []*raft.Log{
		entry(1, api.ApplyRequest_TYPE_UPSERT_ROLES_PERMISSIONS, api.CreateRolesRequest{
			Roles: map[string][]authorization.Policy{
				roleName: {{Resource: authorization.Cluster(), Verb: authorization.READ, Domain: authorization.ClusterDomain}},
			},
			Version: api.RBACLatestCommandPolicyVersion,
		}),
		assign(2, "db:alice"),
		assign(3, "db:bob"),
	}
	revoke := entry(4, api.ApplyRequest_TYPE_REVOKE_ROLES_FOR_USER, api.RevokeRolesForUserRequest{
		User: "db:alice", Roles: []string{roleName}, Version: api.RBACAssignRevokeLatestCommandPolicyVersion,
	})
	assignNewAlice := assign(5, "db:alice")

	logger, _ := test.NewNullLogger()
	// start boots a node on dir. A second start on the same dir is a restart.
	start := func(t *testing.T, dir string, rbacEnabled bool) (*Store, *rbac.Manager) {
		t.Helper()
		authZ, err := rbac.New(dir,
			rbacconf.Config{Enabled: rbacEnabled, RootUsers: []string{"root-user"}},
			config.Authentication{APIKey: config.StaticAPIKey{Enabled: true, Users: []string{"root-user"}}},
			false, nil, logger)
		require.NoError(t, err)
		node := NewMockStore(t, "node", utils.MustGetFreeTCPPort(), func(cfg *Config) { cfg.RBAC = authZ })
		require.NoError(t, node.store.init())
		node.parser.On("ParseClass", mock.Anything).Return(nil)
		node.indexer.On("TriggerSchemaUpdateCallbacks").Return()
		return node.store, authZ
	}
	apply := func(t *testing.T, st *Store, logs ...*raft.Log) {
		t.Helper()
		for _, l := range logs {
			require.NoError(t, st.Apply(l).(Response).Error)
		}
	}
	takeSnapshot := func(t *testing.T, st *Store) []byte {
		t.Helper()
		snap, err := st.Snapshot()
		require.NoError(t, err)
		sink := &mocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
		require.NoError(t, snap.Persist(sink))
		return sink.Buffer.Bytes()
	}
	restore := func(t *testing.T, st *Store, snap []byte) {
		t.Helper()
		require.NoError(t, st.Restore(io.NopCloser(bytes.NewReader(snap))))
	}
	requireHolders := func(t *testing.T, authZ *rbac.Manager, want ...string) {
		t.Helper()
		got, err := authZ.GetUsersOrGroupForRole(roleName, authentication.AuthTypeDb, false)
		require.NoError(t, err)
		require.ElementsMatch(t, want, got)
	}

	tests := []struct {
		name string
		// catchUp brings a node that holds alice's role past the revoke.
		catchUp func(t *testing.T, dir string)
	}{
		{name: "applied with RBAC disabled", catchUp: func(t *testing.T, dir string) {
			st, _ := start(t, dir, false)
			apply(t, st, revoke)
		}},
		{name: "applied with RBAC enabled", catchUp: func(t *testing.T, dir string) {
			st, _ := start(t, dir, true)
			apply(t, st, revoke)
		}},
		{name: "replayed from the start of the log", catchUp: func(t *testing.T, dir string) {
			st, _ := start(t, dir, false)
			apply(t, st, slices.Concat(setup, []*raft.Log{revoke})...)
		}},
		{name: "snapshot of a node with RBAC disabled", catchUp: func(t *testing.T, dir string) {
			leader, _ := start(t, t.TempDir(), false)
			apply(t, leader, slices.Concat(setup, []*raft.Log{revoke})...)
			st, _ := start(t, dir, false)
			restore(t, st, takeSnapshot(t, leader))
		}},
		{name: "snapshot of a node with RBAC disabled, restored with RBAC enabled", catchUp: func(t *testing.T, dir string) {
			leader, _ := start(t, t.TempDir(), false)
			apply(t, leader, slices.Concat(setup, []*raft.Log{revoke})...)
			st, authZ := start(t, dir, true)
			restore(t, st, takeSnapshot(t, leader))
			requireHolders(t, authZ, "bob")

			// The snapshot has no env-configured users.
			rootRoles, err := authZ.GetRolesForUserOrGroup("root-user", authentication.AuthTypeDb, false)
			require.NoError(t, err)
			require.Contains(t, rootRoles, authorization.Root)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			st, authZ := start(t, dir, true)
			apply(t, st, setup...)
			requireHolders(t, authZ, "alice", "bob")

			tt.catchUp(t, dir)

			st, authZ = start(t, dir, true)
			requireHolders(t, authZ, "bob")
			apply(t, st, assignNewAlice)
			snap := takeSnapshot(t, st)

			// Another restart and replay keep the role the new alice was given.
			st, authZ = start(t, dir, true)
			restore(t, st, snap)
			requireHolders(t, authZ, "alice", "bob")
		})
	}

	t.Run("backup roles restored with RBAC disabled replace the stored ones", func(t *testing.T) {
		source, sourceAuthZ := start(t, t.TempDir(), true)
		apply(t, source, setup[0], assign(2, "db:bob"))
		roles, err := sourceAuthZ.Snapshot()
		require.NoError(t, err)

		dir := t.TempDir()
		st, _ := start(t, dir, true)
		apply(t, st, setup...)
		st, _ = start(t, dir, false)
		apply(t, st, entry(4, api.ApplyRequest_TYPE_RESTORE_ROLES_AND_USERS, api.RestoreRolesAndUsersRequest{Roles: roles}))

		_, authZ := start(t, dir, true)
		requireHolders(t, authZ, "bob")
	})

	t.Run("snapshot without RBAC state keeps the stored roles", func(t *testing.T) {
		dir := t.TempDir()
		st, _ := start(t, dir, true)
		apply(t, st, setup...)

		snap := fsm.Snapshot{}
		require.NoError(t, json.Unmarshal(takeSnapshot(t, st), &snap))
		require.NotEmpty(t, snap.RBAC)
		snap.RBAC = nil
		old, err := json.Marshal(&snap)
		require.NoError(t, err)

		st, authZ := start(t, dir, false)
		restore(t, st, old)
		requireHolders(t, authZ, "alice", "bob")
	})
}
