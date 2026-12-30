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
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func TestReplicaCandidates(t *testing.T) {
	m := NewMockStore(t, "node-1", utils.MustGetFreeTCPPort())
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "tenant-a", HomeNodes: []string{"node-3"}}, 1))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "pair", HomeNodes: []string{"node-3", "node-1"}}, 2))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "half-gone", HomeNodes: []string{"node-1", "node-9"}}, 3))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "all-gone", HomeNodes: []string{"node-9"}}, 4))

	r := NewRaft(mocks.NewMockNodeSelector("node-1", "node-2", "node-3"), m.store, nil)

	tests := []struct {
		name      string
		className string
		want      []string
		wantErr   string
	}{
		{
			name:      "unnamespaced class may use every storage candidate",
			className: "Foo",
			want:      []string{"node-1", "node-2", "node-3"},
		},
		{
			name:      "namespaced class is pinned to its home node",
			className: "tenant-a:Foo",
			want:      []string{"node-3"},
		},
		{
			name:      "unknown namespace leaves no candidate",
			className: "ghost:Foo",
			wantErr:   `namespace "ghost" not found`,
		},
		{
			name:      "namespaced class may use every home node in storage-candidate order",
			className: "pair:Foo",
			want:      []string{"node-1", "node-3"},
		},
		{
			name:      "a home node outside the cluster is skipped",
			className: "half-gone:Foo",
			want:      []string{"node-1"},
		},
		{
			name:      "a namespace with no home node in the cluster names the missing ones",
			className: "all-gone:Foo",
			wantErr:   `home node(s) node-9 of namespace "all-gone" are not storage candidates`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns, _ := r.store.namespaceManager.GetNamespace(namespacing.NamespaceFromQualified(tt.className))
			got, err := r.replicaCandidates(ns, tt.className)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestRemoveRefusesNamespaceHomeNode(t *testing.T) {
	ctx := context.Background()

	m := NewMockStore(t, "node-1", utils.MustGetFreeTCPPort())
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil).Maybe()
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()

	ns := m.cfg.NamespacesController
	require.NoError(t, ns.Create(cmd.Namespace{Name: "tenant-a", HomeNodes: []string{"node-3"}}, 1))
	require.NoError(t, ns.Create(cmd.Namespace{Name: "zeta", HomeNodes: []string{"node-4"}}, 2))
	require.NoError(t, ns.Create(cmd.Namespace{Name: "alpha", HomeNodes: []string{"node-4"}}, 3))
	require.NoError(t, ns.Create(cmd.Namespace{Name: "paused", HomeNodes: []string{"node-5"}}, 4))
	require.NoError(t, ns.Create(cmd.Namespace{Name: "going", HomeNodes: []string{"node-6"}}, 5))
	require.NoError(t, ns.Create(cmd.Namespace{Name: "pair", HomeNodes: []string{"node-7", "node-8"}}, 8))
	require.NoError(t, ns.ChangeState("paused", cmd.NamespaceStateSuspended,
		usecasesNamespaces.StateChange{AppliedIndex: 6}))
	require.NoError(t, ns.ChangeState("going", cmd.NamespaceStateDeleting,
		usecasesNamespaces.StateChange{AppliedIndex: 7}))

	r := NewRaft(mocks.NewMockNodeSelector("node-1", "node-2", "node-3", "node-4"), m.store, nil)
	require.NoError(t, r.Open(ctx, m.indexer))
	defer r.Close(ctx)
	require.NoError(t, r.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(40, 200*time.Millisecond, r.store.IsLeader))

	tests := []struct {
		name        string
		removedNode string
		wantErr     string
	}{
		{
			name:        "refuses the home node of a single namespace",
			removedNode: "node-3",
			wantErr: `cannot remove node "node-3": it is a home node of 1 namespace(s) (tenant-a); ` +
				`remove or replace it in each namespace's home_nodes first`,
		},
		{
			name:        "names every namespace pinned to the node, sorted",
			removedNode: "node-4",
			wantErr: `cannot remove node "node-4": it is a home node of 2 namespace(s) (alpha, zeta); ` +
				`remove or replace it in each namespace's home_nodes first`,
		},
		{
			name:        "refuses the home node of a suspended namespace",
			removedNode: "node-5",
			wantErr: `cannot remove node "node-5": it is a home node of 1 namespace(s) (paused); ` +
				`remove or replace it in each namespace's home_nodes first`,
		},
		{
			name:        "refuses a home node that is not the first entry",
			removedNode: "node-8",
			wantErr: `cannot remove node "node-8": it is a home node of 1 namespace(s) (pair); ` +
				`remove or replace it in each namespace's home_nodes first`,
		},
		{
			name:        "a namespace being deleted does not pin its home node",
			removedNode: "node-6",
		},
		{
			name:        "no namespace pins the node",
			removedNode: "node-2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := r.Remove(ctx, tt.removedNode)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestRebalanceReplicasAfterNodeRemoval(t *testing.T) {
	ctx := context.Background()

	m := NewMockStore(t, "node-1", utils.MustGetFreeTCPPort())
	m.parser.On("ParseClass", mock.Anything).Return(nil)
	m.parser.On("ParseClassUpdate", mock.Anything, mock.Anything).Return(mock.Anything, nil)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil).Maybe()
	m.indexer.On("AddClass", mock.Anything).Return(nil)
	m.indexer.On("DeleteClass", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
	m.indexer.On("AddReplicaToShard", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	m.indexer.On("DeleteReplicaFromShard", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	errAdd := errors.New("reconcile async replication")
	m.indexer.On("ReconcileAsyncReplicationForShard", "AddFails", mock.Anything).Return(errAdd).Once()
	m.indexer.On("ReconcileAsyncReplicationForShard", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForCollection(mock.Anything).Return(false).Maybe()
	m.replicationFSM.EXPECT().HasActiveReplicationForShard(mock.Anything, mock.Anything).Return(false).Maybe()
	m.replicationFSM.EXPECT().DeleteReplicationsByCollection(mock.Anything).Return(nil).Maybe()

	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "tenant-a", HomeNodes: []string{"node-1"}}, 1))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "tenant-b", HomeNodes: []string{"node-1"}}, 2))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "home-gone", HomeNodes: []string{"node-1"}}, 3))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "tenant-c", HomeNodes: []string{"node-1", "node-3"}}, 4))
	require.NoError(t, m.cfg.NamespacesController.Create(
		cmd.Namespace{Name: "tenant-d", HomeNodes: []string{"node-1", "node-2"}}, 5))

	r := NewRaft(mocks.NewMockNodeSelector("node-1", "node-2", "node-3", "node-4"), m.store, nil)
	require.NoError(t, r.Open(ctx, m.indexer))
	defer r.Close(ctx)
	require.NoError(t, r.store.Notify(m.cfg.NodeID, fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)))
	require.True(t, tryNTimesWithWait(40, 200*time.Millisecond, r.store.IsLeader))

	type collection struct {
		className string
		factor    int64
		shards    map[string][]string
		namespace string
		homeNodes []string
		want      map[string][]string
	}
	tests := []struct {
		name        string
		className   string
		factor      int64
		shards      map[string][]string
		namespace   string   // the class's namespace, whose home nodes become homeNodes after the create
		homeNodes   []string // the leader refuses a create outside the home nodes, so they change after it
		removedNode string
		want        map[string][]string // not read when wantErr is set
		also        []collection        // more collections the same removal covers
		wantErr     string
	}{
		{
			// Several shards: a candidate picked without regard for the home
			// node would have to hit it for all of them to satisfy this.
			name:      "every shard of a namespaced class lands on its home node",
			className: "tenant-a:Pinned",
			factor:    1,
			shards: map[string][]string{
				"S1": {"node-1"}, "S2": {"node-1"}, "S3": {"node-1"},
				"S4": {"node-1"}, "S5": {"node-1"}, "S6": {"node-1"},
			},
			namespace:   "tenant-a",
			homeNodes:   []string{"node-4"},
			removedNode: "node-1",
			want: map[string][]string{
				"S1": {"node-4"}, "S2": {"node-4"}, "S3": {"node-4"},
				"S4": {"node-4"}, "S5": {"node-4"}, "S6": {"node-4"},
			},
		},
		{
			name:        "shard stays put when its own home node is the one leaving",
			className:   "tenant-b:Home",
			factor:      1,
			shards:      map[string][]string{"S1": {"node-1"}},
			removedNode: "node-1",
			want:        map[string][]string{"S1": {"node-1"}},
		},
		{
			name:        "shard stays put when its home node already left the cluster",
			className:   "home-gone:Orphan",
			factor:      1,
			shards:      map[string][]string{"S1": {"node-1"}},
			namespace:   "home-gone",
			homeNodes:   []string{"node-9"},
			removedNode: "node-1",
			want:        map[string][]string{"S1": {"node-1"}},
		},
		{
			// The removal visits collections in random order. Each list holds only
			// a node the other shard already has, so either order needs both lists.
			name:        "collections of two namespaces each use their own home nodes",
			className:   "tenant-c:Books",
			factor:      2,
			shards:      map[string][]string{"S1": {"node-1", "node-3"}},
			namespace:   "tenant-c",
			homeNodes:   []string{"node-2"},
			removedNode: "node-1",
			want:        map[string][]string{"S1": {"node-2", "node-3"}},
			also: []collection{{
				className: "tenant-d:Books",
				factor:    2,
				shards:    map[string][]string{"S1": {"node-1", "node-2"}},
				namespace: "tenant-d",
				homeNodes: []string{"node-3"},
				want:      map[string][]string{"S1": {"node-2", "node-3"}},
			}},
		},
		{
			name:        "an add that fails for another reason stops the removal",
			className:   "AddFails",
			factor:      1,
			shards:      map[string][]string{"S1": {"node-2"}},
			removedNode: "node-2",
			wantErr:     errAdd.Error(),
		},
		{
			name:        "unnamespaced class replaces from the whole cluster",
			className:   "Plain",
			factor:      3,
			shards:      map[string][]string{"S1": {"node-1", "node-2", "node-3"}},
			removedNode: "node-2",
			want:        map[string][]string{"S1": {"node-1", "node-3", "node-4"}},
		},
		{
			name:        "shard without the removed node is untouched",
			className:   "Bystander",
			factor:      1,
			shards:      map[string][]string{"S1": {"node-2"}},
			removedNode: "node-1",
			want:        map[string][]string{"S1": {"node-2"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			collections := append([]collection{{
				className: tt.className, factor: tt.factor, shards: tt.shards,
				namespace: tt.namespace, homeNodes: tt.homeNodes, want: tt.want,
			}}, tt.also...)
			for _, c := range collections {
				physical := make(map[string]sharding.Physical, len(c.shards))
				virtual := make([]sharding.Virtual, 0, len(c.shards))
				for shard, nodes := range c.shards {
					physical[shard] = sharding.Physical{Name: shard, BelongsToNodes: nodes}
					virtual = append(virtual, sharding.Virtual{Name: shard + "_v", AssignedToPhysical: shard})
				}
				_, err := r.AddClass(ctx,
					&models.Class{
						Class:             c.className,
						ReplicationConfig: &models.ReplicationConfig{Factor: c.factor},
					},
					&sharding.State{ReplicationFactor: c.factor, Physical: physical, Virtual: virtual},
				)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := r.DeleteClass(ctx, c.className)
					require.NoError(t, err)
				})
				if c.homeNodes != nil {
					require.NoError(t, m.cfg.NamespacesController.Update(cmd.Namespace{Name: c.namespace, HomeNodes: c.homeNodes}))
				}
			}

			err := r.rebalanceReplicasAfterNodeRemoval(ctx, tt.removedNode)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)

			for _, c := range collections {
				for shard, want := range c.want {
					got, err := r.SchemaReader().ShardReplicas(c.className, shard)
					require.NoError(t, err)
					require.ElementsMatch(t, want, got)
				}
			}
		})
	}
}

// leaderClient sends every command to the leader's Store.Execute. The follower
// never applies what the leader accepted.
type leaderClient struct {
	queryForwardingClient
	leader *Store
}

func (c leaderClient) Apply(_ context.Context, _ string, req *cmd.ApplyRequest) (*cmd.ApplyResponse, error) {
	version, err := c.leader.Execute(req)
	return &cmd.ApplyResponse{Version: version}, err
}

// TestNodeRemovalReadsHomeNodesFromLeader removes weaviate-2 through a follower
// that still lists weaviate-0, weaviate-1 and weaviate-2 as alpha's home nodes.
func TestNodeRemovalReadsHomeNodesFromLeader(t *testing.T) {
	const className = "alpha:Books"
	ctx := context.Background()
	nodes := mocks.NewMockNodeSelector("weaviate-0", "weaviate-1", "weaviate-2", "weaviate-3")
	errRead := errors.New("leader unreachable")

	tests := []struct {
		name      string
		factor    int64
		shards    map[string][]string
		homeNodes []string   // the leader's list when the removal starts
		swaps     [][]string // the leader's list after the first read, after the second, and so on
		readErr   error      // fails every query to the leader when set
		want      map[string][]string
		wantErr   error
		wantReads int
	}{
		{
			name:      "the replacement goes on the home node only the leader lists",
			factor:    2,
			shards:    map[string][]string{"s1": {"weaviate-1", "weaviate-2"}},
			homeNodes: []string{"weaviate-1", "weaviate-3"},
			want:      map[string][]string{"s1": {"weaviate-1", "weaviate-3"}},
			wantReads: 1,
		},
		{
			name:      "a failed read stops the removal",
			factor:    2,
			shards:    map[string][]string{"s1": {"weaviate-1", "weaviate-2"}},
			homeNodes: []string{"weaviate-1", "weaviate-3"},
			readErr:   errRead,
			want:      map[string][]string{"s1": {"weaviate-1", "weaviate-2"}},
			wantErr:   errRead,
			wantReads: 1,
		},
		{
			name:      "a shard above its factor needs no read",
			factor:    1,
			shards:    map[string][]string{"s1": {"weaviate-1", "weaviate-2"}},
			homeNodes: []string{"weaviate-1"},
			readErr:   errRead,
			want:      map[string][]string{"s1": {"weaviate-1"}},
		},
		{
			name:      "the shards of a collection share one read",
			factor:    1,
			shards:    map[string][]string{"s1": {"weaviate-2"}, "s2": {"weaviate-2"}},
			homeNodes: []string{"weaviate-3"},
			want:      map[string][]string{"s1": {"weaviate-3"}, "s2": {"weaviate-3"}},
			wantReads: 1,
		},
		{
			name:      "a second read keeps the replica added before the refusal",
			factor:    2,
			shards:    map[string][]string{"s1": {"weaviate-2"}, "s2": {"weaviate-2"}},
			homeNodes: []string{"weaviate-0", "weaviate-3"},
			swaps:     [][]string{{"weaviate-0", "weaviate-1"}},
			want:      map[string][]string{"s1": {"weaviate-0", "weaviate-1"}, "s2": {"weaviate-0", "weaviate-1"}},
			wantReads: 2,
		},
		{
			name:      "a list that changes after every read stops the removal",
			factor:    1,
			shards:    map[string][]string{"s1": {"weaviate-2"}},
			homeNodes: []string{"weaviate-0"},
			swaps:     [][]string{{"weaviate-1"}, {"weaviate-3"}, {"weaviate-0"}},
			want:      map[string][]string{"s1": {"weaviate-2"}},
			wantErr:   schema.ErrBadRequest,
			wantReads: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newStore := func(nodeID string, port int) MockStore {
				m := NewMockStore(t, nodeID, port)
				m.parser.On("ParseClass", mock.Anything).Return(nil)
				m.indexer.On("AddClass", mock.Anything).Return(nil)
				m.indexer.On("TriggerSchemaUpdateCallbacks").Return()
				m.indexer.On("AddReplicaToShard", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				m.indexer.On("DeleteReplicaFromShard", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				m.indexer.On("ReconcileAsyncReplicationForShard", mock.Anything, mock.Anything).Return(nil).Maybe()
				return m
			}
			newClass := func() (*models.Class, *sharding.State) {
				state := &sharding.State{ReplicationFactor: tt.factor, Physical: map[string]sharding.Physical{}}
				for shard, replicas := range tt.shards {
					state.Physical[shard] = sharding.Physical{Name: shard, BelongsToNodes: slices.Clone(replicas)}
					state.Virtual = append(state.Virtual, sharding.Virtual{Name: shard + "_v", AssignedToPhysical: shard})
				}
				return &models.Class{Class: className, ReplicationConfig: &models.ReplicationConfig{Factor: tt.factor}}, state
			}
			before := []string{"weaviate-0", "weaviate-1", "weaviate-2"}

			l := newStore("weaviate-1", utils.MustGetFreeTCPPort())
			l.indexer.On("Open", mock.Anything).Return(nil)
			l.indexer.On("Close", mock.Anything).Return(nil).Maybe()
			leader := NewRaft(nodes, l.store, nil)
			require.NoError(t, leader.Open(ctx, l.indexer))
			defer leader.Close(ctx)
			require.NoError(t, l.store.Notify(l.cfg.NodeID, fmt.Sprintf("%s:%d", l.cfg.Host, l.cfg.RaftPort)))
			require.True(t, tryNTimesWithWait(40, 200*time.Millisecond, l.store.IsLeader))
			require.NoError(t, l.cfg.NamespacesController.Create(cmd.Namespace{Name: "alpha", HomeNodes: before}, 1))
			class, state := newClass()
			_, err := leader.AddClass(ctx, class, state)
			require.NoError(t, err)
			setHomeNodes := func(homeNodes []string) {
				require.NoError(t, l.cfg.NamespacesController.Update(cmd.Namespace{Name: "alpha", HomeNodes: homeNodes}))
			}
			setHomeNodes(tt.homeNodes)

			f := newStore("weaviate-3", 0)
			require.NoError(t, f.cfg.NamespacesController.Create(cmd.Namespace{Name: "alpha", HomeNodes: before}, 1))
			class, state = newClass()
			resp := f.store.Apply(&raft.Log{Index: 2, Type: raft.LogCommand, Data: cmdAsBytes(className,
				cmd.ApplyRequest_TYPE_ADD_CLASS, cmd.AddClassRequest{Class: class, State: state}, nil)}).(Response)
			require.NoError(t, resp.Error)
			heartbeatFromLeader(t, f.store)

			reads := 0
			query := func(req *cmd.QueryRequest) (*cmd.QueryResponse, error) {
				reads++
				if tt.readErr != nil {
					return nil, tt.readErr
				}
				resp, err := toLeader(l.store)(req)
				if reads <= len(tt.swaps) {
					setHomeNodes(tt.swaps[reads-1])
				}
				return resp, err
			}
			follower := NewRaft(nodes, f.store, leaderClient{
				queryForwardingClient: queryForwardingClient{query: query}, leader: l.store,
			})

			require.ErrorIs(t, follower.rebalanceReplicasAfterNodeRemoval(ctx, "weaviate-2"), tt.wantErr)
			require.Equal(t, tt.wantReads, reads)
			for shard, want := range tt.want {
				got, err := leader.SchemaReader().ShardReplicas(className, shard)
				require.NoError(t, err)
				require.ElementsMatch(t, want, got)
			}
		})
	}
}
