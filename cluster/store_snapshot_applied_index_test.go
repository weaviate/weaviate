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
	"context"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	clustermocks "github.com/weaviate/weaviate/cluster/mocks"
)

// TestInstalledSnapshotAdvancesLastAppliedIndex pins that a follower which installs a snapshot counts it as applied.
func TestInstalledSnapshotAdvancesLastAppliedIndex(t *testing.T) {
	source := NewMockStore(t, "source", 0)
	snap, err := source.store.Snapshot()
	require.NoError(t, err)
	sink := &clustermocks.SnapshotSink{Buffer: bytes.NewBuffer(nil)}
	require.NoError(t, snap.Persist(sink))

	tests := []struct {
		name         string
		metadataOnly bool
	}{
		{name: "data node"},
		{name: "metadata-only voter", metadataOnly: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewMockStore(t, "node-1", 0, func(c *Config) { c.MetadataOnlyVoters = tt.metadataOnly })
			m.store.init()
			m.parser.On("ParseClass", mock.Anything).Return(nil).Maybe()
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
			m.store.lastAppliedIndex.Store(7)

			snapshots, err := raft.NewFileSnapshotStore(t.TempDir(), 1, nil)
			require.NoError(t, err)
			m.store.snapshotStore = snapshots

			cfg := raft.DefaultConfig()
			cfg.LocalID = "node-1"
			cfg.Logger = hclog.NewNullLogger()
			inmem := raft.NewInmemStore()
			_, followerTransport := raft.NewInmemTransport("")
			r, err := raft.NewRaft(cfg, m.store, inmem, inmem, snapshots, followerTransport)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Shutdown().Error()) })
			m.store.raft.Store(r)

			leaderAddr, leaderTransport := raft.NewInmemTransport("127.0.0.1:1")
			leaderTransport.Connect(followerTransport.LocalAddr(), followerTransport)
			const snapIndex = 100
			data := sink.Buffer.Bytes()
			resp := &raft.InstallSnapshotResponse{}
			require.NoError(t, leaderTransport.InstallSnapshot("node-1", followerTransport.LocalAddr(),
				&raft.InstallSnapshotRequest{
					RPCHeader:       raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("leader"), Addr: []byte(leaderAddr)},
					SnapshotVersion: raft.SnapshotVersionMax,
					Term:            1,
					LastLogIndex:    snapIndex,
					LastLogTerm:     1,
					Configuration: raft.EncodeConfiguration(raft.Configuration{Servers: []raft.Server{
						{Suffrage: raft.Voter, ID: "leader", Address: leaderAddr},
						{Suffrage: raft.Voter, ID: "node-1", Address: followerTransport.LocalAddr()},
					}}),
					ConfigurationIndex: 1,
					Size:               int64(len(data)),
				}, resp, bytes.NewReader(data)))
			require.True(t, resp.Success)
			require.Equal(t, uint64(snapIndex), r.AppliedIndex())

			require.Equal(t, uint64(snapIndex), m.store.lastAppliedIndex.Load())
			waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			require.NoError(t, m.store.WaitForAppliedIndex(waitCtx, 10*time.Millisecond, snapIndex))
		})
	}
}
