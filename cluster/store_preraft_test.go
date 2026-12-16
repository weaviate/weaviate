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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/usecases/cluster/mocks"
	"github.com/weaviate/weaviate/usecases/fakes"
)

func TestOpenWithoutRaftStateChecksPreRaftSchema(t *testing.T) {
	errUnreadable := errors.New("schema.db unreadable")
	tests := []struct {
		name    string
		check   func(hasRaftState bool) (bool, error)
		wantErr error
	}{
		{name: "no check configured"},
		{name: "schema.db without classes", check: func(bool) (bool, error) { return false, nil }},
		{name: "schema.db with classes", check: func(bool) (bool, error) { return true, nil }, wantErr: ErrPreRaftSchema},
		{name: "schema.db unreadable", check: func(bool) (bool, error) { return false, errUnreadable }, wantErr: errUnreadable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			var calls []bool
			m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) {
				if tt.check != nil {
					c.RetirePreRaftSchema = func(hasRaftState bool) (bool, error) {
						calls = append(calls, hasRaftState)
						return tt.check(hasRaftState)
					}
				}
			})
			m.indexer.On("Open", mock.Anything).Return(nil).Maybe()
			m.indexer.On("Close", mock.Anything).Return(nil).Maybe()
			m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
			srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)

			err := srv.Open(ctx, m.indexer)
			if tt.check != nil {
				require.Equal(t, []bool{false}, calls, "a node without RAFT state must be checked once")
			}
			if tt.wantErr == nil {
				require.NoError(t, err)
				require.NoError(t, srv.Close(ctx))
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
			require.Nil(t, m.store.raft.Load(), "raft must not start")
			require.NoError(t, m.store.raftTransport.Close())
			require.NoError(t, m.store.logStore.Close())
		})
	}
}

// A node migrated from v1.24 keeps its old classes in schema.db forever: with
// RAFT state it must start, and the classes must not come back.
func TestRestartWithRaftStateIgnoresPreRaftSchema(t *testing.T) {
	ctx := context.Background()
	var calls []bool
	m := NewMockStore(t, "Node-1", utils.MustGetFreeTCPPort(), func(c *Config) {
		c.RetirePreRaftSchema = func(hasRaftState bool) (bool, error) {
			calls = append(calls, hasRaftState)
			return false, nil
		}
	})
	addr := fmt.Sprintf("%s:%d", m.cfg.Host, m.cfg.RaftPort)
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()

	srv := NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, addr))
	require.True(t, tryNTimesWithWait(25, 200*time.Millisecond, srv.store.IsLeader))
	require.True(t, tryNTimesWithWait(75, 200*time.Millisecond, func() bool { return srv.store.ClusterID() != "" }),
		"no RAFT entry committed")
	require.NoError(t, srv.Close(ctx))

	s := NewFSM(m.cfg, prometheus.NewPedanticRegistry())
	s.schemaManager.SetReplicationFSM(m.replicationFSM)
	m.store = &s
	m.indexer = fakes.NewMockSchemaExecutor()
	m.indexer.On("Open", mock.Anything).Return(nil)
	m.indexer.On("Close", mock.Anything).Return(nil)
	m.indexer.On("TriggerSchemaUpdateCallbacks").Return().Maybe()
	m.indexer.On("ReloadLocalDB", mock.Anything, mock.Anything).Return(nil).Maybe()
	m.parser.On("ParseClass", mock.Anything).Return(nil).Maybe()

	srv = NewRaft(mocks.NewMockNodeSelector(), m.store, nil)
	require.NoError(t, srv.Open(ctx, m.indexer))
	defer srv.Close(ctx)
	require.Equal(t, []bool{false, true}, calls, "the restart must report RAFT state")
	require.NoError(t, srv.store.Notify(m.cfg.NodeID, addr))
	require.True(t, tryNTimesWithWait(25, 200*time.Millisecond, srv.store.IsLeader))

	resurrected := tryNTimesWithWait(15, 200*time.Millisecond, func() bool { return srv.SchemaReader().Len() > 0 })
	require.False(t, resurrected, "a class absent from RAFT came back from schema.db on restart")
}
