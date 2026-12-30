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

package distributedtask

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// Each name resolves inside the data root, where os.Root alone allows the write.
func TestShardNoopProvider_MarkersNeverReplaceOtherFiles(t *testing.T) {
	collection := func(collection, unitID, shard string) ShardNoopProviderPayload {
		return ShardNoopProviderPayload{Collection: collection, UnitToShard: map[string]string{unitID: shard}}
	}
	for _, tc := range []struct {
		name    string
		taskID  string
		groupID string
		unitID  string
		payload ShardNoopProviderPayload
	}{
		{name: "unit ID", taskID: "t1", unitID: "../../../raft/raft.db"},
		{name: "task ID", taskID: "../../raft", unitID: "raft.db"},
		{name: "group ID", taskID: "t1", groupID: "../../../raft", unitID: "raft.db"},
		{name: "task ID of a collection task", taskID: "x/../../../raft/raft.db/../y", unitID: "/../raft.db", payload: collection("foo", "/../raft.db", "s1")},
		{name: "collection", taskID: "t1", unitID: "u1", payload: collection("foo/../raft", "u1", "s1")},
		{name: "shard name", taskID: "t1", unitID: "u1", payload: collection("foo", "u1", "../raft")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataRoot := t.TempDir()
			raftDir := filepath.Join(dataRoot, "raft")
			require.NoError(t, os.Mkdir(raftDir, 0o755))
			raftDB := filepath.Join(raftDir, "raft.db")
			require.NoError(t, os.WriteFile(raftDB, []byte("precious"), 0o600))

			logger, _ := logrustest.NewNullLogger()
			p, err := NewShardNoopProvider("node1", logger, nil, dataRoot)
			require.NoError(t, err)
			p.SetCompletionRecorder(newMockRecorder())
			payload, err := json.Marshal(tc.payload)
			require.NoError(t, err)
			task := &Task{
				TaskDescriptor: TaskDescriptor{ID: tc.taskID, Version: 1},
				Namespace:      ShardNoopProviderNamespace,
				Status:         TaskStatusFinished,
				Payload:        payload,
			}

			require.NoError(t, p.OnGroupCompleted(task, tc.groupID, []string{tc.unitID}))
			require.NoError(t, p.OnTaskCompleted(task))
			p.processOneUnit(context.Background(), task, &shardNoopTaskHandle{stopCh: make(chan struct{})},
				tc.unitID, tc.payload, time.Millisecond)

			got, err := os.ReadFile(raftDB)
			require.NoError(t, err)
			require.Equal(t, "precious", string(got))
			entries, err := os.ReadDir(raftDir)
			require.NoError(t, err)
			require.Len(t, entries, 1, "marker written next to raft.db")
		})
	}
}
