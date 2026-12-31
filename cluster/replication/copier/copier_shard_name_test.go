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

package copier_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-openapi/strfmt"
	logrusTest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/grpc/generated/protocol"
	"github.com/weaviate/weaviate/cluster/replication/copier"
	"github.com/weaviate/weaviate/cluster/replication/copier/types"
	"github.com/weaviate/weaviate/usecases/fakes"
)

// The source lists no files, so a copy that goes ahead empties its target directory.
func TestCopyReplicaFiles_InvalidNames(t *testing.T) {
	for _, tc := range []struct {
		name       string
		collection string
		shard      string
	}{
		{name: "shard is the collection", collection: "collection", shard: "."},
		{name: "collection outside the data root", collection: "../victim", shard: "shard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			data := filepath.Join(parent, "data")
			files := []string{
				filepath.Join(parent, "victim", "shard", "f"),
				filepath.Join(data, "collection", "other", "f"),
			}
			for _, f := range files {
				require.NoError(t, os.MkdirAll(filepath.Dir(f), 0o755))
				require.NoError(t, os.WriteFile(f, []byte("x"), 0o644))
			}

			client := copier.NewMockFileReplicationServiceClient(t)
			client.EXPECT().CreateReplicaSnapshot(mock.Anything, mock.Anything).
				Return(&protocol.CreateReplicaSnapshotResponse{}, nil).Maybe()
			client.EXPECT().ReleaseReplicaSnapshot(mock.Anything, mock.Anything).
				Return(&protocol.ReleaseReplicaSnapshotResponse{}, nil).Maybe()
			logger, _ := logrusTest.NewNullLogger()
			c := copier.New(
				func(context.Context, string) (copier.FileReplicationServiceClient, error) { return client, nil },
				types.NewMockRemoteIndex(t), fakes.NewFakeClusterState("node1"), 2, data, nil, "node1", logger)

			err := c.CopyReplicaFilesToLocalShard(context.Background(), strfmt.UUID("11111111-1111-1111-1111-111111111111"),
				"node1", tc.collection, tc.shard, "", 0)

			require.ErrorContains(t, err, "not a single path element")
			for _, f := range files {
				require.FileExists(t, f)
			}
		})
	}
}

func TestPromoteRecoveryFolder_InvalidNames(t *testing.T) {
	for _, tc := range []struct{ name, collection, shard string }{
		{name: "shard of another collection", collection: "collection", shard: "../other/s1"},
		{name: "collection outside the data root", collection: "../victim", shard: "s1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			recovering := filepath.Join(data, tc.collection, tc.shard) + ".recovering"
			require.NoError(t, os.MkdirAll(filepath.Join(data, "collection"), 0o755))
			require.NoError(t, os.MkdirAll(recovering, 0o755))
			logger, _ := logrusTest.NewNullLogger()
			c := copier.New(nil, types.NewMockRemoteIndex(t), fakes.NewFakeClusterState("node1"), 2, data, nil, "node1", logger)

			require.ErrorContains(t, c.PromoteRecoveryFolder(tc.collection, tc.shard), "not a single path element")
			require.DirExists(t, recovering)
		})
	}
}
