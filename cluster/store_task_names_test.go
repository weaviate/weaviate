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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
)

func TestAdmitPropose_TaskNames(t *testing.T) {
	const (
		other = "other"
		noop  = distributedtask.ShardNoopProviderNamespace
		drop  = db.DropVectorIndexNamespace
	)
	noopPayload := func(collection, shard string) any {
		return distributedtask.ShardNoopProviderPayload{Collection: collection, UnitToShard: map[string]string{"u1": shard}}
	}
	dropPayload := func(shard string) any {
		return db.DropVectorIndexTaskPayload{
			Collection: "Movies", Targets: []string{"title"}, OpID: "op1", UnitToShard: map[string]string{"u1": shard},
		}
	}
	units := func(specs ...*api.UnitSpec) []*api.UnitSpec { return specs }

	for _, tc := range []struct {
		name      string
		namespace string // defaults to other
		id        string // defaults to "t1", and "empty" stands for ""
		unitIDs   []string
		specs     []*api.UnitSpec
		payload   any
		wantErr   string
	}{
		{
			name: "a reindex task's own names", namespace: db.ReindexNamespace, id: "ns1:Movies:enable-rangeable:price:ab3f",
			specs: units(&api.UnitSpec{Id: "tenant-1__node.1", GroupId: "tenant-1"}),
		},
		{name: "an unknown namespace's payload", payload: noopPayload("../x", "../x")},
		{name: "a shard-noop task without a collection", namespace: noop, payload: distributedtask.ShardNoopProviderPayload{}},
		{name: "a shard-noop task on a collection", namespace: noop, payload: noopPayload("ns1:Movies", "Ab12cd")},
		{name: "a drop-vector task", namespace: drop, payload: dropPayload("tenant-1")},

		{name: "task ID", id: "../../raft", wantErr: `task ID "../../raft"`},
		{name: "empty task ID", id: "empty", wantErr: `task ID ""`},
		{name: "unit ID", unitIDs: []string{"u1", "../x"}, wantErr: `unit ID "../x"`},
		{name: "unit ID of a unit spec", specs: units(&api.UnitSpec{Id: "u1"}, &api.UnitSpec{Id: `a\b`}), wantErr: `unit ID "a\\b"`},
		{name: "null unit spec", specs: units(nil), wantErr: `unit ID ""`},
		{name: "group ID", specs: units(&api.UnitSpec{Id: "u1", GroupId: "../x"}), wantErr: `group ID "../x"`},
		{name: "unit shard", specs: units(&api.UnitSpec{Id: "u1", Shard: ".."}), wantErr: `shard name ".."`},
		{name: "shard-noop collection", namespace: noop, payload: noopPayload("foo/../raft", "s1"), wantErr: `collection name "foo/../raft"`},
		{name: "shard-noop shard", namespace: noop, payload: noopPayload("foo", "../raft"), wantErr: `shard name "../raft"`},
		{name: "shard-noop empty shard", namespace: noop, payload: noopPayload("foo", ""), wantErr: `shard name ""`},
		{name: "shard-noop payload that does not parse", namespace: noop, payload: "x", wantErr: "unmarshal shard-noop payload"},
		{name: "drop-vector shard", namespace: drop, payload: dropPayload("../other/tenant1"), wantErr: `shard name "../other/tenant1"`},
		{name: "drop-vector payload that does not parse", namespace: drop, payload: "x", wantErr: "unmarshal drop-vector-index payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := NewMockStore(t, "node1", 0, func(c *Config) {
				c.DistributedTaskConflictDetectors = map[string]distributedtask.ConflictDetector{
					db.ReindexNamespace: db.ReindexDetector{},
					drop:                db.NewDropVectorIndexDetector(c.Logger),
				}
			})
			task := &api.AddDistributedTaskRequest{Namespace: other, Id: "t1", UnitIds: tc.unitIDs, UnitSpecs: tc.specs}
			if tc.namespace != "" {
				task.Namespace = tc.namespace
			}
			switch tc.id {
			case "":
			case "empty":
				task.Id = ""
			default:
				task.Id = tc.id
			}
			if len(tc.unitIDs) == 0 && len(tc.specs) == 0 {
				task.UnitIds = []string{"u1"}
			}
			if tc.payload != nil {
				var err error
				task.Payload, err = json.Marshal(tc.payload)
				require.NoError(t, err)
			}

			err := admitProposeBytes(t, &ms, cmdAsBytes("", api.ApplyRequest_TYPE_DISTRIBUTED_TASK_ADD, task, nil))
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, schema.ErrBadRequest)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
