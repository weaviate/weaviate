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

package replication

import (
	"context"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/acceptance/replication/common"
	"github.com/weaviate/weaviate/test/helper"
	"github.com/weaviate/weaviate/test/helper/sample-schema/articles"
)

// conflictOutcome says where an object exists after an ALL read found it on some
// replicas and deleted on others.
type conflictOutcome struct {
	atAll        bool // what the ALL read itself answers
	onNodes1And2 bool
	onNode3      bool
}

// TestReadRepair stops node 3 once, and changes a separate object for every way
// a replica can fall behind. Each deletion strategy has its own collection.
func (suite *ReplicationTestSuite) TestReadRepair() {
	t := suite.T()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	compose := suite.compose

	const (
		original = "original paragraph"
		created  = "a new paragraph"
		replaced = "this paragraph was replaced"
	)
	var (
		probeID            = paragraphIDs[0] // never changes, so probing it repairs nothing
		createdQuorumID    = paragraphIDs[1]
		createdAllID       = paragraphIDs[2]
		updatedID          = paragraphIDs[3]
		deletedID          = paragraphIDs[4]
		deletedRecreatedID = paragraphIDs[5]
		deletedReplacedID  = paragraphIDs[6]
	)

	tests := []struct {
		strategy string
		// node 3 still holds the object, nodes 1 and 2 hold a newer deletion
		deleted conflictOutcome
		// node 3 holds a deletion, nodes 1 and 2 hold a newer object
		deletedRecreated conflictOutcome
	}{
		{
			strategy:         models.ReplicationConfigDeletionStrategyNoAutomatedResolution,
			deleted:          conflictOutcome{atAll: false, onNodes1And2: false, onNode3: true},
			deletedRecreated: conflictOutcome{atAll: false, onNodes1And2: true, onNode3: false},
		},
		{
			strategy:         models.ReplicationConfigDeletionStrategyDeleteOnConflict,
			deleted:          conflictOutcome{atAll: false, onNodes1And2: false, onNode3: false},
			deletedRecreated: conflictOutcome{atAll: false, onNodes1And2: false, onNode3: false},
		},
		{
			strategy:         models.ReplicationConfigDeletionStrategyTimeBasedResolution,
			deleted:          conflictOutcome{atAll: false, onNodes1And2: false, onNode3: false},
			deletedRecreated: conflictOutcome{atAll: true, onNodes1And2: true, onNode3: true},
		},
	}

	className := func(strategy string) string { return "Paragraph" + strategy }
	paragraph := func(class string, id strfmt.UUID, contents string) *models.Object {
		obj := articles.NewParagraph().WithID(id).WithContents(contents).Object()
		obj.Class = class
		return obj
	}

	t.Cleanup(func() {
		helper.SetupClient(compose.ContainerURI(1))
		for _, tt := range tests {
			helper.DeleteClassWithoutAssert(t, className(tt.strategy), "")
		}
	})

	t.Run("InsertOnAllNodes", func(t *testing.T) {
		helper.SetupClient(compose.ContainerURI(1))
		for _, tt := range tests {
			paragraphClass := articles.ParagraphsClass()
			paragraphClass.Class = className(tt.strategy)
			paragraphClass.Vectorizer = "text2vec-model2vec"
			paragraphClass.ReplicationConfig = &models.ReplicationConfig{
				Factor:           3,
				DeletionStrategy: tt.strategy,
			}
			helper.CreateClass(t, paragraphClass)

			var batch []*models.Object
			for _, id := range []strfmt.UUID{probeID, updatedID, deletedID, deletedRecreatedID, deletedReplacedID} {
				batch = append(batch, paragraph(paragraphClass.Class, id, original))
			}
			common.CreateObjectsCL(t, compose.ContainerURI(1), batch, types.ConsistencyLevelAll)
			helper.DeleteObjectCL(t, paragraphClass.Class, deletedRecreatedID, types.ConsistencyLevelAll)
		}
	})

	t.Run("StopNode-3", func(t *testing.T) {
		common.StopNodeAt(ctx, t, compose, 3)
	})

	t.Run("ChangeObjectsOnNodes-1-2", func(t *testing.T) {
		node1, node2, one := compose.ContainerURI(1), compose.ContainerURI(2), types.ConsistencyLevelOne
		for _, tt := range tests {
			class := className(tt.strategy)
			require.NoError(t, common.CreateObjectCL(t, node1, paragraph(class, createdQuorumID, created), one))
			require.NoError(t, common.CreateObjectCL(t, node1, paragraph(class, createdAllID, created), one))
			require.NoError(t, common.UpdateObjectCL(t, node2, paragraph(class, updatedID, replaced), one))
			require.NoError(t, common.CreateObjectCL(t, node2, paragraph(class, deletedRecreatedID, created), one))
			helper.SetupClient(node1)
			helper.DeleteObjectCL(t, class, deletedID, one)
			helper.DeleteObjectCL(t, class, deletedReplacedID, one)
		}
	})

	t.Run("RestartNode-3", func(t *testing.T) {
		common.StartNodeAt(ctx, t, compose, 3)
		for _, tt := range tests {
			common.WaitForNodeReadyForClass(t, compose.ContainerURI(3), className(tt.strategy), probeID)
		}
	})

	for _, tt := range tests {
		t.Run(tt.strategy, func(t *testing.T) {
			class := className(tt.strategy)
			node1, node2, node3 := compose.ContainerURI(1), compose.ContainerURI(2), compose.ContainerURI(3)

			// A shard still loading on node 3 answers from another replica or not
			// at all, so every check polls and triggers the repair again.
			eventually := func(t *testing.T, check func(ct *assert.CollectT)) {
				t.Helper()
				require.EventuallyWithT(t, check, 30*time.Second, 500*time.Millisecond)
			}
			requireExists := func(ct *assert.CollectT, uri string, id strfmt.UUID, cl types.ConsistencyLevel, want bool) {
				exists, err := common.ObjectExistsCL(t, uri, class, id, cl)
				require.NoError(ct, err)
				require.Equal(ct, want, exists, "object %s at %s on %s", id, cl, uri)
			}
			requireContents := func(ct *assert.CollectT, uri string, id strfmt.UUID, cl types.ConsistencyLevel, want string) {
				obj, err := common.GetObjectCL(t, uri, class, id, cl)
				require.NoError(ct, err)
				require.Equal(ct, id, obj.ID)
				require.Equal(ct, class, obj.Class)
				require.Equal(ct, map[string]any{"contents": want}, obj.Properties)
			}

			t.Run("Node-3IsBehind", func(t *testing.T) {
				eventually(t, func(ct *assert.CollectT) {
					requireExists(ct, node3, createdQuorumID, types.ConsistencyLevelOne, false)
					requireExists(ct, node3, createdAllID, types.ConsistencyLevelOne, false)
					requireContents(ct, node3, updatedID, types.ConsistencyLevelOne, original)
					requireExists(ct, node3, deletedID, types.ConsistencyLevelOne, true)
					requireExists(ct, node3, deletedRecreatedID, types.ConsistencyLevelOne, false)
					requireExists(ct, node3, deletedReplacedID, types.ConsistencyLevelOne, true)
				})
			})

			// At ONE, node 3 replaces the object it still holds, although nodes 1 and 2
			// hold a newer deletion.
			t.Run("DeletedObjectReplacedThroughNode-3", func(t *testing.T) {
				require.NoError(t, common.UpdateObjectCL(t, node3, paragraph(class, deletedReplacedID, replaced), types.ConsistencyLevelOne))
				eventually(t, func(ct *assert.CollectT) {
					for _, uri := range []string{node1, node2, node3} {
						requireContents(ct, uri, deletedReplacedID, types.ConsistencyLevelOne, replaced)
					}
				})
			})

			t.Run("CreatedObjectReadAtQuorumFromNode-3", func(t *testing.T) {
				eventually(t, func(ct *assert.CollectT) {
					requireContents(ct, node3, createdQuorumID, types.ConsistencyLevelQuorum, created)
					requireContents(ct, node3, createdQuorumID, types.ConsistencyLevelOne, created)
				})
			})

			t.Run("CreatedObjectReadAtAllFromNode-1", func(t *testing.T) {
				eventually(t, func(ct *assert.CollectT) {
					requireContents(ct, node1, createdAllID, types.ConsistencyLevelAll, created)
					requireContents(ct, node3, createdAllID, types.ConsistencyLevelOne, created)
				})
			})

			t.Run("UpdatedObject", func(t *testing.T) {
				eventually(t, func(ct *assert.CollectT) {
					requireExists(ct, node2, updatedID, types.ConsistencyLevelAll, true)
					requireContents(ct, node3, updatedID, types.ConsistencyLevelOne, replaced)
				})
			})

			for _, conflict := range []struct {
				name   string
				id     strfmt.UUID
				reader string
				want   conflictOutcome
			}{
				{name: "DeletedObject", id: deletedID, reader: node3, want: tt.deleted},
				{name: "DeletedAndRecreatedObject", id: deletedRecreatedID, reader: node2, want: tt.deletedRecreated},
			} {
				t.Run(conflict.name, func(t *testing.T) {
					eventually(t, func(ct *assert.CollectT) {
						requireExists(ct, conflict.reader, conflict.id, types.ConsistencyLevelAll, conflict.want.atAll)
						requireExists(ct, node1, conflict.id, types.ConsistencyLevelOne, conflict.want.onNodes1And2)
						requireExists(ct, node2, conflict.id, types.ConsistencyLevelOne, conflict.want.onNodes1And2)
						requireExists(ct, node3, conflict.id, types.ConsistencyLevelOne, conflict.want.onNode3)
					})
				})
			}
		})
	}
}
