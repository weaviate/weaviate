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

package schema

import (
	"context"

	"github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
)

// Indexer interface updates both the collection and its indices in the filesystem.
// This is distinct from updating metadata, which is handled through a different interface.
type Indexer interface {
	AddClass(api.AddClassRequest) error
	UpdateClass(api.UpdateClassRequest) error
	DeleteClass(className string, hasFrozen bool) error
	AddProperty(class string, req api.AddPropertyRequest) error
	UpdateProperty(class string, req api.UpdatePropertyRequest) error
	AddTenants(class string, req *api.AddTenantsRequest) error
	// UpdateTenants receives, per tenant entering FREEZING, the status it held
	// beforehand — an aborted freeze reports that status back to the schema. The
	// map is complete on entry: the schema update that fills it runs first.
	UpdateTenants(class string, req *api.UpdateTenantsRequest, preFreezeStatuses map[string]string) error
	DeleteTenants(class string, tenants []*models.Tenant) error
	UpdateTenantsProcess(class string, req *api.TenantProcessRequest) error
	UpdateShardStatus(*api.UpdateShardStatusRequest) error
	// AddReplicaToShard materializes a replica the schema just assigned to this
	// node, with no replica movement under way. Success does not guarantee a
	// local shard: a namespace being deleted opens none.
	AddReplicaToShard(class, shard, targetNode string) error
	// AddReplicaToShardForMovement materializes a movement's target shard, which
	// a suspended namespace still admits.
	AddReplicaToShardForMovement(class, shard, targetNode string) error
	DeleteReplicaFromShard(class, shard, targetNode string) error
	ReconcileAsyncReplicationForShard(class, shard string) error
	LoadShard(class, shard string)     // is a no-op
	ShutdownShard(class, shard string) // is a no-op
	GetShardsStorageStatus(ctx context.Context, class, tenant string) (models.ShardStatusList, error)

	TriggerSchemaUpdateCallbacks()

	// ReloadLocalDB reloads the local database using the latest schema.
	ReloadLocalDB(ctx context.Context, all []api.UpdateClassRequest) error

	// DropOrphanedClass removes the data of a class the schema already
	// dropped. Only call it for a class the schema really held.
	DropOrphanedClass(ctx context.Context, className string, hasFrozen bool) error

	// DropOrphanedTenants removes the local data of tenants the schema already
	// dropped. It returns an error when nothing was dropped, so the caller retries.
	DropOrphanedTenants(ctx context.Context, className string, tenants []string) error

	// WarnUnownedIndexDirs logs the shard-holding directories under the data
	// root that none of classes owns. It never changes anything on disk.
	WarnUnownedIndexDirs(ctx context.Context, classes []string)

	// RestoreClassDir restores classes on the filesystem directly from the temporary class backup stored on disk.
	RestoreClassDir(class string) error
	Open(context.Context) error
	Close(context.Context) error
}

// Parser parses concrete class fields after deserialization
type Parser interface {
	// ParseClassUpdate parses a class after unmarshaling by setting concrete types for the fields
	ParseClass(class *models.Class) error

	// ParseClass parses new updates by providing the current class data.
	ParseClassUpdate(class, update *models.Class) (*models.Class, error)
}
