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

package db

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

func testDB(t *testing.T, root string, classes []*models.Class, states map[string]*sharding.State) *DB {
	logger, _ := test.NewNullLogger()
	mockSchemaReader := local.NewMockSchemaReader(t)
	mockSchemaReader.EXPECT().Shards(mock.Anything).RunAndReturn(func(className string) ([]string, error) {
		return states[className].AllPhysicalShards(), nil
	}).Maybe()
	mockSchemaReader.EXPECT().Read(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(className string, retryIfClassNotFound bool, readFunc func(*models.Class, *sharding.State) error) error {
		for _, class := range classes {
			if className == class.Class {
				return readFunc(class, states[className])
			}
		}
		return nil
	}).Maybe()
	fake := &fakeMigrationSchemaGetter{
		sch:    schema.Schema{Objects: &models.Schema{Classes: classes}},
		states: states,
	}
	return &DB{
		localNodeName: "node1",
		config:        Config{RootPath: root},
		logger:        logger,
		leaderSchema:  fake,
		schemaReader:  &testSchemaReads{SchemaReader: mockSchemaReader, schema: fake},
	}
}

type fakeMigrationSchemaGetter struct {
	local.SchemaReader
	leaderSchemaReader
	schemaUC.TenantActivator
	sch    schema.Schema
	states map[string]*sharding.State
}

func (sg *fakeMigrationSchemaGetter) ShardOwnerFromLeader(class, shard string) (string, uint64, error) {
	owner, err := sg.ShardOwner(class, shard)
	return owner, 0, err
}

func (sg *fakeMigrationSchemaGetter) TenantsShardsStatusWithActivation(ctx context.Context, class string, tenants ...string) (map[string]string, uint64, error) {
	res, err := sg.TenantsShardsStatus(ctx, class, tenants...)
	return res, 0, err
}

func (sg *fakeMigrationSchemaGetter) TenantsShardsFromLeader(class string, tenants ...string) (map[string]string, uint64, error) {
	return sg.TenantsShardsStatusWithActivation(context.Background(), class, tenants...)
}

func (sg *fakeMigrationSchemaGetter) ReadOnlySchema() models.Schema {
	if sg.sch.Objects == nil {
		return models.Schema{}
	}
	return *sg.sch.Objects
}

func (sg *fakeMigrationSchemaGetter) ReadOnlyClass(class string) *models.Class {
	return sg.sch.GetClass(class)
}

func (sg *fakeMigrationSchemaGetter) ResolveAlias(string) string {
	return ""
}

func (sg *fakeMigrationSchemaGetter) GetAliasesForClass(string) []*models.Alias {
	return nil
}

func (sg *fakeMigrationSchemaGetter) Nodes() []string {
	return nil
}

func (sg *fakeMigrationSchemaGetter) NodeName() string {
	return ""
}

func (sg *fakeMigrationSchemaGetter) ClusterHealthScore() int {
	return 0
}

func (sg *fakeMigrationSchemaGetter) ResolveParentNodes(string, string) (map[string]string, error) {
	return nil, nil
}

func (sg *fakeMigrationSchemaGetter) Statistics() map[string]any {
	return nil
}

func (sg *fakeMigrationSchemaGetter) ShardOwner(class, shard string) (string, error) {
	return "", nil
}

func (sg *fakeMigrationSchemaGetter) TenantsShardsStatus(_ context.Context, class string, tenants ...string) (map[string]string, error) {
	return nil, nil
}

func (f *fakeMigrationSchemaGetter) OptimisticTenantStatus(_ context.Context, class string, tenant string, _ bool) (map[string]string, error) {
	return nil, nil
}

func (sg *fakeMigrationSchemaGetter) ShardFromUUID(class string, uuid []byte) string {
	return ""
}

func (sg *fakeMigrationSchemaGetter) ShardReplicas(class, shard string) ([]string, error) {
	return nil, nil
}
