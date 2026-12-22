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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

var tornClaimFixtures = []struct {
	name string
	new  func(t *testing.T) recreatableShard
}{
	{name: "lazy", new: func(t *testing.T) recreatableShard {
		f := newUnloadFixture(t)
		f.put(t)
		return recreatableShard{migrator: f.migrator, index: f.index, class: f.schemaClass, name: f.name, shard: f.lazy.currentShard()}
	}},
	{name: "eager", new: func(t *testing.T) recreatableShard {
		f := newRecreatableShard(t)
		require.NoError(t, f.shard.PutObject(testCtx(), testObject(f.class.Class)))
		return f
	}},
}

var tornClaimTears = []struct {
	name    string
	tear    func(t *testing.T, d recreatableShard)
	dropErr string
}{
	{name: "torn before the drop", tear: func(t *testing.T, d recreatableShard) {
		bucket := tornClaimIDBucket(d, d.name)
		require.NoError(t, os.Chmod(bucket, 0o555))
		err := d.migrator.UpdateTenants(testCtx(), d.class, []*schemaUC.UpdateTenantPayload{{Name: d.name, Status: models.TenantActivityStatusCOLD}}, false)
		require.NoError(t, os.Chmod(bucket, 0o755))
		require.ErrorContains(t, err, "permission denied")
		require.Error(t, d.shard.teardownError())
	}},
	{name: "torn in the drop", dropErr: "permission denied", tear: func(t *testing.T, d recreatableShard) {
		makeReadOnly(t, d, tornClaimIDBucket(d, d.name))
	}},
}

var tornClaimDrops = []struct {
	name      string
	drop      func(d recreatableShard) error
	classDrop bool
}{
	{name: "tenant delete", drop: func(d recreatableShard) error {
		return d.migrator.DeleteTenants(testCtx(), d.class.Class, []*models.Tenant{{Name: d.name}})
	}},
	{name: "drop local shard", drop: func(d recreatableShard) error {
		return d.index.DropLocalShard(d.name)
	}},
	{name: "FROZEN apply", drop: func(d recreatableShard) error {
		d.migrator.SetCluster(noopProcessor{})
		return d.migrator.UpdateTenants(testCtx(), d.class, []*schemaUC.UpdateTenantPayload{{Name: d.name, Status: models.TenantActivityStatusFROZEN}}, false)
	}},
	{name: "class drop", classDrop: true, drop: func(d recreatableShard) error {
		return d.migrator.DropClass(testCtx(), d.class.Class, false)
	}},
}

func tornClaimIDBucket(d recreatableShard, shardName string) string {
	return filepath.Join(shardPathLSM(d.index.path(), shardName), helpers.BucketFromPropNameLSM(filters.InternalPropID))
}

// makeReadOnly chmods dirs to 0555 until the test ends, restoring every dir under the db root wherever a drop renamed it.
func makeReadOnly(t *testing.T, d recreatableShard, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		require.NoError(t, os.Chmod(dir, 0o555))
	}
	t.Cleanup(func() {
		require.NoError(t, filepath.WalkDir(filepath.Dir(d.index.path()), func(path string, e fs.DirEntry, err error) error {
			if err == nil && e.IsDir() {
				err = os.Chmod(path, 0o755)
			}
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}))
	})
}

func requireBucketClaimed(t *testing.T, bucket string) {
	t.Helper()
	require.ErrorIs(t, lsmkv.GlobalBucketRegistry.TryAdd(bucket), lsmkv.ErrBucketAlreadyRegistered)
}

func TestDropOfATornShardReleasesItsBucketClaimsOnlyOnceRenamed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions, so a read-only dir cannot make a write or rename fail")
	}
	for _, fx := range tornClaimFixtures {
		for _, tr := range tornClaimTears {
			for _, dr := range tornClaimDrops {
				for _, renameFails := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/%s/rename fails %v", fx.name, tr.name, dr.name, renameFails), func(t *testing.T) {
						d := fx.new(t)
						tr.tear(t, d)
						sibling := tornClaimIDBucket(d, d.name+"b")
						require.NoError(t, lsmkv.GlobalBucketRegistry.TryAdd(sibling))
						t.Cleanup(func() { lsmkv.GlobalBucketRegistry.Remove(sibling) })
						if renameFails {
							makeReadOnly(t, d, d.index.path(), filepath.Dir(d.index.path()))
						}

						err := dr.drop(d)
						wantErr := tr.dropErr
						if renameFails {
							wantErr = "rename shard for async delete"
						}
						if dr.classDrop || wantErr == "" {
							require.NoError(t, err)
						} else {
							require.ErrorContains(t, err, wantErr)
						}

						_, err = os.Stat(shardPath(d.index.path(), d.name))
						if renameFails {
							require.NoError(t, err)
							requireBucketClaimed(t, tornClaimIDBucket(d, d.name))
							requireBucketClaimed(t, sibling)
							return
						}
						require.ErrorIs(t, err, os.ErrNotExist)
						idx := d.index
						if dr.classDrop {
							require.NoError(t, d.migrator.AddClass(testCtx(), d.class))
							idx = d.migrator.db.GetIndex(testCtx(), schema.ClassName(d.class.Class))
						} else {
							requireBucketClaimed(t, sibling)
						}
						_, release, err := idx.getOrInitShard(testCtx(), d.name)
						require.NoError(t, err)
						release()
					})
				}
			}
		}
	}
}
