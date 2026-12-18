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
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

type tornClaimShard struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	shard    *Shard
	id       strfmt.UUID
}

var tornClaimFixtures = []struct {
	name string
	new  func(t *testing.T) tornClaimShard
}{
	{name: "lazy", new: func(t *testing.T) tornClaimShard {
		f := newUnloadFixture(t)
		id := f.put(t)
		return tornClaimShard{migrator: f.migrator, index: f.index, class: f.schemaClass, name: f.name, shard: f.lazy.currentShard(), id: id}
	}},
	{name: "eager", new: func(t *testing.T) tornClaimShard {
		f := newRecreatableShard(t)
		obj := testObject(f.class.Class)
		require.NoError(t, f.shard.PutObject(testCtx(), obj))
		return tornClaimShard{migrator: f.migrator, index: f.index, class: f.class, name: f.name, shard: f.shard, id: obj.ID()}
	}},
}

var tornClaimDrops = []struct {
	name      string
	drop      func(d tornClaimShard) error
	classDrop bool
}{
	{name: "tenant delete", drop: func(d tornClaimShard) error {
		return d.migrator.DeleteTenants(testCtx(), d.class.Class, []*models.Tenant{{Name: d.name}})
	}},
	{name: "drop local shard", drop: func(d tornClaimShard) error {
		return d.index.DropLocalShard(d.name)
	}},
	{name: "FROZEN apply", drop: func(d tornClaimShard) error {
		d.migrator.SetCluster(noopProcessor{})
		return d.migrator.UpdateTenants(testCtx(), d.class, []*schemaUC.UpdateTenantPayload{{Name: d.name, Status: models.TenantActivityStatusFROZEN}}, false)
	}},
	{name: "class drop", classDrop: true, drop: func(d tornClaimShard) error {
		return d.migrator.DropClass(testCtx(), d.class.Class, false)
	}},
}

func tornClaimIDBucket(d tornClaimShard, shardName string) string {
	return filepath.Join(shardPathLSM(d.index.path(), shardName), helpers.BucketFromPropNameLSM(filters.InternalPropID))
}

// makeReadOnly chmods dir to 0555 until the test ends, restoring every dir under root wherever a drop renamed it.
func makeReadOnly(t *testing.T, dir, root string) {
	t.Helper()
	require.NoError(t, os.Chmod(dir, 0o555))
	t.Cleanup(func() {
		require.NoError(t, filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) || (err == nil && !e.IsDir()) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := os.Chmod(path, 0o755); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			return nil
		}))
	})
}

// tearBucketShutdown makes the id bucket's flush, and so its Shutdown, fail with permission denied.
func tearBucketShutdown(t *testing.T, d tornClaimShard) {
	t.Helper()
	makeReadOnly(t, tornClaimIDBucket(d, d.name), filepath.Dir(d.index.path()))
}

// tearBeforeDrop leaves the shard torn by a COLD apply whose bucket shutdown failed, with its bucket dir writable again.
func tearBeforeDrop(t *testing.T, d tornClaimShard) {
	t.Helper()
	bucket := tornClaimIDBucket(d, d.name)
	require.NoError(t, os.Chmod(bucket, 0o555))
	err := d.migrator.UpdateTenants(testCtx(), d.class, []*schemaUC.UpdateTenantPayload{{Name: d.name, Status: models.TenantActivityStatusCOLD}}, false)
	require.NoError(t, os.Chmod(bucket, 0o755))
	require.ErrorContains(t, err, "permission denied")
	require.Error(t, d.shard.teardownError())
}

func requireBucketClaimed(t *testing.T, bucket string) {
	t.Helper()
	require.ErrorIs(t, lsmkv.GlobalBucketRegistry.TryAdd(bucket), lsmkv.ErrBucketAlreadyRegistered)
}

// claimPrefixSibling claims the id bucket of a tenant whose name extends d's, as that tenant's open bucket would.
func claimPrefixSibling(t *testing.T, d tornClaimShard) string {
	t.Helper()
	sibling := tornClaimIDBucket(d, d.name+"b")
	require.NoError(t, lsmkv.GlobalBucketRegistry.TryAdd(sibling))
	t.Cleanup(func() { lsmkv.GlobalBucketRegistry.Remove(sibling) })
	return sibling
}

func recreateTornClaimShard(t *testing.T, d tornClaimShard, classDrop bool) {
	t.Helper()
	idx := d.index
	if classDrop {
		require.NoError(t, d.migrator.AddClass(testCtx(), d.class))
		idx = d.migrator.db.GetIndex(testCtx(), schema.ClassName(d.class.Class))
		require.NotNil(t, idx)
	}
	shard, release, err := idx.getOrInitShard(testCtx(), d.name)
	require.NoError(t, err)
	defer release()
	ok, err := shard.Exists(testCtx(), d.id)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestShard_DropOfAShardTornBeforeTheDropReleasesItsBucketClaims(t *testing.T) {
	for _, fx := range tornClaimFixtures {
		for _, dr := range tornClaimDrops {
			t.Run(fx.name+"/"+dr.name, func(t *testing.T) {
				d := fx.new(t)
				tearBeforeDrop(t, d)
				sibling := claimPrefixSibling(t, d)

				require.NoError(t, dr.drop(d))

				_, err := os.Stat(shardPath(d.index.path(), d.name))
				require.ErrorIs(t, err, os.ErrNotExist)
				if !dr.classDrop {
					requireBucketClaimed(t, sibling)
				}
				recreateTornClaimShard(t, d, dr.classDrop)
			})
		}
	}
}

func TestShard_DropFailingBeforeItsRenameKeepsTheTornBucketClaimed(t *testing.T) {
	tests := []struct {
		name    string
		tear    func(t *testing.T, d tornClaimShard)
		failAt  func(t *testing.T, d tornClaimShard)
		wantErr string
	}{
		{name: "bucket shutdown fails in the drop", tear: tearBucketShutdown, failAt: func(*testing.T, tornClaimShard) {}, wantErr: "permission denied"},
		{name: "shard dir rename fails", tear: tearBeforeDrop, failAt: func(t *testing.T, d tornClaimShard) {
			makeReadOnly(t, d.index.path(), filepath.Dir(d.index.path()))
		}, wantErr: "rename shard for async delete"},
	}
	for _, fx := range tornClaimFixtures {
		for _, tt := range tests {
			for _, dr := range tornClaimDrops {
				if dr.classDrop {
					continue
				}
				t.Run(fx.name+"/"+tt.name+"/"+dr.name, func(t *testing.T) {
					d := fx.new(t)
					tt.tear(t, d)
					sibling := claimPrefixSibling(t, d)
					tt.failAt(t, d)

					require.ErrorContains(t, dr.drop(d), tt.wantErr)

					_, err := os.Stat(shardPath(d.index.path(), d.name))
					require.NoError(t, err)
					requireBucketClaimed(t, tornClaimIDBucket(d, d.name))
					requireBucketClaimed(t, sibling)
				})
			}
		}
	}
}

func TestIndex_DropWhoseRenameFailsKeepsAnOpenBucketClaimed(t *testing.T) {
	for _, fx := range tornClaimFixtures {
		t.Run(fx.name, func(t *testing.T) {
			d := fx.new(t)
			tearBucketShutdown(t, d)
			makeReadOnly(t, filepath.Dir(d.index.path()), filepath.Dir(d.index.path()))

			require.NoError(t, d.migrator.DropClass(testCtx(), d.class.Class, false))

			_, err := os.Stat(tornClaimIDBucket(d, d.name))
			require.NoError(t, err)
			requireBucketClaimed(t, tornClaimIDBucket(d, d.name))
		})
	}
}
