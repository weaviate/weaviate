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

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
)

type recreatableShard struct {
	migrator *Migrator
	index    *Index
	class    *models.Class
	name     string
	shard    *Shard
}

// newRecreatableShard returns the eagerly loaded single shard of a fresh hnsw class.
func newRecreatableShard(t *testing.T) recreatableShard {
	t.Helper()
	repo, migrator, schemaGetter, _ := newLazyLoadRepoWithConfig(t, singleShardState(), false, -1)
	t.Cleanup(func() {
		if err := repo.Shutdown(context.Background()); err != nil {
			t.Logf("repo shutdown: %v", err)
		}
	})
	f := recreatableShard{migrator: migrator, class: newClassWithWarmProp("Recreatable")}
	require.NoError(t, migrator.AddClass(testCtx(), f.class))
	schemaGetter.schema = schema.Schema{Objects: &models.Schema{Classes: []*models.Class{f.class}}}
	f.index = repo.GetIndex(testCtx(), schema.ClassName(f.class.Class))
	require.NotNil(t, f.index)
	require.NoError(t, f.index.shards.Range(func(name string, s ShardLike) error {
		shard, ok := s.(*Shard)
		require.True(t, ok)
		f.name, f.shard = name, shard
		return nil
	}))
	require.NotNil(t, f.shard)
	return f
}
