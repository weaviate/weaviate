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

package objects

import (
	"context"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	autherrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
)

func batchAuthzSchema() []*models.Class {
	mt := &models.MultiTenancyConfig{Enabled: true}
	cls := func(name string, props ...*models.Property) *models.Class {
		return &models.Class{
			Class:              name,
			VectorIndexConfig:  hnsw.UserConfig{},
			Vectorizer:         config.VectorizerModuleNone,
			MultiTenancyConfig: mt,
			Properties:         props,
		}
	}
	animals := &models.Property{Name: "animals", DataType: []string{"Zoo", "Zoo#x"}}
	return []*models.Class{cls("Zoo", animals), cls("Zoo#x", animals)}
}

func batchAuthzSchemaPlainTarget() []*models.Class {
	classes := batchAuthzSchema()
	for _, c := range classes {
		c.Properties[0] = &models.Property{Name: "animals", DataType: []string{"Animal"}}
	}
	return append(classes, &models.Class{
		Class:             "Animal",
		VectorIndexConfig: hnsw.UserConfig{},
		Vectorizer:        config.VectorizerModuleNone,
	})
}

func authzResources(calls []mocks.AuthZReq, verb string) []string {
	var out []string
	for _, c := range calls {
		if c.Verb == verb {
			out = append(out, c.Resources...)
		}
	}
	return out
}

func TestBatchAddReferences_AuthorizesEveryCollisionProneShard(t *testing.T) {
	const (
		id1    = "d18c8e5e-0000-0000-0000-000000000001"
		id2    = "d18c8e5e-0000-0000-0000-000000000002"
		id3    = "d18c8e5e-0000-0000-0000-000000000003"
		target = "d18c8e5e-a339-4c15-8af6-56b0cfe33ce7"
	)
	from := func(class, id string) strfmt.URI {
		return strfmt.URI("weaviate://localhost/" + class + "/" + id + "/animals")
	}
	to := func(class string) strfmt.URI {
		return strfmt.URI("weaviate://localhost/" + class + "/" + target)
	}
	type row struct {
		from   strfmt.URI
		to     strfmt.URI
		tenant string
	}

	tests := []struct {
		name       string
		rows       []row
		wantUpdate []string
		wantRead   []string
		wantCount  map[string]int
	}{
		{
			name: "source: colliding rows, plain first",
			rows: []row{
				{from("Zoo", id1), to("Zoo"), "x#y"},
				{from("Zoo", id2), to("Zoo"), "z"},
				{from("Zoo%23x", id3), to("Zoo"), "y"},
			},
			wantUpdate: concat(
				authorization.ShardsData("Zoo", "x#y"),
				authorization.ShardsData("Zoo#x", "y"),
				authorization.ShardsData("Zoo", "z"),
			),
		},
		{
			name: "source: colliding rows, encoded first",
			rows: []row{
				{from("Zoo%23x", id3), to("Zoo"), "y"},
				{from("Zoo", id2), to("Zoo"), "z"},
				{from("Zoo", id1), to("Zoo"), "x#y"},
			},
			wantUpdate: concat(
				authorization.ShardsData("Zoo", "x#y"),
				authorization.ShardsData("Zoo#x", "y"),
				authorization.ShardsData("Zoo", "z"),
			),
		},
		{
			name: "target: colliding target shards",
			rows: []row{
				{from("Zoo", id1), to("Zoo"), "x#y"},
				{from("Zoo", id2), to("Zoo%23x"), "y"},
			},
			wantRead: concat(
				authorization.ShardsData("Zoo", "x#y"),
				authorization.ShardsData("Zoo#x", "y"),
			),
		},
		{
			name: "target: colliding target shards, reversed",
			rows: []row{
				{from("Zoo", id2), to("Zoo%23x"), "y"},
				{from("Zoo", id1), to("Zoo"), "x#y"},
			},
			wantRead: concat(
				authorization.ShardsData("Zoo", "x#y"),
				authorization.ShardsData("Zoo#x", "y"),
			),
		},
		{
			name: "baseline: identical shards are deduplicated",
			rows: []row{
				{from("Zoo", id1), to("Zoo"), "t1"},
				{from("Zoo", id2), to("Zoo"), "t1"},
			},
			wantUpdate: authorization.ShardsData("Zoo", "t1"),
			wantRead:   authorization.ShardsData("Zoo", "t1"),
			wantCount: map[string]int{
				authorization.ShardsData("Zoo", "t1")[0]: 1,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, b, repo, _, authz := newNSManagers(t, batchAuthzSchema(), false)
			repo.On("AddBatchReferences", mock.Anything).Return(nil).Maybe()
			repo.On("Exists", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil).Maybe()

			refs := make([]*models.BatchReference, len(tt.rows))
			for i, r := range tt.rows {
				refs[i] = &models.BatchReference{From: r.from, To: r.to, Tenant: r.tenant}
			}
			_, err := b.AddReferences(context.Background(), &models.Principal{Username: "u"}, refs, nil)
			require.NoError(t, err)

			calls := authz.Calls()
			update := authzResources(calls, authorization.UPDATE)
			read := authzResources(calls, authorization.READ)
			if tt.wantUpdate != nil {
				assert.ElementsMatch(t, tt.wantUpdate, dedupe(update), "UPDATE resources")
			}
			for _, want := range tt.wantRead {
				assert.Contains(t, read, want, "READ resources")
			}
			for res, n := range tt.wantCount {
				count := 0
				for _, c := range calls {
					if c.Verb != authorization.UPDATE {
						continue
					}
					for _, r := range c.Resources {
						if r == res {
							count++
						}
					}
				}
				assert.Equal(t, n, count, "occurrences of %s in UPDATE call", res)
			}
		})
	}
}

func TestBatchAddReferences_DeniedCollidingShardFailsClosed(t *testing.T) {
	const id = "d18c8e5e-0000-0000-0000-000000000001"
	const target = "d18c8e5e-a339-4c15-8af6-56b0cfe33ce7"
	from := func(class string) strfmt.URI {
		return strfmt.URI("weaviate://localhost/" + class + "/" + id + "/animals")
	}
	to := strfmt.URI("weaviate://localhost/Animal/" + target)

	tests := []struct {
		name string
		rows []*models.BatchReference
		deny string
	}{
		{
			name: "source shard shadowed by later row",
			rows: []*models.BatchReference{
				{From: from("Zoo"), To: to, Tenant: "x#y"},
				{From: from("Zoo%23x"), To: to, Tenant: "y"},
			},
			deny: authorization.ShardsData("Zoo", "x#y")[0],
		},
		{
			name: "source shard (encoded) shadowed by later row",
			rows: []*models.BatchReference{
				{From: from("Zoo%23x"), To: to, Tenant: "y"},
				{From: from("Zoo"), To: to, Tenant: "x#y"},
			},
			deny: authorization.ShardsData("Zoo#x", "y")[0],
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, b, repo, _, authz := newNSManagers(t, batchAuthzSchemaPlainTarget(), false)
			repo.On("AddBatchReferences", mock.Anything).Return(nil).Maybe()
			repo.On("Exists", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil).Maybe()
			authz.Deny(tt.deny)

			_, err := b.AddReferences(context.Background(), &models.Principal{Username: "u"}, tt.rows, nil)
			require.Error(t, err)
			var forbidden autherrs.Forbidden
			assert.ErrorAs(t, err, &forbidden)
			repo.AssertNotCalled(t, "AddBatchReferences", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func concat(parts ...[]string) []string {
	var out []string
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func dedupe(in []string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, s := range in {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}
