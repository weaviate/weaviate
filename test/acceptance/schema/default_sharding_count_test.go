//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/test/helper"
)

func getDesiredCount(t *testing.T, class *models.Class) int {
	t.Helper()
	sc, ok := class.ShardingConfig.(map[string]interface{})
	require.True(t, ok, "shardingConfig should be a map")
	dc, ok := sc["desiredCount"]
	require.True(t, ok, "desiredCount should exist")
	num, ok := dc.(json.Number)
	require.True(t, ok, "desiredCount should be json.Number, got %T", dc)
	val, err := num.Int64()
	require.NoError(t, err)
	return int(val)
}

// requireDefaultShardingCount creates a collection without a sharding config and
// checks the shard count it gets.
func requireDefaultShardingCount(t *testing.T, want int) {
	t.Helper()
	className := "DefaultShardingCount"
	helper.CreateClass(t, &models.Class{
		Class: className,
		Properties: []*models.Property{
			{Name: "name", DataType: []string{"text"}},
		},
	})
	defer helper.DeleteClass(t, className)

	require.Equal(t, want, getDesiredCount(t, helper.GetClass(t, className)))
}

func TestDefaultShardingCountNotSet(t *testing.T) {
	defaultCluster.Use(t)

	t.Run("no env var uses cluster size", func(t *testing.T) { requireDefaultShardingCount(t, 3) })
}

func TestDefaultShardingCountSet(t *testing.T) {
	compose := configuredCluster.Use(t)

	t.Run("env var overrides cluster size", func(t *testing.T) { requireDefaultShardingCount(t, 12) })

	t.Run("user explicit desiredCount wins", func(t *testing.T) {
		className := "UserOverrideClass"
		helper.CreateClass(t, &models.Class{
			Class: className,
			Properties: []*models.Property{
				{Name: "name", DataType: []string{"text"}},
			},
			ShardingConfig: map[string]interface{}{
				"desiredCount": 5,
			},
		})
		defer helper.DeleteClass(t, className)

		cls := helper.GetClass(t, className)
		assert.Equal(t, 5, getDesiredCount(t, cls))
	})

	t.Run("multi-tenancy unaffected", func(t *testing.T) {
		className := "MTClass"
		helper.CreateClass(t, &models.Class{
			Class: className,
			Properties: []*models.Property{
				{Name: "name", DataType: []string{"text"}},
			},
			MultiTenancyConfig: &models.MultiTenancyConfig{
				Enabled: true,
			},
		})
		defer helper.DeleteClass(t, className)

		cls := helper.GetClass(t, className)
		assert.Equal(t, 0, getDesiredCount(t, cls))
	})

	t.Run("runtime override changes default", func(t *testing.T) {
		overrideConfig(t, compose, "default_sharding_count: 8")
		requireDefaultShardingCount(t, 8)
	})

	t.Run("zero means use cluster size", func(t *testing.T) {
		overrideConfig(t, compose, "default_sharding_count: 0")
		requireDefaultShardingCount(t, 3)
	})
}
