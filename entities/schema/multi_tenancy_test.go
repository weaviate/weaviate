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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/weaviate/weaviate/entities/models"
)

func TestEffectiveTenant(t *testing.T) {
	tests := []struct {
		name   string
		class  *models.Class
		tenant string
		want   string
	}{
		{name: "unknown class keeps the tenant", tenant: "t1", want: "t1"},
		{name: "class without tenancy config drops the tenant", class: &models.Class{Class: "C"}, tenant: "t1", want: ""},
		{
			name:  "single-tenant class drops the tenant",
			class: &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{}}, tenant: "t1", want: "",
		},
		{
			name:  "multi-tenant class keeps the tenant",
			class: &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}, tenant: "t1", want: "t1",
		},
		{
			name:  "multi-tenant class without a tenant",
			class: &models.Class{Class: "C", MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}}, want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, EffectiveTenant(tt.class, tt.tenant))
		})
	}
}
