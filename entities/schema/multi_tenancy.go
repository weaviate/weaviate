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

import "github.com/weaviate/weaviate/entities/models"

func MultiTenancyEnabled(class *models.Class) bool {
	if class == nil {
		return false
	}

	if class.MultiTenancyConfig != nil {
		return class.MultiTenancyConfig.Enabled
	}
	return false
}

// EffectiveTenant is the tenant to read class with: none for a known
// single-tenant class, else tenant. A nil (unknown) class keeps tenant.
func EffectiveTenant(class *models.Class, tenant string) string {
	if class != nil && !MultiTenancyEnabled(class) {
		return ""
	}
	return tenant
}

func AutoTenantCreationEnabled(class *models.Class) bool {
	if class == nil {
		return false
	}

	if class.MultiTenancyConfig != nil {
		return class.MultiTenancyConfig.AutoTenantCreation
	}
	return false
}

func AutoTenantActivationEnabled(class *models.Class) bool {
	if class == nil {
		return false
	}

	if class.MultiTenancyConfig != nil {
		return class.MultiTenancyConfig.AutoTenantActivation
	}
	return false
}

func ActivityStatus(status string) string {
	if status == "" {
		return models.TenantActivityStatusHOT
	}
	return status
}
