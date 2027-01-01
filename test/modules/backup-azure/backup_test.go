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
	"testing"

	"github.com/weaviate/weaviate/test/helper/backuptest"
)

// All tests run on the shared 3-node cluster from TestMain.

// =============================================================================
// Basic Backup/Restore Tests
// =============================================================================

// TestAzureBackup_SingleTenant tests Azure backup/restore with a single-tenant class.
func TestAzureBackup_SingleTenant(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	compose := GetSharedCompose()
	if compose == nil {
		t.Fatal("shared compose not available - TestMain may have failed")
	}

	backuptest.RunAzureBackupTests(t, compose, backuptest.SingleTenantTestCase())
}

// TestAzureBackup_MultiTenant tests Azure backup/restore with a multi-tenant class.
func TestAzureBackup_MultiTenant(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	compose := GetSharedCompose()
	if compose == nil {
		t.Fatal("shared compose not available - TestMain may have failed")
	}

	backuptest.RunAzureBackupTests(t, compose, backuptest.MultiTenantTestCase())
}

// =============================================================================
// Backup Cancellation Tests
// =============================================================================

// TestAzureBackup_Cancellation tests that Azure backups can be cancelled.
func TestAzureBackup_Cancellation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	compose := GetSharedCompose()
	if compose == nil {
		t.Fatal("shared compose not available - TestMain may have failed")
	}

	backuptest.RunAzureBackupTests(t, compose, backuptest.CancellationTestCase())
}
