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

package apikey

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alexedwards/argon2id"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/dbuser"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authentication/apikey/keys"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

var log, _ = test.NewNullLogger()

// activeExister reports every namespace as active, so tests that don't exercise
// the namespace guard keep authenticating.
type activeExister struct{}

func (activeExister) GetNamespace(string) (cmd.Namespace, bool) {
	return cmd.Namespace{State: cmd.NamespaceStateActive}, true
}

// createCheapApiKeyAndHash returns what keys.CreateApiKeyAndHash does, but its hash
// takes microseconds instead of most of a second under -race. Logins verify it with
// the same code, because the hash carries its own argon2 parameters.
func createCheapApiKeyAndHash() (apiKey, hash, identifier string, err error) {
	random := make([]byte, keys.UserIdentifierBytesLength+keys.RandomBytesLength)
	if _, err := rand.Read(random); err != nil {
		return "", "", "", err
	}
	identifier = base64.StdEncoding.EncodeToString(random[:keys.UserIdentifierBytesLength])
	randomKey := base64.StdEncoding.EncodeToString(random[keys.UserIdentifierBytesLength:])
	apiKey = base64.StdEncoding.EncodeToString([]byte(identifier + "_" + randomKey + "_" + keys.DynUserIdentifier))
	hash, err = argon2id.CreateHash(randomKey, &argon2id.Params{Memory: 8, Iterations: 1, Parallelism: 1, SaltLength: 16, KeyLength: 32})
	return apiKey, hash, identifier, err
}

// requireCachedLogin checks whether dynUsers holds userId's verified key, which
// lets the next login skip argon2.
func requireCachedLogin(t *testing.T, dynUsers *DBUser, userId string, want bool) {
	t.Helper()
	_, cached := dynUsers.memoryOnlyData.weakKeyStorageById.Load(userId)
	require.Equal(t, want, cached)
}

func TestDynUserConcurrency(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	numUsers := 10

	wg := sync.WaitGroup{}
	wg.Add(numUsers)

	userNames := make([]string, 0, numUsers)
	for i := 0; i < numUsers; i++ {
		userName := fmt.Sprintf("user%v", i)
		go func() {
			err := dynUsers.CreateUser(userName, "something", userName, "", "", time.Now(), time.Time{})
			require.NoError(t, err)
			wg.Done()
		}()
		userNames = append(userNames, userName)
	}
	wg.Wait()

	users, err := dynUsers.GetUsers(userNames...)
	require.NoError(t, err)
	require.Equal(t, len(userNames), len(users))
}

// Concurrent Activate/Deactivate vs GetUsers field reads must stay race-free under -race.
func TestGetUsers_NoRaceWithMutators(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	const numUsers = 5
	userIds := make([]string, 0, numUsers)
	for i := 0; i < numUsers; i++ {
		id := fmt.Sprintf("u%d", i)
		require.NoError(t, dynUsers.CreateUser(id, "h", id, "", "", time.Now(), time.Time{}))
		userIds = append(userIds, id)
	}

	const iterations = 200
	done := make(chan struct{})
	mutators := sync.WaitGroup{}
	readers := sync.WaitGroup{}

	// Mutator: flips Active under c.lock.
	mutators.Add(1)
	go func() {
		defer mutators.Done()
		for i := 0; i < iterations; i++ {
			id := userIds[i%numUsers]
			if i%2 == 0 {
				_ = dynUsers.DeactivateUser(id, false)
			} else {
				_ = dynUsers.ActivateUser(id)
			}
		}
	}()

	// A second mutator sets and clears ExpiresAt under c.lock.
	mutators.Add(1)
	go func() {
		defer mutators.Done()
		for i := 0; i < iterations; i++ {
			expiresAt := time.Time{}
			if i%2 == 0 {
				expiresAt = time.Now().Add(time.Hour)
			}
			_ = dynUsers.UpdateUser(userIds[i%numUsers], UserUpdate{ExpiresAt: &expiresAt})
		}
	}()

	// Reader: GetUsers + read .Active.
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			users, err := dynUsers.GetUsers(userIds...)
			assert.NoError(t, err)
			for _, u := range users {
				_ = u.Active
				_ = u.LastUsedAt
				_ = u.InternalIdentifier
				_ = u.ExpiresAt
			}
		}
	}()

	// Snapshot marshals every user under c.lock without the per-user locks, so
	// the race detector fails this test if a mutator writes a field under only the per-user lock.
	readers.Add(1)
	go func() {
		defer readers.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			_, err := dynUsers.Snapshot()
			assert.NoError(t, err)
		}
	}()

	mutators.Wait()
	close(done)
	readers.Wait()
}

func TestConcurrentValidate(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId1 := "id"
	userId2 := "id2"

	// the hashes have production cost, so the logins below overlap while argon2 runs
	apiKey, hash, identifier, err := keys.CreateApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId1, hash, identifier, "", "", time.Now(), time.Time{}))

	apiKey2, hash2, identifier2, err := keys.CreateApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId2, hash2, identifier2, "", "", time.Now(), time.Time{}))

	randomKey, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)
	randomKey2, _, err := keys.DecodeApiKey(apiKey2)
	require.NoError(t, err)
	start := time.Now()
	wg := sync.WaitGroup{}
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func() {
			_, err := dynUsers.ValidateAndExtract(randomKey, identifier)
			require.NoError(t, err)
			wg.Done()
		}()

		go func() {
			_, err := dynUsers.ValidateAndExtract(randomKey2, identifier2)
			require.NoError(t, err)
			wg.Done()
		}()
	}
	wg.Wait()

	users, err := dynUsers.GetUsers(userId1)
	require.NoError(t, err)
	user := users[userId1]
	require.Less(t, start, user.LastUsedAt)
}

func TestDynUserTestSlowAfterWeakHash(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId := "id"

	apiKey, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))

	randomKey, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)

	requireCachedLogin(t, dynUsers, userId, false)
	_, err = dynUsers.ValidateAndExtract(randomKey, identifier)
	require.NoError(t, err)
	requireCachedLogin(t, dynUsers, userId, true)

	// argon2 refuses this stored hash, so only a login that uses the cache passes
	const notArgon2 = "not an argon2 hash"
	dynUsers.data.SecureKeyStorageById[userId] = notArgon2
	dynUsers.memoryOnlyData.weakKeyStorageById.Store(userId, sha256.Sum256([]byte(randomKey+notArgon2)))
	_, err = dynUsers.ValidateAndExtract(randomKey, identifier)
	require.NoError(t, err)
	_, err = dynUsers.ValidateAndExtract("wrong"+randomKey, identifier)
	require.EqualError(t, err, "invalid token")
}

func TestUpdateUser(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId := "id"

	apiKey, hash, oldIdentifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId, hash, oldIdentifier, "", "", time.Now(), time.Time{}))

	// login works
	randomKeyOld, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)

	principal, err := dynUsers.ValidateAndExtract(randomKeyOld, oldIdentifier)
	require.NoError(t, err)
	require.NotNil(t, principal)

	// update key and check that original key does not work, but new one does
	apiKeyNew, hashNew, newIdentifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers.RotateKey(userId, apiKeyNew[:3], hashNew, oldIdentifier, newIdentifier))

	randomKeyNew, _, err := keys.DecodeApiKey(apiKeyNew)
	require.NoError(t, err)

	principal, err = dynUsers.ValidateAndExtract(randomKeyOld, oldIdentifier)
	require.Error(t, err)
	require.Nil(t, principal)

	// first login with new key runs argon2 again, second uses the cache
	requireCachedLogin(t, dynUsers, userId, false)
	principal, err = dynUsers.ValidateAndExtract(randomKeyNew, newIdentifier)
	require.NoError(t, err)
	require.NotNil(t, principal)

	requireCachedLogin(t, dynUsers, userId, true)
	_, err = dynUsers.ValidateAndExtract(randomKeyNew, newIdentifier)
	require.NoError(t, err)
}

func TestCheckUserIdentifierExists(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	userId := "id"
	_, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	exists, err := dynUsers.CheckUserIdentifierExists(identifier)
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))

	exists, err = dynUsers.CheckUserIdentifierExists(identifier)
	require.NoError(t, err)
	require.True(t, exists)

	exists, err = dynUsers.CheckUserIdentifierExists(userId)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestSnapShotAndRestore(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	userId1 := "id-1"
	userId2 := "id-2"

	apiKey, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId1, hash, identifier, "", "", time.Now(), time.Time{}))
	login1, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)

	apiKey2, hash2, identifier2, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers.CreateUser(userId2, hash2, identifier2, "", "", time.Now(), time.Time{}))
	login2, _, err := keys.DecodeApiKey(apiKey2)
	require.NoError(t, err)

	// first login runs argon2, second uses the cache
	requireCachedLogin(t, dynUsers, userId1, false)
	principal, err := dynUsers.ValidateAndExtract(login1, identifier)
	require.NoError(t, err)
	require.NotNil(t, principal)

	requireCachedLogin(t, dynUsers, userId1, true)
	_, err = dynUsers.ValidateAndExtract(login1, identifier)
	require.NoError(t, err)

	principal2, err := dynUsers.ValidateAndExtract(login2, identifier2)
	require.NoError(t, err)
	require.NotNil(t, principal2)

	require.NoError(t, dynUsers.DeactivateUser(userId2, true))

	// create snapshot and restore to an empty new DBUser struct
	snapShot, err := dynUsers.Snapshot()
	require.NoError(t, err)

	dynUsers2, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, dynUsers2.Restore(snapShot, false))

	// content should be identical:
	// - all users and their status present
	// - taking a new snapshot should be identical
	// - only weak hash is missing => first login should run argon2 again
	snapshot2, err := dynUsers2.Snapshot()
	require.NoError(t, err)
	require.Equal(t, snapShot, snapshot2)

	requireCachedLogin(t, dynUsers2, userId1, false)
	_, err = dynUsers2.ValidateAndExtract(login1, identifier)
	require.NoError(t, err)

	_, err = dynUsers2.ValidateAndExtract(login2, identifier2)
	require.Error(t, err)

	apiKey3, hash3, identifier3, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers2.RotateKey(userId2, apiKey3[:3], hash3, identifier2, identifier3))

	login3, _, err := keys.DecodeApiKey(apiKey3)
	require.NoError(t, err)
	_, err = dynUsers2.ValidateAndExtract(login3, identifier3)
	require.Error(t, err)
}

func TestSuspendAfterDelete(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId := "id"

	_, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))

	users, err := dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Contains(t, users, userId)
	require.Len(t, users, 1)

	require.NoError(t, dynUsers.DeleteUser(userId))

	require.Error(t, dynUsers.DeactivateUser(userId, false))
	require.Error(t, dynUsers.ActivateUser(userId))
	require.Error(t, dynUsers.RotateKey(userId, "", "", "", ""))
	require.Error(t, dynUsers.ActivateUser(userId))
}

func TestLastUsedTime(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId := "user"

	start := time.Now()

	apiKey, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))

	user, err := dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Less(t, user[userId].LastUsedAt, start) // no usage yet

	login, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)
	_, err = dynUsers.ValidateAndExtract(login, identifier)
	require.NoError(t, err)

	user, err = dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Less(t, start, user[userId].LastUsedAt) // was just used
	require.Less(t, user[userId].LastUsedAt, time.Now())
	lastUsedTime := user[userId].LastUsedAt

	// try to update with older timestamp => no effect
	dynUsers.UpdateLastUsedTimestamp(map[string]time.Time{userId: start})
	user, err = dynUsers.GetUsers(userId)
	require.NoError(t, err)

	require.Equal(t, user[userId].LastUsedAt, lastUsedTime)

	// update with newer timestamp (that another node has seen)
	updateTime := time.Now()
	dynUsers.UpdateLastUsedTimestamp(map[string]time.Time{userId: updateTime})
	user, err = dynUsers.GetUsers(userId)
	require.NoError(t, err)

	require.Equal(t, user[userId].LastUsedAt, updateTime)
}

func TestUpdateLastUsedTimestamp_NonExistentUser(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	// Should not panic when updating timestamp for a user that doesn't exist
	require.NotPanics(t, func() {
		dynUsers.UpdateLastUsedTimestamp(map[string]time.Time{
			"non-existent-user": time.Now(),
		})
	})
}

func TestImportingAndSuspendingStaticKeys(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	createdAt := time.Now()
	userId := "user"
	importedApiKey := "importedApiKey"
	require.NoError(t, dynUsers.CreateUserWithKey(userId, importedApiKey[:3], sha256.Sum256([]byte(importedApiKey)), createdAt))

	principal, err := dynUsers.ValidateImportedKey(importedApiKey)
	require.NoError(t, err)
	require.NotNil(t, principal)
	require.Equal(t, userId, principal.Username)

	require.NoError(t, dynUsers.DeactivateUser(userId, true))

	principal, err = dynUsers.ValidateImportedKey(importedApiKey)
	require.Error(t, err)
	require.Nil(t, principal)

	require.NoError(t, dynUsers.ActivateUser(userId))
	principal, err = dynUsers.ValidateImportedKey(importedApiKey)
	require.Error(t, err)
	require.Nil(t, principal)

	apiKey, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers.RotateKey(userId, apiKey[:3], hash, "imported_"+userId, identifier))

	login, _, err := keys.DecodeApiKey(apiKey)
	require.NoError(t, err)
	_, err = dynUsers.ValidateAndExtract(login, identifier)
	require.NoError(t, err)

	principal, err = dynUsers.ValidateImportedKey(importedApiKey)
	require.NoError(t, err) // error is only returned if key is deactivated
	require.Nil(t, principal)
}

func TestImportingStaticKeys(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	createdAt := time.Now()
	for i := 0; i < 10; i++ {
		userId := "user" + strconv.Itoa(i)
		importedApiKey := "importedApiKey" + strconv.Itoa(i)
		require.NoError(t, dynUsers.CreateUserWithKey(userId, importedApiKey[:3], sha256.Sum256([]byte(importedApiKey)), createdAt))

		principal, err := dynUsers.ValidateImportedKey(importedApiKey)
		require.NoError(t, err)
		require.NotNil(t, principal)
		require.Equal(t, userId, principal.Username)
		require.Equal(t, principal.UserType, models.UserTypeInputDb)

		require.True(t, dynUsers.IsBlockedKey(importedApiKey))
	}

	for i := 0; i < 10; i++ {
		userId := "user" + strconv.Itoa(i)
		importedApiKey := "importedApiKey" + strconv.Itoa(i)

		users, err := dynUsers.GetUsers(userId)
		require.NoError(t, err)
		require.Len(t, users, 1)
		user, ok := users[userId]
		require.True(t, ok)
		require.Equal(t, user.Id, userId)
		require.Equal(t, user.InternalIdentifier, "imported_"+userId)
		require.Equal(t, user.CreatedAt, createdAt)
		require.True(t, user.ImportedWithKey)

		apiKey, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.RotateKey(userId, apiKey[:3], hash, "imported_"+userId, identifier))

		login, _, err := keys.DecodeApiKey(apiKey)
		require.NoError(t, err)
		_, err = dynUsers.ValidateAndExtract(login, identifier)
		require.NoError(t, err)

		users, err = dynUsers.GetUsers(userId)
		require.NoError(t, err)
		require.Len(t, users, 1)
		user, ok = users[userId]
		require.True(t, ok)
		require.Equal(t, user.Id, userId)
		require.Equal(t, user.InternalIdentifier, identifier)
		require.Equal(t, user.CreatedAt, createdAt)
		require.False(t, user.ImportedWithKey)

		require.True(t, dynUsers.IsBlockedKey(importedApiKey))

	}
}

func TestImportingStaticKeysWithTime(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	createdAt := time.Now().Add(-time.Hour)

	importedApiKey := "importedApiKey"
	userId := "user"
	require.NoError(t, dynUsers.CreateUserWithKey(userId, importedApiKey[:3], sha256.Sum256([]byte(importedApiKey)), createdAt))

	users, err := dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Len(t, users, 1)
	user, ok := users[userId]
	require.True(t, ok)
	require.Equal(t, user.CreatedAt, createdAt)
}

func TestSnapshotRestoreEmpty(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	userId := "user"

	_, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(t, err)

	require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))
	user, err := dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Equal(t, user[userId].Id, userId)

	err = dynUsers.Restore([]byte{}, false)
	require.NoError(t, err)

	// nothing overwritten
	user, err = dynUsers.GetUsers(userId)
	require.NoError(t, err)
	require.Equal(t, user[userId].Id, userId)
}

func TestRestoreInvalidData(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	require.Error(t, dynUsers.Restore([]byte("invalid json"), false))
}

func TestCreateUserStoresNamespace(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
	}{
		{name: "with namespace", namespace: "customer1"},
		{name: "empty namespace", namespace: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
			require.NoError(t, err)

			_, hash, identifier, err := createCheapApiKeyAndHash()
			require.NoError(t, err)

			require.NoError(t, dynUsers.CreateUser("u1", hash, identifier, "", tc.namespace, time.Now(), time.Time{}))

			users, err := dynUsers.GetUsers("u1")
			require.NoError(t, err)
			require.Equal(t, tc.namespace, users["u1"].Namespace)
		})
	}
}

func TestSnapshotRestoreMultipleNamespaces(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	type seed struct {
		userId    string
		namespace string
	}
	seeds := []seed{
		{userId: "u1", namespace: "ns1"},
		{userId: "u2", namespace: "ns1"},
		{userId: "u3", namespace: "ns2"},
		{userId: "u4", namespace: ""}, // pre-namespace record
	}
	for _, s := range seeds {
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser(s.userId, hash, identifier, "", s.namespace, time.Now(), time.Time{}))
	}

	snap, err := dynUsers.Snapshot()
	require.NoError(t, err)

	restored, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, restored.Restore(snap, false))

	users, err := restored.GetUsers()
	require.NoError(t, err)
	require.Len(t, users, len(seeds))
	for _, s := range seeds {
		require.Equal(t, s.namespace, users[s.userId].Namespace, "userId=%s", s.userId)
	}
}

func TestValidateAndExtractReturnsNamespace(t *testing.T) {
	tests := []struct {
		name      string
		namespace string
	}{
		{name: "with namespace", namespace: "customer1"},
		{name: "empty namespace", namespace: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
			require.NoError(t, err)

			apiKey, hash, identifier, err := createCheapApiKeyAndHash()
			require.NoError(t, err)
			require.NoError(t, dynUsers.CreateUser("u1", hash, identifier, "", tc.namespace, time.Now(), time.Time{}))

			randomKey, _, err := keys.DecodeApiKey(apiKey)
			require.NoError(t, err)
			principal, err := dynUsers.ValidateAndExtract(randomKey, identifier)
			require.NoError(t, err)
			require.NotNil(t, principal)
			require.Equal(t, tc.namespace, principal.Namespace)
			require.False(t, principal.IsGlobalOperator, "dynamic users are never global operators")
		})
	}
}

// countingExister reports a settable namespace state and counts lookups, so the
// warm-path test can switch state between logins and assert the guard consults
// it exactly once.
type countingExister struct {
	state cmd.NamespaceState
	found bool
	calls int
}

func (c *countingExister) GetNamespace(string) (cmd.Namespace, bool) {
	c.calls++
	return cmd.Namespace{State: c.state}, c.found
}

// mockNamespace returns a setup that expects exactly one GetNamespace(name)
// lookup returning the given state and found flag.
func mockNamespace(name string, state cmd.NamespaceState, found bool) func(*testing.T) *namespaces.MockExister {
	return func(t *testing.T) *namespaces.MockExister {
		m := namespaces.NewMockExister(t)
		m.EXPECT().GetNamespace(name).Return(cmd.Namespace{Name: name, State: state}, found).Once()
		return m
	}
}

// createNamespacedUser adds user "u1" in the given namespace and returns the
// decoded login key and identifier.
func createNamespacedUser(tb testing.TB, dyn *DBUser, namespace string) (userId, key, identifier string) {
	tb.Helper()
	apiKey, hash, identifier, err := createCheapApiKeyAndHash()
	require.NoError(tb, err)
	require.NoError(tb, dyn.CreateUser("u1", hash, identifier, "", namespace, time.Now(), time.Time{}))
	key, _, err = keys.DecodeApiKey(apiKey)
	require.NoError(tb, err)
	return "u1", key, identifier
}

func TestValidateAndExtract_NamespaceGuard(t *testing.T) {
	const nsName = "customer1"

	tests := []struct {
		name       string
		userNs     string
		setupMock  func(t *testing.T) *namespaces.MockExister
		tamper     func(t *testing.T, dyn *DBUser, userId, validKey string) (presentKey string)
		wantOK     bool
		wantErrIs  error
		wantErrMsg string
		assertMock func(t *testing.T, m *namespaces.MockExister)
	}{
		{
			name:      "active",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceStateActive, true),
			wantOK:    true,
		},
		{
			name:      "suspended",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceStateSuspended, true),
			wantErrIs: namespaces.ErrNamespaceSuspended,
		},
		{
			name:      "resuming",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceStateResuming, true),
			wantErrIs: namespaces.ErrNamespaceResuming,
		},
		{
			name:      "deleting",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceStateDeleting, true),
			wantErrIs: namespaces.ErrNamespaceDeleting,
		},
		{
			name:      "unknown state",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceState("garbage"), true),
			wantErrIs: namespaces.ErrInvalidState,
		},
		{
			name:      "missing from exister",
			userNs:    nsName,
			setupMock: mockNamespace(nsName, cmd.NamespaceStateActive, false),
			wantErrIs: namespaces.ErrNamespaceGone,
		},
		{
			name:   "no namespace, exister never consulted",
			userNs: "",
			// Strict mock with no expectations: any GetNamespace call panics.
			setupMock: func(t *testing.T) *namespaces.MockExister { return namespaces.NewMockExister(t) },
			wantOK:    true,
			assertMock: func(t *testing.T, m *namespaces.MockExister) {
				m.AssertNotCalled(t, "GetNamespace")
			},
		},
		{
			name:      "wrong key on suspended namespace",
			userNs:    nsName,
			setupMock: func(t *testing.T) *namespaces.MockExister { return namespaces.NewMockExister(t) },
			tamper: func(t *testing.T, dyn *DBUser, userId, validKey string) string {
				return validKey + "-tampered"
			},
			wantErrMsg: "invalid token",
			assertMock: func(t *testing.T, m *namespaces.MockExister) {
				// hash verification fails before the guard, so it is never reached.
				m.AssertNotCalled(t, "GetNamespace")
			},
		},
		{
			name:      "revoked key on suspended namespace",
			userNs:    nsName,
			setupMock: func(t *testing.T) *namespaces.MockExister { return namespaces.NewMockExister(t) },
			tamper: func(t *testing.T, dyn *DBUser, userId, validKey string) string {
				dyn.data.UserKeyRevoked[userId] = struct{}{}
				return validKey
			},
			wantErrMsg: "key is revoked",
			assertMock: func(t *testing.T, m *namespaces.MockExister) {
				m.AssertNotCalled(t, "GetNamespace")
			},
		},
		{
			name:      "deactivated user on suspended namespace",
			userNs:    nsName,
			setupMock: func(t *testing.T) *namespaces.MockExister { return namespaces.NewMockExister(t) },
			tamper: func(t *testing.T, dyn *DBUser, userId, validKey string) string {
				require.NoError(t, dyn.DeactivateUser(userId, false))
				return validKey
			},
			wantErrMsg: "user deactivated",
			assertMock: func(t *testing.T, m *namespaces.MockExister) {
				m.AssertNotCalled(t, "GetNamespace")
			},
		},
		{
			name:      "expired user on suspended namespace",
			userNs:    nsName,
			setupMock: func(t *testing.T) *namespaces.MockExister { return namespaces.NewMockExister(t) },
			tamper: func(t *testing.T, dyn *DBUser, userId, validKey string) string {
				dyn.data.Users[userId].ExpiresAt = time.Now().Add(-time.Hour)
				return validKey
			},
			wantErrIs: ErrUserExpired,
			assertMock: func(t *testing.T, m *namespaces.MockExister) {
				m.AssertNotCalled(t, "GetNamespace")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.setupMock(t)
			dyn, err := NewDBUser(t.TempDir(), true, log, m)
			require.NoError(t, err)

			userId, key, identifier := createNamespacedUser(t, dyn, tc.userNs)
			if tc.tamper != nil {
				key = tc.tamper(t, dyn, userId, key)
			}

			principal, err := dyn.ValidateAndExtract(key, identifier)

			if tc.wantOK {
				require.NoError(t, err)
				require.NotNil(t, principal)
				require.Equal(t, tc.userNs, principal.Namespace)
			} else {
				require.Error(t, err)
				require.Nil(t, principal)
				if tc.wantErrIs != nil {
					require.ErrorIs(t, err, tc.wantErrIs)
				}
				if tc.wantErrMsg != "" {
					require.EqualError(t, err, tc.wantErrMsg)
				}
			}
			if tc.assertMock != nil {
				tc.assertMock(t, m)
			}
		})
	}
}

// TestValidateAndExtract_GuardIsWarmPathOnly pins that once the weak-hash cache
// is warm, a suspended rejection consults the exister exactly once and does not
// re-enter the Argon2/strong-hash path.
func TestValidateAndExtract_GuardIsWarmPathOnly(t *testing.T) {
	ex := &countingExister{state: cmd.NamespaceStateActive, found: true}
	dyn, err := NewDBUser(t.TempDir(), true, log, ex)
	require.NoError(t, err)

	userId, key, identifier := createNamespacedUser(t, dyn, "customer1")

	// First login warms the weak-hash cache via the strong-hash path.
	_, err = dyn.ValidateAndExtract(key, identifier)
	require.NoError(t, err)
	_, warm := dyn.memoryOnlyData.weakKeyStorageById.Load(userId)
	require.True(t, warm, "first login should warm the weak-hash cache")
	callsAfterWarm := ex.calls

	ex.state = cmd.NamespaceStateSuspended
	principal, err := dyn.ValidateAndExtract(key, identifier)
	require.Nil(t, principal)
	require.ErrorIs(t, err, namespaces.ErrNamespaceSuspended)

	require.Equal(t, 1, ex.calls-callsAfterWarm, "suspended rejection must consult the exister exactly once")
	_, stillWarm := dyn.memoryOnlyData.weakKeyStorageById.Load(userId)
	require.True(t, stillWarm, "rejection must not evict or bypass the warm weak-hash cache")
}

// TestValidateAndExtract_RejectionLeavesLastUsedAt pins that a namespace
// rejection performs no per-user write.
func TestValidateAndExtract_RejectionLeavesLastUsedAt(t *testing.T) {
	ex := &countingExister{state: cmd.NamespaceStateSuspended, found: true}
	dyn, err := NewDBUser(t.TempDir(), true, log, ex)
	require.NoError(t, err)

	userId, key, identifier := createNamespacedUser(t, dyn, "customer1")
	before := dyn.data.Users[userId].LastUsedAt

	_, err = dyn.ValidateAndExtract(key, identifier)
	require.ErrorIs(t, err, namespaces.ErrNamespaceSuspended)

	require.Equal(t, before, dyn.data.Users[userId].LastUsedAt, "a rejected login must not touch LastUsedAt")
}

// TestValidateAndExtract_MissingUserRecordFailsClosed pins that a resolvable
// identifier whose user record is gone fails closed with a generic error
// instead of panicking or aliasing to the empty (global) namespace.
func TestValidateAndExtract_MissingUserRecordFailsClosed(t *testing.T) {
	dyn, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	userId, key, identifier := createNamespacedUser(t, dyn, "customer1")
	// Drop the user record but keep the identifier and secure-hash maps, so the
	// hash gate passes and the nil user reaches the guard.
	delete(dyn.data.Users, userId)

	principal, err := dyn.ValidateAndExtract(key, identifier)
	require.Nil(t, principal)
	require.EqualError(t, err, "invalid token")
}

// TestValidateImportedKey_MissingUserRecordFailsClosed mirrors the fail-closed
// hardening on the imported-key path.
func TestValidateImportedKey_MissingUserRecordFailsClosed(t *testing.T) {
	dyn, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)

	const token = "imported-token"
	dyn.data.ImportedApiKeysWeakHash["ghost"] = sha256.Sum256([]byte(token))

	principal, err := dyn.ValidateImportedKey(token)
	require.Nil(t, principal)
	require.EqualError(t, err, "invalid token")
}

func BenchmarkValidateAndExtract(b *testing.B) {
	run := func(b *testing.B, state cmd.NamespaceState) {
		ex := &countingExister{state: cmd.NamespaceStateActive, found: true}
		dyn, err := NewDBUser(b.TempDir(), true, log, ex)
		require.NoError(b, err)
		_, key, identifier := createNamespacedUser(b, dyn, "customer1")
		// Warm the weak-hash cache, then measure the target state.
		_, err = dyn.ValidateAndExtract(key, identifier)
		require.NoError(b, err)
		ex.state = state

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = dyn.ValidateAndExtract(key, identifier)
		}
	}

	b.Run("active", func(b *testing.B) { run(b, cmd.NamespaceStateActive) })
	b.Run("suspended", func(b *testing.B) { run(b, cmd.NamespaceStateSuspended) })
}

func TestUsersInNamespace(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	seeds := []struct {
		id, namespace string
	}{
		{"u-alpha-1", "alpha"},
		{"u-alpha-2", "alpha"},
		{"u-beta", "beta"},
		{"u-unscoped", ""},
	}
	for _, s := range seeds {
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser(s.id, hash, identifier, "", s.namespace, time.Now(), time.Time{}))
	}

	require.ElementsMatch(t, []string{"u-alpha-1", "u-alpha-2"}, dynUsers.UsersInNamespace("alpha"))
	require.ElementsMatch(t, []string{"u-beta"}, dynUsers.UsersInNamespace("beta"))
	require.Empty(t, dynUsers.UsersInNamespace("never-existed"))
	require.Nil(t, dynUsers.UsersInNamespace(""))
}

func TestDeleteUsersInNamespace(t *testing.T) {
	t.Run("removes only matching users", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)

		seeds := []struct {
			id, namespace string
		}{
			{"u-alpha-1", "alpha"},
			{"u-alpha-2", "alpha"},
			{"u-beta", "beta"},
			{"u-unscoped", ""},
		}
		for _, s := range seeds {
			_, hash, identifier, err := createCheapApiKeyAndHash()
			require.NoError(t, err)
			require.NoError(t, dynUsers.CreateUser(s.id, hash, identifier, "", s.namespace, time.Now(), time.Time{}))
		}

		require.NoError(t, dynUsers.DeleteUsersInNamespace("alpha"))

		users, err := dynUsers.GetUsers()
		require.NoError(t, err)
		require.Len(t, users, 2)
		require.NotContains(t, users, "u-alpha-1")
		require.NotContains(t, users, "u-alpha-2")
		require.Contains(t, users, "u-beta")
		require.Contains(t, users, "u-unscoped")
	})

	t.Run("rerun on empty namespace is a no-op", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)

		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("u1", hash, identifier, "", "alpha", time.Now(), time.Time{}))

		require.NoError(t, dynUsers.DeleteUsersInNamespace("alpha"))
		require.NoError(t, dynUsers.DeleteUsersInNamespace("alpha"))
		require.NoError(t, dynUsers.DeleteUsersInNamespace("never-existed"))
	})

	t.Run("frees the user id for re-creation", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)

		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("u1", hash, identifier, "", "alpha", time.Now(), time.Time{}))
		require.NoError(t, dynUsers.DeleteUsersInNamespace("alpha"))

		_, hash2, identifier2, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("u1", hash2, identifier2, "", "alpha", time.Now(), time.Time{}))

		users, err := dynUsers.GetUsers("u1")
		require.NoError(t, err)
		require.NotNil(t, users["u1"])
		require.Equal(t, "alpha", users["u1"].Namespace)
	})

	t.Run("empty namespace argument is rejected", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		require.Error(t, dynUsers.DeleteUsersInNamespace(""))
	})
}

// seedUser creates a dynamic user with a real API key and returns the decoded
// login key + identifier, so a test can prove the credential actually survives
// snapshot/restore by authenticating with it (a far stronger check than reading
// the GetUsers map). userId is the storage key: bare on a non-namespaced
// cluster, MakeUserKey("id","ns") on a namespaced one.
func seedUser(t *testing.T, u *DBUser, userId, namespace string) (login, identifier string) {
	t.Helper()
	apiKey, hash, ident, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, u.CreateUser(userId, hash, ident, "", namespace, time.Now(), time.Time{}))
	login, _, err = keys.DecodeApiKey(apiKey)
	require.NoError(t, err)
	return login, ident
}

func requireLogin(t *testing.T, u *DBUser, login, identifier, wantUserId, wantNamespace string) {
	t.Helper()
	p, err := u.ValidateAndExtract(login, identifier)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Equal(t, wantUserId, p.Username)
	require.Equal(t, wantNamespace, p.Namespace)
}

func requireNoLogin(t *testing.T, u *DBUser, login, identifier string) {
	t.Helper()
	p, err := u.ValidateAndExtract(login, identifier)
	require.Error(t, err)
	require.Nil(t, p)
}

// TestSnapshotRestore_IncludeUsers_NonNamespaced: the includeUsers backup path
// on a flat cluster. Snapshot(subset) must ship ONLY the selected users; the
// excluded user's credentials must not travel and must not authenticate after
// restore. This is the assertion that fails if filterDBUserData stops filtering.
func TestSnapshotRestore_IncludeUsers_NonNamespaced(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	login1, ident1 := seedUser(t, src, "u1", "")
	loginExcluded, identExcluded := seedUser(t, src, "u2", "")
	login3, ident3 := seedUser(t, src, "u3", "")

	snap, err := src.Snapshot("u1", "u3")
	require.NoError(t, err)

	dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, dst.Restore(snap, false))

	users, err := dst.GetUsers()
	require.NoError(t, err)
	require.Len(t, users, 2)
	require.Contains(t, users, "u1")
	require.Contains(t, users, "u3")

	requireLogin(t, dst, login1, ident1, "u1", "")
	requireLogin(t, dst, login3, ident3, "u3", "")

	require.NotContains(t, users, "u2")
	requireNoLogin(t, dst, loginExcluded, identExcluded)
}

// TestSnapshotRestore_IncludeUsers_Namespaced: the includeUsers backup path on a
// namespaced cluster, where users are stored under their qualified id
// (MakeUserKey -> "ns:id") with User.Namespace set. Covers both restore modes:
// graduation (stripNamespaces=true -> bare id, namespace cleared) and an
// ordinary restore (stripNamespaces=false -> qualified id, namespace kept). A
// user from a non-selected namespace must never appear.
func TestSnapshotRestore_IncludeUsers_Namespaced(t *testing.T) {
	tests := []struct {
		name            string
		stripNamespaces bool
		wantNamespace   string
	}{
		{name: "graduation strips the namespace", stripNamespaces: true, wantNamespace: ""},
		{name: "ordinary restore preserves the namespace", stripNamespaces: false, wantNamespace: "ns1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wantID := func(short string) string {
				if tc.stripNamespaces {
					return short
				}
				return MakeUserKey(short, "ns1")
			}

			src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
			require.NoError(t, err)

			login1, ident1 := seedUser(t, src, MakeUserKey("u1", "ns1"), "ns1")
			login2, ident2 := seedUser(t, src, MakeUserKey("u2", "ns1"), "ns1")
			loginOther, identOther := seedUser(t, src, MakeUserKey("u3", "ns2"), "ns2")

			snap, err := src.Snapshot(MakeUserKey("u1", "ns1"), MakeUserKey("u2", "ns1"))
			require.NoError(t, err)

			dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
			require.NoError(t, err)
			require.NoError(t, dst.Restore(snap, tc.stripNamespaces))

			users, err := dst.GetUsers()
			require.NoError(t, err)
			require.Len(t, users, 2)
			require.Contains(t, users, wantID("u1"))
			require.Contains(t, users, wantID("u2"))
			require.Equal(t, tc.wantNamespace, users[wantID("u1")].Namespace)

			requireLogin(t, dst, login1, ident1, wantID("u1"), tc.wantNamespace)
			requireLogin(t, dst, login2, ident2, wantID("u2"), tc.wantNamespace)

			require.NotContains(t, users, MakeUserKey("u3", "ns2"))
			require.NotContains(t, users, "u3")
			requireNoLogin(t, dst, loginOther, identOther)
		})
	}
}

// TestSnapshot_IncludeUsers_RejectsUnknownID: selecting a user that does not
// exist must fail loudly at snapshot time rather than ship an incomplete backup
// that silently drops the missing id.
func TestSnapshot_IncludeUsers_RejectsUnknownID(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	seedUser(t, src, "u1", "")

	_, err = src.Snapshot("u1", "ghost")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ghost")
}

// TestSnapshotRestore_IncludeUsers_GraduationAliasCollision: includeUsers
// spanning two namespaces whose users share a short id. After the graduation
// strip both collapse to the same bare id; restore must fail closed rather than
// silently overwrite one user's credentials with the other's, and the target's
// existing users must survive the rejected restore.
func TestSnapshotRestore_IncludeUsers_GraduationAliasCollision(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	seedUser(t, src, MakeUserKey("alice", "ns1"), "ns1")
	seedUser(t, src, MakeUserKey("alice", "ns2"), "ns2")

	snap, err := src.Snapshot(MakeUserKey("alice", "ns1"), MakeUserKey("alice", "ns2"))
	require.NoError(t, err)

	dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	loginIncumbent, identIncumbent := seedUser(t, dst, "incumbent", "")

	err = dst.Restore(snap, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "alias")

	users, err := dst.GetUsers()
	require.NoError(t, err)
	require.Contains(t, users, "incumbent")
	require.NotContains(t, users, "alice")
	requireLogin(t, dst, loginIncumbent, identIncumbent, "incumbent", "")
}

// TestValidateNamespaceStrip: the dry-run must return exactly the error a
// real Restore(snap, true) would hit — backup restore uses it to reject a
// doomed restore at scheduling time. It is a package function with no user
// store at all, mirroring the scheduler on clusters where dynamic users are
// disabled yet a restored snapshot would still be applied.
func TestValidateNamespaceStrip(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	seedUser(t, src, MakeUserKey("alice", "ns1"), "ns1")
	seedUser(t, src, MakeUserKey("alice", "ns2"), "ns2")
	seedUser(t, src, MakeUserKey("bob", "ns2"), "ns2")

	colliding, err := src.Snapshot(MakeUserKey("alice", "ns1"), MakeUserKey("alice", "ns2"))
	require.NoError(t, err)
	clean, err := src.Snapshot(MakeUserKey("alice", "ns1"), MakeUserKey("bob", "ns2"))
	require.NoError(t, err)

	t.Run("CollidingSnapshotErrors", func(t *testing.T) {
		err := ValidateNamespaceStrip(colliding)
		require.Error(t, err)
		require.Contains(t, err.Error(), "alias")
	})

	t.Run("CleanSnapshotPasses", func(t *testing.T) {
		require.NoError(t, ValidateNamespaceStrip(clean))
	})

	t.Run("EmptySnapshotIsNoOp", func(t *testing.T) {
		require.NoError(t, ValidateNamespaceStrip(nil))
	})

	t.Run("MalformedSnapshotErrors", func(t *testing.T) {
		require.Error(t, ValidateNamespaceStrip([]byte("{")))
	})

	// Backup restore validates both blobs before either store is mutated, and the
	// version check is the user blob's only validation when the strip is off.
	t.Run("WrongVersionErrors", func(t *testing.T) {
		versionTests := []struct {
			name     string
			validate func([]byte) error
		}{
			{name: "with strip", validate: ValidateNamespaceStrip},
			{name: "without strip", validate: func(b []byte) error { return ValidateSnapshot(b, false) }},
		}
		for _, vt := range versionTests {
			t.Run(vt.name, func(t *testing.T) {
				snap, err := json.Marshal(DBUserSnapshot{Version: SnapshotVersion + 1})
				require.NoError(t, err)
				err = vt.validate(snap)
				require.Error(t, err)
				require.Contains(t, err.Error(), "invalid snapshot version")
			})
		}
	})

	// Without the strip there is nothing to collide, because the ids keep their namespace prefix.
	t.Run("CollidingSnapshotPassesWithoutStrip", func(t *testing.T) {
		require.NoError(t, ValidateSnapshot(colliding, false))
	})
}

// TestReferencedNamespaces pins which namespaces a backup's user blob is
// checked against on a target with namespaces on: the explicit field only. A
// user written before the field existed carries its namespace on the id alone
// and is not read.
func TestReferencedNamespaces(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	seedUser(t, src, MakeUserKey("alice", "ns1"), "ns1")
	seedUser(t, src, MakeUserKey("bob", "ns2"), "ns2")
	seedUser(t, src, "carol", "")
	// A user written before the Namespace field existed carries its namespace
	// on the id alone.
	seedUser(t, src, MakeUserKey("dave", "ns3"), "")

	tests := []struct {
		name string
		snap func(t *testing.T) []byte
		want []string
	}{
		{
			name: "namespace field is preferred",
			snap: func(t *testing.T) []byte {
				b, err := src.Snapshot(MakeUserKey("alice", "ns1"), MakeUserKey("bob", "ns2"))
				require.NoError(t, err)
				return b
			},
			want: []string{"ns1", "ns2"},
		},
		{
			name: "a pre-field user's qualified id is not read",
			snap: func(t *testing.T) []byte {
				b, err := src.Snapshot(MakeUserKey("dave", "ns3"))
				require.NoError(t, err)
				return b
			},
		},
		{
			name: "unqualified users yield nothing",
			snap: func(t *testing.T) []byte {
				b, err := src.Snapshot("carol")
				require.NoError(t, err)
				return b
			},
		},
		{
			name: "empty snapshot yields nothing",
			snap: func(t *testing.T) []byte { return nil },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ReferencedNamespaces(tt.snap(t))
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}

	t.Run("WrongVersionErrors", func(t *testing.T) {
		snap, err := json.Marshal(DBUserSnapshot{Version: SnapshotVersion + 1})
		require.NoError(t, err)
		_, err = ReferencedNamespaces(snap)
		require.Error(t, err)
	})
}

// Restore authorization must see every user id the blob writes, including one
// held only by a credential map.
func TestSnapshotUserIDs(t *testing.T) {
	blob := func(t *testing.T, data dbUserdata) []byte {
		b, err := json.Marshal(DBUserSnapshot{Data: data, Version: SnapshotVersion})
		require.NoError(t, err)
		return b
	}
	tests := []struct {
		name string
		data dbUserdata
		want []string
	}{
		{
			name: "users are listed sorted",
			data: dbUserdata{Users: map[string]*User{"ns1:bob": {Id: "ns1:bob"}, "alice": {Id: "alice"}}},
			want: []string{"alice", "ns1:bob"},
		},
		{
			name: "an id held only by another map is listed",
			data: dbUserdata{
				Users:                   map[string]*User{"alice": {Id: "alice"}},
				SecureKeyStorageById:    map[string]string{"bob": "hash"},
				IdToIdentifier:          map[string]string{"carol": "ident-c"},
				IdentifierToId:          map[string]string{"ident-d": "dave"},
				UserKeyRevoked:          map[string]struct{}{"erin": {}},
				ImportedApiKeysWeakHash: map[string][sha256.Size]byte{"frank": {}},
			},
			want: []string{"alice", "bob", "carol", "dave", "erin", "frank"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SnapshotUserIDs(blob(t, tt.data))
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("an empty snapshot lists nothing", func(t *testing.T) {
		got, err := SnapshotUserIDs(nil)
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("a wrong version fails", func(t *testing.T) {
		snap, err := json.Marshal(DBUserSnapshot{Version: SnapshotVersion + 1})
		require.NoError(t, err)
		_, err = SnapshotUserIDs(snap)
		require.Error(t, err)
	})
}

func TestRequireReferencedNamespacesExist(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	seedUser(t, src, MakeUserKey("alice", "ns1"), "ns1")

	activeBlob := func(t *testing.T) []byte {
		t.Helper()
		b, err := src.Snapshot(MakeUserKey("alice", "ns1"))
		require.NoError(t, err)
		return b
	}

	tests := []struct {
		name    string
		blob    []byte
		states  map[string]cmd.NamespaceState
		wantErr bool
		wantMsg string
	}{
		{
			name:   "all referenced namespaces active",
			blob:   activeBlob(t),
			states: map[string]cmd.NamespaceState{"ns1": cmd.NamespaceStateActive},
		},
		{
			name:    "one deleting namespace errors",
			blob:    activeBlob(t),
			states:  map[string]cmd.NamespaceState{"ns1": cmd.NamespaceStateDeleting},
			wantErr: true,
			wantMsg: "ns1",
		},
		{
			name:    "one missing namespace errors",
			blob:    activeBlob(t),
			states:  map[string]cmd.NamespaceState{},
			wantErr: true,
			wantMsg: "ns1",
		},
		{
			name:    "malformed blob errors",
			blob:    []byte("{bad"),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ns := namespaces.NewMockExisterInState(t, tt.states)
			err := RequireReferencedNamespacesExist(tt.blob, ns)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			if tt.wantMsg != "" {
				assert.Contains(t, err.Error(), tt.wantMsg)
			}
		})
	}
}

// TestSnapshotRestore_IncludeUsers_RestoreReplacesTarget: restoring an
// includeUsers subset REPLACES the target's user store, it does not merge. An
// incumbent user in the target is wiped, so stale credentials cannot linger
// past a restore.
func TestSnapshotRestore_IncludeUsers_RestoreReplacesTarget(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	login1, ident1 := seedUser(t, src, "u1", "")

	snap, err := src.Snapshot("u1")
	require.NoError(t, err)

	dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	loginIncumbent, identIncumbent := seedUser(t, dst, "incumbent", "")

	require.NoError(t, dst.Restore(snap, false))

	users, err := dst.GetUsers()
	require.NoError(t, err)
	require.Len(t, users, 1)
	require.Contains(t, users, "u1")
	require.NotContains(t, users, "incumbent")

	requireLogin(t, dst, login1, ident1, "u1", "")
	requireNoLogin(t, dst, loginIncumbent, identIncumbent)
}

// TestSnapshotRestore_IncludeUsers_PreservesStatus: deactivation and key
// revocation must survive an includeUsers backup, or a restore would silently
// re-enable a disabled credential.
func TestSnapshotRestore_IncludeUsers_PreservesStatus(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	loginActive, identActive := seedUser(t, src, "active", "")
	loginDeact, identDeact := seedUser(t, src, "deactivated", "")
	require.NoError(t, src.DeactivateUser("deactivated", true)) // revoke the key too

	snap, err := src.Snapshot("active", "deactivated")
	require.NoError(t, err)

	dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, dst.Restore(snap, false))

	users, err := dst.GetUsers()
	require.NoError(t, err)
	require.True(t, users["active"].Active)
	require.False(t, users["deactivated"].Active)

	requireLogin(t, dst, loginActive, identActive, "active", "")
	requireNoLogin(t, dst, loginDeact, identDeact)
}

// TestSnapshotRestore_IncludeUsers_ImportedKey: imported (static) keys are never
// namespaced and are carried through the strip wholesale. An imported user
// selected by includeUsers must still validate after a graduation restore,
// alongside a stripped namespaced dynamic user.
func TestSnapshotRestore_IncludeUsers_ImportedKey(t *testing.T) {
	src, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	seedUser(t, src, MakeUserKey("u1", "ns1"), "ns1")
	importedKey := "imported-static-key"
	require.NoError(t, src.CreateUserWithKey("svc", importedKey[:3], sha256.Sum256([]byte(importedKey)), time.Now()))

	snap, err := src.Snapshot(MakeUserKey("u1", "ns1"), "svc")
	require.NoError(t, err)

	dst, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, dst.Restore(snap, true)) // graduation strip

	p, err := dst.ValidateImportedKey(importedKey)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Equal(t, "svc", p.Username)

	users, err := dst.GetUsers()
	require.NoError(t, err)
	require.Contains(t, users, "u1")
	require.Contains(t, users, "svc")
}

func TestRestoreIncompleteData(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	snapShot, err := dynUsers.Snapshot()
	require.NoError(t, err)

	var root map[string]interface{}
	require.NoError(t, json.Unmarshal(snapShot, &root))
	if data, ok := root["Data"].(map[string]interface{}); ok {
		delete(data, "ImportedApiKeysWeakHash")
	}
	snapShot, err = json.Marshal(root)
	require.NoError(t, err)

	dynUsers2, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	err = dynUsers2.Restore(snapShot, false)
	require.NoError(t, err)

	importedApiKey := "importedApiKey"
	userId := "user"
	createdAt := time.Now().Add(-time.Hour)
	require.NoError(t, dynUsers2.CreateUserWithKey(userId, importedApiKey[:3], sha256.Sum256([]byte(importedApiKey)), createdAt))
	user, err := dynUsers2.GetUsers(userId)
	require.NoError(t, err)
	require.Equal(t, user[userId].Id, userId)
}

func TestListAllUsers(t *testing.T) {
	dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
	require.NoError(t, err)

	// create users in different namespaces
	_, hash1, identifier1, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers.CreateUser("ns1:user", hash1, identifier1, "", "ns1", time.Now(), time.Time{}))

	_, hash2, identifier2, err := createCheapApiKeyAndHash()
	require.NoError(t, err)
	require.NoError(t, dynUsers.CreateUser("ns2:user", hash2, identifier2, "", "ns2", time.Now(), time.Time{}))

	users := dynUsers.ListAllUsers()

	require.Len(t, users, 2)
	require.Contains(t, users, "ns1:user")
	require.Contains(t, users, "ns2:user")
}

func TestExportUsers(t *testing.T) {
	t.Run("strong key user yields a credential record", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user", hash, identifier, "abc", "", time.Now(), time.Time{}))
		expiresAt := time.Now().Add(time.Hour)
		dynUsers.data.Users["user"].ExpiresAt = expiresAt

		records, err := dynUsers.ExportUsers()
		require.NoError(t, err)

		rec := records["user"]
		require.Equal(t, dbuser.ExportStatusExported, rec.Status)
		require.NotNil(t, rec.SecureHash)
		require.Equal(t, hash, *rec.SecureHash)
		require.Equal(t, identifier, rec.UserIdentifier)
		require.Equal(t, "abc", rec.ApiKeyFirstLetters)
		require.True(t, rec.Active)
		require.Equal(t, expiresAt, rec.ExpiresAt)
	})

	t.Run("user with no stored hash fails the whole export", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("healthy", hash, identifier, "", "", time.Now(), time.Time{}))
		_, hash2, identifier2, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("broken", hash2, identifier2, "", "", time.Now(), time.Time{}))
		// No write path drops a hash, so corrupt the store directly.
		delete(dynUsers.data.SecureKeyStorageById, "broken")

		records, err := dynUsers.ExportUsers()
		require.ErrorContains(t, err, `exporting user "broken"`)
		require.Nil(t, records)

		records, err = dynUsers.ExportUsers("broken")
		require.ErrorContains(t, err, `exporting user "broken"`)
		require.Nil(t, records)

		records, err = dynUsers.ExportUsers("healthy")
		require.NoError(t, err)
		require.Equal(t, dbuser.ExportStatusExported, records["healthy"].Status)
	})

	t.Run("imported key user yields sentinel with reason imported_key", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUserWithKey("user", "abc", sha256.Sum256([]byte("key")), time.Now()))

		records, err := dynUsers.ExportUsers()
		require.NoError(t, err)

		rec := records["user"]
		require.Equal(t, dbuser.ExportStatusImportedKey, rec.Status)
		require.Nil(t, rec.SecureHash)
	})

	t.Run("revoked strong key user yields sentinel with reason revoked", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user", hash, identifier, "", "", time.Now(), time.Time{}))
		require.NoError(t, dynUsers.DeactivateUser("user", true))

		records, err := dynUsers.ExportUsers()
		require.NoError(t, err)

		rec := records["user"]
		require.Equal(t, dbuser.ExportStatusRevoked, rec.Status)
		require.Nil(t, rec.SecureHash)
	})

	t.Run("deactivated user carried with active false", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user", hash, identifier, "", "", time.Now(), time.Time{}))
		require.NoError(t, dynUsers.DeactivateUser("user", false))

		records, err := dynUsers.ExportUsers()
		require.NoError(t, err)

		rec := records["user"]
		// A deactivated (not revoked) user keeps its hash so import can reproduce it.
		require.Equal(t, dbuser.ExportStatusExported, rec.Status)
		require.NotNil(t, rec.SecureHash)
		require.False(t, rec.Active)
	})

	t.Run("unknown requested id is omitted not errored", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)

		records, err := dynUsers.ExportUsers("does-not-exist")
		require.NoError(t, err)
		require.Empty(t, records)
	})
}

func TestCreateUserIdentifierInvariant(t *testing.T) {
	t.Run("same identifier to a different user id is refused with ErrUserIdentifierExists", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user1", hash, identifier, "", "", time.Now(), time.Time{}))

		err = dynUsers.CreateUser("user2", "different-hash", identifier, "", "", time.Now(), time.Time{})
		require.ErrorIs(t, err, ErrUserIdentifierExists)

		// The clobber wrote nothing: user2 must not exist and the identifier must
		// still bind to user1 (not the rejected user2).
		users, err := dynUsers.GetUsers("user1", "user2")
		require.NoError(t, err)
		require.Contains(t, users, "user1")
		require.NotContains(t, users, "user2")

		dynUsers.lock.RLock()
		require.Equal(t, "user1", dynUsers.data.IdentifierToId[identifier])
		_, hasUser2Hash := dynUsers.data.SecureKeyStorageById["user2"]
		dynUsers.lock.RUnlock()
		require.False(t, hasUser2Hash)
	})

	t.Run("same identifier to the same user id is idempotent", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user1", hash, identifier, "", "", time.Now(), time.Time{}))

		// Re-applying the same userId succeeds, as RAFT log replay and a repeat import need.
		require.NoError(t, dynUsers.CreateUser("user1", hash, identifier, "", "", time.Now(), time.Time{}))
	})

	t.Run("same user id with a different identifier is refused with ErrUserExists", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		_, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user1", hash, identifier, "", "", time.Now(), time.Time{}))

		_, otherHash, otherIdentifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		err = dynUsers.CreateUser("user1", otherHash, otherIdentifier, "", "", time.Now(), time.Time{})
		require.ErrorIs(t, err, ErrUserExists)

		// The rejected create wrote nothing: the stored credential is the original
		// one and the rejected identifier is not left dangling in IdentifierToId.
		dynUsers.lock.RLock()
		defer dynUsers.lock.RUnlock()
		require.Equal(t, hash, dynUsers.data.SecureKeyStorageById["user1"])
		require.Equal(t, identifier, dynUsers.data.IdToIdentifier["user1"])
		require.Equal(t, identifier, dynUsers.data.Users["user1"].InternalIdentifier)
		require.Equal(t, "user1", dynUsers.data.IdentifierToId[identifier])
		require.NotContains(t, dynUsers.data.IdentifierToId, otherIdentifier)
	})

	t.Run("create clears the verified key cache", func(t *testing.T) {
		dynUsers, err := NewDBUser(t.TempDir(), false, log, activeExister{})
		require.NoError(t, err)
		apiKey, hash, identifier, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user1", hash, identifier, "", "", time.Now(), time.Time{}))

		randomKey, _, err := keys.DecodeApiKey(apiKey)
		require.NoError(t, err)
		_, err = dynUsers.ValidateAndExtract(randomKey, identifier)
		require.NoError(t, err)
		_, cached := dynUsers.memoryOnlyData.weakKeyStorageById.Load("user1")
		require.True(t, cached, "a successful login must populate the cache, else the assertion below is vacuous")

		// The cache entry is bound to the hash it was verified against, so a
		// re-create must drop it rather than reject the newly stored credential.
		_, newHash, _, err := createCheapApiKeyAndHash()
		require.NoError(t, err)
		require.NoError(t, dynUsers.CreateUser("user1", newHash, identifier, "", "", time.Now(), time.Time{}))

		_, cached = dynUsers.memoryOnlyData.weakKeyStorageById.Load("user1")
		require.False(t, cached)
	})
}

// A login cached against a key that changed after the snapshot must not
// shadow the restored key.
func TestRestoreAcceptsRestoredKeyAfterCachedLogin(t *testing.T) {
	const userId = "id"

	tests := []struct {
		name   string
		mutate func(t *testing.T, dynUsers *DBUser, identifier string) (key, newIdentifier string)
	}{
		{
			name: "unchanged user",
			mutate: func(t *testing.T, dynUsers *DBUser, identifier string) (string, string) {
				return "", ""
			},
		},
		{
			name: "rotated key",
			mutate: func(t *testing.T, dynUsers *DBUser, identifier string) (string, string) {
				apiKey, hash, newIdentifier, err := createCheapApiKeyAndHash()
				require.NoError(t, err)
				require.NoError(t, dynUsers.RotateKey(userId, apiKey[:3], hash, identifier, newIdentifier))
				key, _, err := keys.DecodeApiKey(apiKey)
				require.NoError(t, err)
				return key, newIdentifier
			},
		},
		{
			name: "deleted and recreated user",
			mutate: func(t *testing.T, dynUsers *DBUser, identifier string) (string, string) {
				require.NoError(t, dynUsers.DeleteUser(userId))
				apiKey, hash, newIdentifier, err := createCheapApiKeyAndHash()
				require.NoError(t, err)
				require.NoError(t, dynUsers.CreateUser(userId, hash, newIdentifier, "", "", time.Now(), time.Time{}))
				key, _, err := keys.DecodeApiKey(apiKey)
				require.NoError(t, err)
				return key, newIdentifier
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dynUsers, err := NewDBUser(t.TempDir(), true, log, activeExister{})
			require.NoError(t, err)

			apiKey, hash, identifier, err := createCheapApiKeyAndHash()
			require.NoError(t, err)
			require.NoError(t, dynUsers.CreateUser(userId, hash, identifier, "", "", time.Now(), time.Time{}))
			key, _, err := keys.DecodeApiKey(apiKey)
			require.NoError(t, err)

			snapshot, err := dynUsers.Snapshot()
			require.NoError(t, err)

			if newKey, newIdentifier := tt.mutate(t, dynUsers, identifier); newKey != "" {
				_, err := dynUsers.ValidateAndExtract(newKey, newIdentifier)
				require.NoError(t, err)
			}

			require.NoError(t, dynUsers.Restore(snapshot, false))

			principal, err := dynUsers.ValidateAndExtract(key, identifier)
			require.NoError(t, err)
			require.Equal(t, userId, principal.Username)
		})
	}
}

func TestValidateImportedKey_Expiry(t *testing.T) {
	const userId, token = "user", "imported-key"
	dyn, err := NewDBUser(t.TempDir(), true, log, activeExister{})
	require.NoError(t, err)
	require.NoError(t, dyn.CreateUserWithKey(userId, token[:3], sha256.Sum256([]byte(token)), time.Now()))
	dyn.data.Users[userId].ExpiresAt = time.Now().Add(-time.Hour)
	lastUsedBefore := dyn.data.Users[userId].LastUsedAt

	principal, err := dyn.ValidateImportedKey(token)
	require.ErrorIs(t, err, ErrUserExpired)
	require.Nil(t, principal)
	require.Equal(t, lastUsedBefore, dyn.data.Users[userId].LastUsedAt)
}
