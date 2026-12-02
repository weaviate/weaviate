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

package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/backup"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/config"
)

func Test_CoordinatedBackup(t *testing.T) {
	t.Parallel()
	var (
		backendName = "s3"
		any         = mock.Anything
		backupID    = "1"
		ctx         = context.Background()
		nodes       = []string{"N1", "N2"}
		classes     = []string{"Class-A", "Class-B"}
		now         = time.Now().UTC()
		creq        = &Request{
			Method:      OpCreate,
			ID:          backupID,
			Backend:     backendName,
			Classes:     classes,
			Duration:    _BookingPeriod,
			Compression: Compression{Level: GzipDefaultCompression, CPUPercentage: DefaultCPUPercentage},
		}
		cresp        = &CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: 1}
		sReq         = &StatusRequest{OpCreate, backupID, backendName, "", "", "", "", nil}
		sresp        = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpCreate}
		abortReq     = &AbortRequest{OpCreate, backupID, backendName, "", "", "", "", nil}
		nodeResolver = newFakeNodeResolver(nodes)
	)

	t.Run("PutMeta", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(nodeResolver)
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)

		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(ErrAny).Once()

		coordinator := *fc.coordinator()
		req := newReq(classes, backendName, backupID)
		store := coordStore{objectStore{fc.backend, req.ID, "", "", ""}}
		err := coordinator.Backup(ctx, store, &req)
		assert.NotNil(t, err)
	})

	t.Run("Success", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(nodeResolver)
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)
		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("Commit", any, nodes[0], sReq).Return(nil)
		fc.client.On("Commit", any, nodes[1], sReq).Return(nil)
		fc.client.On("Status", any, nodes[0], sReq).Return(sresp, nil)
		fc.client.On("Status", any, nodes[1], sReq).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()

		coordinator := *fc.coordinator()
		mockBackendProvider := NewMockBackupBackendProvider(t)
		coordinator.backends = mockBackendProvider
		mockBackendProvider.EXPECT().BackupBackend(backendName, mock.Anything).Return(fc.backend, nil)
		bytes := marshalMeta(backup.BackupDescriptor{Status: backup.Success})
		fc.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bytes, nil).Twice()

		req := newReq(classes, backendName, backupID)
		store := coordStore{objectStore{fc.backend, req.ID, "", "", ""}}
		err := coordinator.Backup(ctx, store, &req)
		assert.Nil(t, err)
		<-fc.backend.doneChan

		got := fc.backend.glMeta
		assert.GreaterOrEqual(t, got.StartedAt, now)
		assert.Greater(t, got.CompletedAt, got.StartedAt)
		want := backup.DistributedBackupDescriptor{
			StartedAt:     got.StartedAt,
			CompletedAt:   got.CompletedAt,
			ID:            backupID,
			Status:        backup.Success,
			Version:       Version,
			ServerVersion: config.ServerVersion,
			Nodes: map[string]*backup.NodeDescriptor{
				nodes[0]: {
					Classes: classes,
					Status:  backup.Success,
				},
				nodes[1]: {
					Classes: classes,
					Status:  backup.Success,
				},
			},
			Leader:          nodes[0],
			CompressionType: backup.CompressionGZIP,
		}
		assert.Equal(t, want, got)
	})

	t.Run("SuccessOnShardsEmptyPhysical", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(nodeResolver)
		fc.selector.On("Shards", ctx, classes[0]).Return([]string{}, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)
		fc.client.On("Abort", any, any, any).Return(nil)

		oneClassReq := &Request{
			Method:   OpCreate,
			ID:       backupID,
			Backend:  backendName,
			Classes:  []string{classes[1]},
			Duration: _BookingPeriod,
			Compression: Compression{
				Level:         GzipDefaultCompression,
				CPUPercentage: DefaultCPUPercentage,
			},
		}

		twoClassesReqcreq := &Request{
			Method:   OpCreate,
			ID:       backupID,
			Backend:  backendName,
			Classes:  classes[:],
			Duration: _BookingPeriod,
			Compression: Compression{
				Level:         GzipDefaultCompression,
				CPUPercentage: DefaultCPUPercentage,
			},
		}
		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == twoClassesReqcreq.Method && r.ID == twoClassesReqcreq.ID && r.Backend == twoClassesReqcreq.Backend &&
				len(r.Classes) == len(twoClassesReqcreq.Classes) && r.Duration == twoClassesReqcreq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == oneClassReq.Method && r.ID == oneClassReq.ID && r.Backend == oneClassReq.Backend &&
				len(r.Classes) == len(oneClassReq.Classes) && r.Duration == oneClassReq.Duration
		})).Return(cresp, nil)
		fc.client.On("Commit", any, nodes[0], sReq).Return(nil)
		fc.client.On("Commit", any, nodes[1], sReq).Return(nil)
		fc.client.On("Status", any, nodes[0], sReq).Return(sresp, nil)
		fc.client.On("Status", any, nodes[1], sReq).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()

		coordinator := *fc.coordinator()
		mockBackendProvider := NewMockBackupBackendProvider(t)
		coordinator.backends = mockBackendProvider
		mockBackendProvider.EXPECT().BackupBackend(backendName, mock.Anything).Return(fc.backend, nil)
		bytes := marshalMeta(backup.BackupDescriptor{Status: backup.Success})
		fc.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(bytes, nil).Twice()

		req := newReq(classes, backendName, backupID)
		store := coordStore{objectStore{fc.backend, req.ID, "", "", ""}}
		err := coordinator.Backup(ctx, store, &req)
		assert.Nil(t, err)
		<-fc.backend.doneChan

		got := fc.backend.glMeta
		assert.GreaterOrEqual(t, got.StartedAt, now)
		assert.Greater(t, got.CompletedAt, got.StartedAt)
		want := backup.DistributedBackupDescriptor{
			StartedAt:     got.StartedAt,
			CompletedAt:   got.CompletedAt,
			ID:            backupID,
			Status:        backup.Success,
			Version:       Version,
			ServerVersion: config.ServerVersion,
			Nodes: map[string]*backup.NodeDescriptor{
				nodes[0]: {
					Classes: twoClassesReqcreq.Classes,
					Status:  backup.Success,
				},
				nodes[1]: {
					Classes: oneClassReq.Classes,
					Status:  backup.Success,
				},
			},
			Leader:          nodes[0],
			CompressionType: backup.CompressionGZIP,
		}
		assert.Equal(t, want, got)
	})

	t.Run("CanCommit", func(t *testing.T) {
		t.Parallel()

		fc := newFakeCoordinator(nodeResolver)
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)

		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(&CanCommitResponse{}, nil)
		fc.client.On("Abort", any, nodes[0], abortReq).Return(ErrAny)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)

		coordinator := *fc.coordinator()
		req := newReq(classes, backendName, backupID)
		store := coordStore{objectStore: objectStore{fc.backend, req.ID, "", "", ""}}
		err := coordinator.Backup(ctx, store, &req)
		assert.ErrorIs(t, err, errCannotCommit)
		assert.Contains(t, err.Error(), nodes[1])
	})

	t.Run("NodeDown", func(t *testing.T) {
		t.Parallel()
		var (
			fc          = newFakeCoordinator(nodeResolver)
			coordinator = *fc.coordinator()
			req         = newReq(classes, backendName, backupID)
			store       = coordStore{objectStore{fc.backend, req.ID, "", "", ""}}
		)
		coordinator.timeoutNodeDown = 0
		mockBackendProvider := NewMockBackupBackendProvider(t)
		coordinator.backends = mockBackendProvider
		mockBackendProvider.EXPECT().BackupBackend(backendName, mock.Anything).Return(fc.backend, nil)
		fc.backend.On("GetObject", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, backup.ErrNotFound{}).Twice()

		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)

		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("Commit", any, nodes[0], sReq).Return(nil)
		fc.client.On("Commit", any, nodes[1], sReq).Return(nil)
		fc.client.On("Status", any, nodes[0], sReq).Return(sresp, nil)
		fc.client.On("Status", any, nodes[1], sReq).Return(sresp, ErrAny)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()

		fc.client.On("Abort", any, nodes[0], abortReq).Return(nil)
		fc.client.On("Abort", any, nodes[1], abortReq).Return(nil)

		err := coordinator.Backup(ctx, store, &req)
		assert.Nil(t, err)
		<-fc.backend.doneChan

		got := fc.backend.glMeta
		assert.GreaterOrEqual(t, got.StartedAt, now)
		assert.Greater(t, got.CompletedAt, got.StartedAt)
		assert.Contains(t, got.Nodes[nodes[1]].Error, ErrAny.Error())
		want := backup.DistributedBackupDescriptor{
			StartedAt:     got.StartedAt,
			CompletedAt:   got.CompletedAt,
			ID:            backupID,
			Status:        backup.Failed,
			Error:         got.Nodes[nodes[1]].Error,
			Version:       Version,
			ServerVersion: config.ServerVersion,
			Nodes: map[string]*backup.NodeDescriptor{
				nodes[0]: {
					Classes: classes,
					Status:  backup.Success,
				},
				nodes[1]: {
					Classes: classes,
					Status:  backup.Failed,
					Error:   got.Nodes[nodes[1]].Error,
				},
			},
			Leader:          nodes[0],
			CompressionType: backup.CompressionGZIP,
		}
		assert.Equal(t, want, got)
	})

	t.Run("NodeDisconnect", func(t *testing.T) {
		t.Parallel()
		var (
			fc          = newFakeCoordinator(nodeResolver)
			coordinator = *fc.coordinator()
		)
		coordinator.timeoutNodeDown = 0
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)

		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("Commit", any, nodes[0], sReq).Return(ErrAny)
		fc.client.On("Commit", any, nodes[1], sReq).Return(nil)
		fc.client.On("Status", any, nodes[1], sReq).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("PutObject", any, backupID, GlobalBackupFile, any).Return(nil).Twice()

		fc.client.On("Abort", any, nodes[0], abortReq).Return(nil)
		fc.client.On("Abort", any, nodes[1], abortReq).Return(nil)

		req := newReq(classes, backendName, backupID)
		store := coordStore{objectStore: objectStore{fc.backend, req.ID, "", "", ""}}
		err := coordinator.Backup(ctx, store, &req)
		assert.Nil(t, err)
		<-fc.backend.doneChan

		got := fc.backend.glMeta
		assert.GreaterOrEqual(t, got.StartedAt, now)
		assert.Greater(t, got.CompletedAt, got.StartedAt)
		assert.Contains(t, got.Nodes[nodes[0]].Error, ErrAny.Error())
		want := backup.DistributedBackupDescriptor{
			StartedAt:     got.StartedAt,
			CompletedAt:   got.CompletedAt,
			ID:            backupID,
			Status:        backup.Failed,
			Error:         got.Nodes[nodes[0]].Error,
			Version:       Version,
			ServerVersion: config.ServerVersion,
			Nodes: map[string]*backup.NodeDescriptor{
				nodes[1]: {
					Classes: classes,
					Status:  "",
				},
				nodes[0]: {
					Classes: classes,
					Status:  backup.Failed,
					Error:   got.Nodes[nodes[0]].Error,
				},
			},
			Leader:          nodes[0],
			CompressionType: backup.CompressionGZIP,
		}
		assert.Equal(t, want, got)
	})
}

func TestCoordinatedRestore(t *testing.T) {
	t.Parallel()
	var (
		now          = time.Now().UTC()
		backendName  = "s3"
		any          = mock.Anything
		backupID     = "1"
		path         = "backups/1"
		ctx          = context.Background()
		nodes        = []string{"N1", "N2"}
		classes      = []string{"Class-A", "Class-B"}
		nodeResolver = newFakeNodeResolver(nodes)
		genReq       = func() *backup.DistributedBackupDescriptor {
			return &backup.DistributedBackupDescriptor{
				StartedAt:     now,
				CompletedAt:   now.Add(time.Second).UTC(),
				ID:            backupID,
				Status:        backup.Success,
				Version:       Version,
				ServerVersion: config.ServerVersion,
				Nodes: map[string]*backup.NodeDescriptor{
					nodes[0]: {
						Classes: classes,
						Status:  backup.Success,
					},
					nodes[1]: {
						Classes: classes,
						Status:  backup.Success,
					},
				},
			}
		}
		creq = &Request{
			Method:   OpRestore,
			ID:       backupID,
			Backend:  backendName,
			Classes:  classes,
			Duration: _BookingPeriod,
			Compression: Compression{
				Level:         GzipDefaultCompression,
				CPUPercentage: DefaultCPUPercentage,
			},
		}
		cresp    = &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}
		sReq     = &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
		sresp    = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
		abortReq = mock.MatchedBy(func(r *AbortRequest) bool {
			return r.Method == OpRestore && r.ID == backupID && r.Backend == backendName && r.AttemptID != ""
		})
	)

	t.Run("Success", func(t *testing.T) {
		t.Parallel()
		fc := newFakeCoordinator(nodeResolver)
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes, nil)

		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)

		fc.client.On("Commit", any, nodes[0], sReq).Return(nil)
		fc.client.On("Commit", any, nodes[1], sReq).Return(nil)
		fc.client.On("Status", any, nodes[0], sReq).Return(sresp, nil)
		fc.client.On("Status", any, nodes[1], sReq).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		// Mock GetObject for cancellation check (no existing restore in progress)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		// PutMeta is called 3 times: initial (TRANSFERRING), Finalizing, and final (SUCCESS)
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil).Times(3)

		coordinator := *fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}

		req := newReq([]string{}, backendName, "")
		err := coordinator.Restore(ctx, store, &req, genReq(), nil, rolesAndUsersBlobs{})
		assert.Nil(t, err)
	})

	t.Run("CanCommit", func(t *testing.T) {
		t.Parallel()

		fc := newFakeCoordinator(nodeResolver)
		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(&CanCommitResponse{}, nil)
		fc.backend.On("HomeDir", mock.Anything, mock.Anything, mock.Anything).Return(path)
		// Mock GetObject for cancellation check (no existing restore in progress)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fc.client.On("Abort", any, nodes[0], abortReq).Return(nil)

		coordinator := *fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{}, backendName, "")
		err := coordinator.Restore(ctx, store, &req, genReq(), nil, rolesAndUsersBlobs{})
		assert.ErrorIs(t, err, errCannotCommit)
		assert.Contains(t, err.Error(), nodes[1])
	})

	t.Run("PutInitialMeta", func(t *testing.T) {
		t.Parallel()

		fc := newFakeCoordinator(nodeResolver)
		fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration
		})).Return(cresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		// Mock GetObject for cancellation check (no existing restore in progress)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(ErrAny).Once()
		fc.client.On("Abort", any, nodes[0], abortReq).Return(nil)
		fc.client.On("Abort", any, nodes[1], abortReq).Return(nil)

		coordinator := *fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{}, backendName, "")
		err := coordinator.Restore(ctx, store, &req, genReq(), nil, rolesAndUsersBlobs{})
		assert.ErrorIs(t, err, ErrAny)
		assert.Contains(t, err.Error(), "initial")
	})
}

func TestCoordinatedRestoreWithNodeMapping(t *testing.T) {
	t.Parallel()
	var (
		now         = time.Now().UTC()
		backendName = "s3"
		any         = mock.Anything
		backupID    = "1"
		ctx         = context.Background()
		nodes       = []string{"Old-N1", "Old-N2"}
		newNodes    = []string{"New-N1", "New-N2"}
		classes     = []string{"Dedicated-Class-A", "Dedicated-Class-B"}
		nodeMapping = map[string]string{nodes[0]: newNodes[0], nodes[1]: newNodes[1]}
		genReq      = func() *backup.DistributedBackupDescriptor {
			return &backup.DistributedBackupDescriptor{
				StartedAt:     now,
				CompletedAt:   now.Add(time.Second).UTC(),
				ID:            backupID,
				Status:        backup.Success,
				Version:       Version,
				ServerVersion: config.ServerVersion,
				Nodes: map[string]*backup.NodeDescriptor{
					nodes[0]: {
						Classes: classes,
						Status:  backup.Success,
					},
					nodes[1]: {
						Classes: classes,
						Status:  backup.Success,
					},
				},
				NodeMapping:     nodeMapping,
				CompressionType: backup.CompressionGZIP,
			}
		}
		creq = &Request{
			Method:      OpRestore,
			ID:          backupID,
			Backend:     backendName,
			Classes:     classes,
			NodeMapping: nodeMapping,
			Duration:    _BookingPeriod,
			Compression: Compression{
				Level:         GzipDefaultCompression,
				CPUPercentage: DefaultCPUPercentage,
			},
		}
		cresp = &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}
		sReq  = &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
		sresp = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	)

	t.Run("Success", func(t *testing.T) {
		t.Parallel()

		nodeResolverWithNodeMapping := newFakeNodeResolver(append(nodes, newNodes...))
		fc := newFakeCoordinator(nodeResolverWithNodeMapping)
		fc.selector.On("Shards", ctx, classes[0]).Return(nodes)
		fc.selector.On("Shards", ctx, classes[1]).Return(nodes)

		fc.client.On("CanCommit", any, newNodes[0], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration &&
				len(r.NodeMapping) == len(creq.NodeMapping)
		})).Return(cresp, nil)
		fc.client.On("CanCommit", any, newNodes[1], mock.MatchedBy(func(r *Request) bool {
			return r.Method == creq.Method && r.ID == creq.ID && r.Backend == creq.Backend &&
				len(r.Classes) == len(creq.Classes) && r.Duration == creq.Duration &&
				len(r.NodeMapping) == len(creq.NodeMapping)
		})).Return(cresp, nil)

		fc.client.On("Commit", any, newNodes[0], sReq).Return(nil)
		fc.client.On("Commit", any, newNodes[1], sReq).Return(nil)
		fc.client.On("Status", any, newNodes[0], sReq).Return(sresp, nil)
		fc.client.On("Status", any, newNodes[1], sReq).Return(sresp, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		// Mock GetObject for cancellation check (no existing restore in progress)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		// PutMeta is called 3 times: initial (TRANSFERRING), Finalizing, and final (SUCCESS)
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil).Times(3)

		coordinator := *fc.coordinator()
		descReq := genReq()
		store := coordStore{objectStore{fc.backend, descReq.ID, "", "", ""}}
		req := newReq([]string{}, backendName, "")
		err := coordinator.Restore(ctx, store, &req, descReq, nil, rolesAndUsersBlobs{})
		assert.Nil(t, err)
	})
}

type fakeSelector struct {
	mock.Mock
}

func (s *fakeSelector) Shards(ctx context.Context, class string) ([]string, error) {
	args := s.Called(ctx, class)
	return args.Get(0).([]string), args.Error(1)
}

func (s *fakeSelector) ListClasses(ctx context.Context) []string {
	args := s.Called(ctx)
	return args.Get(0).([]string)
}

func (s *fakeSelector) Backupable(ctx context.Context, classes []string) error {
	args := s.Called(ctx, classes)
	return args.Error(0)
}

type fakeCoordinator struct {
	selector     fakeSelector
	client       fakeClient
	schema       fakeSchemaManger
	backend      *fakeBackend
	log          logrus.FieldLogger
	nodeResolver NodeResolver
	// nil unless a test sets one. A cluster with neither RBAC nor dynamic users
	// has none.
	rolesAndUsers rolesAndUsersRestorer
}

func newFakeCoordinator(resolver NodeResolver) *fakeCoordinator {
	fc := fakeCoordinator{}
	fc.backend = newFakeBackend()
	fc.schema = fakeSchemaManger{}
	logger, _ := test.NewNullLogger()
	fc.log = logger
	fc.nodeResolver = resolver
	return &fc
}

type fakeNodeResolver struct {
	hosts  map[string]string
	leader string
}

func (r *fakeNodeResolver) AllHostnames() []string {
	hosts := make([]string, len(r.hosts))
	count := 0
	for _, host := range r.hosts {
		hosts[count] = host
		count++
	}
	return hosts[:count]
}

func (r *fakeNodeResolver) NodeHostname(nodeName string) (string, bool) {
	return r.hosts[nodeName], true
}

func (r *fakeNodeResolver) NodeCount() int {
	if r.hosts != nil {
		return len(r.hosts)
	}
	return 1
}

func (r *fakeNodeResolver) LeaderID() string {
	return r.leader
}

func (r *fakeNodeResolver) AllNames() []string {
	xs := make([]string, 0, len(r.hosts))
	for k := range r.hosts {
		xs = append(xs, k)
	}
	return xs
}

func newFakeNodeResolver(nodes []string) *fakeNodeResolver {
	hosts := make(map[string]string)
	for _, node := range nodes {
		hosts[node] = node
	}
	leader := ""
	if len(nodes) > 0 {
		leader = nodes[0]
	}
	return &fakeNodeResolver{hosts: hosts, leader: leader}
}

func (fc *fakeCoordinator) coordinator() *coordinator {
	c := newCoordinator(&fc.selector, &fc.client, &fc.schema, fc.log, fc.nodeResolver, nil, fc.rolesAndUsers)
	c.timeoutNextRound = time.Millisecond * 200
	return c
}

type fakeClient struct {
	mock.Mock
}

func (f *fakeClient) CanCommit(ctx context.Context, node string, req *Request) (*CanCommitResponse, error) {
	args := f.Called(ctx, node, req)
	if args.Get(0) != nil {
		return args.Get(0).(*CanCommitResponse), args.Error(1)
	}
	return nil, args.Error(1)
}

func (f *fakeClient) Commit(ctx context.Context, node string, req *StatusRequest) error {
	args := f.Called(ctx, node, req)
	return args.Error(0)
}

func (f *fakeClient) Status(ctx context.Context, node string, req *StatusRequest) (*StatusResponse, error) {
	args := f.Called(ctx, node, req)
	if args.Get(0) != nil {
		return args.Get(0).(*StatusResponse), args.Error(1)
	}
	return nil, args.Error(1)
}

func (f *fakeClient) Abort(ctx context.Context, node string, req *AbortRequest) error {
	args := f.Called(ctx, node, req)
	return args.Error(0)
}

func newReq(classes []string, backendName, backupID string) Request {
	return Request{
		ID:      backupID,
		Backend: backendName,
		Classes: classes,
		Compression: Compression{
			Level:         GzipDefaultCompression,
			CPUPercentage: DefaultCPUPercentage,
		},
	}
}

func TestCoordinatorCommitCancellation(t *testing.T) {
	t.Parallel()
	var (
		backendName  = "s3"
		backupID     = "test-backup"
		ctx          = context.Background()
		nodes        = []string{"N1", "N2"}
		nodeResolver = newFakeNodeResolver(nodes)
		any          = mock.Anything
	)

	t.Run("DetectCancelledStatusInCommit", func(t *testing.T) {
		fc := newFakeCoordinator(nodeResolver)
		coordinator := fc.coordinator()
		// Initialize descriptor with nodes that match participant node names
		// The node names in Nodes must match what ToOriginalNodeName will return
		coordinator.descriptor = &backup.DistributedBackupDescriptor{
			ID:          backupID,
			NodeMapping: make(map[string]string), // Empty mapping means ToOriginalNodeName returns node as-is
			Nodes: map[string]*backup.NodeDescriptor{
				"N1": {Classes: []string{"Class1"}},
				"N2": {Classes: []string{"Class2"}},
			},
		}

		// Pre-populate Participants - these must exist before commitAll/queryAll run
		// The node names must match the keys in node2Addr
		coordinator.Participants["N1"] = participantStatus{
			Status:   backup.Transferring,
			LastTime: time.Now(),
		}
		coordinator.Participants["N2"] = participantStatus{
			Status:   backup.Transferring,
			LastTime: time.Now(),
		}

		// Mock commitAll - Commit calls should succeed (no errors)
		// commitAll doesn't modify Participants on success, so they stay as Transferring
		fc.client.On("Commit", any, "N1", mock.Anything).Return(nil)
		fc.client.On("Commit", any, "N2", mock.Anything).Return(nil)

		// Mock queryAll - return cancelled status for N1, success for N2
		// This will be called in the retry loop and will update Participants
		// The Status response must have Status field set to backup.Cancelled
		cancelledStatusResp := &StatusResponse{
			Status: backup.Cancelled,
			Err:    "restore cancelled",
			ID:     backupID,
			Method: OpRestore,
		}
		successStatusResp := &StatusResponse{
			Status: backup.Success,
			Err:    "",
			ID:     backupID,
			Method: OpRestore,
		}
		fc.client.On("Status", any, "N1", mock.Anything).Return(cancelledStatusResp, nil)
		fc.client.On("Status", any, "N2", mock.Anything).Return(successStatusResp, nil)

		req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		node2Addr := map[string]string{"N1": "N1", "N2": "N2"}

		// Set a very short timeout to avoid waiting in the retry loop
		// retryAfter is capped at timeoutNextRound, so the loop never waits long
		coordinator.timeoutNextRound = 1 * time.Millisecond

		coordinator.commit(ctx, req, node2Addr, true)

		// After commit, queryAll should have updated Participants with Cancelled status
		// Verify that queryAll was called and updated the status
		assert.Equal(t, backup.Cancelled, coordinator.Participants["N1"].Status, "N1 should have Cancelled status after queryAll")
		assert.Equal(t, "restore cancelled", coordinator.Participants["N1"].Reason, "N1 should have cancellation reason")
		assert.Equal(t, backup.Success, coordinator.Participants["N2"].Status, "N2 should have Success status")

		// The overall descriptor status should be Cancelled because N1 is Cancelled
		assert.Equal(t, backup.Cancelled, coordinator.descriptor.Status, "Overall status should be Cancelled")
		assert.Contains(t, coordinator.descriptor.Error, "restore cancelled", "Error message should contain cancellation reason")
	})

	t.Run("DetectCancelledStatusInQueryAll", func(t *testing.T) {
		fc := newFakeCoordinator(nodeResolver)
		coordinator := fc.coordinator()
		coordinator.descriptor = &backup.DistributedBackupDescriptor{
			ID:          backupID,
			NodeMapping: make(map[string]string),
			Nodes: map[string]*backup.NodeDescriptor{
				"N1": {Classes: []string{"Class1"}},
			},
		}

		// Set up participant with initial status
		coordinator.Participants["N1"] = participantStatus{
			Status:   backup.Transferring,
			LastTime: time.Now(),
		}

		// Return cancelled status from node
		cancelledResp := &StatusResponse{
			Status: backup.Cancelled,
			Err:    "restore cancelled",
			ID:     backupID,
			Method: OpRestore,
		}
		fc.client.On("Status", any, "N1", mock.Anything).Return(cancelledResp, nil)

		req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		node2Addr := map[string]string{"N1": "N1"}

		nFailures := coordinator.queryAll(ctx, req, node2Addr)

		assert.Equal(t, 1, nFailures)
		assert.Equal(t, backup.Cancelled, coordinator.Participants["N1"].Status)
		assert.Equal(t, "restore cancelled", coordinator.Participants["N1"].Reason)
	})

	t.Run("DetectContextCanceledInCommitAll", func(t *testing.T) {
		fc := newFakeCoordinator(nodeResolver)
		coordinator := fc.coordinator()
		coordinator.descriptor = &backup.DistributedBackupDescriptor{
			ID:          backupID,
			NodeMapping: make(map[string]string),
			Nodes: map[string]*backup.NodeDescriptor{
				"N1": {Classes: []string{"Class1"}},
			},
		}

		// Set up participant
		coordinator.Participants["N1"] = participantStatus{
			Status:   backup.Transferring,
			LastTime: time.Now(),
		}

		// Return context.Canceled error
		fc.client.On("Commit", any, "N1", mock.Anything).Return(context.Canceled)

		req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		node2Addr := map[string]string{"N1": "N1"}

		nFailures := coordinator.commitAll(ctx, req, node2Addr)

		assert.Equal(t, 1, nFailures)
		assert.Equal(t, backup.Cancelled, coordinator.Participants["N1"].Status)
		assert.Contains(t, coordinator.Participants["N1"].Reason, context.Canceled.Error())
	})

	t.Run("DetectCancelledStatusInQueryAllTimeout", func(t *testing.T) {
		fc := newFakeCoordinator(nodeResolver)
		coordinator := fc.coordinator()
		coordinator.descriptor = &backup.DistributedBackupDescriptor{
			ID:          backupID,
			NodeMapping: make(map[string]string),
			Nodes: map[string]*backup.NodeDescriptor{
				"N1": {Classes: []string{"Class1"}},
			},
		}

		// Set up participant with old timestamp to trigger timeout
		coordinator.Participants["N1"] = participantStatus{
			Status:   backup.Transferring,
			LastTime: time.Now().Add(-10 * time.Minute), // Old timestamp
		}

		// Return context.Canceled error
		fc.client.On("Status", any, "N1", mock.Anything).Return(nil, context.Canceled)

		req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		node2Addr := map[string]string{"N1": "N1"}

		// Set timeoutNodeDown to a small value for testing
		coordinator.timeoutNodeDown = 1 * time.Second

		nFailures := coordinator.queryAll(ctx, req, node2Addr)

		assert.Equal(t, 1, nFailures)
		assert.Equal(t, backup.Cancelled, coordinator.Participants["N1"].Status)
		assert.Contains(t, coordinator.Participants["N1"].Reason, context.Canceled.Error())
	})
}

// TestCoordinator_TypesErrorFromRemoteErrKind verifies that a refused
// CanCommitResponse with ErrKind == CanCommitErrInFlightReindex is promoted
// to a typed backup.ErrBackupBlockedByInFlightReindex by the coordinator,
// so upstream `errors.Is` checks succeed across the RPC boundary. Older
// nodes that don't populate ErrKind must continue to surface as
// errCannotCommit for backward compatibility.
func TestCoordinator_TypesErrorFromRemoteErrKind(t *testing.T) {
	t.Parallel()
	var (
		backendName = "s3"
		any         = mock.Anything
		backupID    = "type-err-test"
		ctx         = context.Background()
		nodes       = []string{"N1", "N2"}
		classes     = []string{"Class-A"}
		// One participant always accepts so we can isolate the refusal path.
		acceptResp = &CanCommitResponse{Method: OpCreate, ID: backupID, Timeout: 1}
	)

	tests := []struct {
		name            string
		refusalResp     *CanCommitResponse
		expectInFlight  bool
		expectCanCommit bool
		expectContain   string
	}{
		{
			name: "ErrKind=in_flight_reindex maps to typed sentinel",
			refusalResp: &CanCommitResponse{
				Method:  OpCreate,
				ID:      backupID,
				Err:     "Node-2/Class-A: " + backup.ErrBackupBlockedByInFlightReindex.Error() + ": shard \"shard-a\" has 1 active tracker(s)",
				ErrKind: CanCommitErrInFlightReindex,
			},
			expectInFlight: true,
			expectContain:  backup.ErrBackupBlockedByInFlightReindex.Error(),
		},
		{
			name: "ErrKind=cannot_commit keeps legacy errCannotCommit",
			refusalResp: &CanCommitResponse{
				Method:  OpCreate,
				ID:      backupID,
				Err:     "some other refusal",
				ErrKind: CanCommitErrCannotCommit,
			},
			expectCanCommit: true,
			expectContain:   "some other refusal",
		},
		{
			name: "empty ErrKind (older node) falls back to errCannotCommit",
			refusalResp: &CanCommitResponse{
				Method: OpCreate,
				ID:     backupID,
				// Err empty + ErrKind empty + Timeout == 0 still triggers
				// the refusal path; this models a buggy older participant
				// returning a zero-value response.
			},
			expectCanCommit: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			nodeResolver := newFakeNodeResolver(nodes)
			fc := newFakeCoordinator(nodeResolver)
			fc.selector.On("Shards", ctx, classes[0]).Return(nodes, nil)

			// N1 (the leader) accepts; N2 refuses with the response shape under test.
			fc.client.On("CanCommit", any, nodes[0], mock.MatchedBy(func(r *Request) bool {
				return r.Method == OpCreate && r.ID == backupID
			})).Return(acceptResp, nil).Maybe()
			fc.client.On("CanCommit", any, nodes[1], mock.MatchedBy(func(r *Request) bool {
				return r.Method == OpCreate && r.ID == backupID
			})).Return(tc.refusalResp, nil)

			// On refusal the coordinator aborts the participant that accepted.
			fc.client.On("Abort", any, nodes[0], mock.Anything).Return(nil).Maybe()
			fc.client.On("Abort", any, nodes[1], mock.Anything).Return(nil).Maybe()
			fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)

			coordinator := *fc.coordinator()
			req := newReq(classes, backendName, backupID)
			store := coordStore{objectStore{fc.backend, req.ID, "", "", ""}}
			err := coordinator.Backup(ctx, store, &req)
			assert.Error(t, err)

			if tc.expectInFlight {
				assert.True(t, errors.Is(err, backup.ErrBackupBlockedByInFlightReindex),
					"expected errors.Is(err, backup.ErrBackupBlockedByInFlightReindex), got: %v", err)
				// errCannotCommit must NOT be in the chain when we have the
				// typed sentinel — keep the two paths cleanly separable.
				assert.False(t, errors.Is(err, errCannotCommit),
					"in-flight-reindex error must not also match errCannotCommit, got: %v", err)
				assert.Contains(t, err.Error(), "exclude that collection")
			}
			if tc.expectCanCommit {
				assert.True(t, errors.Is(err, errCannotCommit),
					"expected errors.Is(err, errCannotCommit), got: %v", err)
				assert.False(t, errors.Is(err, backup.ErrBackupBlockedByInFlightReindex),
					"generic refusal must not match the typed sentinel, got: %v", err)
				assert.NotContains(t, err.Error(), "exclude that collection")
			}
			if tc.expectContain != "" {
				assert.Contains(t, err.Error(), tc.expectContain)
			}
			// Surface the offending node so the operator knows where to look.
			assert.Contains(t, err.Error(), nodes[1])

			// A refusal must free the one-backup-at-a-time slot.
			err = coordinator.Backup(ctx, store, &req)
			assert.NotContains(t, err.Error(), "already in progress")
		})
	}
}

// TestErrInFlightReindex_IsShared pins that the in-flight-reindex sentinel
// is a single value drawn from entities/backup, not duplicated in either
// the coordinator (usecases/backup) or the storage layer (adapters/repos/db).
//
// Catches the regression where someone re-introduces a parallel
// `var ErrBackupBlockedByInFlightReindex = errors.New(...)` in either
// layer: a parallel declaration would compare equal by string but fail
// pointer-identity, breaking errors.Is across the RPC seam.
//
// We verify identity from this package by:
//  1. Wrapping the shared sentinel through canCommitErrFromResponse — the
//     public coordinator path that consumes a remote CanCommitResponse.
//  2. Asserting errors.Is succeeds against backup.ErrBackupBlockedByInFlightReindex
//     (the entities/backup symbol).
//
// Identity from the adapters/repos/db side is enforced by
// reindex_inflight_test.go, which calls errors.Is against the same shared
// symbol. Both layers therefore depend on the entities/backup value; a
// drift would make one layer's tests red.
func TestErrInFlightReindex_IsShared(t *testing.T) {
	t.Parallel()

	// Shared symbol must be non-nil and carry the expected operator text.
	require.NotNil(t, backup.ErrBackupBlockedByInFlightReindex)
	require.Equal(t,
		"backup blocked: runtime-reindex in flight on this shard",
		backup.ErrBackupBlockedByInFlightReindex.Error(),
		"operator-visible sentinel text is part of the contract; do not edit lightly",
	)

	// Round-trip through the coordinator's canCommit error promoter: a
	// CanCommitErrInFlightReindex response must produce an error chain
	// that errors.Is matches against the SHARED sentinel.
	resp := &CanCommitResponse{
		Method:  OpCreate,
		ID:      "shared-sentinel-id",
		Err:     "Node-2/Class-A: shard \"sa\" has 1 active tracker(s)",
		ErrKind: CanCommitErrInFlightReindex,
	}
	err := canCommitErrFromResponse(resp)
	require.Error(t, err)
	require.True(t, errors.Is(err, backup.ErrBackupBlockedByInFlightReindex),
		"coordinator must wrap the shared sentinel from entities/backup; "+
			"if this fails, a parallel declaration has been re-introduced")
}

func TestCommitAll(t *testing.T) {
	t.Parallel()

	t.Run("empty participants", func(t *testing.T) {
		for _, nodes := range []map[string]string{nil, {}} {
			fc := newFakeCoordinator(newFakeNodeResolver(nil))
			coordinator := fc.coordinator()
			done := make(chan int, 1)
			enterrors.GoWrapper(func() {
				done <- coordinator.commitAll(context.Background(), &StatusRequest{}, nodes)
			}, coordinator.log)

			select {
			case nFailures := <-done:
				assert.Zero(t, nFailures)
			case <-time.After(time.Second):
				t.Fatal("commitAll blocked with no participants")
			}
		}
	})

	t.Run("many failures", func(t *testing.T) {
		const numNodes = _MaxNumberConns * 2
		var (
			backendName = "s3"
			backupID    = "test-backup"
			ctx         = context.Background()
			any         = mock.Anything
		)

		nodes := make([]string, numNodes)
		for i := range nodes {
			nodes[i] = fmt.Sprintf("N%d", i)
		}

		fc := newFakeCoordinator(newFakeNodeResolver(nodes))
		coordinator := fc.coordinator()

		node2Addr := make(map[string]string, numNodes)
		for _, n := range nodes {
			coordinator.Participants[n] = participantStatus{
				Status:   backup.Transferring,
				LastTime: time.Now(),
			}
			node2Addr[n] = n
		}

		fc.client.On("Commit", any, any, any).Return(errors.New("commit failed"))
		req := &StatusRequest{Method: OpRestore, ID: backupID, Backend: backendName}
		done := make(chan int, 1)
		enterrors.GoWrapper(func() {
			done <- coordinator.commitAll(ctx, req, node2Addr)
		}, coordinator.log)

		select {
		case nFailures := <-done:
			assert.Equal(t, numNodes, nFailures)
		case <-time.After(10 * time.Second):
			t.Fatal("commitAll deadlocked with more failing participants than the connection limit")
		}
	})
}

type rolesAndUsersCall struct {
	roles, users []byte
	strip        bool
}

// recordingRolesAndUsersRestorer stands in for *cluster.Raft. The coordinator calls it
// from its own goroutine, hence the mutex.
type recordingRolesAndUsersRestorer struct {
	mu    sync.Mutex
	calls []rolesAndUsersCall
	err   error
}

func (r *recordingRolesAndUsersRestorer) RestoreRolesAndUsers(_ context.Context, roles, users []byte, strip bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, rolesAndUsersCall{roles: roles, users: users, strip: strip})
	return r.err
}

func (r *recordingRolesAndUsersRestorer) recorded() []rolesAndUsersCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]rolesAndUsersCall(nil), r.calls...)
}

// restoreRolesAndUsersFixture is the outcome of one coordinated restore across two
// nodes whose staging succeeded.
type restoreRolesAndUsersFixture struct {
	rolesAndUsers *recordingRolesAndUsersRestorer
	coord         *coordinator
}

func newRestoreRolesAndUsersFixture(t *testing.T, ctx context.Context, blobs rolesAndUsersBlobs,
	setup func(fc *fakeCoordinator),
) *restoreRolesAndUsersFixture {
	t.Helper()
	const backendName = "s3"
	const backupID = "roles-users-restore"
	var (
		any     = mock.Anything
		nodes   = []string{"N1", "N2"}
		classes = []string{"Class-A"}
		sReq    = &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
		cresp   = &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}
		sresp   = &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	)

	fc := newFakeCoordinator(newFakeNodeResolver(nodes))
	fc.rolesAndUsers = &recordingRolesAndUsersRestorer{}
	for _, node := range nodes {
		fc.client.On("CanCommit", any, node, any).Return(cresp, nil)
		fc.client.On("Commit", any, node, sReq).Return(nil)
		fc.client.On("Status", any, node, sReq).Return(sresp, nil)
	}
	fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
	fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
	fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil)
	if setup != nil {
		setup(fc)
	}

	desc := &backup.DistributedBackupDescriptor{
		StartedAt:     time.Now().UTC(),
		ID:            backupID,
		Status:        backup.Success,
		Version:       Version,
		ServerVersion: config.ServerVersion,
		Nodes: map[string]*backup.NodeDescriptor{
			nodes[0]: {Classes: classes, Status: backup.Success},
			nodes[1]: {Classes: classes, Status: backup.Success},
		},
	}

	c := fc.coordinator()
	store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
	req := newReq([]string{}, backendName, "")
	schema := []backup.ClassDescriptor{{Name: classes[0]}}
	require.NoError(t, c.Restore(ctx, store, &req, desc, schema, blobs))

	// The restore runs on its own goroutine and resets lastOp when it ends.
	require.Eventually(t, func() bool { return c.lastOp.get().Status == "" },
		10*time.Second, 10*time.Millisecond, "restore did not finish")

	return &restoreRolesAndUsersFixture{rolesAndUsers: fc.rolesAndUsers.(*recordingRolesAndUsersRestorer), coord: c}
}

// TestRestoreRoutesRolesAndUsersThroughRaft pins that the RAFT entry carries the exact
// blobs the scheduler selected, with the strip flag the class restore uses.
func TestRestoreRoutesRolesAndUsersThroughRaft(t *testing.T) {
	roles := []byte(`{"roles_policies":[],"version":1}`)
	users := []byte(`{"Data":{},"Version":0}`)

	tests := []struct {
		name              string
		blobs             rolesAndUsersBlobs
		namespacesEnabled bool
		wantCall          bool
	}{
		{
			name:     "both blobs, namespaces disabled: strip",
			blobs:    rolesAndUsersBlobs{roles: roles, users: users},
			wantCall: true,
		},
		{
			name:              "both blobs, namespaces enabled: no strip",
			blobs:             rolesAndUsersBlobs{roles: roles, users: users},
			namespacesEnabled: true,
			wantCall:          true,
		},
		{
			name:     "roles only",
			blobs:    rolesAndUsersBlobs{roles: roles},
			wantCall: true,
		},
		{
			name:     "users only",
			blobs:    rolesAndUsersBlobs{users: users},
			wantCall: true,
		},
		{
			name:     "neither: no entry is issued",
			blobs:    rolesAndUsersBlobs{},
			wantCall: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f := newRestoreRolesAndUsersFixture(t, ctx, tt.blobs, func(fc *fakeCoordinator) {
				fc.schema.namespacesEnabled = tt.namespacesEnabled
			})

			calls := f.rolesAndUsers.recorded()
			if !tt.wantCall {
				assert.Empty(t, calls)
				return
			}
			require.Len(t, calls, 1)
			assert.Equal(t, tt.blobs.roles, calls[0].roles)
			assert.Equal(t, tt.blobs.users, calls[0].users)
			assert.Equal(t, !tt.namespacesEnabled, calls[0].strip)
			assert.Equal(t, backup.Success, f.coord.descriptor.Status)
		})
	}
}

// TestRestoreRolesAndUsersGatedOnStagingNotClasses pins that roles and users are
// applied once staging has committed, whatever the class outcome. A class that
// already exists is a failure of the class restore alone.
func TestRestoreRolesAndUsersGatedOnStagingNotClasses(t *testing.T) {
	blobs := rolesAndUsersBlobs{roles: []byte(`{"roles_policies":[],"version":1}`)}
	ctx := context.Background()

	t.Run("staging never committed: no entry", func(t *testing.T) {
		const backendName = "s3"
		const backupID = "roles-users-staging-failed"
		var (
			any   = mock.Anything
			nodes = []string{"N1"}
			sReq  = &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
			cresp = &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}
		)

		fc := newFakeCoordinator(newFakeNodeResolver(nodes))
		rec := &recordingRolesAndUsersRestorer{}
		fc.rolesAndUsers = rec
		fc.client.On("CanCommit", any, nodes[0], any).Return(cresp, nil)
		fc.client.On("Commit", any, nodes[0], sReq).Return(nil)
		fc.client.On("Status", any, nodes[0], sReq).Return(
			&StatusResponse{Status: backup.Failed, ID: backupID, Method: OpRestore, Err: "staging failed"}, nil)
		fc.backend.On("HomeDir", any, any, backupID).Return("bucket/" + backupID)
		fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
		fc.backend.On("PutObject", any, backupID, GlobalRestoreFile, any).Return(nil)

		desc := &backup.DistributedBackupDescriptor{
			StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success,
			Version: Version, ServerVersion: config.ServerVersion,
			Nodes: map[string]*backup.NodeDescriptor{nodes[0]: {Classes: []string{"Class-A"}}},
		}

		c := fc.coordinator()
		store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
		req := newReq([]string{}, backendName, "")
		require.NoError(t, c.Restore(ctx, store, &req, desc, nil, blobs))
		require.Eventually(t, func() bool { return c.lastOp.get().Status == "" },
			10*time.Second, 10*time.Millisecond, "restore did not finish")

		assert.Empty(t, rec.recorded(), "a restore whose staging never committed must apply nothing")
		assert.NotEqual(t, backup.Success, c.descriptor.Status)
	})

	t.Run("class restore failed: entry is still issued", func(t *testing.T) {
		f := newRestoreRolesAndUsersFixture(t, ctx, blobs, func(fc *fakeCoordinator) {
			fc.schema.errRestoreClass = ErrAny
		})

		require.Len(t, f.rolesAndUsers.recorded(), 1, "a class failure must not withhold the auth restore")
		assert.Equal(t, backup.Failed, f.coord.descriptor.Status)
		assert.Contains(t, f.coord.descriptor.Error, ErrAny.Error())
	})

	t.Run("auth restore failed, classes succeeded: Failed with the auth error", func(t *testing.T) {
		authErr := errors.New("namespace \"ns1\" is gone")
		f := newRestoreRolesAndUsersFixture(t, ctx, blobs, func(fc *fakeCoordinator) {
			fc.rolesAndUsers.(*recordingRolesAndUsersRestorer).err = authErr
		})

		require.Len(t, f.rolesAndUsers.recorded(), 1)
		assert.Equal(t, backup.Failed, f.coord.descriptor.Status,
			"a restore that could not apply its roles and users has not succeeded")
		assert.Contains(t, f.coord.descriptor.Error, authErr.Error())
	})

	t.Run("class restore and auth restore both failed: both causes survive", func(t *testing.T) {
		authErr := errors.New("namespace \"ns1\" is gone")
		f := newRestoreRolesAndUsersFixture(t, ctx, blobs, func(fc *fakeCoordinator) {
			fc.schema.errRestoreClass = ErrAny
			fc.rolesAndUsers.(*recordingRolesAndUsersRestorer).err = authErr
		})

		require.Len(t, f.rolesAndUsers.recorded(), 1)
		assert.Equal(t, backup.Failed, f.coord.descriptor.Status)
		assert.Contains(t, f.coord.descriptor.Error, ErrAny.Error())
		assert.Contains(t, f.coord.descriptor.Error, authErr.Error())
	})
}

// A participant that finishes quickly must not keep the coordinator waiting
// for a full polling round.
func TestCoordinatorCommitPollsQuicklyAtFirst(t *testing.T) {
	t.Parallel()
	const backupID = "fast-backup"
	nodes := []string{"N1"}
	fc := newFakeCoordinator(newFakeNodeResolver(nodes))
	c := fc.coordinator()
	c.timeoutNextRound = _NextRoundPeriod
	c.descriptor = &backup.DistributedBackupDescriptor{
		ID:          backupID,
		NodeMapping: map[string]string{},
		Nodes:       map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Class1"}}},
	}
	c.Participants["N1"] = participantStatus{Status: backup.Transferring, LastTime: time.Now()}

	fc.client.On("Commit", mock.Anything, "N1", mock.Anything).Return(nil)
	transferring := &StatusResponse{Status: backup.Transferring, ID: backupID, Method: OpRestore}
	success := &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	fc.client.On("Status", mock.Anything, "N1", mock.Anything).Return(transferring, nil).Twice()
	fc.client.On("Status", mock.Anything, "N1", mock.Anything).Return(success, nil).Once()

	start := time.Now()
	c.commit(context.Background(), &StatusRequest{Method: OpRestore, ID: backupID, Backend: "s3"}, map[string]string{"N1": "N1"}, false)

	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Equal(t, backup.Transferred, c.descriptor.Status)
	fc.client.AssertNumberOfCalls(t, "Status", 3)
}

type abortRecorder struct {
	mu       sync.Mutex
	nodes    map[string]bool
	released map[string][]string
	attempts map[string]string
	onAbort  func()
	// releaseOnRestore is set when a release rode on an OpRestore abort.
	releaseOnRestore bool
}

func (r *abortRecorder) record(args mock.Arguments) {
	req := args.Get(2).(*AbortRequest)
	if args.Get(0).(context.Context).Err() != nil {
		return
	}
	if r.onAbort != nil {
		r.onAbort()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes == nil {
		r.nodes = map[string]bool{}
		r.released = map[string][]string{}
		r.attempts = map[string]string{}
	}
	if req.Method == OpRestore && len(req.ReleaseClasses) > 0 {
		r.releaseOnRestore = true
	}
	if req.Method == OpRestore || req.Method == OpReleaseStaging {
		key := args.String(1) + "/" + req.ID
		r.nodes[key] = true
		r.released[key] = append(r.released[key], req.ReleaseClasses...)
		r.attempts[key] = req.AttemptID
	}
}

func (r *abortRecorder) aborted(node, id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodes[node+"/"+id]
}

func (r *abortRecorder) releasedClasses(node, id string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.released[node+"/"+id])
}

func (r *abortRecorder) attemptID(node, id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts[node+"/"+id]
}

func TestCoordinatedRestoreAbortsParticipantsWhenNotFinalized(t *testing.T) {
	const (
		backendName = "s3"
		backupID    = "restore-abort-participants"
	)
	nodes := []string{"N1", "N2"}
	success := &StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}
	failed := &StatusResponse{Status: backup.Failed, ID: backupID, Method: OpRestore, Err: "staging failed"}
	transferring := &StatusResponse{Status: backup.Transferring, ID: backupID, Method: OpRestore}

	tests := []struct {
		name        string
		n1, n2      *StatusResponse
		setup       func(fc *fakeCoordinator)
		onN1Status  func(c *coordinator, fb *fakeBackend)
		wantStatus  backup.Status
		wantAborted []string
		wantNoAbort []string
	}{
		{
			name:        "one participant failed",
			n1:          success,
			n2:          failed,
			onN1Status:  func(*coordinator, *fakeBackend) {},
			wantStatus:  backup.Failed,
			wantAborted: []string{"N1"},
		},
		{
			name: "cancelled in storage during commit",
			n1:   success,
			n2:   success,
			onN1Status: func(_ *coordinator, fb *fakeBackend) {
				fb.Lock()
				defer fb.Unlock()
				fb.glMeta.Status = backup.Cancelling
			},
			wantStatus:  backup.Cancelled,
			wantAborted: nodes,
		},
		{
			name: "cancelled via lastOp during commit polling",
			n1:   transferring,
			n2:   transferring,
			onN1Status: func(c *coordinator, _ *fakeBackend) {
				c.lastOp.set(backup.Cancelled)
			},
			wantStatus:  backup.Cancelled,
			wantAborted: nodes,
		},
		{
			name:        "class restore failed ambiguously after staging",
			n1:          success,
			n2:          success,
			setup:       func(fc *fakeCoordinator) { fc.schema.errRestoreClass = ErrAny },
			onN1Status:  func(*coordinator, *fakeBackend) {},
			wantStatus:  backup.Failed,
			wantNoAbort: nodes,
		},
		{
			name: "class restore refused before submission",
			n1:   success,
			n2:   success,
			setup: func(fc *fakeCoordinator) {
				fc.schema.errRestoreClass = fmt.Errorf("%w: exists", backup.ErrRestoreClassNotSubmitted)
			},
			onN1Status:  func(*coordinator, *fakeBackend) {},
			wantStatus:  backup.Failed,
			wantAborted: nodes,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sReq := &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
			fc := newFakeCoordinator(newFakeNodeResolver(nodes))
			if tc.setup != nil {
				tc.setup(fc)
			}
			c := fc.coordinator()
			rec := &abortRecorder{}
			fc.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}, nil)
			fc.client.On("Commit", mock.Anything, mock.Anything, sReq).Return(nil)
			fc.client.On("Status", mock.Anything, "N1", sReq).Run(func(mock.Arguments) { tc.onN1Status(c, fc.backend) }).Return(tc.n1, nil)
			fc.client.On("Status", mock.Anything, "N2", sReq).Return(tc.n2, nil)
			fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(rec.record).Return(nil)
			fc.backend.On("HomeDir", mock.Anything, mock.Anything, backupID).Return("bucket/" + backupID)
			fc.backend.On("GetObject", ctx, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
			var putMu sync.Mutex
			var finished []string
			fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Run(func(args mock.Arguments) {
				var d backup.DistributedBackupDescriptor
				require.NoError(t, json.Unmarshal(args.Get(3).([]byte), &d))
				putMu.Lock()
				defer putMu.Unlock()
				finished = append(finished, d.FinishedAttemptID)
			}).Return(nil)

			desc := &backup.DistributedBackupDescriptor{
				StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success, FinishedAttemptID: "stale",
				Version: Version, ServerVersion: config.ServerVersion,
				Nodes: map[string]*backup.NodeDescriptor{
					nodes[0]: {Classes: []string{"Class-A"}},
					nodes[1]: {Classes: []string{"Class-A"}},
				},
			}
			store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
			req := newReq([]string{}, backendName, "")
			schema := []backup.ClassDescriptor{{Name: "Class-A"}}
			require.NoError(t, c.Restore(ctx, store, &req, desc, schema, rolesAndUsersBlobs{}))
			awaitSlotFreed(t, c)
			require.Equal(t, tc.wantStatus, c.descriptor.Status)
			putMu.Lock()
			require.GreaterOrEqual(t, len(finished), 2)
			for _, got := range finished[:len(finished)-1] {
				require.Empty(t, got, "only the coordinator's final write marks the attempt finished")
			}
			require.Equal(t, req.AttemptID, finished[len(finished)-1])
			putMu.Unlock()
			fin, found := fc.backend.finishedAttempt(backupID, req.AttemptID)
			require.True(t, found, "every exit path writes the attempt's finished object")
			require.Equal(t, tc.wantStatus, fin.Status)

			for _, node := range tc.wantAborted {
				assert.True(t, rec.aborted(node, backupID), "participant %s must be told to abort restore %s", node, backupID)
				assert.Equal(t, []string{"Class-A"}, rec.releasedClasses(node, backupID))
				assert.Equal(t, req.AttemptID, rec.attemptID(node, backupID))
			}
			rec.mu.Lock()
			assert.False(t, rec.releaseOnRestore, "a release must never ride on an OpRestore abort")
			rec.mu.Unlock()
			for _, node := range tc.wantNoAbort {
				assert.False(t, rec.aborted(node, backupID), "participant %s must keep staging of a possibly submitted class", node)
			}
		})
	}
}

func TestCoordinatedRestorePropagatesAttemptID(t *testing.T) {
	const (
		backendName = "s3"
		backupID    = "restore-attempt-id"
	)
	nodes := []string{"N1", "N2"}
	sReq := &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
	fc := newFakeCoordinator(newFakeNodeResolver(nodes))
	c := fc.coordinator()
	var mu sync.Mutex
	sent := map[string]string{}
	fc.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		mu.Lock()
		defer mu.Unlock()
		sent[args.String(1)] = args.Get(2).(*Request).AttemptID
	}).Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}, nil)
	fc.client.On("Commit", mock.Anything, mock.Anything, sReq).Return(nil)
	fc.client.On("Status", mock.Anything, mock.Anything, sReq).Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)
	fc.backend.On("HomeDir", mock.Anything, mock.Anything, backupID).Return("bucket/" + backupID)
	fc.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
	var putAttempts []string
	fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Run(func(args mock.Arguments) {
		var d backup.DistributedBackupDescriptor
		require.NoError(t, json.Unmarshal(args.Get(3).([]byte), &d))
		putAttempts = append(putAttempts, d.AttemptID)
	}).Return(nil)

	desc := &backup.DistributedBackupDescriptor{
		StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success,
		Version: Version, ServerVersion: config.ServerVersion,
		Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Class-A"}}, "N2": {Classes: []string{"Class-A"}}},
	}
	store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
	req := newReq([]string{}, backendName, "")
	require.NoError(t, c.Restore(context.Background(), store, &req, desc, []backup.ClassDescriptor{{Name: "Class-A"}}, rolesAndUsersBlobs{}))
	awaitSlotFreed(t, c)

	require.Equal(t, backup.Success, c.descriptor.Status)
	require.NotEmpty(t, req.AttemptID)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, map[string]string{"N1": req.AttemptID, "N2": req.AttemptID}, sent)
	require.NotEmpty(t, putAttempts)
	for _, got := range putAttempts {
		assert.Equal(t, req.AttemptID, got)
	}
}

func TestCoordinatorCleanupAbortsOutliveTheirCaller(t *testing.T) {
	const backendName, backupID = "s3", "restore-cleanup-abort"
	tests := []struct {
		name        string
		refuseN2    bool
		failPutMeta bool
		wantAborted []string
	}{
		{name: "a node refuses canCommit", refuseN2: true, wantAborted: []string{"N1"}},
		{name: "initial metadata write fails after the caller ends", failPutMeta: true, wantAborted: []string{"N1", "N2"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			nodes := []string{"N1", "N2"}
			fc := newFakeCoordinator(newFakeNodeResolver(nodes))
			c := fc.coordinator()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			n1Booked := make(chan struct{})
			accept := &CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}
			fc.client.On("CanCommit", mock.Anything, "N1", mock.Anything).Run(func(mock.Arguments) { close(n1Booked) }).Return(accept, nil)
			if tc.refuseN2 {
				fc.client.On("CanCommit", mock.Anything, "N2", mock.Anything).Run(func(mock.Arguments) { <-n1Booked }).Return(nil, errors.New("N2 busy"))
			} else {
				fc.client.On("CanCommit", mock.Anything, "N2", mock.Anything).Return(accept, nil)
			}
			var mu sync.Mutex
			abortCtxErr := map[string]error{}
			abortDeadline := map[string]bool{}
			fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				actx := args.Get(0).(context.Context)
				_, ok := actx.Deadline()
				mu.Lock()
				defer mu.Unlock()
				abortCtxErr[args.String(1)] = actx.Err()
				abortDeadline[args.String(1)] = ok
			}).Return(nil)
			fc.backend.On("HomeDir", mock.Anything, mock.Anything, backupID).Return("bucket/" + backupID)
			fc.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
			fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Run(func(mock.Arguments) {
				if tc.failPutMeta {
					cancel()
				}
			}).Return(errors.New("put failed"))

			desc := &backup.DistributedBackupDescriptor{
				StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success,
				Version: Version, ServerVersion: config.ServerVersion,
				Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Class-A"}}, "N2": {Classes: []string{"Class-A"}}},
			}
			store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
			req := newReq([]string{}, backendName, "")
			require.Error(t, c.Restore(ctx, store, &req, desc, []backup.ClassDescriptor{{Name: "Class-A"}}, rolesAndUsersBlobs{}))

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, abortCtxErr, len(tc.wantAborted))
			for _, node := range tc.wantAborted {
				require.Contains(t, abortCtxErr, node)
				require.NoError(t, abortCtxErr[node], "abort to %s was sent with a dead context", node)
				require.True(t, abortDeadline[node], "abort to %s must be bounded", node)
			}
		})
	}
}

type releaseFixture struct {
	fc   *fakeCoordinator
	c    *coordinator
	rec  *abortRecorder
	req  Request
	desc *backup.DistributedBackupDescriptor
}

func newReleaseFixture(t *testing.T, backupID string, classes []string, setup func(fc *fakeCoordinator)) *releaseFixture {
	t.Helper()
	const backendName = "s3"
	nodes := []string{"N1", "N2"}
	sReq := &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
	fc := newFakeCoordinator(newFakeNodeResolver(nodes))
	if setup != nil {
		setup(fc)
	}
	f := &releaseFixture{fc: fc, c: fc.coordinator(), rec: &abortRecorder{}}
	fc.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}, nil)
	fc.client.On("Commit", mock.Anything, mock.Anything, sReq).Return(nil)
	fc.client.On("Status", mock.Anything, mock.Anything, sReq).Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)
	fc.backend.On("HomeDir", mock.Anything, mock.Anything, backupID).Return("bucket/" + backupID)
	fc.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
	fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Return(nil)
	f.desc = &backup.DistributedBackupDescriptor{
		StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success,
		Version: Version, ServerVersion: config.ServerVersion,
		Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: classes}, "N2": {Classes: classes}},
	}
	f.req = newReq([]string{}, backendName, "")
	return f
}

func (f *releaseFixture) restore(t *testing.T, classes []string) {
	t.Helper()
	schema := make([]backup.ClassDescriptor, len(classes))
	for i, cls := range classes {
		schema[i] = backup.ClassDescriptor{Name: cls}
	}
	store := coordStore{objectStore{f.fc.backend, f.desc.ID, "", "", ""}}
	require.NoError(t, f.c.Restore(context.Background(), store, &f.req, f.desc, schema, rolesAndUsersBlobs{}))
	awaitSlotFreed(t, f.c)
}

func awaitSlotFreed(t *testing.T, c *coordinator) {
	t.Helper()
	require.Eventually(t, func() bool { return c.lastOp.get().ID == "" }, testHangGuard, time.Millisecond, "restore did not finish")
}

type perClassSchema struct {
	fakeSchemaManger
	errs map[string]error
}

func (f *perClassSchema) RestoreClass(_ context.Context, d *backup.ClassDescriptor, _ map[string]string, _ bool, _ bool) error {
	return f.errs[d.Name]
}

func TestCoordinatorReleasesOnlyUnsubmittedClasses(t *testing.T) {
	notSubmitted := fmt.Errorf("%w: exists", backup.ErrRestoreClassNotSubmitted)
	tests := []struct {
		name         string
		errs         map[string]error
		namespaced   bool
		classes      []string
		wantReleased []string
	}{
		{name: "all submitted", classes: []string{"A", "B"}},
		{name: "ambiguous error keeps staging", classes: []string{"A", "B"}, errs: map[string]error{"B": ErrAny}},
		{name: "refused class released alone", classes: []string{"A", "B"}, errs: map[string]error{"B": notSubmitted}, wantReleased: []string{"B"}},
		{name: "refused and ambiguous", classes: []string{"A", "B", "C"}, errs: map[string]error{"A": notSubmitted, "C": ErrAny}, wantReleased: []string{"A"}},
		{name: "released under its staged name", classes: []string{"ns1:A"}, errs: map[string]error{"ns1:A": notSubmitted}, wantReleased: []string{"A"}},
		{name: "namespaced cluster keeps qualified name", classes: []string{"ns1:A"}, namespaced: true, errs: map[string]error{"ns1:A": notSubmitted}, wantReleased: []string{"ns1:A"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newReleaseFixture(t, "release-per-class", tc.classes, nil)
			sm := &perClassSchema{errs: tc.errs}
			sm.namespacesEnabled = tc.namespaced
			f.c.schema = sm
			f.fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(f.rec.record).Return(nil)

			f.restore(t, tc.classes)

			for _, node := range []string{"N1", "N2"} {
				if tc.wantReleased == nil {
					assert.False(t, f.rec.aborted(node, f.desc.ID))
					continue
				}
				assert.Equal(t, tc.wantReleased, f.rec.releasedClasses(node, f.desc.ID))
			}
		})
	}
}

func TestCoordinatorRestoreClassesReleasesClassesNotReached(t *testing.T) {
	f := newReleaseFixture(t, "release-ctx", nil, nil)
	f.c.descriptor = f.desc.ResetStatus()
	f.c.descriptor.Status = backup.Finalizing
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := &Request{Classes: []string{"A", "C"}}

	got := f.c.restoreClasses(ctx, []backup.ClassDescriptor{{Name: "A"}, {Name: "B"}, {Name: "C"}}, req)

	assert.Equal(t, []string{"A", "C"}, got)
	assert.Equal(t, backup.Failed, f.c.descriptor.Status)
}

func TestCoordinatorReleaseLandsBeforeSlotIsFreed(t *testing.T) {
	notSubmitted := fmt.Errorf("%w: exists", backup.ErrRestoreClassNotSubmitted)
	f := newReleaseFixture(t, "release-order", []string{"A"}, func(fc *fakeCoordinator) { fc.schema.errRestoreClass = notSubmitted })
	var mu sync.Mutex
	var seen []backup.Status
	f.rec.onAbort = func() {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, f.c.lastOp.get().Status)
	}
	f.fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(f.rec.record).Return(nil)

	f.restore(t, []string{"A"})

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []backup.Status{backup.Finalizing, backup.Finalizing}, seen)
}

// TestCoordinatorReleaseStopsOnUnknownOp pins that a participant refusing the release op is not reported as keeping staging.
func TestCoordinatorReleaseStopsOnUnknownOp(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantFailed bool
	}{
		{name: "older participant over http", err: errors.New("unexpected status code 500 (abort: unknown backup operation: release-staging\n)")},
		{name: "older participant in process", err: fmt.Errorf("%w: release-staging", errUnknownOp)},
		{name: "unreachable participant", err: errors.New("connection refused"), wantFailed: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeCoordinator(newFakeNodeResolver([]string{"N1"}))
			c := fc.coordinator()
			fc.client.On("Abort", mock.Anything, "N1", mock.Anything).Return(tc.err)

			failed := c.sendRelease(newReleaseRequest("b1", "s3", "", "", "a1", []string{"Movies"}), map[string]string{"N1": "N1"})

			if tc.wantFailed {
				require.Equal(t, map[string]string{"N1": "N1"}, failed)
			} else {
				require.Empty(t, failed)
			}
		})
	}
}

// TestCoordinatorAbortAllBoundsEachNode pins that one unresponsive node neither delays the other aborts nor holds the caller past the per-node bound.
func TestCoordinatorAbortAllBoundsEachNode(t *testing.T) {
	fc := newFakeCoordinator(newFakeNodeResolver([]string{"N1", "N2", "N3"}))
	c := fc.coordinator()
	c.timeoutRelease = time.Millisecond
	var mu sync.Mutex
	aborted := map[string]bool{}
	unblocked := make(chan error, 1)
	fc.client.On("Abort", mock.Anything, "N1", mock.Anything).Run(func(args mock.Arguments) {
		ctx := args.Get(0).(context.Context)
		<-ctx.Done()
		unblocked <- ctx.Err()
	}).Return(context.DeadlineExceeded)
	fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		mu.Lock()
		defer mu.Unlock()
		aborted[args.String(1)] = true
	}).Return(nil)

	awaitDone(t, func() {
		c.abortAll(context.Background(), &AbortRequest{Method: OpRestore, ID: "b1"}, map[string]string{"N1": "N1", "N2": "N2", "N3": "N3"})
	}, "abortAll blocked on an unresponsive node")
	require.ErrorIs(t, <-unblocked, context.DeadlineExceeded)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, map[string]bool{"N2": true, "N3": true}, aborted)
}

// TestCoordinatorReleaseToUnresponsiveNodeFreesSlot pins that a release to a node that never answers frees the restore slot and publishes the status within the release bound.
func TestCoordinatorReleaseToUnresponsiveNodeFreesSlot(t *testing.T) {
	unblocked := make(chan error, 1)
	f := newReleaseFixture(t, "release-unresponsive", []string{"Class-A"}, func(fc *fakeCoordinator) {
		fc.schema.errRestoreClass = fmt.Errorf("%w: exists", backup.ErrRestoreClassNotSubmitted)
		fc.client.On("Abort", mock.Anything, "N1", mock.Anything).Run(func(args mock.Arguments) {
			ctx := args.Get(0).(context.Context)
			<-ctx.Done()
			unblocked <- ctx.Err()
		}).Return(context.DeadlineExceeded).Once()
		fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	})
	f.c.timeoutRelease = time.Millisecond

	f.restore(t, []string{"Class-A"})

	require.ErrorIs(t, <-unblocked, context.DeadlineExceeded)
	require.Equal(t, backup.Failed, f.c.descriptor.Status)
}

// TestCoordinatorAbortAllRunsNodesInParallel pins that unresponsive nodes time out together rather than one after another.
func TestCoordinatorAbortAllRunsNodesInParallel(t *testing.T) {
	nodes := map[string]string{"N1": "N1", "N2": "N2", "N3": "N3"}
	fc := newFakeCoordinator(newFakeNodeResolver([]string{"N1", "N2", "N3"}))
	c := fc.coordinator()
	c.timeoutRelease = time.Hour
	var entered, released atomic.Int32
	allIn := make(chan struct{})
	fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		if entered.Add(1) == int32(len(nodes)) {
			close(allIn)
		}
		select {
		case <-allIn:
			released.Add(1)
		case <-args.Get(0).(context.Context).Done():
		}
	}).Return(nil)

	awaitDone(t, func() {
		c.abortAll(context.Background(), &AbortRequest{Method: OpRestore, ID: "b1"}, nodes)
	}, "abortAll did not run the node aborts concurrently")
	require.Equal(t, int32(len(nodes)), released.Load())
	fc.client.AssertNumberOfCalls(t, "Abort", len(nodes))
}

// TestCoordinatedRestoreRecordsAttemptLifecycle pins the coordinating record before the first descriptor write and the finished object, then the record's removal, on exit.
func TestCoordinatedRestoreRecordsAttemptLifecycle(t *testing.T) {
	const backendName, backupID = "s3", "restore-attempt-lifecycle"
	tests := []struct {
		name           string
		recordBlocked  bool
		cancelCaller   bool
		initialPutErr  error
		finishedPutErr error
		wantStatus     backup.Status
		wantErr        bool
		wantRecord     bool
	}{
		{name: "success", wantStatus: backup.Success},
		{name: "finished object unwritable keeps the record", finishedPutErr: errors.New("denied"), wantRecord: true},
		{name: "initial descriptor write fails", initialPutErr: ErrAny, wantStatus: backup.Failed, wantErr: true},
		{name: "initial descriptor write fails after the caller ends", cancelCaller: true, initialPutErr: ErrAny, wantStatus: backup.Failed, wantErr: true},
		{name: "record unwritable refuses to start", recordBlocked: true, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			nodes := []string{"N1"}
			sReq := &StatusRequest{OpRestore, backupID, backendName, "", "", "", "", nil}
			fc := newFakeCoordinator(newFakeNodeResolver(nodes))
			c := fc.coordinator()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dataPath := t.TempDir()
			tempDir := filepath.Join(dataPath, TempDirectory)
			if tc.recordBlocked {
				require.NoError(t, os.MkdirAll(tempDir, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(tempDir, coordinatingDir), nil, 0o644))
			}
			fc.backend.attemptPutErr = tc.finishedPutErr
			var statusAtFinish atomic.Value
			fc.backend.attemptPutHook = func() { statusAtFinish.Store(c.lastOp.get().Status) }
			fc.backend.On("SourceDataPath").Return(dataPath)
			fc.client.On("CanCommit", mock.Anything, mock.Anything, mock.Anything).Return(&CanCommitResponse{Method: OpRestore, ID: backupID, Timeout: 1}, nil)
			fc.client.On("Commit", mock.Anything, mock.Anything, sReq).Return(nil)
			fc.client.On("Status", mock.Anything, mock.Anything, sReq).Return(&StatusResponse{Status: backup.Success, ID: backupID, Method: OpRestore}, nil)
			fc.client.On("Abort", mock.Anything, mock.Anything, mock.Anything).Return(nil)
			fc.backend.On("HomeDir", mock.Anything, mock.Anything, backupID).Return("bucket/" + backupID)
			fc.backend.On("GetObject", mock.Anything, backupID, GlobalRestoreFile).Return(nil, backup.ErrNotFound{})
			var recordAtFirstPut atomic.Bool
			var first atomic.Bool
			fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Run(func(mock.Arguments) {
				if first.CompareAndSwap(false, true) {
					_, err := os.Stat(coordinatingPath(tempDir, c.lastOp.get().AttemptID))
					recordAtFirstPut.Store(err == nil)
					if tc.cancelCaller {
						cancel()
					}
				}
			}).Return(tc.initialPutErr).Once()
			fc.backend.On("PutObject", mock.Anything, backupID, GlobalRestoreFile, mock.Anything).Return(nil)

			desc := &backup.DistributedBackupDescriptor{
				StartedAt: time.Now().UTC(), ID: backupID, Status: backup.Success,
				Version: Version, ServerVersion: config.ServerVersion,
				Nodes: map[string]*backup.NodeDescriptor{"N1": {Classes: []string{"Class-A"}}},
			}
			store := coordStore{objectStore{fc.backend, backupID, "", "", ""}}
			req := newReq([]string{}, backendName, "")
			err := c.Restore(ctx, store, &req, desc, []backup.ClassDescriptor{{Name: "Class-A"}}, rolesAndUsersBlobs{})
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			awaitSlotFreed(t, c)

			if tc.recordBlocked {
				require.False(t, first.Load(), "no descriptor may be written without the coordinating record")
				fc.client.AssertCalled(t, "Abort", mock.Anything, "N1", mock.Anything)
				return
			}
			require.True(t, recordAtFirstPut.Load(), "the coordinating record must exist before the first descriptor write")
			rec, found := fc.backend.finishedAttempt(backupID, req.AttemptID)
			if tc.finishedPutErr != nil {
				require.False(t, found)
			} else {
				require.True(t, found)
				require.Equal(t, req.AttemptID, rec.AttemptID)
				require.Equal(t, tc.wantStatus, rec.Status)
			}
			if tc.wantStatus == backup.Success {
				require.NotEqual(t, backup.Success, statusAtFinish.Load(), "the outcome must not be visible before the attempt is recorded finished")
			}
			if tc.wantRecord {
				require.FileExists(t, coordinatingPath(tempDir, req.AttemptID))
			} else {
				require.NoFileExists(t, coordinatingPath(tempDir, req.AttemptID))
			}
		})
	}
}

func awaitDone(t *testing.T, fn func(), msg string) {
	t.Helper()
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		fn()
	}, logrus.New())
	select {
	case <-done:
	case <-time.After(testHangGuard):
		require.FailNow(t, msg)
	}
}
