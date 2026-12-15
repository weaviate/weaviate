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

//go:build integrationTest

package db

import (
	"context"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	schemaConfig "github.com/weaviate/weaviate/entities/schema/config"
	enthnsw "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

// gatedClassGetter parks the first schema read made from inside a function
// whose name contains parkIn, once armed.
type gatedClassGetter struct {
	schemaUC.SchemaGetter
	armed    atomic.Bool
	parkIn   string
	parked   chan struct{}
	release  chan struct{}
	releaseO sync.Once
}

func (g *gatedClassGetter) ReadOnlyClass(name string) *models.Class {
	if g.armed.Load() && g.calledFrom(g.parkIn) && g.armed.CompareAndSwap(true, false) {
		close(g.parked)
		<-g.release
	}
	return g.SchemaGetter.ReadOnlyClass(name)
}

func (g *gatedClassGetter) calledFrom(fn string) bool {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		if strings.Contains(frame.Function, fn) {
			return true
		}
		if !more {
			return false
		}
	}
}

func (g *gatedClassGetter) open() { g.releaseO.Do(func() { close(g.release) }) }

func TestShardWriteIndexUpdateRunsWithoutAsyncReplicationLock(t *testing.T) {
	tests := []struct {
		name   string
		parkIn string
		write  func(ctx context.Context, s *Shard, id strfmt.UUID) error
	}{
		{
			name:   "put",
			parkIn: "updateInvertedIndexLSM",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return docIDRacePut(ctx, s, rand.New(rand.NewSource(2)), id, "")
			},
		},
		{
			name:   "merge",
			parkIn: "updateInvertedIndexLSM",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return docIDRaceMergeProps(ctx, s, rand.New(rand.NewSource(2)), id, "")
			},
		},
		{
			name:   "batch reference",
			parkIn: "getSchemaProp",
			write:  docIDRaceAddRef,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			t.Cleanup(cancel)

			gate := &gatedClassGetter{
				parkIn:  tt.parkIn,
				parked:  make(chan struct{}),
				release: make(chan struct{}),
			}
			class := docIDRaceClassDef()
			class.InvertedIndexConfig.UsingBlockMaxWAND = true
			shardLike, _ := testShardWithSettings(t, ctx, class, enthnsw.UserConfig{Skip: true}, false, false, false,
				func(i *Index) {
					i.Config.TrackVectorDimensions = true
					i.vectorIndexUserConfigs = map[string]schemaConfig.VectorIndexConfig{
						docIDRaceNamed: enthnsw.UserConfig{Skip: true},
					}
					gate.SchemaGetter = i.getSchema
					i.getSchema = gate
				})
			s := concreteShard(t, shardLike)
			t.Cleanup(func() {
				gate.open()
				_ = shardLike.Shutdown(context.Background())
			})

			id := strfmt.UUID(uuid.NewString())
			require.NoError(t, docIDRacePut(ctx, s, rand.New(rand.NewSource(1)), id, ""))
			idBytes, err := uuid.MustParse(id.String()).MarshalBinary()
			require.NoError(t, err)

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			gate.armed.Store(true)
			eg.Go(func() error { return tt.write(ctx, s, id) })

			select {
			case <-gate.parked:
			case <-ctx.Done():
				gate.open()
				require.FailNow(t, "write never reached its index update")
			}

			if s.asyncReplicationRWMux.TryLock() {
				s.asyncReplicationRWMux.Unlock()
			} else {
				gate.open()
				require.FailNow(t, "async replication read lock is held during the index update")
			}
			lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]
			if lock.TryLock() {
				lock.Unlock()
				gate.open()
				require.FailNow(t, "object lock is not held during the index update")
			}

			gate.open()
			require.NoError(t, eg.Wait())
		})
	}
}
