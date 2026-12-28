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
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

type snapshotRaceCall struct {
	docID uint64
	prop  string
}

type snapshotRaceRecorder struct {
	mu   sync.Mutex
	adds []snapshotRaceCall
	dels []snapshotRaceCall
}

func (r *snapshotRaceRecorder) callbacks(map[string]struct{}) (onAddToPropertyValueIndex, onDeleteFromPropertyValueIndex) {
	return func(_ *Shard, docID uint64, p *inverted.Property) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.adds = append(r.adds, snapshotRaceCall{docID, p.Name})
			return nil
		}, func(_ *Shard, docID uint64, p *inverted.Property) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.dels = append(r.dels, snapshotRaceCall{docID, p.Name})
			return nil
		}
}

func (r *snapshotRaceRecorder) snapshot() (adds, dels []snapshotRaceCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]snapshotRaceCall(nil), r.adds...), append([]snapshotRaceCall(nil), r.dels...)
}

// snapshotRaceParkedOn reports whether a goroutine running fn is blocked
// acquiring a sync.Mutex.
func snapshotRaceParkedOn(fn string) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, fn) &&
			(strings.Contains(g, "sync.(*Mutex).Lock") || strings.Contains(g, "sync.(*Mutex).lockSlow")) {
			return true
		}
	}
	return false
}

func snapshotRaceStoredDocID(t *testing.T, s *Shard, idBytes []byte) uint64 {
	t.Helper()
	v, err := s.store.Bucket(helpers.ObjectsBucketLSM).Get(idBytes)
	require.NoError(t, err)
	require.NotNil(t, v)
	docID, _, err := storobj.DocIDAndTimeFromBinary(v)
	require.NoError(t, err)
	return docID
}

func TestShardWriteArmedWhileWaitingForLock(t *testing.T) {
	vec1 := []float32{1, 0, 0, 0}
	vec2 := []float32{0, 1, 0, 0}

	tests := []struct {
		name         string
		seeded       bool
		parkedIn     string
		write        func(ctx context.Context, s *Shard, id strfmt.UUID) error
		docIDChanges bool
		// addOnly marks writers that mirror only the add leg: the batch-reference
		// path re-mirrors the merged object and has no delete leg.
		addOnly bool
	}{
		{
			name:     "put of a new object",
			parkedIn: "putObjectLSM",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: map[string]interface{}{"text": "fresh", "num": int64(1)}},
					Vector:            vec1,
				})
			},
		},
		{
			name:     "put replacing an object with a new vector",
			seeded:   true,
			parkedIn: "putObjectLSM",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: map[string]interface{}{"text": "replaced", "num": int64(2)}},
					Vector:            vec2,
				})
			},
			docIDChanges: true,
		},
		{
			name:     "put replacing an object keeping its vector",
			seeded:   true,
			parkedIn: "putObjectLSM",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: map[string]interface{}{"text": "replaced", "num": int64(2)}},
					Vector:            vec1,
				})
			},
		},
		{
			name:     "merge with a new vector",
			seeded:   true,
			parkedIn: "mergeObjectInStorage",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class:           docIDRaceClass,
					ID:              id,
					UpdateTime:      time.Now().UnixMilli(),
					PrimitiveSchema: map[string]interface{}{"text": "merged"},
					Vector:          vec2,
				})
			},
			docIDChanges: true,
		},
		{
			name:     "property-only merge",
			seeded:   true,
			parkedIn: "mergeObjectInStorage",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return s.MergeObject(ctx, objects.MergeDocument{
					Class:           docIDRaceClass,
					ID:              id,
					UpdateTime:      time.Now().UnixMilli(),
					PrimitiveSchema: map[string]interface{}{"text": "merged"},
				})
			},
		},
		{
			name:     "batch reference",
			seeded:   true,
			parkedIn: "mutableMergeObjectLSMThen",
			write: func(ctx context.Context, s *Shard, id strfmt.UUID) error {
				return docIDRaceAddRef(ctx, s, id)
			},
			addOnly: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx()
			s := newDocIDRaceShard(t, ctx, true)

			id := strfmt.UUID(uuid.NewString())
			idBytes, err := uuid.MustParse(string(id)).MarshalBinary()
			require.NoError(t, err)

			var oldDocID uint64
			if tt.seeded {
				require.NoError(t, s.PutObject(ctx, &storobj.Object{
					MarshallerVersion: 1,
					Object:            models.Object{ID: id, Class: docIDRaceClass, Properties: map[string]interface{}{"text": "seed", "num": int64(0)}},
					Vector:            vec1,
				}))
				oldDocID = snapshotRaceStoredDocID(t, s, idBytes)
			}

			lock := &s.docIdLock[s.uuidToIdLockPoolId(idBytes)]
			lock.Lock()
			locked := true
			defer func() {
				if locked {
					lock.Unlock()
				}
			}()

			logger, _ := test.NewNullLogger()
			eg := enterrors.NewErrorGroupWrapper(logger)
			eg.Go(func() error { return tt.write(ctx, s, id) })

			require.Eventually(t, func() bool { return snapshotRaceParkedOn(tt.parkedIn) },
				10*time.Second, time.Millisecond, "writer never parked on the object lock")

			rec := &snapshotRaceRecorder{}
			disarm := s.registerDoubleWriteWithScope([]string{"text"}, nil, rec.callbacks)
			defer disarm("text")

			lock.Unlock()
			locked = false
			require.NoError(t, eg.Wait())

			newDocID := snapshotRaceStoredDocID(t, s, idBytes)
			if tt.docIDChanges {
				require.NotEqual(t, oldDocID, newDocID, "fixture: the write must change the docID")
			} else if tt.seeded {
				require.Equal(t, oldDocID, newDocID, "fixture: the write must keep the docID")
			}

			adds, dels := rec.snapshot()
			assert.Contains(t, adds, snapshotRaceCall{newDocID, "text"},
				"write that was waiting when the migration armed must be mirrored (adds=%v)", adds)
			if tt.seeded && !tt.addOnly {
				assert.Contains(t, dels, snapshotRaceCall{oldDocID, "text"},
					"old docID must be mirrored out (dels=%v)", dels)
			}
		})
	}
}
