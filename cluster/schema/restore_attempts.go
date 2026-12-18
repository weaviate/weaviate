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
	"encoding/json"
	"fmt"
	"sync"
)

// maxEndedRestoreAttempts bounds the ended restore attempts kept; the oldest is evicted first.
const maxEndedRestoreAttempts = 1024

// endedRestoreAttempts holds, in log order, the attempts whose RESTORE_ATTEMPT_DONE was applied.
type endedRestoreAttempts struct {
	mu    sync.Mutex
	order []string
	ids   map[string]struct{}
}

func (e *endedRestoreAttempts) add(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.addLocked(id)
}

func (e *endedRestoreAttempts) addLocked(id string) {
	if _, ok := e.ids[id]; ok {
		return
	}
	if e.ids == nil {
		e.ids = map[string]struct{}{}
	}
	e.ids[id] = struct{}{}
	e.order = append(e.order, id)
	if len(e.order) > maxEndedRestoreAttempts {
		delete(e.ids, e.order[0])
		e.order = e.order[1:]
	}
}

func (e *endedRestoreAttempts) has(id string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.ids[id]
	return ok
}

func (e *endedRestoreAttempts) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.order...)
}

func (e *endedRestoreAttempts) reset(ids []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.order, e.ids = nil, nil
	for _, id := range ids {
		e.addLocked(id)
	}
}

// EndedRestoreAttemptsSnapshot returns the ended restore attempts in log order, nil when there are none.
func (s *SchemaManager) EndedRestoreAttemptsSnapshot() ([]byte, error) {
	ids := s.endedRestoreAttempts.list()
	if len(ids) == 0 {
		return nil, nil
	}
	return json.Marshal(ids)
}

// RestoreEndedRestoreAttempts replaces the ended restore attempts with a snapshot's; empty data, from an older snapshot, clears them.
func (s *SchemaManager) RestoreEndedRestoreAttempts(data []byte) error {
	var ids []string
	if len(data) > 0 {
		if err := json.Unmarshal(data, &ids); err != nil {
			return fmt.Errorf("decode ended restore attempts: %w", err)
		}
	}
	s.endedRestoreAttempts.reset(ids)
	return nil
}

// ReleaseEndedRestoreAttempts releases the staging of every ended restore attempt, which a snapshot install or an OS crash may have left.
func (s *SchemaManager) ReleaseEndedRestoreAttempts() {
	for _, id := range s.endedRestoreAttempts.list() {
		if err := s.db.ReleaseRestoreAttempt(id); err != nil {
			s.log.WithField("attempt_id", id).Errorf("release ended restore attempt staging: %v", err)
		}
	}
}
