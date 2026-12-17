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

package geopoints

import (
	"context"
	"fmt"

	"github.com/weaviate/sroar"
)

// SegmentError is a failed read of segments[Index] in WithinRange.
type SegmentError struct {
	Index int
	Err   error
}

func (e *SegmentError) Error() string { return fmt.Sprintf("segment %d: %v", e.Index, e.Err) }

func (e *SegmentError) Unwrap() error { return e.Err }

// WithinRange returns the doc IDs within c: the matches of every layer less
// the removals of every layer. A removal hides its doc ID in every layer,
// older or newer, until the merge into the oldest segment discards it.
//
// The memtables' matches and removals are read under all their read locks
// held together, so they are of one moment: a write that lands during the
// query shows in both or in neither.
func WithinRange(ctx context.Context, c *Circle, segments []*SegmentReader, memtables []*Memtable) (*sroar.Bitmap, error) {
	out := sroar.NewBitmap()
	for i, s := range segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := s.WithinRange(ctx, c, out); err != nil {
			return nil, &SegmentError{Index: i, Err: err}
		}
	}

	if err := withinMemtables(ctx, c, memtables, out); err != nil {
		return nil, err
	}

	for i, s := range segments {
		if err := s.RemoveDeleted(out); err != nil {
			return nil, &SegmentError{Index: i, Err: err}
		}
	}
	return out, nil
}

func withinMemtables(ctx context.Context, c *Circle, memtables []*Memtable, out *sroar.Bitmap) error {
	for _, m := range memtables {
		m.lock.RLock()
	}
	defer func() {
		for _, m := range memtables {
			m.lock.RUnlock()
		}
	}()

	for _, m := range memtables {
		if err := m.withinRange(ctx, c, out); err != nil {
			return err
		}
	}
	for _, m := range memtables {
		if m.deletedCount > 0 && !out.IsEmpty() {
			out.AndNot(m.deleted)
		}
	}
	return nil
}
