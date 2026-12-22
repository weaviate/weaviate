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

package types

import (
	"context"
	"errors"
)

// ErrWaitWithinApply is returned for a schema version wait made from inside the
// RAFT apply loop: the version can only be applied once that apply returns.
var ErrWaitWithinApply = errors.New("wait for a schema version inside the raft apply loop")

type withinApplyKey struct{}

// WithinApply marks ctx as running inside the RAFT apply loop, so a schema
// version wait on it fails at once instead of blocking the loop.
func WithinApply(ctx context.Context) context.Context {
	return context.WithValue(ctx, withinApplyKey{}, struct{}{})
}

// IsWithinApply reports whether ctx was marked by WithinApply.
func IsWithinApply(ctx context.Context) bool {
	return ctx.Value(withinApplyKey{}) != nil
}
