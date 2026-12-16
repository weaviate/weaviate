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

package filters

import (
	"sync"
	"sync/atomic"

	"github.com/weaviate/weaviate/entities/inverted"
)

// ContainsEncoding is what a batched Contains key build reads besides the values.
// Equal must report true only when both encodings build the same keys from the
// same values. A false result costs one more build.
type ContainsEncoding interface {
	Equal(other ContainsEncoding) bool
}

// containsKeysCache holds the batched Contains keys built from one Value, one
// entry per encoding.
type containsKeysCache struct {
	mu      sync.Mutex
	entries []*containsKeysEntry
	// shared is atomic because concurrent hybrid sub-searches mark one filter.
	shared atomic.Bool
}

type containsKeysEntry struct {
	encoding ContainsEncoding
	once     sync.Once
	keys     inverted.SortedKeys
	err      error
}

// ContainsKeys returns the keys build makes for encoding, calling it once per
// encoding and sharing its keys or error with every caller, who wait out a build
// in progress. Classification applies one targetWhere Value to every target class.
func (v *Value) ContainsKeys(encoding ContainsEncoding,
	build func() (inverted.SortedKeys, error),
) (inverted.SortedKeys, error) {
	e := v.containsKeys.entry(encoding)
	e.once.Do(func() { e.keys, e.err = build() })
	return e.keys, e.err
}

func (c *containsKeysCache) entry(encoding ContainsEncoding) *containsKeysEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.entries {
		if e.encoding.Equal(encoding) {
			return e
		}
	}
	e := &containsKeysEntry{encoding: encoding}
	c.entries = append(c.entries, e)
	return e
}

// ShareContainsHashes marks every clause's Value as read by several local shards,
// so a ContainsAny or ContainsNone build attaches one WithHashes table for them
// all. A mark set after the build has no effect, and f may be nil.
func (f *LocalFilter) ShareContainsHashes() {
	if f != nil {
		shareContainsHashes(f.Root)
	}
}

func shareContainsHashes(clause *Clause) {
	if clause == nil {
		return
	}
	if clause.Value != nil {
		clause.Value.containsKeys.shared.Store(true)
	}
	for i := range clause.Operands {
		shareContainsHashes(&clause.Operands[i])
	}
}

// ContainsHashesShared reports whether ShareContainsHashes marked v.
func (v *Value) ContainsHashesShared() bool {
	return v.containsKeys.shared.Load()
}
