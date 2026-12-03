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

package rest

import (
	"sync/atomic"

	"github.com/weaviate/weaviate/adapters/repos/db"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/license"
)

// idleShardCollectorHookKey prefixes every IdleShardCollector* runtime field.
const idleShardCollectorHookKey = "IdleShardCollector"

// idleShardCollectorModeFor is the only code that pairs lazy loading with
// Config.WeaviateLicense. Unloading has no flag of its own: it is on wherever
// lazy loading is, which is unless it is explicitly disabled.
func idleShardCollectorModeFor(cfg config.Config) license.Mode {
	lazyLoading := cfg.EnableLazyLoadShards == nil || *cfg.EnableLazyLoadShards
	return license.ModeFor(lazyLoading, cfg.WeaviateLicense)
}

// idleShardCollectorFor returns the unloader the DB gets; build, the only wl/
// code of unloading, runs in FeatureLicensed alone. Every other mode returns
// nil, which keeps today's lazy loading, with no warning and no refusal.
func idleShardCollectorFor(mode license.Mode, build func() db.ShardUnloader) db.ShardUnloader {
	switch mode {
	case license.FeatureLicensed:
		return build()
	case license.FeatureOff, license.FeatureUnlicensed:
	}
	return nil
}

// shardUnloaderRefresher is the licensed unloader's hook entry, named here so this file stays clear of wl/.
type shardUnloaderRefresher interface{ RefreshConfig() }

// idleShardCollectorRef hands the runtime-config hook, built before the DB, the collector built with the DB.
type idleShardCollectorRef struct {
	refresher atomic.Pointer[shardUnloaderRefresher]
}

// set publishes u to the hook; nil or an unloader without RefreshConfig leaves it a no-op.
func (r *idleShardCollectorRef) set(u db.ShardUnloader) {
	if refresher, ok := u.(shardUnloaderRefresher); ok {
		r.refresher.Store(&refresher)
	}
}

// idleShardCollectorHooks returns the runtime-config hook that applies changed
// knobs at once; none outside FeatureLicensed, so an unlicensed node logs nothing.
// Before set, the hook does nothing: the collector reads the knobs when it is built.
func idleShardCollectorHooks(mode license.Mode, ref *idleShardCollectorRef) map[string]func() error {
	switch mode {
	case license.FeatureLicensed:
		return map[string]func() error{idleShardCollectorHookKey: func() error {
			if refresher := ref.refresher.Load(); refresher != nil {
				(*refresher).RefreshConfig()
			}
			return nil
		}}
	case license.FeatureOff, license.FeatureUnlicensed:
	}
	return nil
}
