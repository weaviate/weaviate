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
	"encoding/json"
	"net/http"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster"
	"github.com/weaviate/weaviate/usecases/license"
)

// setupRaftDebugHandlers registers the RAFT debug endpoints on mux.
// The admin endpoints are operator escape hatches (see the self-recovery
// runbook). The acceptance suite also uses them. They are registered only
// when self-recovery is not off. GET /debug/raft/auth does not depend on the
// self-recovery mode.
func setupRaftDebugHandlers(mux *http.ServeMux, selfRecoveryMode license.Mode, raft *cluster.Raft,
	raftAuth func() (agreed, working uint32, enforcementDisabled, enabled bool), logger logrus.FieldLogger,
) {
	setupRaftAuthDebugHandler(mux, raftAuth, logger)
	if selfRecoveryMode == license.FeatureOff {
		return
	}

	// POST /debug/raft/snapshot — blocks until the local snapshot completes.
	mux.HandleFunc("/debug/raft/snapshot", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed; use POST", http.StatusMethodNotAllowed)
			return
		}
		if raft == nil {
			http.Error(w, "raft is not configured on this node", http.StatusServiceUnavailable)
			return
		}
		if err := raft.ForceSnapshot(); err != nil {
			logger.Errorf("force snapshot failed: %v", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		if _, err := w.Write([]byte(`{"status":"snapshot_taken"}` + "\n")); err != nil {
			logger.Debugf("raft snapshot: response write failed (client disconnect?): %v", err)
		}
	}))
}

// setupRaftAuthDebugHandler registers GET /debug/raft/auth on mux. The
// endpoint reports this node's raft auth levels. It registers nothing when no
// raft auth secret is set, so a node without one answers 404 on that path. It
// does not depend on the self-recovery mode.
func setupRaftAuthDebugHandler(mux *http.ServeMux, raftAuth func() (agreed, working uint32, enforcementDisabled, enabled bool), logger logrus.FieldLogger) {
	if _, _, _, enabled := raftAuth(); !enabled {
		return
	}
	mux.HandleFunc("/debug/raft/auth", raftAuthHandler(raftAuth, logger))
}

// raftAuthHandler serves GET /debug/raft/auth from raftAuth.
func raftAuthHandler(raftAuth func() (agreed, working uint32, enforcementDisabled, enabled bool), logger logrus.FieldLogger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed; use GET", http.StatusMethodNotAllowed)
			return
		}
		agreed, working, enforcementDisabled, enabled := raftAuth()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(raftAuthStatus{
			AgreedLevel:         agreed,
			WorkingLevel:        working,
			EnforcementDisabled: enforcementDisabled,
			SecretConfigured:    enabled,
		}); err != nil {
			logger.Debugf("raft auth: response write failed (client disconnect?): %v", err)
		}
	}
}

// raftAuthStatus is the body of GET /debug/raft/auth.
type raftAuthStatus struct {
	AgreedLevel         uint32 `json:"agreed_level"`
	WorkingLevel        uint32 `json:"working_level"`
	EnforcementDisabled bool   `json:"enforcement_disabled"`
	SecretConfigured    bool   `json:"secret_configured"`
}
