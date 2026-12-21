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

package clusterapi

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/weaviate/weaviate/entities/objectcount"
)

const (
	// maxObjectCountRequest bounds a pull's body, an ETag per bucket of counts.
	maxObjectCountRequest = 16 << 20
	// maxConcurrentAnswers bounds the pulls answered at once: an owner without
	// counts yet gets every shard it owns.
	maxConcurrentAnswers = 4
	// answerWriteTime bounds writing an answer, so an owner gone without a
	// reset does not hold its slot until TCP gives up.
	answerWriteTime = time.Minute
)

type objectCountSource interface {
	PeerObjectCounts(req objectcount.Request) objectcount.Response
}

type objectCounts struct {
	source  objectCountSource
	auth    auth
	answers chan struct{}
}

func NewObjectCounts(source objectCountSource, auth auth) *objectCounts {
	return &objectCounts{source: source, auth: auth, answers: make(chan struct{}, maxConcurrentAnswers)}
}

// Handler answers a shard owner's pull of this node's object counts from the
// counts the node already holds; it never counts.
func (o *objectCounts) Handler() http.Handler {
	return o.auth.handleFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Method != http.MethodPost {
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		// read the body first: only then does the request's context end when the owner gives up
		var req objectcount.Request
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxObjectCountRequest)).Decode(&req); err != nil {
			http.Error(w, "decode object count request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.Owner == "" {
			http.Error(w, "object count request names no owner", http.StatusBadRequest)
			return
		}
		select {
		case o.answers <- struct{}{}:
			defer func() { <-o.answers }()
		case <-r.Context().Done():
			return
		}
		if r.Context().Err() != nil {
			return
		}
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(answerWriteTime))
		body, err := json.Marshal(o.source.PeerObjectCounts(req))
		if err != nil {
			http.Error(w, "encode object counts: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	})
}
