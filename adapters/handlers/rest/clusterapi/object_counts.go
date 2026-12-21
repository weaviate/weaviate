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
	// maxTotalRequest bounds a total's body, a collection name.
	maxTotalRequest = 1 << 16
	// maxConcurrentAnswers bounds the pulls answered at once: an owner without
	// counts yet gets every shard it owns. Requests for one collection's counts,
	// sent for a node that does not answer for its total, have as many of their
	// own, so they cannot hold up the owners' pulls.
	maxConcurrentAnswers = 4
	// answerWriteTime bounds writing an answer, so an owner gone without a
	// reset does not hold its slot until TCP gives up.
	answerWriteTime = time.Minute
)

type objectCountSource interface {
	PeerObjectCounts(req objectcount.Request) objectcount.Response
	ObjectCountTotal(collection string) (objectcount.Total, bool)
}

type objectCounts struct {
	source            objectCountSource
	auth              auth
	answers           chan struct{}
	collectionAnswers chan struct{}
}

func NewObjectCounts(source objectCountSource, auth auth) *objectCounts {
	return &objectCounts{
		source:            source,
		auth:              auth,
		answers:           make(chan struct{}, maxConcurrentAnswers),
		collectionAnswers: make(chan struct{}, maxConcurrentAnswers),
	}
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
		answers := o.answers
		if req.Collection != "" {
			answers = o.collectionAnswers
		}
		select {
		case answers <- struct{}{}:
			defer func() { <-answers }()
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

// TotalHandler answers with this node's total of the shards of a collection it
// owns, from its last pull; it never counts. A node that has not counted the
// collection yet answers 404, as one without the endpoint does.
func (o *objectCounts) TotalHandler() http.Handler {
	return o.auth.handleFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.Method != http.MethodPost {
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		var req objectcount.TotalRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxTotalRequest)).Decode(&req); err != nil {
			http.Error(w, "decode object count total request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.Collection == "" {
			http.Error(w, "object count total request names no collection", http.StatusBadRequest)
			return
		}
		total, ok := o.source.ObjectCountTotal(req.Collection)
		if !ok {
			http.Error(w, "collection not counted here yet", http.StatusNotFound)
			return
		}
		body, err := json.Marshal(total)
		if err != nil {
			http.Error(w, "encode object count total: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	})
}
