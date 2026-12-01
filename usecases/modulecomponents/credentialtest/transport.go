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

package credentialtest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
)

// Transport records every request and answers each with a fixed JSON response,
// so a test can send to a provider's real host without the network.
type Transport struct {
	body     []byte
	mu       sync.Mutex
	requests []*http.Request
}

func NewTransport(t *testing.T, response any) *Transport {
	t.Helper()
	body, err := json.Marshal(response)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	return &Transport{body: body}
}

func (tr *Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	tr.mu.Lock()
	tr.requests = append(tr.requests, r.Clone(context.Background()))
	tr.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(tr.body)),
		Request:    r,
	}, nil
}

// Requests returns the requests received so far.
func (tr *Transport) Requests() []*http.Request {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]*http.Request(nil), tr.requests...)
}

// InstallAsDefault makes tr http.DefaultTransport until the test ends. Call it
// before the module's New, which reads it through NewBaseHttpClient. It turns
// off MODULES_VALIDATE_BASE_URL, whose SSRF check needs an *http.Transport.
func (tr *Transport) InstallAsDefault(t *testing.T) {
	t.Setenv("MODULES_VALIDATE_BASE_URL", "")
	previous := http.DefaultTransport
	http.DefaultTransport = tr
	t.Cleanup(func() { http.DefaultTransport = previous })
}
