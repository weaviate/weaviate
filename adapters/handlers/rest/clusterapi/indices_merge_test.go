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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/clusterapi/shared"
	"github.com/weaviate/weaviate/usecases/objects"
)

// mergingShards embeds shards so only MergeObject needs implementing
type mergingShards struct {
	shards
	err error
}

func (m mergingShards) MergeObject(context.Context, string, string, objects.MergeDocument, uint64) error {
	return m.err
}

// A merge into an object a concurrent delete removed is a 404 for the
// coordinator, not a 500 (weaviate/weaviate#14418).
func TestMergeObjectErrorStatusMapping(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode int
	}{
		{"merged", nil, http.StatusNoContent},
		{"object deleted meanwhile", objects.NewErrDirtyWriteOfDeletedObject(errors.New("object not found")), http.StatusNotFound},
		{"other error", io.ErrUnexpectedEOF, http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := logrus.New()
			logger.SetOutput(&bytes.Buffer{})
			idx := NewIndices(mergingShards{err: tt.err}, startedDB{},
				NewNoopAuthHandler(), func() bool { return false }, logger)

			body, err := shared.IndicesPayloads.MergeDoc.Marshal(objects.MergeDocument{
				Class: "MyClass", ID: "73f2eb5f-5abf-447a-81ca-74b1dd168247",
			})
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPatch,
				"/indices/MyClass/shards/myshard/objects/73f2eb5f-5abf-447a-81ca-74b1dd168247",
				bytes.NewReader(body))
			shared.IndicesPayloads.MergeDoc.SetContentTypeHeaderReq(req)

			rec := httptest.NewRecorder()
			idx.Indices().ServeHTTP(rec, req)
			require.Equal(t, tt.wantCode, rec.Code, "body: %s", rec.Body.String())
		})
	}
}
