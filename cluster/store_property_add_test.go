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

package cluster

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
)

// Concurrent adds of names differing only in case must admit exactly one: the
// second add is judged after the first has applied.
func TestStoreExecute_AddPropertyCaseVariantsSerialize(t *testing.T) {
	const class = "Docs"
	srv, m := newBarrierTestStore(t)
	st := srv.store
	_, err := st.Execute(addClassCmd(t, class))
	require.NoError(t, err)

	m.indexer.On("AddProperty", class, mock.Anything).
		Run(func(mock.Arguments) { time.Sleep(50 * time.Millisecond) }).
		Return(nil)

	addProp := func(name string) *command.ApplyRequest {
		sub, err := json.Marshal(&command.AddPropertyRequest{
			Properties: []*models.Property{{Name: name, DataType: []string{"text"}}},
		})
		require.NoError(t, err)
		return &command.ApplyRequest{Type: command.ApplyRequest_TYPE_ADD_PROPERTY, Class: class, SubCommand: sub}
	}

	names := []string{"title", "Title", "TITLE", "tItLe"}
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, errs[i] = st.Execute(addProp(name))
		}()
	}
	close(start)
	wg.Wait()

	admitted := 0
	for _, err := range errs {
		if err == nil {
			admitted++
			continue
		}
		require.ErrorIs(t, err, schema.ErrBadRequest)
	}
	require.Equal(t, 1, admitted)
}
