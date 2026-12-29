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
	"github.com/weaviate/weaviate/usecases/sharding"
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

// A property add appended for a missing class would apply after a create of the class appended meanwhile, unchecked.
func TestStoreExecute_AddPropertyOnMissingClassIsNeverAppended(t *testing.T) {
	srv, _ := newBarrierTestStore(t)
	st := srv.store
	_, err := st.Execute(addClassCmd(t, "Other"))
	require.NoError(t, err)

	sub, err := json.Marshal(&command.AddPropertyRequest{
		Properties: []*models.Property{{Name: "title", DataType: []string{"text"}}},
	})
	require.NoError(t, err)
	before := st.raft.Load().LastIndex()
	_, err = st.Execute(&command.ApplyRequest{Type: command.ApplyRequest_TYPE_ADD_PROPERTY, Class: "Missing", SubCommand: sub})
	require.ErrorIs(t, err, schema.ErrClassNotFound)
	require.Equal(t, before, st.raft.Load().LastIndex(), "the add was appended")
}

// An ADD_CLASS committed but not yet applied on the leader must still be visible
// to the case-variant check of the add that follows it.
func TestStoreExecute_AddPropertyCaseVariantJudgedAgainstQueuedAddClass(t *testing.T) {
	srv, m := newBarrierTestStore(t)
	st := srv.store
	_, err := st.Execute(addClassCmd(t, "Other"))
	require.NoError(t, err)

	// Holds the leader's apply so the next ADD_CLASS is committed but not applied.
	applying, release := make(chan struct{}), make(chan struct{})
	m.indexer.On("AddProperty", "Other", mock.Anything).
		Run(func(mock.Arguments) { close(applying); <-release }).Return(nil).Once()
	m.indexer.On("AddProperty", "Docs", mock.Anything).Return(nil)

	addProp := func(class, name string) *command.ApplyRequest {
		sub, err := json.Marshal(&command.AddPropertyRequest{
			Properties: []*models.Property{{Name: name, DataType: []string{"text"}}},
		})
		require.NoError(t, err)
		return &command.ApplyRequest{Type: command.ApplyRequest_TYPE_ADD_PROPERTY, Class: class, SubCommand: sub}
	}
	sub, err := json.Marshal(&command.AddClassRequest{
		Class: &models.Class{Class: "Docs", Properties: []*models.Property{{Name: "foobar", DataType: []string{"int"}}}},
		State: &sharding.State{PartitioningEnabled: true},
	})
	require.NoError(t, err)
	addDocs := &command.ApplyRequest{Type: command.ApplyRequest_TYPE_ADD_CLASS, Class: "Docs", SubCommand: sub}

	var wg sync.WaitGroup
	var slowErr, addClassErr, variantErr error
	wg.Add(3)
	go func() { defer wg.Done(); _, slowErr = st.Execute(addProp("Other", "x")) }()
	<-applying

	rn := st.raft.Load()
	before := rn.LastIndex()
	go func() { defer wg.Done(); _, addClassErr = st.Execute(addDocs) }()
	require.Eventually(t, func() bool { return rn.LastIndex() > before }, 5*time.Second, time.Millisecond,
		"ADD_CLASS never reached the log")
	require.Nil(t, st.SchemaReader().ReadOnlyClass("Docs"), "ADD_CLASS must not be applied yet")

	go func() { defer wg.Done(); _, variantErr = st.Execute(addProp("Docs", "fooBar")) }()
	// The add blocks on the held apply either way; release once it has had time
	// to read the schema, so a missing barrier lets it pass.
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()

	require.NoError(t, slowErr)
	require.NoError(t, addClassErr)
	require.ErrorIs(t, variantErr, schema.ErrBadRequest)

	var names []string
	require.NoError(t, st.SchemaReader().Read("Docs", false, func(c *models.Class, _ *sharding.State) error {
		for _, p := range c.Properties {
			names = append(names, p.Name)
		}
		return nil
	}))
	require.Equal(t, []string{"foobar"}, names)
}
