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

package schema

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	command "github.com/weaviate/weaviate/cluster/proto/api"
	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

// TestRestoreTargetFree pins the leader-confirmed checks that refuse a class restore before it is proposed.
func TestRestoreTargetFree(t *testing.T) {
	tests := []struct {
		name         string
		target       string
		localSimilar string
		classes      map[string][]string
		aliases      map[string][]string
		namespaces   []command.Namespace
		nsErr        error
		wantErr      string
		wantIs       error
	}{
		{name: "free", target: "Movies"},
		{name: "class exists", target: "Movies", classes: map[string][]string{"Movies": {"Movies"}}, wantErr: "class name Movies already exists"},
		{name: "alias exists", target: "Movies", aliases: map[string][]string{"Movies": {"Movies"}}, wantErr: "alias name Movies already exists"},
		{name: "MOVIES vs Movies class", target: "Movies", localSimilar: "MOVIES", classes: map[string][]string{"MOVIES": {"MOVIES"}}, wantErr: `found similar class "MOVIES"`, wantIs: clusterSchema.ErrClassExists},
		{name: "MOVIES vs Movies alias", target: "Movies", localSimilar: "MOVIES", aliases: map[string][]string{"MOVIES": {"MOVIES"}}, wantErr: `found similar alias "MOVIES"`, wantIs: clusterSchema.ErrClassExists},
		{name: "case variant only in a stale local schema", target: "Movies", localSimilar: "MOVIES"},
		{name: "active namespace", target: "ns1:Movies", namespaces: []command.Namespace{{Name: "ns1", State: command.NamespaceStateActive}}},
		{name: "suspended namespace", target: "ns1:Movies", namespaces: []command.Namespace{{Name: "ns1", State: command.NamespaceStateSuspended}}, wantIs: namespaces.ErrNamespaceSuspended},
		{name: "deleting namespace", target: "ns1:Movies", namespaces: []command.Namespace{{Name: "ns1", State: command.NamespaceStateDeleting}}, wantIs: namespaces.ErrNamespaceDeleting},
		{name: "missing namespace", target: "ns1:Movies", wantIs: namespaces.ErrNamespaceGone},
		{name: "namespace unreadable", target: "ns1:Movies", nsErr: errors.New("no leader"), wantErr: "no leader"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, fsm := newTestHandler(t, &fakeDB{})
			fsm.countClassEqual = true
			fsm.On("ClassEqual", mock.Anything).Return(tc.localSimilar)
			fsm.On("GetNamespaces", mock.Anything).Return(tc.namespaces, tc.nsErr).Maybe()
			for _, name := range []string{"Movies", "MOVIES", "ns1:Movies"} {
				classes := map[string]versioned.Class{}
				if _, ok := tc.classes[name]; ok {
					classes[name] = versioned.Class{Class: &models.Class{Class: name}}
				}
				fsm.On("QueryReadOnlyClasses", []string{name}).Return(classes, nil).Maybe()
				aliases := []*models.Alias{}
				if _, ok := tc.aliases[name]; ok {
					aliases = append(aliases, &models.Alias{Alias: name, Class: "Other"})
				}
				fsm.On("GetAliases", mock.Anything, name, (*models.Class)(nil)).Return(aliases, nil).Maybe()
			}

			err := handler.restoreTargetFree(context.Background(), tc.target)

			if tc.wantErr == "" && tc.wantIs == nil {
				require.NoError(t, err)
				return
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			}
			if tc.wantIs != nil {
				require.ErrorIs(t, err, tc.wantIs)
			}
		})
	}
}
