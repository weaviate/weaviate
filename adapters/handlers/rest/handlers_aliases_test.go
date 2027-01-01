//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2027 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/schema"
	"github.com/weaviate/weaviate/cluster/schema/leader"
	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/namespaces"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

// aliasRefusingLeader refuses every alias create with err.
type aliasRefusingLeader struct {
	leader.Schema
	err error
}

func (l aliasRefusingLeader) CreateAlias(context.Context, string, *models.Class) (uint64, error) {
	return 0, l.err
}

// A namespaced user can still reach this handler on a node that has not applied
// the suspend yet. The RAFT leader then refuses the create.
func TestAddAlias_NamespaceRefusal(t *testing.T) {
	reader := local.NewMockSchemaReader(t)
	reader.EXPECT().ReadOnlyClass("alpha:Movies").Return(&models.Class{Class: "alpha:Movies"})
	handler, err := schemaUC.NewHandler(reader,
		aliasRefusingLeader{err: fmt.Errorf("apply: %w", namespaces.ErrNamespaceSuspended)},
		nil, nil, nil, logrus.New(), &authorization.DummyAuthorizer{}, nil, config.Config{},
		nil, nil, nil, nil, nil, nil, schemaUC.Parser{}, nil, nil, nil, wlnamespaces.NewPrefixing())
	require.NoError(t, err)
	h := &aliasesHandlers{
		manager:             &schemaUC.Manager{Handler: handler},
		metricRequestsTotal: newAliasesRequestsTotal(nil, logrus.New()),
	}

	res := h.addAlias(schema.AliasesCreateParams{
		HTTPRequest: httptest.NewRequest(http.MethodPost, "/v1/aliases", nil),
		Body:        &models.Alias{Alias: "Films", Class: "Movies"},
	}, &models.Principal{Username: "alpha:u1", Namespace: "alpha"})

	require.IsType(t, &schema.AliasesCreateUnprocessableEntity{}, res)
}
