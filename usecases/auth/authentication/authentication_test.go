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

package authentication

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
)

func TestIsOwnUser(t *testing.T) {
	oidcBob := &models.Principal{Username: "bob", UserType: models.UserTypeInputOidc}
	dbBob := &models.Principal{Username: "bob", UserType: models.UserTypeInputDb}

	tests := []struct {
		name      string
		principal *models.Principal
		userName  string
		userType  AuthType
		want      bool
	}{
		{name: "same oidc user", principal: oidcBob, userName: "bob", userType: AuthTypeOIDC, want: true},
		{name: "same db user", principal: dbBob, userName: "bob", userType: AuthTypeDb, want: true},
		{name: "db caller, oidc user with the same name", principal: dbBob, userName: "bob", userType: AuthTypeOIDC},
		{name: "other name", principal: dbBob, userName: "alice", userType: AuthTypeDb},
		{name: "anonymous caller", userName: "bob", userType: AuthTypeDb},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, IsOwnUser(tt.principal, tt.userName, tt.userType))
		})
	}
}
