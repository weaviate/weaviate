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

package adminlist

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	authZErrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
)

func Test_AdminList_Authorizer(t *testing.T) {
	t.Run("with read requests", func(t *testing.T) {
		t.Run("with no users configured at all", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users:   []string{},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "R", "things")

			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with a nil principal", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users:   []string{},
			}

			principal := (*models.Principal)(nil)
			err := New(cfg).Authorize(context.Background(), principal, "R", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "anonymous")
		})

		t.Run("with a non-configured user, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "R", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with a configured admin user, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
					"johndoe",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "R", "things")
			assert.Nil(t, err)
		})

		t.Run("with a configured read-only user, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				ReadOnlyUsers: []string{
					"alice",
					"johndoe",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "R", "things")
			assert.Nil(t, err)
		})

		t.Run("with anonymous as read-only user and no principal, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				ReadOnlyUsers: []string{
					"anonymous",
				},
			}

			principal := (*models.Principal)(nil)
			err := New(cfg).Authorize(context.Background(), principal, "R", "things")
			assert.Nil(t, err)
		})
	})

	t.Run("with a non-configured group, it denies the request", func(t *testing.T) {
		cfg := Config{
			Enabled: true,
			Groups: []string{
				"band",
			},
		}

		principal := &models.Principal{
			Username: "alice",
			Groups: []string{
				"posse",
			},
		}
		err := New(cfg).Authorize(context.Background(), principal, "R", "things")
		assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
		assert.Contains(t, err.Error(), "forbidden")
		assert.Contains(t, err.Error(), "posse")
		assert.Contains(t, err.Error(), "alice")
	})

	t.Run("with a configured admin group, it allows the request", func(t *testing.T) {
		cfg := Config{
			Enabled: true,
			Groups: []string{
				"band",
				"posse",
			},
		}

		principal := &models.Principal{
			Username: "alice",
			Groups: []string{
				"posse",
			},
		}
		err := New(cfg).Authorize(context.Background(), principal, "R", "things")
		assert.Nil(t, err)
	})

	t.Run("with a configured read-only group, it allows the request", func(t *testing.T) {
		cfg := Config{
			Enabled: true,
			ReadOnlyGroups: []string{
				"band",
				"posse",
			},
		}

		principal := &models.Principal{
			Username: "johndoe",
			Groups: []string{
				"posse",
			},
		}

		err := New(cfg).Authorize(context.Background(), principal, "R", "things")
		assert.Nil(t, err)
	})

	t.Run("with a configured admin user and non-configured group, it allows the request", func(t *testing.T) {
		cfg := Config{
			Enabled: true,
			Users: []string{
				"alice",
				"johndoe",
			},
			Groups: []string{
				"band",
			},
		}

		principal := &models.Principal{
			Username: "johndoe",
			Groups: []string{
				"posse",
			},
		}

		err := New(cfg).Authorize(context.Background(), principal, "R", "things")
		assert.Nil(t, err)
	})

	t.Run("with a configured read-only user and non-configured read-only group, it allows the request", func(t *testing.T) {
		cfg := Config{
			Enabled: true,
			ReadOnlyUsers: []string{
				"alice",
				"johndoe",
			},
			ReadOnlyGroups: []string{
				"band",
			},
		}

		principal := &models.Principal{
			Username: "johndoe",
			Groups: []string{
				"posse",
			},
		}

		err := New(cfg).Authorize(context.Background(), principal, "R", "things")
		assert.Nil(t, err)
	})

	t.Run("with write/delete requests", func(t *testing.T) {
		t.Run("with a nil principal", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users:   []string{},
			}

			principal := (*models.Principal)(nil)
			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "anonymous")
		})

		t.Run("with no users configured at all", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users:   []string{},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with a non-configured user, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with an empty user, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
				},
			}

			principal := &models.Principal{
				Username: "",
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
		})

		t.Run("with a configured admin user, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
					"johndoe",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.Nil(t, err)
		})

		t.Run("with a configured read-only user, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				ReadOnlyUsers: []string{
					"alice",
					"johndoe",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with anonymous on the read-only list and a nil principal", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users:   []string{},
				ReadOnlyUsers: []string{
					"anonymous",
				},
			}

			principal := (*models.Principal)(nil)
			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "anonymous")
		})

		t.Run("with a non-configured group, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Groups: []string{
					"band",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
				Groups: []string{
					"posse",
				},
			}
			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "posse")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with an empty group, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Groups: []string{
					"band",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
				Groups:   []string{},
			}
			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
		})

		t.Run("with a configured admin group, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Groups: []string{
					"band",
					"posse",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
				Groups: []string{
					"band",
				},
			}
			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.Nil(t, err)
		})

		t.Run("with a configured read-only group, it denies the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				ReadOnlyGroups: []string{
					"band",
					"posse",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
				Groups: []string{
					"posse",
				},
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
			assert.Contains(t, err.Error(), "forbidden")
			assert.Contains(t, err.Error(), "johndoe")
			assert.Contains(t, err.Error(), "posse")
		})

		t.Run("with a configured admin user and non-configured group, it allows the request", func(t *testing.T) {
			cfg := Config{
				Enabled: true,
				Users: []string{
					"alice",
					"johndoe",
				},
				Groups: []string{
					"band",
				},
			}

			principal := &models.Principal{
				Username: "johndoe",
				Groups: []string{
					"posse",
				},
			}

			err := New(cfg).Authorize(context.Background(), principal, "create", "things")
			assert.Nil(t, err)
		})
	})
}

// Test_AdminList_DenialKeepsReadOnlyGroup pins that a denied write leaves the
// principal's groups intact, so a later read still matches the read-only group.
func Test_AdminList_DenialKeepsReadOnlyGroup(t *testing.T) {
	tests := []struct {
		name   string
		groups []string
	}{
		{name: "one group", groups: []string{"posse"}},
		{name: "two groups", groups: []string{"band", "posse"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := New(Config{Enabled: true, ReadOnlyGroups: []string{"posse"}})
			principal := &models.Principal{Username: "johndoe", Groups: slices.Clone(tt.groups)}

			err := authorizer.Authorize(context.Background(), principal, "create", "things")
			require.ErrorAs(t, err, new(authZErrors.Forbidden))
			require.NoError(t, authorizer.Authorize(context.Background(), principal, "R", "things"))
			assert.Equal(t, tt.groups, principal.Groups)
		})
	}
}

// TestAdminList_AuthorizeAndRequireActiveNamespace pins that the method still
// authorizes when it skips the namespace check.
func TestAdminList_AuthorizeAndRequireActiveNamespace(t *testing.T) {
	tests := []struct {
		name        string
		username    string
		wantAllowed bool
	}{
		{name: "an admin is allowed", username: "johndoe", wantAllowed: true},
		{name: "a non-admin is forbidden", username: "janedoe"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := New(Config{Enabled: true, Users: []string{"johndoe"}})

			err := authorizer.AuthorizeAndRequireActiveNamespace(context.Background(),
				&models.Principal{Username: tt.username}, "R", "alpha:Movies", "things")

			if tt.wantAllowed {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.True(t, errors.As(err, &authZErrors.Forbidden{}))
		})
	}
}

func TestAuthorizeBlankEntries(t *testing.T) {
	cfg := Config{
		Enabled:        true,
		Users:          []string{"alice", "", " "},
		ReadOnlyUsers:  []string{"bob", "", " "},
		Groups:         []string{"admins", "", " "},
		ReadOnlyGroups: []string{"readers", "", " "},
	}

	tests := []struct {
		name      string
		principal *models.Principal
		wantRead  bool
		wantWrite bool
	}{
		{name: "empty username", principal: &models.Principal{Username: ""}},
		{name: "whitespace username", principal: &models.Principal{Username: " "}},
		{name: "empty group", principal: &models.Principal{Username: "carol", Groups: []string{"staff", ""}}},
		{name: "whitespace group", principal: &models.Principal{Username: "carol", Groups: []string{" "}}},
		{name: "nil principal", principal: nil},
		{name: "admin user", principal: &models.Principal{Username: "alice"}, wantRead: true, wantWrite: true},
		{name: "read-only user", principal: &models.Principal{Username: "bob"}, wantRead: true},
		{name: "admin group next to an empty one", principal: &models.Principal{Username: "carol", Groups: []string{"", "admins"}}, wantRead: true, wantWrite: true},
		{name: "read-only group next to an empty one", principal: &models.Principal{Username: "carol", Groups: []string{"", "readers"}}, wantRead: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer := New(cfg)
			for verb, want := range map[string]bool{"R": tt.wantRead, "C": tt.wantWrite} {
				err := authorizer.Authorize(context.Background(), tt.principal, verb, "things")
				if want {
					assert.NoError(t, err, verb)
					continue
				}
				assert.ErrorAs(t, err, &authZErrors.Forbidden{}, verb)
			}
		})
	}
}
