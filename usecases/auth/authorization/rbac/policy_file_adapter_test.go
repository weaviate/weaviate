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

package rbac

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/casbin/casbin/v2"
	"github.com/casbin/casbin/v2/model"
	"github.com/stretchr/testify/require"
)

func TestPolicyFileAdapterSavePolicy(t *testing.T) {
	const oldPolicy = "p, old, data, read"

	tests := []struct {
		name string
		// prepare runs after the policy file holds oldPolicy.
		prepare func(t *testing.T, path string)
		wantErr bool
		check   func(t *testing.T, path string)
	}{
		{
			name: "replaces the file instead of rewriting it in place",
			prepare: func(t *testing.T, path string) {
				f, err := os.Open(path)
				require.NoError(t, err)
				t.Cleanup(func() { f.Close() })
				t.Cleanup(func() {
					got, err := io.ReadAll(f)
					require.NoError(t, err)
					require.Equal(t, oldPolicy, string(got), "a reader of the old file sees it change")
				})
			},
			check: func(t *testing.T, path string) {
				require.Equal(t, "p, new, data, read", readFile(t, path))
			},
		},
		{
			name: "a failed write keeps the old file",
			prepare: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path+".tmp", 0o755))
			},
			wantErr: true,
			check: func(t *testing.T, path string) {
				require.Equal(t, oldPolicy, readFile(t, path))
			},
		},
		{
			name: "keeps the file mode",
			prepare: func(t *testing.T, path string) {
				require.NoError(t, os.Chmod(path, 0o600))
			},
			check: func(t *testing.T, path string) {
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "policy.csv")
			require.NoError(t, os.WriteFile(path, []byte(oldPolicy), 0o644))
			tt.prepare(t, path)

			m, err := model.NewModelFromString(`
[request_definition]
r = sub, obj, act
[policy_definition]
p = sub, obj, act
[policy_effect]
e = some(where (p.eft == allow))
[matchers]
m = r.sub == p.sub
`)
			require.NoError(t, err)
			enforcer, err := casbin.NewEnforcer(m, newPolicyFileAdapter(path))
			require.NoError(t, err)
			enforcer.ClearPolicy()
			_, err = enforcer.AddPolicy("new", "data", "read")
			require.NoError(t, err)

			err = enforcer.SavePolicy()
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tt.check(t, path)
		})
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}
