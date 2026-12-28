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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/cluster/schema"
)

func TestTenantReservations(t *testing.T) {
	tests := []struct {
		name    string
		held    map[string][]string // class -> names reserved by earlier requests
		exists  []string            // names the schema holds exactly
		class   string
		request []string
		wantMsg string
	}{
		{name: "variant of a reserved name", held: map[string][]string{"Books": {"Alice"}}, class: "Books", request: []string{"alice"}, wantMsg: `class "Books": conflict for tenant "alice": already in use or provided multiple times (differs only in letter case from another tenant)`},
		{name: "same spelling reserved", held: map[string][]string{"Books": {"Alice"}}, class: "Books", request: []string{"Alice"}},
		{name: "existing pair re-sent", held: map[string][]string{"Books": {"Alice"}}, exists: []string{"Alice", "alice"}, class: "Books", request: []string{"alice"}},
		{name: "re-send of an existing name against a reserved variant", held: map[string][]string{"Books": {"Alice"}}, exists: []string{"alice"}, class: "Books", request: []string{"alice"}, wantMsg: `conflict for tenant "alice"`},
		{name: "variant of a reserved name that exists", held: map[string][]string{"Books": {"Alice"}}, exists: []string{"Alice"}, class: "Books", request: []string{"alice"}, wantMsg: `conflict for tenant "alice"`},
		{name: "variant reserved in another class", held: map[string][]string{"Movies": {"Alice"}}, class: "Books", request: []string{"alice"}},
		{name: "variant reserved under another spelling of the class", held: map[string][]string{"BOOKS": {"Alice"}}, class: "Books", request: []string{"alice"}, wantMsg: `conflict for tenant "alice"`},
		{name: "one variant refuses the whole request", held: map[string][]string{"Books": {"Alice"}}, class: "Books", request: []string{"Bob", "alice"}, wantMsg: `conflict for tenant "alice"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var r tenantReservations
			exists := func(name string) bool { return slices.Contains(tc.exists, name) }
			for class, names := range tc.held {
				require.NoError(t, r.reserve(class, names, exists))
			}

			err := r.reserve(tc.class, tc.request, exists)
			if tc.wantMsg == "" {
				require.NoError(t, err)
				r.release(tc.class, tc.request)
			} else {
				require.ErrorIs(t, err, schema.ErrBadRequest)
				require.ErrorContains(t, err, tc.wantMsg)
			}

			for class, names := range tc.held {
				r.release(class, names)
			}
			require.Nil(t, r.names, "a refused request kept a reservation, or the last release kept the map")
		})
	}
}

// A name stays reserved until every request holding it has released it.
func TestTenantReservations_ReleaseCountsHolders(t *testing.T) {
	var r tenantReservations
	never := func(string) bool { return false }
	require.NoError(t, r.reserve("Books", []string{"Alice"}, never))
	require.NoError(t, r.reserve("Books", []string{"Alice"}, never))

	r.release("Books", []string{"Alice"})
	require.Error(t, r.reserve("Books", []string{"alice"}, never), "released by one holder of two")

	r.release("Books", []string{"Alice"})
	require.NoError(t, r.reserve("Books", []string{"alice"}, never))
}
