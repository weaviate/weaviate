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
	"fmt"

	gproto "google.golang.org/protobuf/proto"

	cmd "github.com/weaviate/weaviate/cluster/proto/api"
)

// DecodeAddTenantNames decodes an AddTenantsRequest sub-command into its tenant names.
func DecodeAddTenantNames(sub []byte) ([]string, error) {
	atr := &cmd.AddTenantsRequest{}
	if err := gproto.Unmarshal(sub, atr); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	names := make([]string, 0, len(atr.Tenants))
	for _, t := range atr.Tenants {
		if t != nil {
			names = append(names, t.Name)
		}
	}
	return names, nil
}

func removeNilTenants(tenants []*cmd.Tenant) []*cmd.Tenant {
	n := 0
	for i := range tenants {
		if tenants[i] != nil && tenants[i].Name != "" {
			tenants[n] = tenants[i]
			n++
		}
	}
	return tenants[:n]
}
