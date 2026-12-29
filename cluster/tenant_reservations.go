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
	"sync"

	"github.com/weaviate/weaviate/cluster/schema"
)

// tenantReservations holds the tenant names of AddTenants requests on the leader
// until they apply, so reserve refuses a case variant of a name the schema does
// not show yet. The zero value is ready to use.
type tenantReservations struct {
	mu sync.Mutex
	// names maps each folded name to its reserved spellings, of which there are several only when all already exist.
	names map[reservedTenant][]heldSpelling
}

type reservedTenant struct{ class, key string }

type heldSpelling struct {
	name    string
	holders int
}

// reserve records names for class, or refuses every name another request holds in a different spelling. The first
// holder wins because its outcome is unknown here, and admitting a second spelling could commit both. When
// exists finds both spellings, the pair predates the check and stays usable. Pass the same names to release.
func (r *tenantReservations) reserve(class string, names []string, exists func(name string) bool) error {
	keys := make([]reservedTenant, len(names))
	for i, name := range names {
		keys[i] = reservedTenant{classLockKey(class), schema.LowerTenantName(name)}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var conflicts map[string]error
	for i, name := range names {
		for _, held := range r.names[keys[i]] {
			if held.name != name && (!exists(name) || !exists(held.name)) {
				if conflicts == nil {
					conflicts = make(map[string]error)
				}
				conflicts[name] = schema.TenantCaseConflictError(class, name)
				break
			}
		}
	}
	if len(conflicts) > 0 {
		return schema.RefuseTenants(names, conflicts)
	}

	if r.names == nil {
		r.names = make(map[reservedTenant][]heldSpelling)
	}
	for i, name := range names {
		spellings := r.names[keys[i]]
		if j := slices.IndexFunc(spellings, func(h heldSpelling) bool { return h.name == name }); j >= 0 {
			spellings[j].holders++
			continue
		}
		r.names[keys[i]] = append(spellings, heldSpelling{name: name, holders: 1})
	}
	return nil
}

func (r *tenantReservations) release(class string, names []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, name := range names {
		key := reservedTenant{classLockKey(class), schema.LowerTenantName(name)}
		spellings := r.names[key]
		j := slices.IndexFunc(spellings, func(h heldSpelling) bool { return h.name == name })
		if j < 0 {
			continue
		}
		if spellings[j].holders--; spellings[j].holders <= 0 {
			spellings = slices.Delete(spellings, j, j+1)
		}
		if len(spellings) == 0 {
			delete(r.names, key)
		} else {
			r.names[key] = spellings
		}
	}
	// The map is dropped once empty, so a request naming many tenants does not keep its buckets.
	if len(r.names) == 0 {
		r.names = nil
	}
}
