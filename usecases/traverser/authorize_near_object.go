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

package traverser

import (
	"context"
	"strings"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/searchparams"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
)

func (t *Traverser) authorizeNearObjectBeacon(ctx context.Context,
	principal *models.Principal, nearObject *searchparams.NearObject,
	className, tenant string,
) error {
	if nearObject == nil || len(nearObject.Beacon) == 0 {
		// an id-only nearObject always resolves within the searched
		// collection, which the caller has already authorized
		return nil
	}

	ref, err := crossref.Parse(nearObject.Beacon)
	if err != nil {
		return err
	}
	if ref.Class == "" {
		// a class-less beacon resolves within the searched collection (Get,
		// Aggregate) or across all collections (Explore, gated on read
		// access to all collections' data by its resolver)
		return nil
	}

	// A beacon may name a class in any case, but the read needs the stored spelling.
	// strings.EqualFold gives different answers: it does not match "İ" with "I".
	named := strings.ToLower(ref.Class)
	readAs := func(class string) {
		if class != ref.Class && strings.ToLower(class) == named {
			nearObject.Beacon = crossref.New(ref.PeerName, class, ref.TargetID).String()
		}
	}

	searchedClass := t.resolveAliasIfPresent(schema.UppercaseClassName(className))
	searched := strings.ToLower(searchedClass)
	if named == searched {
		// the read opens the searched collection's own index
		readAs(searchedClass)
		return nil
	}

	target := t.beaconReadClass(ref.Class)
	readAs(target)
	if strings.ToLower(target) == searched {
		return nil
	}

	return t.authorizer.Authorize(ctx, principal, authorization.READ,
		authorization.Objects(target, tenant))
}

// beaconReadClass returns the class whose lowercased name equals the lowercased
// beacon class. With no such class it falls back to the alias-resolved name. The
// read does not resolve aliases, so such a beacon fails with not found or forbidden.
func (t *Traverser) beaconReadClass(beaconClass string) string {
	id := strings.ToLower(beaconClass)
	// Class names differing only in case cannot coexist, so a direct hit is the
	// class the scan below would find, without copying the schema.
	if c := t.schemaGetter.ReadOnlyClass(schema.UppercaseClassName(beaconClass)); c != nil && strings.ToLower(c.Class) == id {
		return c.Class
	}
	for _, class := range t.schemaGetter.ReadOnlySchema().Classes {
		if class != nil && strings.ToLower(class.Class) == id {
			return class.Class
		}
	}
	return t.resolveAliasIfPresent(schema.UppercaseClassName(beaconClass))
}

func (t *Traverser) resolveAliasIfPresent(className string) string {
	if cls := t.schemaGetter.ResolveAlias(className); cls != "" {
		return cls
	}
	return className
}
