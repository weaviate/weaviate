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
	"fmt"

	"github.com/weaviate/weaviate/entities/searchparams"
)

// validateGroupBy rejects negative counts. A negative groups or
// objectsPerGroup has no meaning and would otherwise return an empty result
// with no error.
func validateGroupBy(groupBy *searchparams.GroupBy) error {
	if groupBy == nil {
		return nil
	}
	if groupBy.Groups < 0 {
		return fmt.Errorf("groups must not be negative, got %d", groupBy.Groups)
	}
	if groupBy.ObjectsPerGroup < 0 {
		return fmt.Errorf("objectsPerGroup must not be negative, got %d", groupBy.ObjectsPerGroup)
	}
	return nil
}
