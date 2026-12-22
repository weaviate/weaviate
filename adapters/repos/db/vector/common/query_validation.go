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

package common

import "github.com/pkg/errors"

// ValidateMultiVectorQueryDimensions checks token shape and known index
// dimensions without imposing insertion or compression requirements.
// A zero dimension means that the index has not published dimensions yet.
func ValidateMultiVectorQueryDimensions(vectors [][]float32, dims int) error {
	if len(vectors) == 0 || len(vectors[0]) == 0 {
		return errors.New("multi vector array is empty")
	}
	if dims == 0 {
		dims = len(vectors[0])
	}
	for i, vector := range vectors {
		if len(vector) != dims {
			return errors.Wrapf(ErrWrongDimensions, "multi vector has a vector with length %d at position %d; expected %d", len(vector), i, dims)
		}
	}
	return nil
}
