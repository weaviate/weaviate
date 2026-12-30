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

package storobj

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/go-openapi/strfmt"
)

// UUIDsByDocID resolves doc IDs to the uuids of their objects without
// decoding the objects. The result has one entry per id, an empty uuid where
// the bucket no longer holds the doc ID.
func UUIDsByDocID(ctx context.Context, bucket bucket, ids []uint64) ([]strfmt.UUID, error) {
	if bucket == nil {
		return nil, fmt.Errorf("objects bucket not found")
	}
	className, err := bucket.ClassName()
	if err != nil {
		return nil, fmt.Errorf("getting bucket class name: %w", err)
	}
	lookup, release := bucket.SecondaryViewLookup()
	defer release()

	out := make([]strfmt.UUID, len(ids))
	docIDBuf := make([]byte, 8)
	lsmBuf := bufPool.Get()
	defer bufPool.Put(lsmBuf)
	for i, id := range ids {
		binary.LittleEndian.PutUint64(docIDBuf, id)
		res, newBuf, err := lookup(ctx, 0, docIDBuf, lsmBuf)
		if err != nil {
			return nil, fmt.Errorf("get uuid of doc id %d: %w", id, err)
		}
		lsmBuf = newBuf
		if res == nil {
			continue
		}
		obj, err := FromBinaryUUIDOnlyDisk(res, className)
		if err != nil {
			return nil, fmt.Errorf("parse uuid of doc id %d: %w", id, err)
		}
		out[i] = obj.ID()
	}
	return out, nil
}
