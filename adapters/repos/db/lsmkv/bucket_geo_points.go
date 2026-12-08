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

package lsmkv

import (
	"context"
	"fmt"

	"github.com/weaviate/sroar"
	"github.com/weaviate/weaviate/adapters/repos/db/geopoints"
)

// GeoPointsAdd indexes docID at the coordinates. A doc ID is added once: an
// object update gets a new doc ID and the old one is removed.
func (b *Bucket) GeoPointsAdd(docID uint64, lat, lon float32) error {
	if err := CheckStrategyGeoPoints(b.strategy); err != nil {
		return err
	}

	active, err := b.getActiveMemtableForWrite()
	if err != nil {
		return err
	}
	defer active.decWriterCount()

	return active.geoPointsAdd(docID, lat, lon)
}

func (b *Bucket) GeoPointsRemove(docID uint64) error {
	if err := CheckStrategyGeoPoints(b.strategy); err != nil {
		return err
	}

	active, err := b.getActiveMemtableForWrite()
	if err != nil {
		return err
	}
	defer active.decWriterCount()

	return active.geoPointsRemove(docID)
}

// GeoPointsWithinRange returns the doc IDs within distance meters of (lat,
// lon): the matches of every layer, less the deletions of every layer.
func (b *Bucket) GeoPointsWithinRange(ctx context.Context, lat, lon, distance float32) (*sroar.Bitmap, error) {
	if err := CheckStrategyGeoPoints(b.strategy); err != nil {
		return nil, err
	}
	circle, err := geopoints.NewCircle(lat, lon, distance)
	if err != nil {
		return nil, fmt.Errorf("geo range: %w", err)
	}

	view := b.GetConsistentView()
	defer view.ReleaseView()

	out := sroar.NewBitmap()
	layers := make([]geopoints.InnerReader, 0, len(view.Disk)+2)
	for _, seg := range view.Disk {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		reader, err := seg.newGeoPointsReader()
		if err != nil {
			return nil, fmt.Errorf("segment %q: %w", seg.getPath(), err)
		}
		if err := reader.WithinRange(ctx, circle, out); err != nil {
			return nil, fmt.Errorf("segment %q: %w", seg.getPath(), err)
		}
		layers = append(layers, reader)
	}
	if view.Flushing != nil {
		reader := view.Flushing.newGeoPointsReader()
		if err := reader.WithinRange(ctx, circle, out); err != nil {
			return nil, fmt.Errorf("flushing memtable: %w", err)
		}
		layers = append(layers, reader)
	}
	active := view.Active.newGeoPointsReader()
	if err := active.WithinRange(ctx, circle, out); err != nil {
		return nil, fmt.Errorf("active memtable: %w", err)
	}
	layers = append(layers, active)

	for _, layer := range layers {
		if out.IsEmpty() {
			break
		}
		if err := layer.RemoveDeleted(out); err != nil {
			return nil, fmt.Errorf("remove deleted: %w", err)
		}
	}
	return out, nil
}
