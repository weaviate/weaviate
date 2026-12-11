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
	"fmt"

	"github.com/weaviate/weaviate/adapters/repos/db/geopoints"
)

// geoPointsReader returns the one reader every query and the compaction share. A
// failed open is not cached, so the next call retries it.
func (s *segment) geoPointsReader() (*geopoints.SegmentReader, error) {
	if r := s.geoReader.Load(); r != nil {
		return r, nil
	}
	s.geoReaderMu.Lock()
	defer s.geoReaderMu.Unlock()
	if r := s.geoReader.Load(); r != nil {
		return r, nil
	}
	r, err := s.openGeoPointsReader()
	if err != nil {
		return nil, err
	}
	s.geoReader.Store(r)
	return r, nil
}

func (s *segment) openGeoPointsReader() (*geopoints.SegmentReader, error) {
	var opts []geopoints.OpenOption
	if s.allocChecker != nil {
		opts = append(opts, geopoints.WithAllocCheck(s.allocChecker.CheckAlloc))
	}
	if s.readFromMemory {
		return geopoints.NewSegmentReader(s.contents[s.dataStartPos:s.dataEndPos], opts...)
	}
	if s.contentFile == nil {
		return nil, fmt.Errorf("geopoints reader: nil contentFile for segment at %s", s.path)
	}
	return geopoints.NewSegmentReaderPread(s.contentFile, int64(s.dataStartPos),
		int64(s.dataEndPos-s.dataStartPos), opts...)
}
