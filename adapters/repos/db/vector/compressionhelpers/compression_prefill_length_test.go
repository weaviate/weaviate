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

package compressionhelpers_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/testinghelpers"
)

const (
	prefillLengthTestName = "name"
	prefillLengthTestDim  = 128
	// more compressed vectors than a prefill routine fits into one buffer chunk
	prefillLengthTestVectors = 3000
)

// The compressed bucket holds a few compressed vectors that the quantizer of
// the index did not write, e.g. because another named vector with another
// code size wrote into the same bucket. Prefilling the cache used to hand the
// neighbours of such a vector the wrong bytes, and could fill the cache slot
// of doc 0 with a code that belongs to no document at all.
func TestPrefillCacheWithCodesOfUnexpectedLength(t *testing.T) {
	ctx := context.Background()
	distance := distancer.NewL2SquaredProvider()
	vectors, _ := testinghelpers.RandomVecs(prefillLengthTestVectors, 0, prefillLengthTestDim)

	// preloadAndPlant fills the compressed bucket through a first compressor,
	// then overwrites the given ids with foreign compressed vectors, like a
	// second writer to the same bucket would.
	preloadAndPlant := func(t *testing.T, store *lsmkv.Store, writer compressionhelpers.VectorCompressor,
		foreign map[uint64][]byte,
	) {
		for id, vector := range vectors {
			writer.Preload(uint64(id), vector)
		}

		// The compressed bucket is the only bucket of the store. Picking it up
		// that way keeps the test independent of how the compressor names it.
		buckets := store.GetBucketsByName()
		require.Len(t, buckets, 1)
		for _, bucket := range buckets {
			for id, compressed := range foreign {
				key := make([]byte, 8)
				binary.BigEndian.PutUint64(key, id)
				require.NoError(t, bucket.Put(key, compressed))
			}
			// the prefill only runs in parallel over flushed segments
			require.NoError(t, bucket.FlushAndSwitch())
		}
	}

	t.Run("quantizer with a known code length skips and reports them", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		defer store.Shutdown(ctx)

		newCompressor := func(logger logrus.FieldLogger) compressionhelpers.VectorCompressor {
			compressor, err := compressionhelpers.NewRQCompressor(distance, 1e12, logger, store, nil,
				lsmkv.MakeNoopBucketOptions, 8, prefillLengthTestDim, prefillLengthTestName, nil)
			require.NoError(t, err)
			return compressor
		}
		nullLogger, _ := logrustest.NewNullLogger()
		writer := newCompressor(nullLogger)

		// shorter and longer than the codes of the quantizer, at both ends of
		// the bucket and in the middle
		foreign := map[uint64][]byte{
			0:                            foreignCode(0, 16),
			1:                            foreignCode(1, 400),
			1500:                         foreignCode(1500, 16),
			prefillLengthTestVectors - 1: foreignCode(prefillLengthTestVectors-1, 400),
		}
		preloadAndPlant(t, store, writer, foreign)

		// a restart: the same quantizer starts over with an empty cache
		logger, hook := logrustest.NewNullLogger()
		reader := newCompressor(logger)
		reader.PrefillCache(ctx)

		require.Equal(t, int64(prefillLengthTestVectors-len(foreign)), reader.CountVectors(),
			"exactly the compressed vectors of the quantizer must be prefilled")
		for id := range vectors {
			if _, ok := foreign[uint64(id)]; ok {
				continue
			}
			want, err := writer.GetCompressed(uint64(id))
			require.NoError(t, err)
			got, err := reader.GetCompressed(uint64(id))
			require.NoError(t, err)
			require.Equal(t, want, got, "compressed vector of id %d", id)
		}

		reported := map[uint64]struct{}{}
		for _, entry := range hook.AllEntries() {
			if entry.Level != logrus.ErrorLevel {
				continue
			}
			if id, ok := entry.Data["id"]; ok {
				reported[id.(uint64)] = struct{}{}
			}
		}
		require.Len(t, reported, len(foreign), "every skipped compressed vector must be reported")
		for id := range foreign {
			require.Contains(t, reported, id)
		}

		// the skipped ones are still there for whoever asks for them: the
		// cache falls back to the bucket, which the prefill does not touch
		for id, compressed := range foreign {
			got, err := reader.GetCompressed(id)
			require.NoError(t, err)
			require.Equal(t, compressed, got, "compressed vector of id %d", id)
		}
	})

	t.Run("quantizer without a known code length prefills them unchanged", func(t *testing.T) {
		store := testinghelpers.NewDummyStore(t)
		defer store.Shutdown(ctx)

		newCompressor := func(logger logrus.FieldLogger) compressionhelpers.VectorCompressor {
			compressor, err := compressionhelpers.NewBQCompressor(distance, 1e12, logger, store,
				lsmkv.MakeNoopBucketOptions, nil, prefillLengthTestName, nil)
			require.NoError(t, err)
			return compressor
		}
		nullLogger, _ := logrustest.NewNullLogger()
		writer := newCompressor(nullLogger)

		// one and three words instead of the two words of a 128 bit code
		foreign := map[uint64][]byte{
			0:                            foreignCode(0, 8),
			1:                            foreignCode(1, 24),
			1500:                         foreignCode(1500, 8),
			prefillLengthTestVectors - 1: foreignCode(prefillLengthTestVectors-1, 24),
		}
		preloadAndPlant(t, store, writer, foreign)

		logger, hook := logrustest.NewNullLogger()
		reader := newCompressor(logger)
		reader.PrefillCache(ctx)

		require.Equal(t, int64(prefillLengthTestVectors), reader.CountVectors(),
			"the prefill must neither drop nor invent compressed vectors")
		for id := range vectors {
			var want any
			if compressed, ok := foreign[uint64(id)]; ok {
				words := make([]uint64, len(compressed)/8)
				for i := range words {
					words[i] = binary.LittleEndian.Uint64(compressed[i*8:])
				}
				want = words
			} else {
				var err error
				want, err = writer.GetCompressed(uint64(id))
				require.NoError(t, err)
			}
			got, err := reader.GetCompressed(uint64(id))
			require.NoError(t, err)
			require.Equal(t, want, got, "compressed vector of id %d", id)
		}

		for _, entry := range hook.AllEntries() {
			require.NotEqual(t, logrus.ErrorLevel, entry.Level, entry.Message)
		}
	})
}

// foreignCode returns a compressed vector of the given length in bytes whose
// content is derived from the id, so that no two of them are alike.
func foreignCode(id uint64, length int) []byte {
	compressed := make([]byte, length)
	for i := range compressed {
		compressed[i] = byte((int(id)*31 + i) % 251)
	}
	return compressed
}
