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

package postingedge

import (
	"context"
	"math"
	"runtime"
	"unsafe"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/distancer/asm"
)

// slotLayout orders the vectors by posting. A slot is the position of a
// vector in that order, so every posting owns a contiguous range of slots.
// Slots are how the index addresses vectors internally: an edge stores the
// slot of its endpoint, and the sidecar is indexed by slot.
type slotLayout struct {
	start  []uint32 // posting p owns the slots [start[p], start[p+1])
	order  []uint32 // slot -> position of the vector in the build input
	slotOf []uint32 // position in the build input -> slot
}

// newSlotLayout lays the vectors out by their primary posting, keeping the
// input order within a posting.
func newSlotLayout(primary []uint32, postings int) slotLayout {
	start := make([]uint32, postings+1)
	for _, p := range primary {
		start[p+1]++
	}
	for p := 0; p < postings; p++ {
		start[p+1] += start[p]
	}

	order := make([]uint32, len(primary))
	slotOf := make([]uint32, len(primary))
	next := make([]uint32, postings)
	copy(next, start[:postings])
	for i, p := range primary {
		slot := next[p]
		next[p]++
		order[slot] = uint32(i)
		slotOf[i] = slot
	}
	return slotLayout{start: start, order: order, slotOf: slotOf}
}

// postingStore holds everything a search reads when it loads a posting: the
// doc ids and codes of its members and the edges leaving them. It is the part
// a disk-resident version keeps on disk, one read per posting.
type postingStore struct {
	codeWords int
	start     []uint32 // posting p owns the slots [start[p], start[p+1])
	docIDs    []uint64 // by slot
	// codes holds the codes the scan reads, by slot, codeWords each. It is
	// the array the sidecar serves, unless the postings have codes of their
	// own (UserConfig.ScanCodeBits).
	codes     []uint64
	edgeStart []uint32 // the edges of slot s are edges[edgeStart[s]:edgeStart[s+1]]
	edges     []uint32 // endpoint slots, nearest first per source

	// lists, when set, holds the postings of an index keyed by doc id
	// instead of by slot, one list per posting, and the fields above are
	// unused. Such an index addresses a vector by its doc id everywhere a
	// slot index uses its slot: in the edges, in the sidecar and in the
	// posting map. A vector can then move to another posting, or a posting
	// split, without touching a single edge. Only the streaming experiment
	// of v2.0 builds one (stream_test.go).
	lists []postingList
}

// postingList is one posting of an index keyed by doc id: its members, their
// codes and the edges leaving them, owned by the posting so that it can grow
// and be split. edgeStart has one offset per member and a last one, and
// starts at 0.
type postingList struct {
	docIDs    []uint64
	codes     []uint64
	edgeStart []uint32
	edges     []uint32 // endpoint doc ids, nearest first per member
}

// posting is one loaded posting.
type posting struct {
	first  uint32 // slot of the first member, the others follow
	docIDs []uint64
	codes  []uint64 // len(docIDs) * codeWords
	// edges holds the endpoint slots of every edge leaving the posting,
	// member after member. edgeStart has one offset per member and a last
	// one: the edges of member i are edges[edgeStart[i]-edgeStart[0] :
	// edgeStart[i+1]-edgeStart[0]].
	edges     []uint32
	edgeStart []uint32
	// byDocID tells that the posting comes from an index keyed by doc id:
	// its edges hold doc ids, and a member's key is its doc id.
	byDocID bool
	// deg, when set, has the edges laid out memDegree a member, the edges of
	// member i the first deg[i] of edges[i*memDegree:], and edgeStart unused:
	// a posting of the index in memory laid out by posting, read in place
	// (memBlock).
	deg []uint8
}

// edgesOf returns the endpoint keys of the edges leaving member i: slots, or
// doc ids in an index keyed by doc id.
func (p *posting) edgesOf(i int) []uint32 {
	if p.deg != nil {
		from := i * memDegree
		return p.edges[from : from+int(p.deg[i])]
	}
	base := p.edgeStart[0]
	return p.edges[p.edgeStart[i]-base : p.edgeStart[i+1]-base]
}

// key returns the key of member i, the one the edges and the sidecar address
// it by.
func (p *posting) key(i int) uint32 {
	if p.byDocID {
		return uint32(p.docIDs[i])
	}
	return p.first + uint32(i)
}

func (s *postingStore) postings() int {
	if s.lists != nil {
		return len(s.lists)
	}
	return len(s.start) - 1
}

func (s *postingStore) vectors() int {
	return len(s.docIDs)
}

func (s *postingStore) load(p uint32) posting {
	if s.lists != nil {
		l := &s.lists[p]
		return posting{docIDs: l.docIDs, codes: l.codes, edges: l.edges, edgeStart: l.edgeStart, byDocID: true}
	}
	from, to := s.start[p], s.start[p+1]
	return posting{
		first:  from,
		docIDs: s.docIDs[from:to],
		codes:  s.codes[int(from)*s.codeWords : int(to)*s.codeWords],
		edges:  s.edges[s.edgeStart[from]:s.edgeStart[to]],
		// the offsets of the members and the one that closes the last
		edgeStart: s.edgeStart[from : to+1],
	}
}

// edgesOf returns the endpoint slots of the edges leaving one slot.
func (s *postingStore) edgesOf(slot uint32) []uint32 {
	return s.edges[s.edgeStart[slot]:s.edgeStart[slot+1]]
}

// sidecar is the memory-resident part of the index: the code of every vector
// and the posting it lives in, both by slot. It is what lets a search score
// the endpoint of an edge, and know which posting to load for it, without
// touching the endpoint's posting.
//
// In this version the sidecar and the posting store share one code array,
// unless UserConfig.ScanCodeBits gives the postings shorter codes of their
// own. A disk-resident version stores the codes twice: inline in the postings
// on disk and here in memory.
type sidecar struct {
	codeWords int
	codes     []uint64 // by slot, codeWords each
	postingOf []uint32 // by slot
}

func (s *sidecar) code(slot uint32) []uint64 {
	from := int(slot) * s.codeWords
	return s.codes[from : from+s.codeWords : from+s.codeWords]
}

// scoreAhead is how many codes ahead of the one being scored the sidecar asks
// the CPU to fetch. It follows the batch distancer of the compressors
// (compressionhelpers, DistancesToNodes): hints issued a few codes ahead,
// inside the loop, rather than for the whole batch up front, which would ask
// for more lines than a core keeps in flight. 8 measured best for 25-word
// codes, with 4 and 16 within 15% of it.
const scoreAhead = 8

// codeEstimator estimates the distance from a query to a stored code.
type codeEstimator interface {
	Distance(code []uint64) (float32, error)
}

// score estimates the distance from the query to the vector of every given
// slot, into dists. The values are exactly those of scoring the slots one by
// one; what the batch buys is time.
//
// The endpoints a search scores are scattered over the whole sidecar, which
// is far larger than the CPU caches. Scored one by one, each code is a cache
// miss that waits behind the bit counting of the code before it. Fetching
// ahead lets the misses overlap: BenchmarkSidecarScore measures 49 ns per
// 1536d code against 147 ns one by one, close to the 42 ns of a code that is
// already cached.
func (s *sidecar) score(estimator codeEstimator, slots []uint32, dists []float32) error {
	for i := range min(scoreAhead, len(slots)) {
		s.prefetch(slots[i])
	}
	for i, slot := range slots {
		if next := i + scoreAhead; next < len(slots) {
			s.prefetch(slots[next])
		}
		dist, err := estimator.Distance(s.code(slot))
		if err != nil {
			return errors.Wrapf(err, "estimate distance to slot %d", slot)
		}
		dists[i] = dist
	}
	runtime.KeepAlive(s.codes)
	return nil
}

// prefetch hints the CPU to load the code of a slot.
func (s *sidecar) prefetch(slot uint32) {
	asm.PrefetchN(s.hint(slot))
}

// hint returns what prefetch asks asm.PrefetchN for: the address of the code
// and a size whose hints reach its last word. A code does not start on a
// cache line boundary, so it can end one line further than its size alone
// says. Left out, that line is a cache miss the scoring loop waits for:
// BenchmarkSidecarScore measures 59 ns per 13-word code without it against
// 48 ns with it, and 37 ns against 30 ns for 5-word codes.
func (s *sidecar) hint(slot uint32) (addr uintptr, size int) {
	addr = uintptr(unsafe.Pointer(&s.codes[int(slot)*s.codeWords]))
	return addr, asm.PrefetchSpan(addr, s.codeWords*8)
}

// codec turns vectors into codes, and a query into an estimator of its
// distance to a code. One codec serves the whole index: the posting scan, the
// ranking of edge endpoints and the edge builder all see the same codes. The
// exception is an index whose postings have codes of their own
// (UserConfig.ScanCodeBits): a second codec over the same quantizer then
// serves the scan.
type codec interface {
	Encode(vector []float32) []uint64
	NewEstimator(query []float32) codeEstimator
	Stats() compressionhelpers.CompressionStats
	// withBits returns the codec over the same quantizer whose codes keep
	// only the first bits sign bits.
	withBits(bits int) (codec, error)
	// between estimates the distance between two vectors from their codes,
	// with no vector read.
	between(a, b []uint64) (float32, error)
}

// fullCodec is the centered 1-bit quantizer as it is: one sign bit per
// rotated dimension.
type fullCodec struct {
	*compressionhelpers.CenteredBinaryRotationalQuantizer
}

func (c fullCodec) NewEstimator(query []float32) codeEstimator {
	return c.NewDistancer(query)
}

func (c fullCodec) withBits(bits int) (codec, error) {
	return newCappedCodec(c.CenteredBinaryRotationalQuantizer, bits)
}

func (c fullCodec) between(a, b []uint64) (float32, error) {
	return c.DistanceBetweenCompressedVectors(a, b)
}

// cappedCodec keeps only the first sign bits of every code. The estimates
// stay unbiased and get noisier; the codes get smaller.
type cappedCodec struct {
	quantizer *compressionhelpers.CenteredBinaryRotationalQuantizer
	capped    *compressionhelpers.CappedCenteredBinaryRQ
}

func newCappedCodec(quantizer *compressionhelpers.CenteredBinaryRotationalQuantizer, bits int) (codec, error) {
	capped, err := quantizer.Capped(bits)
	if err != nil {
		return nil, errors.Wrap(err, "cap the codes")
	}
	return cappedCodec{quantizer: quantizer, capped: capped}, nil
}

func (c cappedCodec) Encode(vector []float32) []uint64 {
	return c.capped.Encode(vector)
}

func (c cappedCodec) NewEstimator(query []float32) codeEstimator {
	return c.capped.NewDistancer(query)
}

func (c cappedCodec) Stats() compressionhelpers.CompressionStats {
	return c.quantizer.Stats()
}

// between is the distance of the quantizer between two of its codes, over the
// sign bits the codes keep: it takes the angle between two vectors from the
// share of their sign bits that differ, which the first bits of a rotation
// estimate as all of them do, with more noise. The norms it needs are in the
// header of a capped code as they are in that of a full one.
func (c cappedCodec) between(a, b []uint64) (float32, error) {
	return c.quantizer.DistanceBetweenCompressedVectors(a, b)
}

func (c cappedCodec) withBits(bits int) (codec, error) {
	return newCappedCodec(c.quantizer, bits)
}

// trainQuantizer fits the centered 1-bit quantizer: the mean is taken over an
// evenly spread sample of at most limit vectors, like the deferred training of
// centered RQ in HNSW. codeBits caps the sign bits kept per code, 0 keeps
// them all.
func trainQuantizer(vectors [][]float32, dims, limit, codeBits int, cfg *Config) (codec, error) {
	sample := vectors
	if len(vectors) > limit {
		sample = make([][]float32, limit)
		for i := range sample {
			sample[i] = vectors[int(int64(i)*int64(len(vectors))/int64(limit))]
		}
	}
	mean := compressionhelpers.MeanVector(sample, dims)
	quantizer, err := compressionhelpers.NewCenteredBinaryRotationalQuantizer(
		dims, compressionhelpers.DefaultFastRotationSeed, mean, cfg.DistanceProvider)
	if err != nil {
		return nil, errors.Wrap(err, "create centered rq1 quantizer")
	}
	if codeBits == 0 {
		return fullCodec{quantizer}, nil
	}
	return newCappedCodec(quantizer, codeBits)
}

// encode writes the code of every vector into one array ordered by slot.
func encode(ctx context.Context, logger logrus.FieldLogger, vectors [][]float32, layout slotLayout,
	quantizer codec,
) ([]uint64, int, error) {
	n := len(vectors)
	codeWords := len(quantizer.Encode(vectors[layout.order[0]]))
	codes := make([]uint64, n*codeWords)

	err := parallelChunks(ctx, logger, n, 1024, func(_, start, end int) error {
		for slot := start; slot < end; slot++ {
			code := quantizer.Encode(vectors[layout.order[slot]])
			if len(code) != codeWords {
				return errors.Errorf("code of slot %d has %d words, expected %d", slot, len(code), codeWords)
			}
			copy(codes[slot*codeWords:], code)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return codes, codeWords, nil
}

// postingOfSlots expands the posting ranges into a posting id per slot.
func postingOfSlots(start []uint32) []uint32 {
	out := make([]uint32, start[len(start)-1])
	for p := 0; p+1 < len(start); p++ {
		for slot := start[p]; slot < start[p+1]; slot++ {
			out[slot] = uint32(p)
		}
	}
	return out
}

// maxVectors bounds the number of vectors of one index: slots and edge
// offsets are 32 bits wide.
const maxVectors = math.MaxUint32 - 1
