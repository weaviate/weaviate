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
	"container/heap"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/pkg/errors"
)

// The vectors far from every centroid.
//
// A search starts at the postings whose centroids are nearest to the query
// and goes on along the edges. A vector nearly orthogonal to the rest of the
// index is about as far from every centroid, the one of its own posting too,
// so the postings a search of that very vector starts at are any; and no edge
// leads to it from a posting near the query, since nothing is near it. The
// search can stop by itself, or at its limit of loads (searchLoadLimit),
// before it loads the posting of the vector, and then does not find it. At 1M
// (dbpedia-openai, 1 536 dimensions, routing codes of 512 bits) 2 of the
// 990 000 vectors do not find themselves at ef 21, and 5 with the limit of
// loads (bench-report.md of feat/posting-edge-index, 2026-12-01).
//
// Such a vector is kept in a short list that every search scores, from the
// code its posting holds, next to what it loads: it is found whatever the
// search loads. A vector is far when its distance to the centroid of its
// posting is farFactor times the median of those distances in the index or
// more. At 1M that is exactly the 63 vectors far from everything (every other
// vector is within 0.24 of the nearest centroid, those 63 from 0.90 on), and
// at 10M (wiki-dpr e5, 768 dimensions) none: the farthest is within 0.23.
//
// The distances go into a histogram of farBinsPerOctave bins an octave, which
// gives the median within 5 %. It counts the vectors as they arrive, and is
// made again from every vector whenever the list is: a pass over the index.
// Deletes do not take a vector out of it: the median of the vectors that
// came is what it tells.
//
// An index keeps its list in farFileName, which it writes when it syncs, and
// reads when it opens. An index that opens after a crash (its journal not
// empty), or that has no such file (one written before the list), makes the
// list again with a pass over its postings, by the codes they hold. A list
// that misses a far vector leaves it as an index without the list would; a
// vector the list holds that is deleted is left out as a deleted member is.
//
// A distance that can be negative, the dot product, has no median to compare
// with: such an index has no list.

const (
	// farFactor is how many times the median distance to the centroid of its
	// posting a vector is from it, at least, to be far.
	farFactor = 3
	// farMaxList is the most vectors the list holds: 1 024 codes cost a
	// search some 50 µs, a 4 % of a search at 0.95 of 1M in memory. A vector
	// past it is counted (farRefused) and left as the index would without
	// the list.
	farMaxList = 1024
	// The histogram: farBinsPerOctave bins an octave, from 2^farLowestOctave
	// for farOctaves octaves.
	farBinsPerOctave = 16
	farLowestOctave  = -32
	farOctaves       = 64
	// farFileName is the file of the list of an index on disk.
	farFileName      = "far.json"
	farFormatVersion = 1
)

// farMinCount is how many vectors the histogram needs before any vector is
// judged far: under it the median says little.
const farMinCount = 1000

// farApplies tells whether an index of the given distance has a list.
func farApplies(distance string) bool {
	return distance != "dot"
}

// farHist is the histogram of the distances of the vectors of an index to the
// centroids of their postings.
type farHist struct {
	Counts []uint64 `json:"counts"`
	Total  uint64   `json:"total"`
}

func newFarHist() *farHist {
	return &farHist{Counts: make([]uint64, farBinsPerOctave*farOctaves)}
}

// farBin is the bin of a distance. One that is not positive goes to the first,
// an infinite one to the last: converting an infinity to an int is not the
// same on every machine.
func farBin(dist float32) int {
	if !(dist > 0) {
		return 0
	}
	if math.IsInf(float64(dist), 1) {
		return farBinsPerOctave*farOctaves - 1
	}
	bin := int(math.Floor(math.Log2(float64(dist))*farBinsPerOctave)) - farLowestOctave*farBinsPerOctave
	return min(max(bin, 0), farBinsPerOctave*farOctaves-1)
}

func (h *farHist) add(dist float32) {
	h.Counts[farBin(dist)]++
	h.Total++
}

// threshold is the distance from which a vector is far, and false while the
// histogram counts too few vectors to tell (farMinCount). The median is the
// geometric middle of the bin that holds it.
func (h *farHist) threshold() (float32, bool) {
	if h == nil || h.Total < uint64(farMinCount) {
		return 0, false
	}
	half := (h.Total + 1) / 2
	var seen uint64
	for bin, count := range h.Counts {
		if seen += count; seen >= half {
			median := math.Exp2((float64(bin)+0.5)/farBinsPerOctave + farLowestOctave)
			return float32(farFactor * median), true
		}
	}
	return 0, false
}

// farList is the list as a search reads it: never changed once made, and
// made again whenever a vector enters or leaves it or changes posting.
type farList struct {
	keys   []uint32 // the key the postings and the marks of deleted vectors know it by
	docIDs []uint64
	codes  []uint64 // words each: the code its posting holds
	words  int
	// postings holds the postings of the vectors of the list, and held their
	// keys: the scan of a posting that holds one leaves it out, since the
	// list scored it already.
	postings map[uint32]struct{}
	held     map[uint32]struct{}
}

// farEntry is a vector of the list as it is made.
type farEntry struct {
	key     uint32
	docID   uint64
	posting uint32
	code    []uint64
}

// newFarList makes the list of the given vectors, in the order of their doc
// ids. None is nil.
func newFarList(entries []farEntry, words int) *farList {
	if len(entries) == 0 {
		return nil
	}
	entries = slices.Clone(entries)
	slices.SortFunc(entries, func(a, b farEntry) int {
		switch {
		case a.docID < b.docID:
			return -1
		case a.docID > b.docID:
			return 1
		}
		return 0
	})
	l := &farList{
		keys:     make([]uint32, len(entries)),
		docIDs:   make([]uint64, len(entries)),
		codes:    make([]uint64, 0, len(entries)*words),
		words:    words,
		postings: make(map[uint32]struct{}, len(entries)),
		held:     make(map[uint32]struct{}, len(entries)),
	}
	for i, e := range entries {
		l.keys[i], l.docIDs[i] = e.key, e.docID
		l.codes = append(l.codes, e.code...)
		l.postings[e.posting] = struct{}{}
		l.held[e.key] = struct{}{}
	}
	return l
}

func (l *farList) len() int {
	if l == nil {
		return 0
	}
	return len(l.keys)
}

func (l *farList) code(i int) []uint64 {
	return l.codes[i*l.words : (i+1)*l.words : (i+1)*l.words]
}

// inPosting tells whether posting p holds a vector of the list.
func (l *farList) inPosting(p uint32) bool {
	if l == nil {
		return false
	}
	_, found := l.postings[p]
	return found
}

// holds tells whether the vector of the given key is in the list.
func (l *farList) holds(key uint32) bool {
	_, found := l.held[key]
	return found
}

// farGather goes over every vector of an index with its distance to the
// centroid of its posting: it counts them all in a histogram and keeps the
// farMaxList farthest, with their codes. The far ones are among those, once
// the median of all is known.
type farGather struct {
	hist *farHist
	top  farTop
}

func newFarGather() *farGather {
	return &farGather{hist: newFarHist()}
}

// add counts a vector. Its code is copied only if it is kept.
func (g *farGather) add(dist float32, e farEntry) {
	g.hist.add(dist)
	if len(g.top) == farMaxList && !(dist > g.top[0].dist) {
		return
	}
	e.code = slices.Clone(e.code)
	if len(g.top) == farMaxList {
		g.top[0] = farScored{dist: dist, entry: e}
		heap.Fix(&g.top, 0)
		return
	}
	heap.Push(&g.top, farScored{dist: dist, entry: e})
}

// far returns the vectors of those kept that are far.
func (g *farGather) far() []farEntry {
	threshold, ok := g.hist.threshold()
	if !ok {
		return nil
	}
	var out []farEntry
	for _, s := range g.top {
		if s.dist >= threshold {
			out = append(out, s.entry)
		}
	}
	return out
}

type farScored struct {
	dist  float32
	entry farEntry
}

// farTop is a heap of the farthest vectors, the nearest of them on top.
type farTop []farScored

func (t farTop) Len() int           { return len(t) }
func (t farTop) Less(i, j int) bool { return t[i].dist < t[j].dist }
func (t farTop) Swap(i, j int)      { t[i], t[j] = t[j], t[i] }
func (t *farTop) Push(x any)        { *t = append(*t, x.(farScored)) }
func (t *farTop) Pop() any {
	old := *t
	last := old[len(old)-1]
	*t = old[:len(old)-1]
	return last
}

// farOfBatch makes the list of an index built in batch, keyed by slot: every
// vector by its exact distance to the centroid of its posting.
func (ix *Index) farOfBatch(vectors [][]float32, layout slotLayout, centroids [][]float32, st *state,
) (*farList, *farHist, error) {
	gather := newFarGather()
	store := st.postings
	words := store.codeWords
	for p := range len(layout.start) - 1 {
		centroid := ix.normalized(slices.Clone(centroids[p]))
		for slot := layout.start[p]; slot < layout.start[p+1]; slot++ {
			dist, err := ix.provider.SingleDist(vectors[layout.order[slot]], centroid)
			if err != nil {
				return nil, nil, err
			}
			gather.add(dist, farEntry{
				key: slot, docID: store.docIDs[slot], posting: uint32(p),
				code: store.codes[int(slot)*words : (int(slot)+1)*words],
			})
		}
	}
	return newFarList(gather.far(), words), gather.hist, nil
}

// farFile is what farFileName holds.
type farFile struct {
	Version int      `json:"version"`
	Factor  float64  `json:"factor"`
	Hist    *farHist `json:"hist"`
	DocIDs  []uint64 `json:"docIDs"`
	Refused int      `json:"refused,omitempty"`
}

// writeFarFile writes the list of an index whole to a file next to it and
// then gives it its name, as the meta is written.
func writeFarFile(dir string, hist *farHist, docIDs []uint64, refused int) error {
	if hist == nil {
		hist = newFarHist()
	}
	raw, err := json.Marshal(farFile{
		Version: farFormatVersion, Factor: farFactor, Hist: hist, DocIDs: docIDs, Refused: refused,
	})
	if err != nil {
		return err
	}
	path := filepath.Join(dir, farFileName)
	if err := os.WriteFile(path+".tmp", raw, 0o644); err != nil {
		return errors.Wrap(err, "write the list of far vectors")
	}
	return errors.Wrap(os.Rename(path+".tmp", path), "write the list of far vectors")
}

// readFarFile reads the list of an index, and false if it has none.
func readFarFile(dir string) (farFile, bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, farFileName))
	if errors.Is(err, os.ErrNotExist) {
		return farFile{}, false, nil
	}
	if err != nil {
		return farFile{}, false, errors.Wrap(err, "read the list of far vectors")
	}
	var f farFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return farFile{}, false, errors.Wrap(err, "parse the list of far vectors")
	}
	if f.Version != farFormatVersion || f.Hist == nil || len(f.Hist.Counts) != farBinsPerOctave*farOctaves {
		// One this reader does not know is made again.
		return farFile{}, false, nil
	}
	return f, true, nil
}

// scoreFar puts every vector of the list of far vectors among the candidates
// of the search, estimated from the code its posting holds, as the scan of
// its posting would. A deleted one is left out, as the scan leaves it out:
// no candidate, and nothing to follow, since its posting is not loaded.
func (s *postingSearch) scoreFar() error {
	far := s.st.far
	if far == nil {
		return nil
	}
	sc := s.sc
	separateStop := s.stop != &sc.pool
	deleted := s.st.deleted
	// A far vector the filter leaves out is no candidate, as a member of a
	// posting it leaves out is not (visit); being a source of edges is what
	// it would be to the search, and the list has none.
	allow := s.allow
	scored := 0
	for i, key := range far.keys {
		if deleted != nil && int(key) < len(deleted) && deleted[key] {
			continue
		}
		docID := far.docIDs[i]
		if allow != nil && !allow.Contains(docID) {
			continue
		}
		dist, err := s.scan.Distance(far.code(i))
		if err != nil {
			return errors.Wrapf(err, "estimate distance to doc %d of the list of far vectors", docID)
		}
		sc.pool.push(docID, dist)
		if separateStop {
			sc.stop.push(docID, dist)
		}
		scored++
	}
	if s.stats != nil {
		s.stats.FarScored += scored
	}
	return nil
}
