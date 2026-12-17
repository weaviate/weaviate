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

package helpers

import (
	"fmt"
	"strings"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/vectorindex"
	flatent "github.com/weaviate/weaviate/entities/vectorindex/flat"
)

var (
	ObjectsBucket              = []byte("objects")
	ObjectsBucketLSM           = "objects"
	VectorsBucketLSM           = "vectors"
	DimensionsBucketLSM        = "dimensions"
	VectorsCompressedBucketLSM = "vectors_compressed"
)

const ObjectsBucketLSMDocIDSecondaryIndex int = 0

func GetCompressedBucketName(targetVector string) string {
	if targetVector != "" {
		return fmt.Sprintf("%s_%s", VectorsCompressedBucketLSM, targetVector)
	}
	return VectorsCompressedBucketLSM
}

func GetVectorsBucketName(targetVector string) string {
	if targetVector != "" {
		return fmt.Sprintf("%s_%s", VectorsBucketLSM, targetVector)
	}
	return VectorsBucketLSM
}

// VectorIndexIDForTarget derives the canonical physical index ID for a
// target vector: "main" for the legacy unnamed vector, "vectors_<tv>"
// otherwise. The shard derives its IDs through it, and so can packages
// below the shard.
func VectorIndexIDForTarget(targetVector string) string {
	if targetVector != "" {
		return fmt.Sprintf("%s_%s", VectorsBucketLSM, targetVector)
	}
	return "main"
}

// PhysicalIDSuffix extracts the naming suffix from a physical index ID:
// "vectors_<x>" → "<x>", anything else (including "main") → "". Suffix-based
// names (compressed bucket, flat metadata, dynamic state key) append
// "_<suffix>" when it is non-empty and use their bare legacy form otherwise.
// The anything-else→"" rule reproduces hnsw's historical CutPrefix fallback,
// which is what shipped bytes on disk for geo and centroid IDs depend on.
func PhysicalIDSuffix(physicalID string) string {
	if suffix, found := strings.CutPrefix(physicalID, VectorsBucketLSM+"_"); found {
		return suffix
	}
	return ""
}

// VectorsBucketNameForID names the raw-vectors LSM bucket for a physical
// index ID. NOTE the legacy asymmetry: ID "main" stores raw vectors in
// bucket "vectors", not "main".
func VectorsBucketNameForID(physicalID string) string {
	return GetVectorsBucketName(PhysicalIDSuffix(physicalID))
}

// CompressedBucketNameForID names the quantized-vectors LSM bucket for a
// physical index ID.
func CompressedBucketNameForID(physicalID string) string {
	return GetCompressedBucketName(PhysicalIDSuffix(physicalID))
}

// FlatMetadataFileNameForID names the flat index's quantization metadata
// file for a physical index ID.
func FlatMetadataFileNameForID(physicalID string) string {
	return FlatMetadataFileName(PhysicalIDSuffix(physicalID))
}

// HNSWCommitLogDirNameForID is GetHNSWCommitLogDirName by physical ID.
func HNSWCommitLogDirNameForID(physicalID string) string {
	return physicalID + ".hnsw.commitlog.d"
}

// A multivector index keeps one bucket of its own, named off the index ID:
// muvera encodings when muvera is on, node-to-doc mappings when it is off. The
// two are mutually exclusive.
//
// These live here rather than being concatenated at the point of use so the
// code that CREATES the bucket and the drop that removes it share one
// definition. Concatenated inline, a rename on the hnsw side compiles cleanly
// while the cleanup keeps deleting the old name: removeBucket no-ops and the
// leak returns silently.

// MuveraBucketName is the bucket a muvera-encoded multivector index stores its
// encoded vectors in. indexID is the vector index's ID.
func MuveraBucketName(indexID string) string {
	return fmt.Sprintf("%s_muvera_vectors", indexID)
}

// MVMappingsBucketName is the bucket a multivector index WITHOUT muvera stores
// its node-to-doc mappings in. indexID is the vector index's ID.
func MVMappingsBucketName(indexID string) string {
	return fmt.Sprintf("%s_mv_mappings", indexID)
}

// QueueDirName is the directory under the shard of the async-indexing queue
// with ID queueID.
func QueueDirName(queueID string) string {
	return fmt.Sprintf("%s.queue.d", queueID)
}

// HFresh keeps more on-disk state than the other index types: a directory of
// its own under the shard, plus two dedicated LSM buckets. All three are keyed
// on the index ID (vectorIndexID, i.e. "vectors_<target>" for a named vector),
// and they live here so the index that creates them and the drop that removes
// them cannot drift apart.

// HFreshDirName is the hfresh index's own directory under the shard.
func HFreshDirName(indexID string) string {
	return fmt.Sprintf("%s.hfresh.d", indexID)
}

// PostingEdgeDirName is the posting-edge index's own directory under the
// shard: its meta, the mean of its quantizer, its centroids with their graph,
// and the exact vectors it rescores with.
func PostingEdgeDirName(indexID string) string {
	return fmt.Sprintf("%s.postingedge.d", indexID)
}

// PostingEdgeBuildDirName is where a posting-edge index builds its first
// postings, in memory, before it writes them. It is removed when the build
// ends, and what a crash leaves of it is of no use.
func PostingEdgeBuildDirName(indexID string) string {
	return fmt.Sprintf("%s.postingedge.build", indexID)
}

// The LSM buckets a posting-edge index keeps in the store of its shard, by
// what each holds.
const (
	PostingEdgeBucketPostings  = "postings"
	PostingEdgeBucketMap       = "map"
	PostingEdgeBucketRouting   = "routing"
	PostingEdgeBucketEdgeDists = "edgedists"
	PostingEdgeBucketDeleted   = "deleted"
	PostingEdgeBucketStaging   = "staging"
	// PostingEdgeBucketPending holds the changes to the edges of a posting
	// that wait for its row of edges to be written again.
	PostingEdgeBucketPending = "pending"
)

// PostingEdgeBucketName is the name of one of the LSM buckets of a
// posting-edge index. A shard has an index per named vector, so the name
// carries the id of the index.
func PostingEdgeBucketName(bucket, indexID string) string {
	return fmt.Sprintf("postingedge_%s_%s", bucket, indexID)
}

// PostingEdgeBucketNames lists the LSM buckets of a posting-edge index.
func PostingEdgeBucketNames(indexID string) []string {
	kinds := []string{
		PostingEdgeBucketPostings, PostingEdgeBucketMap, PostingEdgeBucketRouting,
		PostingEdgeBucketEdgeDists, PostingEdgeBucketDeleted, PostingEdgeBucketStaging,
		PostingEdgeBucketPending,
	}
	names := make([]string, len(kinds), len(kinds)+1)
	for i, kind := range kinds {
		names[i] = PostingEdgeBucketName(kind, indexID)
	}
	return append(names, PostingEdgeCentroidCodesBucketName(indexID))
}

// postingEdgeCentroidsSuffix is what the id of the graph over the centroids
// of a posting-edge index adds to the id of the index of a named vector. It
// is no longer than what the centroids of HFresh add to theirs (CentroidsID).
const postingEdgeCentroidsSuffix = "_pe_graph"

// PostingEdgeCentroidsID is the id of the graph over the centroids of a
// posting-edge index, which keeps them as 8-bit RQ codes in a bucket of the
// store of the shard. It names that bucket and, in the directory of the
// index, the commit log of the graph, and is one of its own for every index
// of the shard.
//
// The id of the index of a named vector takes a suffix no longer than that of
// the centroids of HFresh, so that no name of a posting-edge index is longer
// than the longest another index type has: that one is what limits how long
// an id can be (vectormanifest.validateID), and a longer name of this index
// would not fit in a file name with an id that limit accepts. The id of the
// legacy vector is short and has no prefix to name a bucket of codes by
// (PhysicalIDSuffix): it goes after one.
func PostingEdgeCentroidsID(indexID string) string {
	if PhysicalIDSuffix(indexID) != "" {
		return indexID + postingEdgeCentroidsSuffix
	}
	return fmt.Sprintf("%s_postingedge_centroids_%s", VectorsBucketLSM, indexID)
}

// PostingEdgeCentroidCodesBucketName is the bucket the graph over the
// centroids of a posting-edge index keeps their codes in.
func PostingEdgeCentroidCodesBucketName(indexID string) string {
	return CompressedBucketNameForID(PostingEdgeCentroidsID(indexID))
}

// PostingEdgeNames lists every name a posting-edge index gives a directory, a
// bucket or a file that carries its id: its two directories under the shard,
// its buckets in the store of the shard and, in its own directory, the commit
// log of the graph over its centroids.
func PostingEdgeNames(indexID string) []string {
	return append(PostingEdgeBucketNames(indexID),
		PostingEdgeDirName(indexID), PostingEdgeBuildDirName(indexID),
		HNSWCommitLogDirNameForID(PostingEdgeCentroidsID(indexID)))
}

// HFreshPostingsBucketName is the LSM bucket holding hfresh's posting lists.
func HFreshPostingsBucketName(indexID string) string {
	return fmt.Sprintf("hfresh_postings_%s", indexID)
}

// HFreshSharedBucketName is the LSM bucket holding hfresh's shared metadata.
func HFreshSharedBucketName(indexID string) string {
	return fmt.Sprintf("hfresh_shared_%s", indexID)
}

// CentroidsID is the physical ID of the hnsw graph hfresh keeps its centroids
// in; hnsw names that graph's commit log and compressed bucket from it.
func CentroidsID(indexID string) string {
	return indexID + "_centroids"
}

// FlatMetadataFileName is the single derivation of the flat index's
// quantisation metadata file name, under the shard directory. Both the live
// index (via FlatMetadataFileNameForID) and the drop-artifact list
// (vectorIndexArtifactNames) call through here, so they cannot disagree.
// Previously they were two independent implementations — this one a plain
// Sprintf, entities/vectorindex/flat.MetadataFileName sanitizing via
// filepath.Clean/Base — which drifted for any name the sanitizer alters.
// Delegating keeps that sanitization intact for both callers.
func FlatMetadataFileName(targetVector string) string {
	return flatent.MetadataFileName(targetVector)
}

// ownsFlatMetadataFile reports whether targetVector's flat metadata file is
// its own. FlatMetadataFileName gives "." and ".." the legacy vector's file.
func ownsFlatMetadataFile(targetVector string) bool {
	return targetVector == "" || FlatMetadataFileName(targetVector) != FlatMetadataFileName("")
}

// ownedFlatMetadataFile is targetVector's flat metadata file name, if it owns one.
func ownedFlatMetadataFile(targetVector string) []string {
	if !ownsFlatMetadataFile(targetVector) {
		return nil
	}
	return []string{FlatMetadataFileName(targetVector)}
}

// VectorIndexArtifacts is everything a named vector's index owns on disk:
// LSMBuckets are directories under <shard>/lsm; ShardDirs are entries under
// <shard> — directories, plus the flat metadata file. Both go via os.RemoveAll.
type VectorIndexArtifacts struct {
	LSMBuckets []string
	ShardDirs  []string
}

// All returns every artifact as a single slice, LSM buckets first.
func (a VectorIndexArtifacts) All() []string {
	return append(append([]string{}, a.LSMBuckets...), a.ShardDirs...)
}

// vectorIndexArtifactNames is the raw, unfiltered artifact set for a target
// vector. Split out from VectorIndexArtifactsFor so the sibling-collision guard
// can compute what OTHER vectors own without recursing through the filter.
func vectorIndexArtifactNames(targetVector string) VectorIndexArtifacts {
	indexID := GetVectorsBucketName(targetVector)
	artifacts := VectorIndexArtifacts{
		LSMBuckets: append([]string{
			indexID,                               // raw vectors
			GetCompressedBucketName(targetVector), // BQ/PQ/SQ/RQ
			MuveraBucketName(indexID),             // multivector + muvera
			MVMappingsBucketName(indexID),         // multivector without muvera
			HFreshPostingsBucketName(indexID),     // hfresh
			HFreshSharedBucketName(indexID),       // hfresh
			// hfresh runs a nested centroids HNSW whose id is
			// "<indexID>_centroids"; hnsw derives its compressed bucket from
			// that id with the "vectors_" prefix stripped, so it lands in the
			// shard's lsm dir under this name. Its commitlog and snapshot dirs
			// do NOT need listing — they live inside the .hfresh.d directory
			// below, which goes wholesale.
			GetCompressedBucketName(targetVector + "_centroids"),
		}, PostingEdgeBucketNames(indexID)...), // postingedge
		ShardDirs: []string{
			GetHNSWCommitLogDirName(targetVector),
			GetHNSWSnapshotDirName(targetVector),
			HFreshDirName(indexID),
			// postingedge: its own directory, with its centroid graph in
			// it, and the one of a first build that did not end.
			PostingEdgeDirName(indexID),
			PostingEdgeBuildDirName(indexID),
			// The async-indexing queue. The live drop closes it via queue.Drop,
			// but every files-only path (cold lazy shard, inactive tenant, crash
			// before the live drop) leaves it — and DiskQueue.Init replays stale
			// chunks into a re-created index of the same name, so this is wrong
			// vectors and dimension errors, not just disk cost.
			QueueDirName(indexID),
		},
	}
	// flat.Drop removes this on the live path only; the files-only paths
	// leave it, same gap as the queue directory above.
	artifacts.ShardDirs = append(artifacts.ShardDirs, ownedFlatMetadataFile(targetVector)...)
	return artifacts
}

// VectorIndexArtifactNamesForID is vectorIndexArtifactNames keyed by physical
// ID, without the queue: a queue can outlive the index it fed, so it is the
// vector's, named by the mapping's queue ID. For a named vector the two
// otherwise agree; for the legacy vector only this one names what the indexes
// write (the name-based list keys off "vectors").
func VectorIndexArtifactNamesForID(physicalID string) VectorIndexArtifacts {
	artifacts := VectorIndexArtifacts{
		LSMBuckets: append([]string{
			VectorsBucketNameForID(physicalID),
			CompressedBucketNameForID(physicalID),
			MuveraBucketName(physicalID),
			MVMappingsBucketName(physicalID),
			HFreshPostingsBucketName(physicalID),
			HFreshSharedBucketName(physicalID),
			CompressedBucketNameForID(CentroidsID(physicalID)),
		}, PostingEdgeBucketNames(physicalID)...),
		ShardDirs: []string{
			HNSWCommitLogDirNameForID(physicalID),
			physicalID + ".hnsw.snapshot.d",
			HFreshDirName(physicalID),
			PostingEdgeDirName(physicalID),
			PostingEdgeBuildDirName(physicalID),
		},
	}
	artifacts.ShardDirs = append(artifacts.ShardDirs, ownedFlatMetadataFile(PhysicalIDSuffix(physicalID))...)
	return artifacts
}

// VectorIndexArtifactsForID is VectorIndexArtifactsFor keyed by physical ID:
// what dropping the index at physicalID has to remove, minus any LSM bucket
// an index at one of otherIDs owns and any name too long to exist. The mapping's record is the source of
// these IDs; the name-based twin serves callers without a record.
func VectorIndexArtifactsForID(physicalID string, otherIDs []string) VectorIndexArtifacts {
	artifacts := VectorIndexArtifactNamesForID(physicalID)
	artifacts.LSMBuckets = withoutOverlongNames(artifacts.LSMBuckets)
	artifacts.ShardDirs = withoutOverlongNames(artifacts.ShardDirs)
	protected := map[string]struct{}{}
	for _, other := range otherIDs {
		if other == physicalID {
			continue
		}
		for _, name := range VectorIndexArtifactNamesForID(other).All() {
			protected[name] = struct{}{}
		}
	}
	if len(protected) == 0 {
		return artifacts
	}
	// only LSM buckets can collide, see VectorIndexArtifactsFor
	var keptBuckets []string
	for _, name := range artifacts.LSMBuckets {
		if _, clash := protected[name]; clash {
			continue
		}
		keptBuckets = append(keptBuckets, name)
	}
	artifacts.LSMBuckets = keptBuckets
	return artifacts
}

// VectorIndexArtifactsFor lists what dropping targetVector has to remove. It is
// the single source of truth for that set: the live drop, the file sweep and
// the tests all read it, because three hand-maintained copies is exactly how
// "<indexID>_mv_mappings" ended up missing from all of them at once.
//
// Entries that only exist for some index types are listed unconditionally:
// removal is a no-op when the artifact is absent, whereas reading the config
// back to decide would miss an index that failed to load, or one whose config
// changed since it was written.
//
// otherTargetVectors is not optional. TargetVectorNameRegex permits names like
// "<other>_muvera_vectors" or "<other>_centroids", which make one of THIS
// target's artifacts byte-identical to a bucket a live sibling owns. Any
// artifact a sibling claims is therefore dropped from the list: leaking beats
// deleting data that is still in use.
//
// A targetVector that is not a single path component owns nothing: its
// artifact paths can resolve outside the shard (e.g. "../../x"), and no index
// is ever built for such a name, so anything at those paths belongs to
// someone else. "" owns nothing either: its names are the legacy vector's.
// An artifact name longer than a file name can be is left out, because no
// such file can exist and removing it fails.
func VectorIndexArtifactsFor(targetVector string, otherTargetVectors []string) VectorIndexArtifacts {
	if !isPathComponent(targetVector) {
		return VectorIndexArtifacts{}
	}
	artifacts := vectorIndexArtifactNames(targetVector)
	artifacts.LSMBuckets = withoutOverlongNames(artifacts.LSMBuckets)
	artifacts.ShardDirs = withoutOverlongNames(artifacts.ShardDirs)

	// Skipping the target itself is what keeps its OWN artifacts in the list,
	// for a caller that passes the whole schema rather than filtering first.
	protected := map[string]struct{}{}
	for _, other := range otherTargetVectors {
		if other == targetVector {
			continue
		}
		for _, name := range vectorIndexArtifactNames(other).All() {
			protected[name] = struct{}{}
		}
	}
	if len(protected) == 0 {
		return artifacts
	}

	// Only LSM buckets can collide, even for names with dots. Every ShardDirs
	// entry but the flat metadata file is "vectors_<target>" plus one of
	// ".hnsw.commitlog.d", ".hnsw.snapshot.d", ".hfresh.d" and ".queue.d"; none
	// of those suffixes ends with another, so two equal entries have the same
	// suffix and the same target. The flat metadata file starts with "meta_",
	// which no other entry does. A new shard directory must keep both
	// properties or the guard needs extending.
	keptBuckets := artifacts.LSMBuckets[:0:0]
	for _, name := range artifacts.LSMBuckets {
		if _, clash := protected[name]; clash {
			continue
		}
		keptBuckets = append(keptBuckets, name)
	}
	artifacts.LSMBuckets = keptBuckets
	return artifacts
}

// maxFileNameLen is the longest file or directory name the filesystems
// Weaviate runs on accept. The bound is in bytes, as on Linux; a target
// vector name is measured in bytes too.
const maxFileNameLen = 255

// isPathComponent reports whether every artifact name built from targetVector
// stays inside its parent directory. Each one wraps the target vector in a
// fixed prefix and suffix, so the target vector only has to be a single path
// component. "" is excluded because it names the legacy vector's artifacts.
func isPathComponent(targetVector string) bool {
	return targetVector != "" && !strings.ContainsAny(targetVector, "/\x00")
}

func withoutOverlongNames(names []string) []string {
	kept := names[:0:0]
	for _, name := range names {
		if len(name) <= maxFileNameLen {
			kept = append(kept, name)
		}
	}
	return kept
}

// TargetVectorIndexable reports whether an index of indexType can be built
// for the named vector targetVector: every file and directory the index
// creates from the name stays inside the shard and is short enough to exist.
// It does not allocate.
//
// It is deliberately looser than schema.ValidateTargetVectorName. A schema can
// hold names that fail the schema regex but are safe on disk (e.g. "my-vec"),
// and their indexes keep loading.
func TargetVectorIndexable(targetVector, indexType string) bool {
	if !isPathComponent(targetVector) || len(targetVector) > MaxTargetVectorNameLen(indexType) {
		return false
	}
	switch indexType {
	case vectorindex.VectorIndexTypeFLAT, vectorindex.VectorIndexTypeDYNAMIC:
		// the only path components whose flat metadata file is the legacy
		// vector's, see ownsFlatMetadataFile
		return targetVector != "." && targetVector != ".."
	default:
		return true
	}
}

// MaxTargetVectorNameLen is the longest target vector name, in bytes, whose
// index files of indexType fit a file name. An unknown type is treated as
// hnsw, the default.
func MaxTargetVectorNameLen(indexType string) int {
	switch indexType {
	case vectorindex.VectorIndexTypeFLAT:
		return maxNameLenFlat
	case vectorindex.VectorIndexTypeDYNAMIC:
		return maxNameLenDynamic
	case vectorindex.VectorIndexTypeHFresh:
		return maxNameLenHFresh
	default:
		return maxNameLenHNSW
	}
}

var (
	maxNameLenHNSW    = maxFileNameLen - longestNameOverhead(vectorindex.VectorIndexTypeHNSW)
	maxNameLenFlat    = maxFileNameLen - longestNameOverhead(vectorindex.VectorIndexTypeFLAT)
	maxNameLenDynamic = maxFileNameLen - longestNameOverhead(vectorindex.VectorIndexTypeDYNAMIC)
	maxNameLenHFresh  = maxFileNameLen - longestNameOverhead(vectorindex.VectorIndexTypeHFresh)
)

// longestNameOverhead is how many bytes the longest file name an index of
// indexType derives from a target vector adds to the target vector's length.
// Every such name contains the target vector exactly once.
func longestNameOverhead(indexType string) int {
	const probe = "x"
	overhead := 0
	for _, name := range indexFileNames(probe, indexType) {
		overhead = max(overhead, len(name)-len(probe))
	}
	return overhead
}

// indexFileNames lists the file and directory names an index of indexType
// derives from targetVector, including those nested in its own directory.
// An unknown type is treated as hnsw, the default.
func indexFileNames(targetVector, indexType string) []string {
	indexID := GetVectorsBucketName(targetVector)
	names := []string{indexID, GetCompressedBucketName(targetVector), indexID + ".queue.d"}
	hnswNames := []string{
		GetHNSWCommitLogDirName(targetVector), GetHNSWSnapshotDirName(targetVector),
		MuveraBucketName(indexID), MVMappingsBucketName(indexID),
	}
	switch indexType {
	case vectorindex.VectorIndexTypeFLAT:
		return append(names, FlatMetadataFileName(targetVector))
	case vectorindex.VectorIndexTypeDYNAMIC:
		return append(append(names, FlatMetadataFileName(targetVector)), hnswNames...)
	case vectorindex.VectorIndexTypeHFresh:
		centroidsID := CentroidsID(indexID)
		return append(names,
			HFreshDirName(indexID), HFreshPostingsBucketName(indexID), HFreshSharedBucketName(indexID),
			CompressedBucketNameForID(centroidsID), HNSWCommitLogDirNameForID(centroidsID),
			centroidsID+".hnsw.snapshot.d",
		)
	default:
		return append(names, hnswNames...)
	}
}

// DropTaskAcceptsTargetVector reports whether the drop-vector cleanup task
// accepts targetVector. It matches the target check in the task payload
// decoder, which runs at RAFT apply time; a drop must be refused before its
// marker is applied when the task that finalizes it would be refused.
func DropTaskAcceptsTargetVector(targetVector string) bool {
	return targetVector != "" && !strings.ContainsAny(targetVector, `/\`) &&
		!strings.Contains(targetVector, "..")
}

func GetHNSWCommitLogDirName(targetVector string) string {
	if targetVector != "" {
		return fmt.Sprintf("%s.hnsw.commitlog.d", GetVectorsBucketName(targetVector))
	}
	return "main.hnsw.commitlog.d"
}

func GetHNSWSnapshotDirName(targetVector string) string {
	if targetVector != "" {
		return fmt.Sprintf("%s.hnsw.snapshot.d", GetVectorsBucketName(targetVector))
	}
	return "main.hnsw.snapshot.d"
}

// MetaCountProp helps create an internally used propName for meta props that
// don't explicitly exist in the user schema, but are required for proper
// indexing, such as the count of arrays.
func MetaCountProp(propName string) string {
	return propName + schema.InternalMetaCountSuffix
}

func PropLength(propName string) string {
	return propName + schema.InternalPropertyLengthSuffix
}

func PropNull(propName string) string {
	return propName + schema.InternalNullStateSuffix
}

// BucketFromPropNameLSM creates string used as the bucket name
// for a particular prop in the inverted index
func BucketFromPropNameLSM(propName string) string {
	return fmt.Sprintf("property_%s", propName)
}

func BucketFromPropNameLengthLSM(propName string) string {
	return BucketFromPropNameLSM(PropLength(propName))
}

func BucketFromPropNameNullLSM(propName string) string {
	return BucketFromPropNameLSM(PropNull(propName))
}

func BucketFromPropNameMetaCountLSM(propName string) string {
	return BucketFromPropNameLSM(MetaCountProp(propName))
}

func TempBucketFromBucketName(bucketName string) string {
	return bucketName + schema.InternalTempSuffix
}

func BucketNestedFromPropNameLSM(propName string) string {
	return fmt.Sprintf("property.nested_%s", propName)
}

func BucketNestedMetaFromPropNameLSM(propName string) string {
	return fmt.Sprintf("property.nestedmeta_%s", propName)
}

func BucketSearchableFromPropNameLSM(propName string) string {
	return BucketFromPropNameLSM(propName + schema.InternalSearchableSuffix)
}

func BucketRangeableFromPropNameLSM(propName string) string {
	return BucketFromPropNameLSM(propName + schema.InternalRangeableSuffix)
}

// propertyBucketGenSuffix returns the suffix appended to a property bucket
// name to disambiguate generations created by semantic runtime-reindex
// migrations. Generation 0 (the default for never-migrated properties)
// returns "" so the bucket name matches the legacy unsuffixed form —
// existing clusters on disk continue to find their buckets without a
// rename. Generations >= 1 return "__gen<N>".
//
// The double-underscore is chosen to be unambiguous: property names are
// user-supplied identifiers that, in practice, do not end in "__gen<digits>".
// Even if one did, the suffix would never collide because the resolver
// only appends a non-empty suffix when the schema-tracked
// BucketGeneration is non-zero.
func propertyBucketGenSuffix(gen int64) string {
	if gen <= 0 {
		return ""
	}
	return fmt.Sprintf("__gen%d", gen)
}

// BucketFromPropNameLSMAtGen is the generation-aware variant of
// [BucketFromPropNameLSM]. For gen=0 it returns the legacy unsuffixed
// bucket name (no behavior change for properties that have never been
// semantically reindexed). For gen>=1 the returned name includes a
// "__gen<N>" suffix so old and new generations can coexist on disk during
// a migration: the reindex builds the next-generation bucket alongside
// the active one, and the cluster-wide cutover is the RAFT commit that
// bumps the property's BucketGeneration field.
func BucketFromPropNameLSMAtGen(propName string, gen int64) string {
	return BucketFromPropNameLSM(propName) + propertyBucketGenSuffix(gen)
}

// BucketSearchableFromPropNameLSMAtGen is the generation-aware variant of
// [BucketSearchableFromPropNameLSM]. See [BucketFromPropNameLSMAtGen] for
// the cutover semantics.
func BucketSearchableFromPropNameLSMAtGen(propName string, gen int64) string {
	return BucketSearchableFromPropNameLSM(propName) + propertyBucketGenSuffix(gen)
}

// BucketRangeableFromPropNameLSMAtGen is the generation-aware variant of
// [BucketRangeableFromPropNameLSM]. See [BucketFromPropNameLSMAtGen] for
// the cutover semantics.
func BucketRangeableFromPropNameLSMAtGen(propName string, gen int64) string {
	return BucketRangeableFromPropNameLSM(propName) + propertyBucketGenSuffix(gen)
}

// BucketFromPropertyLSM returns the filterable bucket name for a property
// at its currently-active generation, as recorded in the schema. Equivalent
// to [BucketFromPropNameLSMAtGen] with the property's BucketGeneration.
// Prefer this form at sites that already hold a *models.Property — the
// schema is the single source of truth for which generation is active,
// so passing the resolved name into a downstream API risks staleness.
func BucketFromPropertyLSM(prop *models.Property) string {
	return BucketFromPropNameLSMAtGen(prop.Name, prop.BucketGeneration)
}

// BucketSearchableFromPropertyLSM returns the searchable bucket name for
// a property at its currently-active generation. See [BucketFromPropertyLSM].
func BucketSearchableFromPropertyLSM(prop *models.Property) string {
	return BucketSearchableFromPropNameLSMAtGen(prop.Name, prop.BucketGeneration)
}

// BucketRangeableFromPropertyLSM returns the rangeable bucket name for
// a property at its currently-active generation. See [BucketFromPropertyLSM].
func BucketRangeableFromPropertyLSM(prop *models.Property) string {
	return BucketRangeableFromPropNameLSMAtGen(prop.Name, prop.BucketGeneration)
}
