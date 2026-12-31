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

package hnsw

import (
	"context"
	"encoding/binary"
	"os"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/compact"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/hnsw/visited"
	"github.com/weaviate/weaviate/entities/cyclemanager"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

func (h *hnsw) init(cfg Config) error {
	h.pools = newPools(h.maximumConnectionsLayerZero, h.visitedListPoolMaxSize)

	// Restore from disk. This loads existing snapshot/sorted/raw files into
	// in-memory state.
	if err := h.restoreFromDisk(); err != nil {
		return errors.Wrapf(err, "restore hnsw index %q", cfg.ID)
	}

	// Create commit logger for future writes. The logger unconditionally
	// creates a new raw file and never appends to an existing one — see
	// createNewCommitFile's comment for why.
	cl, err := cfg.MakeCommitLoggerThunk(WithNodeIDsAreDocIDs(h.nodeIDsAreDocIDs))
	if err != nil {
		return errors.Wrap(err, "create commit logger")
	}
	h.commitLog = cl

	// report the vector_index_size at server startup.
	// otherwise on server restart, prometheus reports
	// a vector_index_size of 0 until more vectors are
	// added.
	h.metrics.SetSize(len(h.nodes))

	return nil
}

// nodeIDsAreDocIDs reports whether node IDs are bounded by the shard's
// document-ID counter. Multivector indexes without Muvera number their nodes
// separately. HFresh's centroid index numbers them by posting ID; it lives in
// HFresh's own directory, which holds no document-ID counter, so it gets no
// limit.
func (h *hnsw) nodeIDsAreDocIDs() bool {
	return !h.multivector.Load() || h.muvera.Load()
}

// restoreFromDisk loads the HNSW state from commit log files using compact.Loader.
// A truncated/corrupt WAL file is logged for diagnostic purposes but does not
// change the commit logger's behavior: the commit logger always starts a new
// raw file anyway, so there is no "append to the corrupted file" path to avoid.
func (h *hnsw) restoreFromDisk() error {
	beforeAll := time.Now()
	defer h.metrics.TrackStartupTotal(beforeAll)
	defer func() {
		h.logger.WithField("action", "restore_from_disk").
			WithField("duration", time.Since(beforeAll).String()).
			Info("restored data from disk")
	}()

	dir := commitLogDirectory(h.rootPath, h.id)

	// Ensure the commit log directory exists. This is important for compatibility
	// with code that checks for directory existence to determine index state
	// (e.g., dynamic index migration detection).
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return errors.Wrap(err, "create commit log directory")
	}

	loader := compact.NewLoader(compact.LoaderConfig{
		Dir:              dir,
		Logger:           h.logger,
		NodeIDsAreDocIDs: h.nodeIDsAreDocIDs(),
	})

	loadResult, err := loader.Load()
	if err != nil {
		return errors.Wrap(err, "load commit logs with compact")
	}

	h.cachePrefilled.Store(loadResult == nil || loadResult.State == nil)

	if loadResult == nil || loadResult.State == nil {
		// Mark the cache as prefilled for fresh indexes so that compression
		// (e.g. RQ via checkAndCompress) can proceed immediately.
		h.cachePrefilled.Store(true)
		return nil
	}

	// A corrupt WAL was detected during load: a raw file's torn tail or a
	// compacted segment's corrupt tail was truncated. Log for diagnostic
	// visibility. The commit logger will start a fresh raw file regardless, so
	// no further action is needed here.
	if loadResult.RecoveredFromCrash {
		h.logger.Info("recovered from crash during restore - corrupt commit log tail truncated")
	}

	// Apply loaded state to index
	if err := h.applyLoadedState(loadResult.State); err != nil {
		return err
	}

	// only an index that had state counts as a restore; a fresh one returned above
	monitoring.GetStartupMetrics().ObserveVectorIndexRestore(time.Since(beforeAll))
	return nil
}

// applyLoadedState applies the deserialization result to the HNSW index.
func (h *hnsw) applyLoadedState(state *ent.DeserializationResult) error {
	h.Lock()
	h.shardedNodeLocks.LockAll()
	h.nodes = convertEntityNodes(state.Nodes())
	h.shardedNodeLocks.UnlockAll()

	h.currentMaximumLayer = int(state.Level())
	h.entryPointID = state.Entrypoint()
	h.Unlock()

	h.tombstoneLock.Lock()
	h.tombstones = state.Tombstones()
	h.tombstoneLock.Unlock()

	var err error
	if h.multivector.Load() {
		if !h.muvera.Load() {
			if err := h.restoreDocMappings(); err != nil {
				return errors.Wrapf(err, "restore doc mappings %q", h.id)
			}
		} else if state.MuveraEnabled() {
			h.trackMuveraOnce.Do(func() {
				h.muveraEncoder.LoadMuveraConfig(*state.EncoderMuvera())
			})
			h.muvera.Store(true)
		}
	}

	if state.Compressed() {
		h.compressed.Store(true)
		// The constructor already dropped the cache if the config enables BQ.
		// That is the case for an index compressed with another quantizer
		// whose config was later switched to BQ: the commit log restored
		// below still holds the original quantizer and overrides the BQ
		// compressor the constructor built.
		if h.cache != nil {
			h.cache.Drop()
			h.cache = nil
		}
		// nil unless the config enables BQ
		builtFromConfig := h.compressor

		var restored string
		if pqData := state.CompressionPQData(); pqData != nil {
			restored = "pq"
			h.dims.Store(int32(pqData.Dimensions))

			if len(pqData.Encoders) > 0 {
				// 0 means it was created using the default value. The user did not set the value, we calculated for him/her
				if h.pqConfig.Segments == 0 {
					h.pqConfig.Segments = int(pqData.Dimensions)
				}
				var pqConfig ent.PQConfig
				pqConfig, err = pqConfigFromCommitLog(h.pqConfig, pqData)
				if err != nil {
					return errors.Wrap(err, "Restoring compressed data.")
				}
				h.warnOnPQCentroidsMismatch(pqConfig.Centroids)
				if !h.multivector.Load() || h.muvera.Load() {
					h.compressor, err = compressionhelpers.RestoreHNSWPQCompressor(
						pqConfig,
						h.distancerProvider,
						int(pqData.Dimensions),
						// ToDo: we need to read this value from somewhere
						1e12,
						h.logger,
						pqData.Encoders,
						h.store,
						h.makeBucketOptions,
						h.allocChecker,
						h.getTargetVector(),
						h.vectorForID,
					)
				} else {
					h.compressor, err = compressionhelpers.RestoreHNSWPQMultiCompressor(
						pqConfig,
						h.distancerProvider,
						int(pqData.Dimensions),
						1e12,
						h.logger,
						pqData.Encoders,
						h.store,
						h.makeBucketOptions,
						h.allocChecker,
						h.getTargetVector(),
						h.multiVectorForNodeID,
					)
				}
				if err != nil {
					return errors.Wrap(err, "Restoring compressed data.")
				}
			} else {
				return errors.New("restoring compressed data: pq data has no encoders")
			}
		} else if sqData := state.CompressionSQData(); sqData != nil {
			restored = "sq"
			h.dims.Store(int32(sqData.Dimensions))
			if !h.multivector.Load() || h.muvera.Load() {
				h.compressor, err = compressionhelpers.RestoreHNSWSQCompressor(
					h.distancerProvider,
					1e12,
					h.logger,
					sqData.A,
					sqData.B,
					sqData.Dimensions,
					h.store,
					h.makeBucketOptions,
					h.allocChecker,
					h.getTargetVector(),
					h.vectorForID,
				)
			} else {
				h.compressor, err = compressionhelpers.RestoreHNSWSQMultiCompressor(
					h.distancerProvider,
					1e12,
					h.logger,
					sqData.A,
					sqData.B,
					sqData.Dimensions,
					h.store,
					h.makeBucketOptions,
					h.allocChecker,
					h.getTargetVector(),
					h.multiVectorForNodeID,
				)
			}
			if err != nil {
				return errors.Wrap(err, "Restoring compressed data.")
			}
		} else if rqData := state.CompressionRQData(); rqData != nil {
			restored = "rq"
			if err := h.restoreRotationalQuantization(rqData); err != nil {
				return errors.Wrap(err, "Restoring compressed data.")
			}
		} else if brqData := state.CompressionBRQData(); brqData != nil {
			restored = "rq"
			if err := h.restoreBinaryRotationalQuantization(brqData); err != nil {
				return errors.Wrap(err, "Restoring compressed data.")
			}
		} else {
			return errors.New("unsupported type while loading compression data")
		}
		h.warnOnQuantizerMismatch(restored)
		if builtFromConfig != nil && builtFromConfig != h.compressor {
			// nothing else holds the compressor that the restore replaced
			if err := builtFromConfig.Drop(); err != nil {
				h.logger.WithField("action", "restore_from_disk").
					Warnf("drop the compressor built from the config: %v", err)
			}
		}
		h.restoredQuantizer = restored
		h.followRestoredQuantizer()
		// A config that enables RQ had the constructor arm the compression
		// that a new index runs on its first import after the cache prefill.
		// This index has its compressor: left armed, that import would put an
		// RQ compressor over the vectors the restored quantizer encoded, and
		// write it to the commit log.
		h.rqActive.Store(false)
		h.trackRQOnce.Do(func() {})
		// make sure the compressed cache fits the current size
		h.compressor.GrowCache(uint64(len(h.nodes)))
	} else if !h.compressed.Load() {
		// make sure the cache fits the current size
		h.cache.Grow(uint64(len(h.nodes)))

		if h.multivector.Load() && !h.muvera.Load() {
			h.populateKeys()
		}
	} else {
		h.compressor.GrowCache(uint64(len(h.nodes)))
	}

	if h.dims.Load() == 0 {
		h.setDimensionsFromEntrypoint()
	}

	if h.compressed.Load() && h.multivector.Load() && !h.muvera.Load() {
		h.compressor.GrowCache(uint64(len(h.nodes)))
		h.populateKeys()
	}

	h.resetTombstoneMetric()

	// make sure the visited list pool fits the current size
	h.pools.visitedLists = visited.NewPool(len(h.nodes) + 512)

	return nil
}

// pqConfigFromCommitLog returns cfg with the settings that decide how a vector
// is encoded taken from the commit log. The encoders in the log were trained
// with them and the vectors on disk encoded with them, while the config may
// have changed since: an update that switched to another quantizer and left
// the pq settings out reset them to their defaults.
func pqConfigFromCommitLog(cfg ent.PQConfig, data *compression.PQData) (ent.PQConfig, error) {
	cfg.Centroids = int(data.Ks)

	switch data.EncoderType {
	case compression.UseTileEncoder:
		cfg.Encoder.Type = ent.PQEncoderTypeTile
	case compression.UseKMeansEncoder:
		cfg.Encoder.Type = ent.PQEncoderTypeKMeans
	default:
		return cfg, errors.Errorf("unsupported pq encoder type %d", data.EncoderType)
	}

	switch compressionhelpers.EncoderDistribution(data.EncoderDistribution) {
	case compressionhelpers.NormalEncoderDistribution:
		cfg.Encoder.Distribution = ent.PQEncoderDistributionNormal
	case compressionhelpers.LogNormalEncoderDistribution:
		cfg.Encoder.Distribution = ent.PQEncoderDistributionLogNormal
	default:
		return cfg, errors.Errorf("unsupported pq encoder distribution %d", data.EncoderDistribution)
	}

	return cfg, nil
}

// warnOnQuantizerMismatch reports an index whose commit log holds a different
// quantizer than its config enables. The commit log wins: the compressed
// vectors on disk were encoded with the restored quantizer, so the index keeps
// serving with it. The config cannot be brought back in line through a class
// update, as the quantizer is immutable once enabled.
func (h *hnsw) warnOnQuantizerMismatch(restored string) {
	configured := ent.EnabledQuantizer(ent.UserConfig{
		PQ: h.pqConfig,
		SQ: h.sqConfig,
		RQ: h.rqConfig,
		BQ: h.bqConfig,
	})
	if configured == restored {
		return
	}
	h.logger.WithFields(logrus.Fields{
		"action":               "restore_from_disk",
		"shard":                h.shardName,
		"collection":           h.className,
		"configured_quantizer": configured,
		"restored_quantizer":   restored,
	}).Warn("vector index config does not match the quantizer the index was compressed with: " +
		"ignoring the config and serving with the quantizer restored from the commit log")
}

// warnOnPQCentroidsMismatch reports an index that was trained with another
// centroid count than its config names. The commit log wins: the codes on disk
// index the centers it holds. As with the quantizer, the config cannot be
// brought back in line through a class update. A config that does not enable PQ
// names no count, and warnOnQuantizerMismatch reports it.
func (h *hnsw) warnOnPQCentroidsMismatch(restored int) {
	if !h.pqConfig.Enabled || h.pqConfig.Centroids == restored {
		return
	}
	h.logger.WithFields(logrus.Fields{
		"action":               "restore_from_disk",
		"shard":                h.shardName,
		"collection":           h.className,
		"configured_centroids": h.pqConfig.Centroids,
		"restored_centroids":   restored,
	}).Warn("pq.centroids in the vector index config does not match the count the index was compressed with: " +
		"ignoring the config and serving with the count restored from the commit log")
}

// followRestoredQuantizer keeps the index from going by a quantizer it is not
// compressed with. Its config enables one whenever a class update switched the
// quantizer after the index was compressed, which versions without the
// immutability check accepted. The vectors on disk are still encoded with the
// quantizer restored from the commit log, so the settings of the configured
// one, its rescore limit for one, are disabled.
//
// The settings of the restored quantizer apply as long as the config enables
// it. Once it does not they are left alone: an update that switched away from
// a quantizer may have reset them to defaults that do not fit the index, as
// the default rescore limit of rq depends on its bits.
//
// The config hands its quantizers to the index again with every class update,
// so this runs after each of them. The caller holds compressActionLock, or is
// the restore, which runs before anything else has access to the index.
func (h *hnsw) followRestoredQuantizer() {
	if h.restoredQuantizer == "" {
		return
	}
	h.pqConfig.Enabled = h.pqConfig.Enabled && h.restoredQuantizer == "pq"
	h.sqConfig.Enabled = h.sqConfig.Enabled && h.restoredQuantizer == "sq"
	h.rqConfig.Enabled = h.rqConfig.Enabled && h.restoredQuantizer == "rq"
	h.bqConfig.Enabled = h.bqConfig.Enabled && h.restoredQuantizer == "bq"
}

func (h *hnsw) setDimensionsFromEntrypoint() {
	if len(h.nodes) == 0 {
		return
	}
	if vec, err := h.VectorForIDThunk(context.Background(), h.entryPointID); err == nil && len(vec) > 0 {
		h.dims.Store(int32(len(vec)))
		return
	}
	// the entrypoint's object may already be gone (e.g. a torn crash
	// recovery where the entrypoint id is tombstoned but still set): fall
	// back to any live node rather than leaving dims at 0, which would
	// disable dimension validation for every subsequent insert and let a
	// single wrong-length insert poison the recorded dimensionality
	for i, node := range h.nodes {
		id := uint64(i)
		if node == nil || id == h.entryPointID {
			continue
		}
		if vec, err := h.VectorForIDThunk(context.Background(), id); err == nil && len(vec) > 0 {
			h.dims.Store(int32(len(vec)))
			return
		}
	}
}

func (h *hnsw) restoreRotationalQuantization(data *ent.RQData) error {
	h.dims.Store(int32(data.InputDim))
	var err error
	if !h.multivector.Load() || h.muvera.Load() {
		h.trackRQOnce.Do(func() {
			h.compressor, err = compressionhelpers.RestoreRQCompressor(
				h.distancerProvider,
				1e12,
				h.logger,
				int(data.InputDim),
				int(data.Bits),
				int(data.Rotation.OutputDim),
				int(data.Rotation.Rounds),
				data.Rotation.Swaps,
				data.Rotation.Signs,
				nil,
				data.Mean,
				h.store,
				h.allocChecker,
				h.makeBucketOptions,
				h.getTargetVector(),
				h.vectorForID,
			)
		})
	} else if len(data.Mean) > 0 {
		return errors.New("rq centering is not supported for multivector indexes")
	} else {
		h.trackRQOnce.Do(func() {
			h.compressor, err = compressionhelpers.RestoreRQMultiCompressor(
				h.distancerProvider,
				1e12,
				h.logger,
				int(data.InputDim),
				int(data.Bits),
				int(data.Rotation.OutputDim),
				int(data.Rotation.Rounds),
				data.Rotation.Swaps,
				data.Rotation.Signs,
				nil,
				h.store,
				h.allocChecker,
				h.makeBucketOptions,
				h.getTargetVector(),
				h.multiVectorForNodeID,
			)
		})
	}

	return err
}

func (h *hnsw) restoreBinaryRotationalQuantization(data *ent.BRQData) error {
	var err error
	if !h.multivector.Load() || h.muvera.Load() {
		h.trackRQOnce.Do(func() {
			h.compressor, err = compressionhelpers.RestoreRQCompressor(
				h.distancerProvider,
				1e12,
				h.logger,
				int(data.InputDim),
				1,
				int(data.Rotation.OutputDim),
				int(data.Rotation.Rounds),
				data.Rotation.Swaps,
				data.Rotation.Signs,
				data.Rounding,
				nil,
				h.store,
				h.allocChecker,
				h.makeBucketOptions,
				h.getTargetVector(),
				h.vectorForID,
			)
		})
	} else {
		h.trackRQOnce.Do(func() {
			h.compressor, err = compressionhelpers.RestoreRQMultiCompressor(
				h.distancerProvider,
				1e12,
				h.logger,
				int(data.InputDim),
				1,
				int(data.Rotation.OutputDim),
				int(data.Rotation.Rounds),
				data.Rotation.Swaps,
				data.Rotation.Signs,
				data.Rounding,
				h.store,
				h.allocChecker,
				h.makeBucketOptions,
				h.getTargetVector(),
				h.multiVectorForNodeID,
			)
		})
	}
	return err
}

func (h *hnsw) restoreDocMappings() error {
	prevDocID := uint64(0)
	relativeID := uint64(0)
	maxNodeID := uint64(0)
	maxDocID := uint64(0)
	buf := make([]byte, 8)

	// pinned for the whole scan below: without it a teardown racing this
	// lookup could unmap the segments the Gets read from
	bucket, release, err := h.getBucket(helpers.MVMappingsBucketName(h.id))
	if err != nil {
		h.logger.WithField("action", "restore_doc_mappings").
			Errorf("multivector mappings bucket not found: %v", err)
		return errors.Wrap(err, "multivector mappings bucket not found")
	}
	defer release()

	var removed []uint64
	for i, node := range h.nodes {
		if node == nil {
			continue
		}
		id := uint64(i)
		binary.BigEndian.PutUint64(buf, id)
		docIDBytes, err := bucket.Get(buf)
		if err != nil {
			// If the mapping is not found (e.g., due to corrupted state after ungraceful shutdown),
			// log a warning and skip this node instead of failing completely
			h.logger.WithFields(map[string]interface{}{
				"action":  "restore_doc_mappings",
				"node_id": id,
				"error":   err.Error(),
			}).Error("skipping node with missing doc mapping")
			h.nodes[id] = nil
			removed = append(removed, id)
			continue
		}

		// Validate that we have enough bytes for a uint64 (8 bytes)
		if len(docIDBytes) < 8 {
			h.logger.WithFields(map[string]interface{}{
				"action":       "restore_doc_mappings",
				"node_id":      id,
				"bytes_length": len(docIDBytes),
			}).Error("skipping node with invalid doc mapping data")
			h.nodes[id] = nil
			removed = append(removed, id)
			continue
		}

		docID := binary.BigEndian.Uint64(docIDBytes)
		if docID != prevDocID {
			relativeID = 0
			prevDocID = docID
		}
		h.Lock()
		h.docIDVectors[docID] = append(h.docIDVectors[docID], id)
		h.Unlock()
		relativeID++
		if id > maxNodeID {
			maxNodeID = id
		}
		if docID > maxDocID {
			maxDocID = docID
		}
	}
	h.Lock()
	h.vecIDcounter = maxNodeID + 1
	h.maxDocID = maxDocID
	h.Unlock()

	if len(removed) > 0 {
		// tombstone the removed nodes in memory only — the commit logger is
		// wired up after restoreFromDisk returns, so persisting here would
		// nil-panic; that is fine, since a crash before the next cleanup
		// cycle re-detects the missing mappings on the next restore. The
		// tombstones make the next cleanup cycle reassign the edges still
		// pointing at the removed nodes and, when one of them is the
		// entrypoint, move the entrypoint off the dangling id.
		h.tombstoneLock.Lock()
		if h.tombstones == nil {
			h.tombstones = make(map[uint64]struct{}, len(removed))
		}
		for _, id := range removed {
			h.tombstones[id] = struct{}{}
		}
		h.tombstoneLock.Unlock()
	}
	return nil
}

func (h *hnsw) populateKeys() {
	for docID, nodeIDs := range h.docIDVectors {
		for relativeID, nodeID := range nodeIDs {
			if h.compressed.Load() {
				h.compressor.SetKeys(nodeID, docID, uint64(relativeID))
			} else {
				h.cache.SetKeys(nodeID, docID, uint64(relativeID))
			}
		}
	}
}

// multiVectorForNodeID resolves a nodeID to its raw float32 vector by looking
// up the (docID, relativeID) mapping from the compressor's cache, then fetching
// from the object store. Used as the recovery callback for compressed multi-vector
// indexes instead of h.vectorForID, which points to the dropped float32 cache.
func (h *hnsw) multiVectorForNodeID(ctx context.Context, nodeID uint64) ([]float32, error) {
	docID, relativeID := h.compressor.GetKeys(nodeID)
	vecs, err := h.MultiVectorForIDThunk(ctx, docID)
	if err != nil {
		var e storobj.ErrNotFound
		if errors.As(err, &e) {
			// key not-found errors by the requested node id, not the internal
			// docID fetch
			return nil, storobj.NewErrNotFoundf(nodeID,
				"multi-vector recovery (docID %d): %v", docID, err)
		}
		return nil, errors.Wrapf(err, "multi-vector recovery for nodeID %d (docID %d)", nodeID, docID)
	}
	if int(relativeID) >= len(vecs) {
		return nil, errors.Errorf("multi-vector recovery: relativeID %d out of bounds for docID %d (nodeID %d, got %d vecs)",
			relativeID, docID, nodeID, len(vecs))
	}
	return vecs[relativeID], nil
}

func (h *hnsw) tombstoneCleanup(shouldAbort cyclemanager.ShouldAbortCallback) bool {
	if !h.cachePrefilled.Load() {
		return false
	}

	if h.allocChecker != nil {
		// allocChecker is optional, we can only check if it was actually set

		// It's hard to estimate how much memory we'd need to do a successful
		// hnsw delete cleanup. The value below is probably vastly overstated.
		// However, without a doubt, delete cleanup could lead to temporary
		// memory increases, either because it loads vectors into cache or
		// because it rewrites connections in a way that they could need more
		// memory than before. Either way, it's probably a good idea not to
		// start a cleanup cycle if we are already this close to running out of
		// memory.
		memoryNeeded := int64(tombstoneCleanupMemoryNeeded)

		if err := h.allocChecker.CheckAlloc(memoryNeeded); err != nil {
			h.logger.WithFields(logrus.Fields{
				"action": "hnsw_tombstone_cleanup",
				"event":  "cleanup_skipped_oom",
				"class":  h.className,
			}).Warnf("skipping hnsw cleanup due to memory pressure: %v", err)
			return false
		}
	}
	executed, err := h.cleanUpTombstonedNodes(shouldAbort)
	if err != nil {
		h.logger.WithField("action", "hnsw_tombstone_cleanup").
			Error(err)
	}
	return executed
}

// The vector_index_tombstones metric is represented as a counter so on
// restart we need to reset it to the current number of tombstones read from
// the commit log.
func (h *hnsw) resetTombstoneMetric() {
	h.tombstoneLock.Lock()
	defer h.tombstoneLock.Unlock()
	if len(h.tombstones) > 0 {
		h.metrics.SetTombstone(len(h.tombstones))
	}
}

// prefill outcomes that are not reported as a completed prefill
var (
	errPrefillIncomplete = errors.New("prefill did not complete")
	errNothingToPrefill  = errors.New("nothing to prefill")
)

func (h *hnsw) prefilledVectors() int64 {
	if h.compressed.Load() {
		return h.compressor.CountVectors()
	}
	return h.cache.CountVectors()
}

// PostStartup triggers routines that should happen after startup. The startup
// process is triggered during the creation which in turn happens as part of
// the shard creation. Some post-startup routines, such as prefilling the
// vector cache, however, depend on the shard being ready as they will call
// getVectorForID.
func (h *hnsw) PostStartup(ctx context.Context) {
	h.commitLog.InitMaintenance()
	h.prefillCache(ctx)
}

func (h *hnsw) prefillCache(ctx context.Context) {
	// If the cache is already marked as prefilled (e.g. fresh index with no
	// commit-log state), there is nothing to do. Skipping avoids launching a
	// goroutine that could race with checkAndCompress on h.cache/h.compressor.
	if h.cachePrefilled.Load() {
		return
	}

	limit := 0
	if h.compressed.Load() {
		limit = int(h.compressor.GetCacheMaxSize())
	} else {
		limit = int(h.cache.CopyMaxSize())
	}

	ctx, cancelPrefill := context.WithCancel(ctx)
	stopOnIndexShutdown := context.AfterFunc(h.shutdownCtx, cancelPrefill)

	prefillCacheFunc := func() {
		defer stopOnIndexShutdown()
		defer cancelPrefill()

		prefillDone := monitoring.GetStartupMetrics().PrefillStarted()
		// failure default: a recovered panic must not record a duration
		prefillErr := errPrefillIncomplete
		defer func() { prefillDone(prefillErr) }()

		h.logger.WithFields(logrus.Fields{
			"action":   "prefill_cache",
			"duration": 60 * time.Minute,
		}).Debug("context.WithTimeout")

		var err error
		if h.compressed.Load() {
			if !h.multivector.Load() || h.muvera.Load() {
				h.compressor.PrefillCache(ctx)
			} else {
				h.compressor.PrefillMultiCache(ctx, h.docIDVectors)
			}
		} else if h.useParallelPrefill() {
			// Unbounded uncompressed cache: scan the objects bucket with a parallel
			// cursor instead of looking up every vector by id (disk-seek bound).
			err = h.prefillCacheParallel(ctx)
		} else {
			err = newVectorCachePrefiller(h.cache, h, h.logger).Prefill(ctx, limit)
		}

		if err != nil {
			h.logger.Errorf("prefill vector cache: %v", err)
		}
		// the compressed prefill paths return nothing when cut short
		if err == nil {
			err = ctx.Err()
		}
		// the prefillers do not report failed reads; a prefill that loaded nothing is not one
		if err == nil && h.prefilledVectors() == 0 {
			err = errNothingToPrefill
		}
		prefillErr = err

		h.cachePrefilled.Store(true)
	}

	if h.waitForCachePrefill {
		h.logger.WithFields(logrus.Fields{
			"action":                 "hnsw_prefill_cache_sync",
			"wait_for_cache_prefill": true,
		}).Info("waiting for vector cache prefill to complete")
		prefillCacheFunc()
	} else {
		h.logger.WithFields(logrus.Fields{
			"action":                 "hnsw_prefill_cache_async",
			"wait_for_cache_prefill": false,
		}).Info("not waiting for vector cache prefill, running in background")
		h.prefillWg.Add(1)
		enterrors.GoWrapper(func() {
			defer h.prefillWg.Done()
			prefillCacheFunc()
		}, h.logger)
	}
}
