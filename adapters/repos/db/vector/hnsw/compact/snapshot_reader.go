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

package compact

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
	"sync"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/common"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/compressionhelpers"
	"github.com/weaviate/weaviate/adapters/repos/db/vector/multivector"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/vectorindex/compression"
	ent "github.com/weaviate/weaviate/entities/vectorindex/hnsw"
	"github.com/weaviate/weaviate/entities/vectorindex/hnsw/packedconn"
	"github.com/weaviate/weaviate/usecases/byteops"
)

const (
	// snapshotConcurrency is the maximum number of goroutines used for concurrent block reading.
	snapshotConcurrency = 8
)

// snapshotBlockRange is the node ID range covered by one body block: start is
// included, end is excluded.
type snapshotBlockRange struct {
	start uint64
	end   uint64
}

// ReadSeekReaderAt combines io.Reader, io.Seeker, and io.ReaderAt interfaces.
// This is needed for concurrent block reading using io.SectionReader.
type ReadSeekReaderAt interface {
	io.Reader
	io.Seeker
	io.ReaderAt
}

// SnapshotReader reads V3 format snapshots into DeserializationResult.
// This reader follows the same logic as the hnsw package's snapshot reader
// to ensure format compatibility.
//
// Notes:
//   - Uses concurrent block reading with up to 8 goroutines for performance
//   - Supports PQ, SQ, RQ, BRQ compression
//   - Supports Muvera encoder
type SnapshotReader struct {
	blockSize int64
	logger    logrus.FieldLogger

	// minNodes pre-sizes Graph.Nodes to cover trailing-WAL IDs so in-place
	// replay never reallocates the whole O(maxNodeID) slice (issue #264).
	minNodes uint64
}

// NewSnapshotReader creates a new snapshot reader with the default 4MB block size.
func NewSnapshotReader(logger logrus.FieldLogger) *SnapshotReader {
	return &SnapshotReader{
		blockSize: defaultBlockSize,
		logger:    logger,
	}
}

// NewSnapshotReaderWithBlockSize creates a new snapshot reader with a custom block size.
func NewSnapshotReaderWithBlockSize(logger logrus.FieldLogger, blockSize int64) *SnapshotReader {
	return &SnapshotReader{
		blockSize: blockSize,
		logger:    logger,
	}
}

// WithMinNodes sets a floor on the allocated Graph.Nodes length. See minNodes.
func (r *SnapshotReader) WithMinNodes(n uint64) *SnapshotReader {
	r.minNodes = n
	return r
}

// ReadFromFile reads a snapshot file into a DeserializationResult.
func (r *SnapshotReader) ReadFromFile(filename string) (*ent.DeserializationResult, error) {
	return r.ReadFromFileWithFS(filename, common.NewOSFS())
}

// ReadFromFileWithFS reads a snapshot file into a DeserializationResult using a custom filesystem.
func (r *SnapshotReader) ReadFromFileWithFS(filename string, fs common.FS) (*ent.DeserializationResult, error) {
	f, err := fs.Open(filename)
	if err != nil {
		return nil, errors.Wrapf(err, "open snapshot file %q", filename)
	}
	defer f.Close()

	// common.File includes io.ReaderAt and io.Seeker, so it satisfies ReadSeekReaderAt
	rsa, ok := f.(ReadSeekReaderAt)
	if !ok {
		return nil, errors.New("file does not implement ReadSeekReaderAt")
	}

	return r.Read(rsa)
}

// Read reads a snapshot from a reader into a DeserializationResult.
// Uses concurrent block reading with multiple goroutines for optimal performance.
// The reader must implement io.Reader, io.Seeker, and io.ReaderAt for concurrent access.
func (r *SnapshotReader) Read(reader ReadSeekReaderAt) (*ent.DeserializationResult, error) {
	// Initialize with 0 capacity since we'll set Nodes after reading the node count from metadata
	res := ent.NewDeserializationResult(0)

	fileSize, err := reader.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, errors.Wrap(err, "determine snapshot size")
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return nil, errors.Wrap(err, "rewind snapshot")
	}

	// Read and verify metadata
	nodeCount, err := r.readMetadata(reader, fileSize, res)
	if err != nil {
		return nil, errors.Wrap(err, "read metadata")
	}

	// Read body with concurrent block reading
	if err := r.readBodyConcurrent(reader, res, nodeCount); err != nil {
		return nil, errors.Wrap(err, "read body")
	}

	return res, nil
}

// readMetadata reads the snapshot metadata header and returns the snapshot's
// own node count before any replay pre-sizing is applied.
func (r *SnapshotReader) readMetadata(reader io.Reader, fileSize int64, res *ent.DeserializationResult) (uint32, error) {
	// Read version
	var version uint8
	if err := binary.Read(reader, binary.LittleEndian, &version); err != nil {
		return 0, errors.Wrap(err, "read version")
	}

	switch version {
	case snapshotVersionV1, snapshotVersionV2:
		// The migrator discards these before loading; only V3 is ever written here.
		return 0, fmt.Errorf("legacy snapshot version %d is not supported", version)
	case snapshotVersionV3:
		// V3 is supported, continue with reading
	default:
		return 0, fmt.Errorf("unsupported snapshot version %d", version)
	}

	// Read checksum
	var checksum uint32
	if err := binary.Read(reader, binary.LittleEndian, &checksum); err != nil {
		return 0, errors.Wrap(err, "read checksum")
	}

	// Read metadata size
	var metadataSize uint32
	if err := binary.Read(reader, binary.LittleEndian, &metadataSize); err != nil {
		return 0, errors.Wrap(err, "read metadata size")
	}

	// The checksum covering the size is only verified after the metadata is
	// read, so bound a corrupt size by the file before allocating for it.
	const headerSize = 1 + 4 + 4 // version, checksum, metadata size
	if int64(metadataSize) > fileSize-headerSize {
		return 0, fmt.Errorf("metadata size %d exceeds snapshot size %d", metadataSize, fileSize)
	}

	// Read metadata
	metadata := make([]byte, metadataSize)
	if _, err := io.ReadFull(reader, metadata); err != nil {
		return 0, errors.Wrap(err, "read metadata")
	}

	// Verify checksum
	hasher := crc32.NewIEEE()
	var versionBuf [1]byte
	versionBuf[0] = version
	_, _ = hasher.Write(versionBuf[:])
	var metaSizeBuf [4]byte
	binary.LittleEndian.PutUint32(metaSizeBuf[:], metadataSize)
	_, _ = hasher.Write(metaSizeBuf[:])
	_, _ = hasher.Write(metadata)
	if hasher.Sum32() != checksum {
		return 0, fmt.Errorf("metadata checksum mismatch")
	}

	// Parse metadata
	metaReader := bytes.NewReader(metadata)

	// Entrypoint
	var entrypoint uint64
	if err := binary.Read(metaReader, binary.LittleEndian, &entrypoint); err != nil {
		return 0, errors.Wrap(err, "read entrypoint")
	}
	res.Graph.Entrypoint = entrypoint

	// Level
	var level uint16
	if err := binary.Read(metaReader, binary.LittleEndian, &level); err != nil {
		return 0, errors.Wrap(err, "read level")
	}
	res.Graph.Level = level

	// isCompressed
	var isCompressed uint8
	if err := binary.Read(metaReader, binary.LittleEndian, &isCompressed); err != nil {
		return 0, errors.Wrap(err, "read isCompressed")
	}
	res.SetCompressed(isCompressed != 0)

	if res.Compressed() {
		if err := r.readCompressionData(metaReader, res); err != nil {
			return 0, errors.Wrap(err, "read compression data")
		}
	}

	// isEncoded (Muvera)
	var isEncoded uint8
	if err := binary.Read(metaReader, binary.LittleEndian, &isEncoded); err != nil {
		return 0, errors.Wrap(err, "read isEncoded")
	}
	res.SetMuveraEnabled(isEncoded != 0)

	if res.MuveraEnabled() {
		if err := r.readMuveraData(metaReader, res); err != nil {
			return 0, errors.Wrap(err, "read muvera data")
		}
	}

	// Node count
	var nodeCount uint32
	if err := binary.Read(metaReader, binary.LittleEndian, &nodeCount); err != nil {
		return 0, errors.Wrap(err, "read node count")
	}

	size := uint64(nodeCount)
	if r.minNodes > size {
		size = r.minNodes
	}
	res.Graph.Nodes = make([]*ent.Vertex, size)

	res.Graph.EntrypointChanged = true

	return nodeCount, nil
}

// readCompressionData reads compression data from the metadata.
func (r *SnapshotReader) readCompressionData(reader io.Reader, res *ent.DeserializationResult) error {
	// Read compression type
	var compressionType uint8
	if err := binary.Read(reader, binary.LittleEndian, &compressionType); err != nil {
		return errors.Wrap(err, "read compression type")
	}

	switch compressionType {
	case SnapshotCompressionTypePQ:
		return r.readPQData(reader, res)
	case SnapshotCompressionTypeSQ:
		return r.readSQData(reader, res)
	case SnapshotCompressionTypeRQ:
		return r.readRQData(reader, res)
	case SnapshotCompressionTypeBRQ:
		return r.readBRQData(reader, res)
	case SnapshotCompressionTypeRQCentered:
		return r.readRQCenteredData(reader, res)
	default:
		return fmt.Errorf("unsupported compression type %d", compressionType)
	}
}

// readRQCenteredData reads the centered layout flags, then an RQ payload
// followed by the centering mean.
func (r *SnapshotReader) readRQCenteredData(reader io.Reader, res *ent.DeserializationResult) error {
	var flags uint8
	if err := binary.Read(reader, binary.LittleEndian, &flags); err != nil {
		return errors.Wrap(err, "read centered RQ flags")
	}
	if err := r.readRQData(reader, res); err != nil {
		return err
	}
	if err := applyRQCenteredFlags(res.CompressionRQData(), flags); err != nil {
		return err
	}
	var meanLen uint32
	if err := binary.Read(reader, binary.LittleEndian, &meanLen); err != nil {
		return errors.Wrap(err, "read RQ mean length")
	}
	// The mean always has exactly InputDim entries; validating before the
	// allocation stops a damaged snapshot from requesting an arbitrarily
	// large slice.
	if inputDim := res.CompressionRQData().InputDim; meanLen != inputDim {
		return errors.Errorf("centered RQ mean length %d does not match input dimension %d", meanLen, inputDim)
	}
	mean := make([]float32, meanLen)
	for i := range mean {
		var bits uint32
		if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
			return errors.Wrap(err, "read RQ mean")
		}
		mean[i] = math.Float32frombits(bits)
	}
	res.CompressionRQData().Mean = mean
	return nil
}

// readPQData reads Product Quantization data from the reader.
func (r *SnapshotReader) readPQData(reader io.Reader, res *ent.DeserializationResult) error {
	var dims, ks, m uint16
	var encoderType, dist uint8
	var useBitsEncoding uint8

	if err := binary.Read(reader, binary.LittleEndian, &dims); err != nil {
		return errors.Wrap(err, "read PQ dimensions")
	}
	if err := binary.Read(reader, binary.LittleEndian, &ks); err != nil {
		return errors.Wrap(err, "read PQ Ks")
	}
	if err := binary.Read(reader, binary.LittleEndian, &m); err != nil {
		return errors.Wrap(err, "read PQ M")
	}
	if err := binary.Read(reader, binary.LittleEndian, &encoderType); err != nil {
		return errors.Wrap(err, "read PQ encoder type")
	}
	if err := binary.Read(reader, binary.LittleEndian, &dist); err != nil {
		return errors.Wrap(err, "read PQ distribution")
	}
	if err := binary.Read(reader, binary.LittleEndian, &useBitsEncoding); err != nil {
		return errors.Wrap(err, "read PQ useBitsEncoding")
	}

	pqData := &compression.PQData{
		Dimensions:          dims,
		EncoderType:         compression.Encoder(encoderType),
		Ks:                  ks,
		M:                   m,
		EncoderDistribution: dist,
		UseBitsEncoding:     useBitsEncoding != 0,
	}

	// Read encoders
	var encoderReader func(io.Reader, *compression.PQData, uint16) (compression.PQSegmentEncoder, error)
	switch pqData.EncoderType {
	case compression.UseTileEncoder:
		encoderReader = readSnapshotTileEncoder
	case compression.UseKMeansEncoder:
		encoderReader = readSnapshotKMeansEncoder
	default:
		return fmt.Errorf("unsupported PQ encoder type %d", encoderType)
	}

	for i := uint16(0); i < m; i++ {
		encoder, err := encoderReader(reader, pqData, i)
		if err != nil {
			return errors.Wrapf(err, "read PQ encoder %d", i)
		}
		pqData.Encoders = append(pqData.Encoders, encoder)
	}

	res.SetCompressionPQData(pqData)
	return nil
}

// readSnapshotTileEncoder reads a tile encoder from the snapshot.
func readSnapshotTileEncoder(reader io.Reader, data *compression.PQData, i uint16) (compression.PQSegmentEncoder, error) {
	bins, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}
	mean, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}
	stdDev, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}
	size, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}
	s1, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}
	s2, err := readSnapshotFloat64(reader)
	if err != nil {
		return nil, err
	}

	var segment uint16
	if err := binary.Read(reader, binary.LittleEndian, &segment); err != nil {
		return nil, errors.Wrap(err, "read segment")
	}

	var encDistribution uint8
	if err := binary.Read(reader, binary.LittleEndian, &encDistribution); err != nil {
		return nil, errors.Wrap(err, "read encDistribution")
	}

	return compressionhelpers.RestoreTileEncoder(bins, mean, stdDev, size, s1, s2, segment, encDistribution), nil
}

// readSnapshotKMeansEncoder reads a KMeans encoder from the snapshot.
func readSnapshotKMeansEncoder(reader io.Reader, data *compression.PQData, i uint16) (compression.PQSegmentEncoder, error) {
	ds := int(data.Dimensions / data.M)
	centers := make([][]float32, 0, data.Ks)

	for k := uint16(0); k < data.Ks; k++ {
		center := make([]float32, 0, ds)
		for j := 0; j < ds; j++ {
			var bits uint32
			if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
				return nil, errors.Wrap(err, "read center value")
			}
			center = append(center, math.Float32frombits(bits))
		}
		centers = append(centers, center)
	}

	return compressionhelpers.NewKMeansEncoderWithCenters(int(data.Ks), ds, int(i), centers), nil
}

// readSnapshotFloat64 reads a float64 from the reader.
func readSnapshotFloat64(reader io.Reader) (float64, error) {
	var bits uint64
	if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
		return 0, errors.Wrap(err, "read float64")
	}
	return math.Float64frombits(bits), nil
}

// readSQData reads Scalar Quantization data from the reader.
func (r *SnapshotReader) readSQData(reader io.Reader, res *ent.DeserializationResult) error {
	var dims uint16
	var aBits, bBits uint32

	if err := binary.Read(reader, binary.LittleEndian, &dims); err != nil {
		return errors.Wrap(err, "read SQ dimensions")
	}
	if err := binary.Read(reader, binary.LittleEndian, &aBits); err != nil {
		return errors.Wrap(err, "read SQ A")
	}
	if err := binary.Read(reader, binary.LittleEndian, &bBits); err != nil {
		return errors.Wrap(err, "read SQ B")
	}

	res.SetCompressionSQData(&compression.SQData{
		Dimensions: dims,
		A:          math.Float32frombits(aBits),
		B:          math.Float32frombits(bBits),
	})
	return nil
}

// readRQData reads Rotational Quantization data from the reader.
func (r *SnapshotReader) readRQData(reader io.Reader, res *ent.DeserializationResult) error {
	var inputDim, bits, outputDim, rounds uint32

	if err := binary.Read(reader, binary.LittleEndian, &inputDim); err != nil {
		return errors.Wrap(err, "read RQ inputDim")
	}
	if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
		return errors.Wrap(err, "read RQ bits")
	}
	if err := binary.Read(reader, binary.LittleEndian, &outputDim); err != nil {
		return errors.Wrap(err, "read RQ outputDim")
	}
	if err := binary.Read(reader, binary.LittleEndian, &rounds); err != nil {
		return errors.Wrap(err, "read RQ rounds")
	}

	// Read swaps
	swaps := make([][]compression.Swap, rounds)
	for i := uint32(0); i < rounds; i++ {
		swaps[i] = make([]compression.Swap, outputDim/2)
		for j := uint32(0); j < outputDim/2; j++ {
			if err := binary.Read(reader, binary.LittleEndian, &swaps[i][j].I); err != nil {
				return errors.Wrap(err, "read RQ swap I")
			}
			if err := binary.Read(reader, binary.LittleEndian, &swaps[i][j].J); err != nil {
				return errors.Wrap(err, "read RQ swap J")
			}
		}
	}

	// Read signs
	signs := make([][]float32, rounds)
	for i := uint32(0); i < rounds; i++ {
		signs[i] = make([]float32, outputDim)
		for j := uint32(0); j < outputDim; j++ {
			var bits uint32
			if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
				return errors.Wrap(err, "read RQ sign")
			}
			signs[i][j] = math.Float32frombits(bits)
		}
	}

	res.SetCompressionRQData(&compression.RQData{
		InputDim: inputDim,
		Bits:     bits,
		Rotation: compression.FastRotation{
			OutputDim: outputDim,
			Rounds:    rounds,
			Swaps:     swaps,
			Signs:     signs,
		},
	})
	return nil
}

// readBRQData reads Binary Rotational Quantization data from the reader.
func (r *SnapshotReader) readBRQData(reader io.Reader, res *ent.DeserializationResult) error {
	var inputDim, outputDim, rounds uint32

	if err := binary.Read(reader, binary.LittleEndian, &inputDim); err != nil {
		return errors.Wrap(err, "read BRQ inputDim")
	}
	if err := binary.Read(reader, binary.LittleEndian, &outputDim); err != nil {
		return errors.Wrap(err, "read BRQ outputDim")
	}
	if err := binary.Read(reader, binary.LittleEndian, &rounds); err != nil {
		return errors.Wrap(err, "read BRQ rounds")
	}

	// Read swaps
	swaps := make([][]compression.Swap, rounds)
	for i := uint32(0); i < rounds; i++ {
		swaps[i] = make([]compression.Swap, outputDim/2)
		for j := uint32(0); j < outputDim/2; j++ {
			if err := binary.Read(reader, binary.LittleEndian, &swaps[i][j].I); err != nil {
				return errors.Wrap(err, "read BRQ swap I")
			}
			if err := binary.Read(reader, binary.LittleEndian, &swaps[i][j].J); err != nil {
				return errors.Wrap(err, "read BRQ swap J")
			}
		}
	}

	// Read signs
	signs := make([][]float32, rounds)
	for i := uint32(0); i < rounds; i++ {
		signs[i] = make([]float32, outputDim)
		for j := uint32(0); j < outputDim; j++ {
			var bits uint32
			if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
				return errors.Wrap(err, "read BRQ sign")
			}
			signs[i][j] = math.Float32frombits(bits)
		}
	}

	// Read rounding
	rounding := make([]float32, outputDim)
	for i := uint32(0); i < outputDim; i++ {
		var bits uint32
		if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
			return errors.Wrap(err, "read BRQ rounding")
		}
		rounding[i] = math.Float32frombits(bits)
	}

	res.SetCompressionBRQData(&compression.BRQData{
		InputDim: inputDim,
		Rotation: compression.FastRotation{
			OutputDim: outputDim,
			Rounds:    rounds,
			Swaps:     swaps,
			Signs:     signs,
		},
		Rounding: rounding,
	})
	return nil
}

// readMuveraData reads Muvera encoder data from the reader.
func (r *SnapshotReader) readMuveraData(reader io.Reader, res *ent.DeserializationResult) error {
	// Read encoder type
	var encoderType uint8
	if err := binary.Read(reader, binary.LittleEndian, &encoderType); err != nil {
		return errors.Wrap(err, "read encoder type")
	}

	if encoderType != SnapshotEncoderTypeMuvera {
		return fmt.Errorf("unsupported encoder type %d", encoderType)
	}

	var dims, kSim, numClusters, dProjections, repetitions uint32

	if err := binary.Read(reader, binary.LittleEndian, &dims); err != nil {
		return errors.Wrap(err, "read Muvera dimensions")
	}
	if err := binary.Read(reader, binary.LittleEndian, &kSim); err != nil {
		return errors.Wrap(err, "read Muvera kSim")
	}
	if err := binary.Read(reader, binary.LittleEndian, &numClusters); err != nil {
		return errors.Wrap(err, "read Muvera numClusters")
	}
	if err := binary.Read(reader, binary.LittleEndian, &dProjections); err != nil {
		return errors.Wrap(err, "read Muvera dProjections")
	}
	if err := binary.Read(reader, binary.LittleEndian, &repetitions); err != nil {
		return errors.Wrap(err, "read Muvera repetitions")
	}

	// Read gaussians
	gaussians := make([][][]float32, repetitions)
	for i := uint32(0); i < repetitions; i++ {
		gaussians[i] = make([][]float32, kSim)
		for j := uint32(0); j < kSim; j++ {
			gaussians[i][j] = make([]float32, dims)
			for k := uint32(0); k < dims; k++ {
				var bits uint32
				if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
					return errors.Wrap(err, "read Muvera gaussian")
				}
				gaussians[i][j][k] = math.Float32frombits(bits)
			}
		}
	}

	// Read S matrices
	s := make([][][]float32, repetitions)
	for i := uint32(0); i < repetitions; i++ {
		s[i] = make([][]float32, dProjections)
		for j := uint32(0); j < dProjections; j++ {
			s[i][j] = make([]float32, dims)
			for k := uint32(0); k < dims; k++ {
				var bits uint32
				if err := binary.Read(reader, binary.LittleEndian, &bits); err != nil {
					return errors.Wrap(err, "read Muvera S")
				}
				s[i][j][k] = math.Float32frombits(bits)
			}
		}
	}

	res.SetEncoderMuvera(&multivector.MuveraData{
		Dimensions:   dims,
		NumClusters:  numClusters,
		KSim:         kSim,
		DProjections: dProjections,
		Repetitions:  repetitions,
		Gaussians:    gaussians,
		S:            s,
	})
	return nil
}

// readBodyConcurrent reads the snapshot body blocks concurrently using multiple goroutines.
// This significantly improves startup performance for large indexes.
func (r *SnapshotReader) readBodyConcurrent(reader ReadSeekReaderAt, res *ent.DeserializationResult, nodeCount uint32) error {
	if nodeCount == 0 {
		return nil
	}

	// Get current position and file size to determine body size
	currentPos, err := reader.Seek(0, io.SeekCurrent)
	if err != nil {
		return errors.Wrap(err, "get current position")
	}

	endPos, err := reader.Seek(0, io.SeekEnd)
	if err != nil {
		return errors.Wrap(err, "seek to end")
	}

	bodySize := int(endPos - currentPos)
	if bodySize == 0 {
		return fmt.Errorf("snapshot body missing for %d nodes", nodeCount)
	}

	// Seek back to where we were (body start)
	if _, err := reader.Seek(currentPos, io.SeekStart); err != nil {
		return errors.Wrap(err, "seek back")
	}

	// Setup concurrent block reading
	var mu sync.Mutex
	var repairs connRepairs
	blockCount := (bodySize + int(r.blockSize) - 1) / int(r.blockSize)
	// Each worker allocates a blockSize buffer, so a snapshot with few blocks
	// gets no more workers than it has blocks.
	workers := min(snapshotConcurrency, blockCount)
	ranges := make([]snapshotBlockRange, 0, blockCount)
	eg, ctx := enterrors.NewErrorGroupWithContextWrapper(r.logger, context.Background())
	eg.SetLimit(workers)

	// Channel for distributing block offsets to workers
	ch := make(chan int, workers)

	// Start worker goroutines
	for i := 0; i < workers; i++ {
		eg.Go(func() error {
			buf := make([]byte, r.blockSize)

			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case offset, ok := <-ch:
					if !ok {
						return nil // channel closed, done
					}

					// Read block using SectionReader for concurrent access
					sr := io.NewSectionReader(reader, currentPos+int64(offset), r.blockSize)
					n, err := io.ReadFull(sr, buf)
					if err != nil {
						if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
							return errors.Wrapf(err, "read block at offset %d", offset)
						}
						if n == 0 {
							return nil
						}
					}

					// Parse block and update result with mutex protection
					blockRange, err := r.readBlockConcurrent(buf[:n], res, &mu, &repairs)
					if err != nil {
						return errors.Wrapf(err, "parse block at offset %d", offset)
					}
					mu.Lock()
					ranges = append(ranges, blockRange)
					mu.Unlock()
				}
			}
		})
	}

	// Send block offsets to workers
LOOP:
	for i := 0; i < bodySize; i += int(r.blockSize) {
		select {
		case <-ctx.Done():
			break LOOP
		case ch <- i:
		}
	}
	close(ch)

	// Wait for all workers to complete
	if err := eg.Wait(); err != nil {
		return err
	}

	if repairs.count > 0 {
		r.logger.WithField("action", "hnsw_snapshot_repair_connections").
			Errorf("repaired the connections of %d node(s) the snapshot writer stored wrong; first, node %d: %v",
				repairs.count, repairs.firstID, repairs.first)
	}

	return validateSnapshotBlockRanges(ranges, int(nodeCount), r.logger)
}

// connRepairs counts the nodes whose connections were repaired while reading a
// snapshot body, keeping the lowest node so a load logs one line.
type connRepairs struct {
	count   int
	firstID uint64
	first   error
}

func (c *connRepairs) add(id uint64, err error) {
	if c.count == 0 || id < c.firstID {
		c.firstID, c.first = id, err
	}
	c.count++
}

// readBlockConcurrent parses a single block and populates nodes in the result.
// Uses mutex protection for concurrent access to the result.
func (r *SnapshotReader) readBlockConcurrent(buf []byte, res *ent.DeserializationResult, mu *sync.Mutex, repairs *connRepairs) (snapshotBlockRange, error) {
	if len(buf) < 8 {
		return snapshotBlockRange{}, fmt.Errorf("block too small: %d bytes", len(buf))
	}

	// Verify checksum
	blockChecksum := binary.LittleEndian.Uint32(buf[:4])
	hasher := crc32.NewIEEE()
	_, _ = hasher.Write(buf[4:])
	if hasher.Sum32() != blockChecksum {
		return snapshotBlockRange{}, fmt.Errorf("block checksum mismatch")
	}

	// Read block length from end
	blockLen := binary.LittleEndian.Uint32(buf[len(buf)-4:])
	if blockLen < 8 {
		return snapshotBlockRange{}, fmt.Errorf("block length too small: %d bytes", blockLen)
	}
	if blockLen > uint32(len(buf)-8) {
		return snapshotBlockRange{}, fmt.Errorf("block length %d exceeds buffer payload %d", blockLen, len(buf)-8)
	}
	block := buf[4 : 4+blockLen]

	// Use byteops.ReadWriter instead of bytes.Reader + binary.Read
	rw := byteops.NewReadWriter(block)

	// Read start node ID
	startNodeID := rw.ReadUint64()
	currNodeID := startNodeID

	// Read nodes
	for rw.Position < uint64(len(block)) {
		existence := rw.ReadUint8()

		if existence == 0 {
			// nil node
			currNodeID++
			continue
		}

		// Read level
		level := rw.ReadUint32()

		// Read connections size
		connSize := rw.ReadUint32()

		// Read connections data (use subslice to avoid copying)
		connData := rw.ReadBytesFromBuffer(uint64(connSize))

		// the checksum passed, so a layer that cannot be read is a writer bug
		// confined to this node: keep what it stores rather than fail the load
		connData, err := packedconn.RepairData(connData)
		if err != nil {
			mu.Lock()
			repairs.add(currNodeID, err)
			mu.Unlock()
		}

		// Create node
		if currNodeID < uint64(len(res.Graph.Nodes)) {
			// Copy connData since ReadBytesFromBuffer returns a slice of the underlying buffer
			connDataCopy := make([]byte, len(connData))
			copy(connDataCopy, connData)

			node := &ent.Vertex{
				ID:          currNodeID,
				Level:       int(level),
				Connections: packedconn.NewWithData(connDataCopy),
			}

			// Update result with mutex protection
			mu.Lock()
			res.Graph.Nodes[currNodeID] = node
			if existence == 1 {
				res.Graph.Tombstones[currNodeID] = struct{}{}
			}
			mu.Unlock()
		}

		currNodeID++
	}

	return snapshotBlockRange{start: startNodeID, end: currNodeID}, nil
}

// validateSnapshotBlockRanges checks the body's block coverage against the
// metadata node count: it returns an error for genuine corruption and logs a
// warning for tolerated interior gaps.
//
// An interior gap (a block whose start is greater than the previous block's
// end) is the signature of the legacy classic-writer block-boundary bug
// (weaviate/0-weaviate-issues#268): it dropped one node at each block boundary.
// Such gaps are tolerated — the missing slots load as nil and a warning is
// logged — because the fixed-offset reader cannot produce an interior gap from
// truncation: a truncated tail ends the body short (caught below) and a
// mid-block cut fails the per-block checksum. So an interior gap is
// unambiguously the old writer, not corruption.
//
// An empty block (start == end) covers no slots and is skipped. Older writers
// emitted one ahead of a first node that exactly filled a block, with the same
// start as the block holding that node. Blocks are gathered in whatever order
// the workers finish, so the empty block could otherwise sort after its twin
// and fail as an overlap.
//
// Overlap, a trailing shortfall (truncation), and a node count beyond the
// metadata still fail closed.
func validateSnapshotBlockRanges(ranges []snapshotBlockRange, nodeCount int, logger logrus.FieldLogger) error {
	if nodeCount == 0 {
		return nil
	}
	if len(ranges) == 0 {
		return fmt.Errorf("snapshot body missing for %d nodes", nodeCount)
	}

	sort.Slice(ranges, func(i, j int) bool {
		return ranges[i].start < ranges[j].start
	})

	var missing int
	expected := uint64(0)
	for _, blockRange := range ranges {
		if blockRange.end < blockRange.start {
			return fmt.Errorf("snapshot block range [%d,%d) is invalid", blockRange.start, blockRange.end)
		}
		if blockRange.start == blockRange.end {
			continue
		}
		if blockRange.start < expected {
			return fmt.Errorf("snapshot body has overlapping ranges: expected node %d, got range [%d,%d)",
				expected, blockRange.start, blockRange.end)
		}
		if blockRange.start > expected {
			// Interior gap: nodes [expected, start) were dropped by an old
			// writer. Tolerate them — those slots load as nil.
			missing += int(blockRange.start - expected)
		}
		expected = blockRange.end
		if expected > uint64(nodeCount) {
			return fmt.Errorf("snapshot body covers node %d beyond metadata node count %d", expected, nodeCount)
		}
	}

	if expected != uint64(nodeCount) {
		return fmt.Errorf("snapshot body ended at node %d, expected %d", expected, nodeCount)
	}

	if missing > 0 && logger != nil {
		logger.WithFields(logrus.Fields{
			"action":     "hnsw_snapshot_load",
			"missing":    missing,
			"node_count": nodeCount,
		}).Warnf("snapshot is missing %d node(s) dropped by an older writer at block boundaries "+
			"(weaviate/0-weaviate-issues#268); loading without them — they will be absent from the index", missing)
	}

	return nil
}
