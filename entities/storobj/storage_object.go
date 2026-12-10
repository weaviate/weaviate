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
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"

	"github.com/buger/jsonparser"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/concurrency"
	errwrap "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/usecases/byteops"
)

var bufPool *bufferPool

type Vectors map[string][]float32

func init() {
	// a 10kB buffer should be large enough for typical cases, it can fit a
	// 1536d uncompressed vector and about 3kB of object payload. If the
	// initial size is not large enoug, the caller can always allocate a larger
	// buffer and return that to the pool instead.
	bufPool = newBufferPool(10 * 1024)
}

type Object struct {
	MarshallerVersion uint8
	Object            models.Object `json:"object"`
	Vector            []float32     `json:"vector"`
	VectorLen         int           `json:"-"`
	BelongsToNode     string        `json:"-"`
	BelongsToShard    string        `json:"-"`
	IsConsistent      bool          `json:"-"`
	DocID             uint64
	Vectors           map[string][]float32   `json:"vectors"`
	MultiVectors      map[string][][]float32 `json:"multivectors"`

	// PrecomputedDiskBinary, when set, is persisted verbatim (after a docID patch)
	// instead of re-marshalling. Set on the raw-propagation write path.
	PrecomputedDiskBinary []byte `json:"-"`
}

func New(docID uint64) *Object {
	return &Object{
		MarshallerVersion: 1,
		DocID:             docID,
	}
}

// TODO: temporary solution
func FromObject(object *models.Object, vector []float32, vectors map[string][]float32, multivectors map[string][][]float32) *Object {
	// clear out nil entries of properties to make sure leaving a property out and setting it nil is identical
	properties, ok := object.Properties.(map[string]interface{})
	if ok {
		for key, prop := range properties {
			if prop == nil {
				delete(properties, key)
			}
		}
		object.Properties = properties
	}

	var vecs map[string][]float32
	if vectors != nil {
		vecs = make(map[string][]float32)
		for targetVector, vector := range vectors {
			vecs[targetVector] = vector
		}
	}

	var multiVectors map[string][][]float32
	if multivectors != nil {

		multiVectors = make(map[string][][]float32)
		for targetVector, vectors := range multivectors {
			multiVectors[targetVector] = vectors
		}
	}

	return &Object{
		Object:            *object,
		Vector:            vector,
		MarshallerVersion: 1,
		VectorLen:         len(vector),
		Vectors:           vecs,
		MultiVectors:      multiVectors,
	}
}

// FromBinaryNetwork decodes a payload and reads Object.Class from the data
// bytes. Network methods are used for node to node communication.
// Use FromBinaryDisk when reading from disk, as the on-disk class-name may
// be empty.
func FromBinaryNetwork(data []byte) (*Object, error) {
	ko := &Object{}
	if err := ko.UnmarshalBinaryNetwork(data); err != nil {
		return nil, err
	}

	return ko, nil
}

// FromBinaryDisk decodes a payload and stamps the caller-supplied class name
// on the decoded object, ignoring whatever is in the on-disk class-name field.
// className must be non-empty; the function returns an error otherwise. Use
// FromBinaryNetwork for the on-disk-fallback path used by wire-receive callers
// that have no canonical class to supply.
func FromBinaryDisk(data []byte, className string) (*Object, error) {
	return FromBinaryDiskWithProps(data, className, nil)
}

// FromBinaryDiskWithProps is FromBinaryDisk with a known property set; see
// UnmarshalBinaryDiskWithProps for the contract.
func FromBinaryDiskWithProps(data []byte, className string, properties *PropertyExtraction) (*Object, error) {
	ko := &Object{}
	if err := ko.UnmarshalBinaryDiskWithProps(data, className, properties); err != nil {
		return nil, err
	}

	return ko, nil
}

// FromBinaryUUIDOnlyDisk is a header-only fast path that decodes the ID, doc
// ID, timestamps, and class — vectors, properties, and the rest of the
// payload are skipped. The caller-supplied class name is stamped on the
// decoded object, ignoring the on-disk class-name field. className must be
// non-empty; the function returns an error otherwise. There is no
// FromBinaryUUIDOnlyNetwork variant — this fast path runs only against bucket
// reads where a bucket className is always available.
func FromBinaryUUIDOnlyDisk(data []byte, className string) (*Object, error) {
	if className == "" {
		return nil, errors.New("className is required for FromBinaryUUIDOnlyDisk")
	}
	ko := &Object{}

	rw := byteops.NewReadWriter(data)
	version := rw.ReadUint8()
	if version != 1 {
		return nil, errors.Errorf("unsupported binary marshaller version %d", version)
	}

	ko.MarshallerVersion = version

	ko.DocID = rw.ReadUint64()
	rw.MoveBufferPositionForward(1) // ignore kind-byte
	uuidObj, err := uuid.FromBytes(rw.ReadBytesFromBuffer(16))
	if err != nil {
		return nil, fmt.Errorf("parse uuid: %w", err)
	}
	ko.Object.ID = strfmt.UUID(uuidObj.String())

	ko.Object.CreationTimeUnix = int64(rw.ReadUint64())
	ko.Object.LastUpdateTimeUnix = int64(rw.ReadUint64())

	// Vector bytes are ignored, as are all vector bytes, because this is a header-only fast path
	// On-disk class-name bytes are ignored: className is guaranteed non-empty
	// by the entry guard above, so the caller-supplied value is what we use.
	ko.Object.Class = className

	return ko, nil
}

// FromBinaryOptionalNetwork decodes a payload, optionally including/excluding
// vectors and properties via addProp, and reads Object.Class from the on-disk
// bytes. The on-disk class is not authoritative; use FromBinaryOptionalDisk
// when you have a className in scope.
func FromBinaryOptionalNetwork(data []byte,
	addProp additional.Properties, properties *PropertyExtraction,
) (*Object, error) {
	return fromBinaryOptionalInternal(data, "", addProp, properties)
}

// FromBinaryOptionalDisk lets the caller supply an authoritative
// class name; an empty className falls back to the on-disk bytes.
// properties is only read, so several decodes may share one value, but nothing
// may mutate it while they run.
func FromBinaryOptionalDisk(data []byte, className string,
	addProp additional.Properties, properties *PropertyExtraction,
) (*Object, error) {
	if className == "" {
		return nil, errors.New("className is required for FromBinaryOptionalDisk; use FromBinaryOptionalNetwork if you want to fall back to on-disk value")
	}
	return fromBinaryOptionalInternal(data, className, addProp, properties)
}

// fromBinaryOptionalInternal is the shared implementation behind
// FromBinaryOptionalDisk and FromBinaryOptionalNetwork. A non-empty className
// is stamped on the decoded object (Disk-side semantics); an empty className
// falls back to the on-disk value (Network-side semantics). Callers should
// use the exported wrappers, which encode their respective contracts.
func fromBinaryOptionalInternal(data []byte, className string,
	addProp additional.Properties, properties *PropertyExtraction,
) (*Object, error) {
	if len(data) == 0 {
		return nil, errors.New("cannot decode an empty object")
	}

	ko := &Object{}

	rw := byteops.NewReadWriter(data)
	ko.MarshallerVersion = rw.ReadUint8()
	if ko.MarshallerVersion != 1 {
		return nil, errors.Errorf("unsupported binary marshaller version %d", ko.MarshallerVersion)
	}

	// only the fixed-width header may be read unchecked; every length past it
	// comes from the data itself
	if len(data) < marshallerV1HeaderLen {
		return nil, errors.Errorf("object of %d bytes is too short to hold a header", len(data))
	}

	ko.DocID = rw.ReadUint64()
	rw.MoveBufferPositionForward(1) // ignore kind-byte
	uuidObj, err := uuid.FromBytes(rw.ReadBytesFromBuffer(16))
	if err != nil {
		return nil, fmt.Errorf("parse uuid: %w", err)
	}
	uuidParsed := strfmt.UUID(uuidObj.String())

	createTime := int64(rw.ReadUint64())
	updateTime := int64(rw.ReadUint64())

	vectorLength, err := rw.ReadUint16Checked()
	if err != nil {
		return nil, fmt.Errorf("read vector length: %w", err)
	}
	// The vector length should always be returned (for usage metrics purposes) even if the vector itself is skipped
	ko.VectorLen = int(vectorLength)
	vectorByteLen := uint64(vectorLength) * byteops.Uint32Len
	if addProp.Vector {
		vectorBytes, err := rw.ReadBytesFromBufferChecked(vectorByteLen)
		if err != nil {
			return nil, fmt.Errorf("read vector: %w", err)
		}
		ko.Object.Vector = make([]float32, vectorLength)
		byteops.CopyBytesToSlice(ko.Object.Vector, vectorBytes)
	} else {
		if err := rw.SkipChecked(vectorByteLen); err != nil {
			return nil, fmt.Errorf("skip vector: %w", err)
		}
		ko.Object.Vector = nil
	}
	ko.Vector = ko.Object.Vector

	// className precedence: a non-empty caller-supplied className wins and
	// the on-disk class-name bytes are skipped. An empty caller className
	// falls back to the on-disk value. If both are empty there is no class
	// to attach to the decoded object — return an error rather than produce
	// a silent empty Class.
	classNameLength, err := rw.ReadUint16Checked()
	if err != nil {
		return nil, fmt.Errorf("read class name length: %w", err)
	}
	if className == "" {
		if classNameLength == 0 {
			return nil, errors.New("storobj: cannot decode object with empty className: caller supplied no className and on-disk class-name field is empty")
		}
		classNameBytes, err := rw.ReadBytesFromBufferChecked(uint64(classNameLength))
		if err != nil {
			return nil, fmt.Errorf("read class name: %w", err)
		}
		className = string(classNameBytes)
	} else if err := rw.SkipChecked(uint64(classNameLength)); err != nil {
		return nil, fmt.Errorf("skip class name: %w", err)
	}

	propLength, err := rw.ReadUint32Checked()
	if err != nil {
		return nil, fmt.Errorf("read properties length: %w", err)
	}
	var props []byte
	if addProp.NoProps {
		if err := rw.SkipChecked(uint64(propLength)); err != nil {
			return nil, fmt.Errorf("skip properties: %w", err)
		}
	} else if props, err = rw.ReadBytesFromBufferChecked(uint64(propLength)); err != nil {
		return nil, fmt.Errorf("read properties: %w", err)
	}

	metaLength, err := rw.ReadUint32Checked()
	if err != nil {
		return nil, fmt.Errorf("read meta length: %w", err)
	}
	var meta []byte
	if addProp.Classification || len(addProp.ModuleParams) > 0 {
		if meta, err = rw.ReadBytesFromBufferChecked(uint64(metaLength)); err != nil {
			return nil, fmt.Errorf("read meta: %w", err)
		}
	} else if err := rw.SkipChecked(uint64(metaLength)); err != nil {
		return nil, fmt.Errorf("skip meta: %w", err)
	}

	vectorWeightsLength, err := rw.ReadUint32Checked()
	if err != nil {
		return nil, fmt.Errorf("read vector weights length: %w", err)
	}
	vectorWeights, err := rw.ReadBytesFromBufferChecked(uint64(vectorWeightsLength))
	if err != nil {
		return nil, fmt.Errorf("read vector weights: %w", err)
	}

	if len(addProp.Vectors) > 0 {
		vectors, err := unmarshalTargetVectors(&rw)
		if err != nil {
			return nil, err
		}
		ko.Vectors = vectors

		if vectors != nil {
			// If parseObject is called, ko.Object will be overwritten making this effectively a
			// no-op, but I'm leaving it here for now to avoid breaking anything.
			ko.Object.Vectors = make(models.Vectors)
			for vecName, vec := range vectors {
				ko.Object.Vectors[vecName] = vec
			}
		}
	} else if err := skipVectorSegment(&rw, "target vectors"); err != nil {
		return nil, err
	}

	if rw.Position < uint64(len(rw.Buffer)) && len(addProp.Vectors) > 0 {
		vectorNamesToUnmarshal := map[string]interface{}{}
		for _, name := range addProp.Vectors {
			vectorNamesToUnmarshal[name] = nil
		}
		multiVectors, err := unmarshalMultiVectors(&rw, vectorNamesToUnmarshal)
		if err != nil {
			return nil, err
		}
		ko.MultiVectors = multiVectors

		if multiVectors != nil {
			// If parseObject is called, ko.Object will be overwritten making this effectively a
			// no-op, but I'm leaving it here to match the target vector behavior.
			if ko.Object.Vectors == nil {
				ko.Object.Vectors = make(models.Vectors)
			}
			for vecName, vec := range multiVectors {
				// assume at this level target vectors and multi vectors won't have the same name
				ko.Object.Vectors[vecName] = vec
			}
		}
	}

	// some object members need additional "enrichment". Only do this if necessary, ie if they are actually present
	if len(props) > 0 ||
		len(meta) > 0 ||
		vectorWeightsLength > 0 &&
			!( // if the length is 4 and the encoded value is "null" (in ascii), vectorweights are not actually present
			vectorWeightsLength == 4 &&
				vectorWeights[0] == 110 && // n
				vectorWeights[1] == 117 && // u
				vectorWeights[2] == 108 && // l
				vectorWeights[3] == 108) { // l

		if err := ko.parseObject(
			uuidParsed,
			createTime,
			updateTime,
			className,
			props,
			meta,
			vectorWeights,
			properties,
			propLength,
		); err != nil {
			return nil, errors.Wrap(err, "parse")
		}
	} else {
		ko.Object.ID = uuidParsed
		ko.Object.CreationTimeUnix = createTime
		ko.Object.LastUpdateTimeUnix = updateTime
		ko.Object.Class = className
	}

	return ko, nil
}

// PropertyExtraction names the properties a decode should read from a stored
// object. Decodes only read it, so one value may be shared across concurrent
// decodes; Add mutates it, so never call Add while a decode is in flight.
type PropertyExtraction struct {
	PropertyPaths [][]string
	// allStored makes a decode read every stored property and ignore PropertyPaths.
	allStored bool
}

func NewPropExtraction() *PropertyExtraction {
	return &PropertyExtraction{
		PropertyPaths: [][]string{},
	}
}

func (pe *PropertyExtraction) Add(props ...string) *PropertyExtraction {
	for i := range props {
		pe.PropertyPaths = append(pe.PropertyPaths, []string{props[i]})
	}
	return pe
}

// AllPropertiesExtraction lists every top-level property of the class for the
// jsonparser-based decode path. Returns nil (json.Unmarshal fallback) when the
// class is unknown or has no properties.
func AllPropertiesExtraction(class *models.Class) *PropertyExtraction {
	if class == nil || len(class.Properties) == 0 {
		return nil
	}
	pe := NewPropExtraction()
	for _, prop := range class.Properties {
		pe.Add(prop.Name)
	}
	return pe
}

// StoredPropertiesExtraction makes a decode read every property stored on the
// object, listed in the class or not, as json.Unmarshal does but without reflection.
func StoredPropertiesExtraction() *PropertyExtraction {
	return &PropertyExtraction{allStored: true}
}

// secondaryLookup fetches a value by secondary key into the given buffer,
// returning the value and the (possibly regrown) buffer.
type secondaryLookup = func(ctx context.Context, pos int, seckey, buffer []byte) ([]byte, []byte, error)

// bucket is the objects LSM bucket needed to fetch objects by their doc-id
// secondary key.
type bucket interface {
	GetBySecondary(context.Context, int, []byte) ([]byte, error)
	GetBySecondaryWithBuffer(context.Context, int, []byte, []byte) ([]byte, []byte, error)
	// ClassName returns the canonical class name attached to the bucket. The
	// storobj helpers (ObjectsByDocID*) use it to stamp Object.Class on every
	// decoded payload via FromBinaryOptionalDisk. Implementations must return
	// a non-nil error when the bucket has no class context (e.g. test fakes,
	// non-objects buckets); the helpers propagate that error rather than fall
	// back to the on-disk class name.
	ClassName() (string, error)
	// SecondaryViewLookup returns a doc-id lookup bound to a single consistent
	// view for the whole batch, plus a release func to call when done.
	SecondaryViewLookup() (lookup secondaryLookup, release func())
}

// withBatchLookup runs fn with a doc-id lookup that shares one consistent view
// for the whole batch, releasing the view once fn returns.
func withBatchLookup(bucket bucket, fn func(secondaryLookup) ([]*Object, error)) ([]*Object, error) {
	if bucket == nil {
		return nil, fmt.Errorf("objects bucket not found")
	}
	lookup, release := bucket.SecondaryViewLookup()
	defer release()
	return fn(lookup)
}

// ObjectsByDocID resolves a batch of doc IDs against the given bucket and
// returns the decoded objects, dropping entries whose payload is missing.
// Object.Class on each decoded object is stamped from bucket.ClassName(); the
// bucket must have been opened with lsmkv.WithClassName, otherwise
// bucket.ClassName() returns an error and the call fails. ctx sets only how
// many workers the fetch runs, and a cancelled ctx does not stop the fetch.
func ObjectsByDocID(ctx context.Context, bucket bucket, ids []uint64,
	additional additional.Properties, properties []string, logger logrus.FieldLogger,
) ([]*Object, error) {
	return objectsByDocID(ctx, bucket, ids, additional, properties, logger, false)
}

// ObjectsByDocIDWithEmpty is like ObjectsByDocID but preserves nil entries at
// positions where a doc ID has no payload, so the returned slice always has
// the same length as ids. Object.Class is stamped from bucket.ClassName() —
// see ObjectsByDocID for the bucket-resolution contract.
func ObjectsByDocIDWithEmpty(ctx context.Context, bucket bucket, ids []uint64,
	additional additional.Properties, properties []string, logger logrus.FieldLogger,
) ([]*Object, error) {
	return objectsByDocID(ctx, bucket, ids, additional, properties, logger, true)
}

// ObjectsByDocIDWithDists resolves the doc IDs of a vector search together
// with their distances: dists[i] belongs to ids[i]. A doc ID the vector index
// still knows but the bucket no longer has (deleted behind the index's back, or
// a torn delete whose tombstone has not landed yet) is dropped together with
// its distance, so the returned slices keep the same length and pairing and
// the order of the surviving hits. Both slices are compacted in place.
func ObjectsByDocIDWithDists(ctx context.Context, bucket bucket, ids []uint64, dists []float32,
	additional additional.Properties, properties []string, logger logrus.FieldLogger,
) ([]*Object, []float32, error) {
	if len(dists) != len(ids) {
		return nil, nil, fmt.Errorf("objects by doc id: %d ids but %d distances", len(ids), len(dists))
	}
	objs, err := objectsByDocID(ctx, bucket, ids, additional, properties, logger, true)
	if err != nil {
		return nil, nil, err
	}
	j := 0
	for i := range objs {
		if objs[i] == nil {
			continue
		}
		objs[j] = objs[i]
		dists[j] = dists[i]
		j++
	}
	return objs[:j], dists[:j], nil
}

func objectsByDocID(ctx context.Context, bucket bucket, ids []uint64,
	additional additional.Properties, properties []string, logger logrus.FieldLogger,
	includeEmpty bool,
) ([]*Object, error) {
	if len(ids) == 0 { // avoid acquiring a consistent view for an empty batch
		return []*Object{}, nil
	}
	return withBatchLookup(bucket, func(lookup secondaryLookup) ([]*Object, error) {
		if len(ids) == 1 { // no need to try to run concurrently if there is just one result anyway
			return objectsByDocIDSequentialInner(bucket, lookup, ids, additional, properties, includeEmpty)
		}
		return objectsByDocIDParallelInner(bucket, lookup, ids, additional, properties, logger,
			includeEmpty, fetchWorkers(ctx, len(ids)))
	})
}

func objectsByDocIDParallel(ctx context.Context, bucket bucket, ids []uint64,
	addProp additional.Properties, properties []string, logger logrus.FieldLogger,
) ([]*Object, error) {
	return withBatchLookup(bucket, func(lookup secondaryLookup) ([]*Object, error) {
		return objectsByDocIDParallelInner(bucket, lookup, ids, addProp, properties, logger,
			false, fetchWorkers(ctx, len(ids)))
	})
}

// fetchWorkers allows twice GOMAXPROCS because a fetch is mostly IO-bound, and
// fewer when the query budget in ctx is smaller.
func fetchWorkers(ctx context.Context, nIDs int) int {
	return concurrency.NumWorkers(ctx, nIDs, concurrency.CurrentGOMAXPROCSx2())
}

func objectsByDocIDParallelInner(bucket bucket, lookup secondaryLookup, ids []uint64,
	addProp additional.Properties, properties []string, logger logrus.FieldLogger,
	includeEmpty bool, parallel int,
) ([]*Object, error) {
	out := make([]*Object, len(ids))

	chunkSize := max(int(math.Ceil(float64(len(ids))/float64(parallel))), 1)

	eg := errwrap.NewErrorGroupWrapper(logger)

	// prevent unbounded concurrency on massive chunks
	eg.SetLimit(parallel)
	for chunk := 0; chunk < parallel; chunk++ {
		start := chunk * chunkSize
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}

		if start >= len(ids) {
			break
		}

		eg.Go(func() error {
			objs, err := objectsByDocIDSequentialInner(bucket, lookup, ids[start:end], addProp, properties, includeEmpty)
			if err != nil {
				return err
			}
			copy(out[start:start+len(objs)], objs)
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	if includeEmpty {
		// Positions are meaningful: nils indicate missing objects; do not compact.
		return out, nil
	}

	// fix gaps in the output array
	j := 0
	for i := range out {
		if out[i] != nil {
			out[j] = out[i]
			j++
		}
	}

	return out[:j], nil
}

func objectsByDocIDSequential(bucket bucket, ids []uint64,
	additional additional.Properties, properties []string,
) ([]*Object, error) {
	return withBatchLookup(bucket, func(lookup secondaryLookup) ([]*Object, error) {
		return objectsByDocIDSequentialInner(bucket, lookup, ids, additional, properties, false)
	})
}

func objectsByDocIDSequentialInner(bucket bucket, lookup secondaryLookup, ids []uint64,
	additional additional.Properties, properties []string,
	includeEmpty bool,
) ([]*Object, error) {
	if bucket == nil {
		return nil, fmt.Errorf("objects bucket not found")
	}

	className, err := bucket.ClassName()
	if err != nil {
		return nil, fmt.Errorf("getting bucket class name: %w", err)
	}

	var (
		docIDBuf = make([]byte, 8)
		out      = make([]*Object, len(ids))
		i        = 0
		lsmBuf   = bufPool.Get()
	)

	defer func() {
		bufPool.Put(lsmBuf)
	}()

	var props *PropertyExtraction = nil
	// not all code paths forward the list of properties that should be extracted - if nil is passed fall back
	if properties != nil {
		propertyPaths := make([][]string, len(properties))
		for j := range properties {
			propertyPaths[j] = []string{properties[j]}
		}

		props = &PropertyExtraction{
			PropertyPaths: propertyPaths,
		}
	}

	for _, id := range ids {
		binary.LittleEndian.PutUint64(docIDBuf, id)
		res, newBuf, err := lookup(context.TODO(), 0, docIDBuf, lsmBuf) // TODO: pass through context instead of spawning new one
		if err != nil {
			return nil, err
		}

		lsmBuf = newBuf // may have changed, e.g. because it was grown

		// If there is a crash and WAL recovery, the inverted index may have objects that are not in the objects bucket.
		// This is an issue that needs to be fixed, but for now we need to reduce the huge amount of log messages that
		// are generated by this issue. Logging the first time we encounter a missing object in a query still resulted
		// in a huge amount of log messages and it will happen on all queries, so we not log at all for now.
		// The user has already been alerted about ppossible data loss when the WAL recovery happened.
		// TODO: consider deleting these entries from the inverted index and alerting the user
		if res == nil {
			if includeEmpty {
				i++
			}
			continue
		}

		unmarshalled, err := FromBinaryOptionalDisk(res, className, additional, props)
		if err != nil {
			return nil, errors.Wrapf(err, "unmarshal data object at position %d", i)
		}

		out[i] = unmarshalled
		i++
	}

	return out[:i], nil
}

func (ko *Object) Class() schema.ClassName {
	return schema.ClassName(ko.Object.Class)
}

func (ko *Object) SetDocID(id uint64) {
	ko.DocID = id
}

func (ko *Object) GetDocID() uint64 {
	return ko.DocID
}

func (ko *Object) CreationTimeUnix() int64 {
	return ko.Object.CreationTimeUnix
}

func (ko *Object) ExplainScore() string {
	props := ko.AdditionalProperties()
	if props != nil {
		iface := props["explainScore"]
		if iface != nil {
			return iface.(string)
		}
	}
	return ""
}

func (ko *Object) ID() strfmt.UUID {
	return ko.Object.ID
}

func (ko *Object) SetID(id strfmt.UUID) {
	ko.Object.ID = id
}

func (ko *Object) SetClass(class string) {
	ko.Object.Class = class
}

func (ko *Object) LastUpdateTimeUnix() int64 {
	return ko.Object.LastUpdateTimeUnix
}

// AdditionalProperties groups all properties which are stored with the
// object and not generated at runtime
func (ko *Object) AdditionalProperties() models.AdditionalProperties {
	return ko.Object.Additional
}

func (ko *Object) Properties() models.PropertySchema {
	return ko.Object.Properties
}

func (ko *Object) PropertiesWithAdditional(
	additional additional.Properties,
) models.PropertySchema {
	properties := ko.Properties()

	if additional.RefMeta {
		// nothing to remove
		return properties
	}

	asMap, ok := properties.(map[string]interface{})
	if !ok || asMap == nil {
		return properties
	}

	for propName, value := range asMap {
		asRefs, ok := value.(models.MultipleRef)
		if !ok {
			// not a ref, we can skip
			continue
		}

		for i := range asRefs {
			asRefs[i].Classification = nil
		}

		asMap[propName] = asRefs
	}

	return asMap
}

func (ko *Object) SetProperties(schema models.PropertySchema) {
	ko.Object.Properties = schema
}

func (ko *Object) VectorWeights() models.VectorWeights {
	return ko.Object.VectorWeights
}

func (ko *Object) SearchResult(additional additional.Properties, tenant string) *search.Result {
	propertiesMap, ok := ko.PropertiesWithAdditional(additional).(map[string]interface{})
	if !ok || propertiesMap == nil {
		propertiesMap = map[string]interface{}{}
	}
	propertiesMap["id"] = ko.ID()
	ko.SetProperties(propertiesMap)

	additionalProperties := models.AdditionalProperties{}
	if ko.AdditionalProperties() != nil {
		if interpretation, ok := additional.ModuleParams["interpretation"]; ok {
			if interpretationValue, ok := interpretation.(bool); ok && interpretationValue {
				additionalProperties["interpretation"] = ko.AdditionalProperties()["interpretation"]
			}
		}
		if additional.Classification {
			additionalProperties["classification"] = ko.AdditionalProperties()["classification"]
		}
		if additional.Group {
			additionalProperties["group"] = ko.AdditionalProperties()["group"]
		}
	}
	if ko.ExplainScore() != "" {
		additionalProperties["explainScore"] = ko.ExplainScore()
	}

	return &search.Result{
		ID:        ko.ID(),
		DocID:     &ko.DocID,
		ClassName: ko.Class().String(),
		Schema:    ko.Properties(),
		Vector:    ko.Vector,
		Vectors:   ko.asVectors(ko.Vectors, ko.MultiVectors),
		Dims:      ko.VectorLen,
		// VectorWeights: ko.VectorWeights(), // TODO: add vector weights
		Created:              ko.CreationTimeUnix(),
		Updated:              ko.LastUpdateTimeUnix(),
		AdditionalProperties: additionalProperties,
		// Score is filled in later
		ExplainScore: ko.ExplainScore(),
		IsConsistent: ko.IsConsistent,
		Tenant:       tenant, // not part of the binary
		// TODO: Beacon?
	}
}

func (ko *Object) asVectors(vectors map[string][]float32, multiVectors map[string][][]float32) models.Vectors {
	if (len(vectors) + len(multiVectors)) > 0 {
		out := make(models.Vectors)
		for targetVector, vector := range vectors {
			out[targetVector] = vector
		}
		for targetVector, vector := range multiVectors {
			out[targetVector] = vector
		}
		return out
	}
	return nil
}

func (ko *Object) GetVectors() models.Vectors {
	return ko.asVectors(ko.Vectors, ko.MultiVectors)
}

func (ko *Object) SearchResultWithDist(addl additional.Properties, dist float32) search.Result {
	res := ko.SearchResult(addl, "")
	res.Dist = dist
	res.Certainty = float32(additional.DistToCertainty(float64(dist)))
	return *res
}

func (ko *Object) SearchResultWithScore(addl additional.Properties, score float32) search.Result {
	res := ko.SearchResult(addl, "")
	res.Score = score
	return *res
}

func (ko *Object) SearchResultWithScoreAndTenant(addl additional.Properties, score float32, tenant string) search.Result {
	res := ko.SearchResult(addl, tenant)
	res.Score = score
	return *res
}

func (ko *Object) Valid() bool {
	return ko.ID() != "" &&
		ko.Class().String() != ""
}

// IterateThroughVectorDimensions iterates through all vectors present on the Object and invokes
// the callback with target name and dimensions of the vector.
func (ko *Object) IterateThroughVectorDimensions(f func(targetVector string, dims int) error) error {
	if len(ko.Vector) > 0 {
		if err := f("", len(ko.Vector)); err != nil {
			return err
		}
	}

	for targetVector, vector := range ko.Vectors {
		if err := f(targetVector, len(vector)); err != nil {
			return err
		}
	}

	for targetVector, vectors := range ko.MultiVectors {
		var dims int
		for _, vector := range vectors {
			dims += len(vector)
		}
		if err := f(targetVector, dims); err != nil {
			return err
		}
	}
	return nil
}

func (ko *Object) RemoveTargetVector(targetVector string) bool {
	if _, ok := ko.Vectors[targetVector]; ok {
		delete(ko.Vectors, targetVector)
		return true
	}
	if _, ok := ko.MultiVectors[targetVector]; ok {
		delete(ko.MultiVectors, targetVector)
		return true
	}
	return false
}

func SearchResults(in []*Object, additional additional.Properties, tenant string) search.Results {
	out := make(search.Results, len(in))

	for i, elem := range in {
		out[i] = *elem.SearchResult(additional, tenant)
	}

	return out
}

func SearchResultsWithScore(in []*Object, scores []float32, additional additional.Properties, tenant string) search.Results {
	out := make(search.Results, len(in))

	for i, elem := range in {
		score := float32(0.0)
		if len(scores) > i {
			score = scores[i]
		}
		out[i] = elem.SearchResultWithScoreAndTenant(additional, score, tenant)
	}

	return out
}

func SearchResultsWithDists(in []*Object, addl additional.Properties,
	dists []float32,
) search.Results {
	out := make(search.Results, len(in))

	for i, elem := range in {
		out[i] = elem.SearchResultWithDist(addl, dists[i])
	}

	return out
}

func DocIDFromBinary(in []byte) (uint64, error) {
	if len(in) < 9 {
		return 0, errors.Errorf("binary data too short")
	}
	// byte 0 is the marshaller version; bytes 1-8 are the docID (little-endian uint64)
	return binary.LittleEndian.Uint64(in[1:9]), nil
}

// PatchDocID overwrites the docID in a marshalled (version 1) object binary in
// place, so a target can store propagated raw bytes under its own docID.
func PatchDocID(in []byte, docID uint64) error {
	if len(in) < 9 {
		return errors.Errorf("binary data too short")
	}
	if in[0] != 1 {
		return errors.Errorf("unsupported binary marshaller version %d", in[0])
	}
	binary.LittleEndian.PutUint64(in[1:9], docID)
	return nil
}

func DocIDAndTimeFromBinary(in []byte) (uint64, int64, error) {
	// Additional fields may follow after the header and are ignored.
	if len(in) < marshallerV1HeaderLen {
		return 0, 0, errors.Errorf("binary data too short")
	}
	if in[0] != 1 {
		return 0, 0, errors.Errorf("unsupported binary marshaller version %d", in[0])
	}
	docID := binary.LittleEndian.Uint64(in[1:9])
	updateTime := int64(binary.LittleEndian.Uint64(in[marshallerV1UpdateTimeOffset:marshallerV1HeaderLen]))
	return docID, updateTime, nil
}

// MarshalBinary creates the binary representation of a kind object. Regardless
// of the marshaller version the first byte is a uint8 indicating the version
// followed by the payload which depends on the specific version
//
// Version 1
// No. of B      | Type                     | Content
// --------------------------------------------------------------
// 1             | uint8                    | MarshallerVersion = 1
// 8             | uint64                   | index id, keep early so id-only lookups are maximum efficient
// 1             | uint8                    | kind, 0=action, 1=thing - deprecated
// 16            | uint128                  | uuid
// 8             | int64                    | create time
// 8             | int64                    | update time
// 2             | uint16                   | VectorLength
// n*4           | []float32                | vector of length n
// 2             | uint16                   | length of class name
// n             | []byte                   | className
// 4             | uint32                   | length of schema json
// n             | []byte                   | schema as json
// 4             | uint32                   | length of meta json
// n             | []byte                   | meta as json
// 4             | uint32                   | length of vectorweights json
// n             | []byte                   | vectorweights as json
// 4             | uint32                   | length of packed target vectors offsets (in bytes)
// n             | []byte                   | packed target vectors offsets map { name : offset_in_bytes }
// 4             | uint32                   | length of target vectors segment (in bytes)
// n             | uint16+[]byte            | target vectors segment: sequence of vec_length + vec (uint16 + []byte), (uint16 + []byte) ...
// 4             | uint32                   | length of packed multivector offsets (in bytes)
// n             | []byte                   | packed multivector offsets map { name : offset_in_bytes }
// 4             | uint32                   | length of multivectors segment (in bytes)
// 4 + (2 + n*4) | uint32 + (uint16+[]byte) | multivectors segment: num vecs + (vec length + vec floats), ...
// TODO vec lengths immediately following num vecs so you can jump straight to specific vec?

// Binary header layout (version 1):
// version(1) + docID(8) + kind(1) + uuid(16) + createTime(8) + updateTime(8) = 42 bytes
const (
	marshallerV1HeaderLen        = 1 + 8 + 1 + 16 + 8 + 8 // 42
	marshallerV1UpdateTimeOffset = 1 + 8 + 1 + 16 + 8     // 34
)

// MarshallerV1HeaderLen bounds the value prefix a digest-only scan must retain:
// DocIDAndTimeFromBinary reads no further than this.
const MarshallerV1HeaderLen = marshallerV1HeaderLen

const (
	maxVectorLength               int = math.MaxUint16
	maxClassNameLength            int = math.MaxUint16
	maxSchemaLength               int = math.MaxUint32
	maxMetaLength                 int = math.MaxUint32
	maxVectorWeightsLength        int = math.MaxUint32
	maxTargetVectorsSegmentLength int = math.MaxUint32
	maxTargetVectorsOffsetsLength int = math.MaxUint32
	maxMultiVectorsSegmentLength  int = math.MaxUint32
	maxMultiVectorsOffsetsLength  int = math.MaxUint32
)

// MarshalBinaryOptional creates the binary representation of a kind object, but
// conditionally includes vectors and properties based on the additional.Properties
// parameter. This is useful for network transmission where vectors may not be needed.
//
// If addProps.Vector is false, the main vector will be serialized with length 0.
// If addProps.NoProps is true, the properties will be serialized with length 0.
// For target vectors (Vectors and MultiVectors):
//   - If addProps.IncludeAllTargetVectors is true, ALL target vectors are included
//   - If addProps.IncludeAllTargetVectors is false and addProps.Vectors is empty, NO target vectors are included
//   - If addProps.IncludeAllTargetVectors is false and addProps.Vectors has specific names, only those are included
func (ko *Object) MarshalBinaryOptional(addProps additional.Properties) ([]byte, error) {
	return ko.marshalBinaryInternal(addProps, false)
}

func (ko *Object) marshalBinaryInternal(addProps additional.Properties, skipClassName bool) ([]byte, error) {
	pm, err := ko.prepareMarshal(addProps, skipClassName)
	if err != nil {
		return nil, err
	}

	byteBuffer := make([]byte, pm.Len())
	if err := pm.MarshalTo(byteBuffer); err != nil {
		return byteBuffer, err
	}
	return byteBuffer, nil
}

// emptySchemaJSON keeps older nodes' pre-upgrade unmarshal path (which lacks
// an empty-schema check) from breaking. Shared across objects; read-only.
var emptySchemaJSON = []byte("{}")

// PreparedMarshal is the sizing-pass output of the two-pass binary marshal
// (see PrepareMarshalOptional, MarshalTo), letting callers that batch many
// objects into one payload allocate a single exactly-sized buffer instead of
// one per object.
//
// It aliases rather than copies the source Object's vector slices, so
// concurrent mutation of vector contents is as unsafe as for MarshalBinary;
// otherwise it is self-contained once the source Object is discarded.
type PreparedMarshal struct {
	version      uint8
	docID        uint64
	kind         uint8
	id           uuid.UUID
	creationTime uint64
	updateTime   uint64

	vector []float32 // nil when the vector is excluded

	className     string // empty when skipped (on-disk format without class name)
	schema        []byte
	meta          []byte
	vectorWeights []byte

	targetVectorsOffsets       []byte
	targetVectorsSegmentLength uint32
	targetVectors              [][]float32 // in targetVectorsOffsets order

	multiVectorsOffsets       []byte
	multiVectorsSegmentLength uint32
	multiVectors              [][][]float32 // in multiVectorsOffsets order

	size int
}

// Len returns the exact number of bytes MarshalTo will write.
func (pm *PreparedMarshal) Len() int {
	return pm.size
}

// PrepareMarshalOptional runs the sizing pass of the two-pass marshal with
// the same addProps filtering as MarshalBinaryOptional; MarshalTo produces
// identical bytes.
func (ko *Object) PrepareMarshalOptional(addProps additional.Properties) (PreparedMarshal, error) {
	return ko.prepareMarshal(addProps, false)
}

// prepareMarshal is the sizing pass shared by marshalBinaryInternal and
// PrepareMarshalOptional; filtering semantics (addProps, skipClassName)
// match marshalBinaryInternal.
func (ko *Object) prepareMarshal(addProps additional.Properties, skipClassName bool) (PreparedMarshal, error) {
	var pm PreparedMarshal

	if ko.MarshallerVersion != 1 {
		return pm, errors.Errorf("unsupported marshaller version %d", ko.MarshallerVersion)
	}

	pm.version = ko.MarshallerVersion
	pm.docID = ko.DocID
	// Deprecated Kind field
	pm.kind = 1
	pm.creationTime = uint64(ko.CreationTimeUnix())
	pm.updateTime = uint64(ko.LastUpdateTimeUnix())

	idParsed, err := uuid.Parse(ko.ID().String())
	if err != nil {
		return pm, err
	}
	pm.id = idParsed

	// Conditionally include vector based on addProps.Vector
	var vectorLength uint32
	if addProps.Vector {
		if len(ko.Vector) > maxVectorLength {
			return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "vector", len(ko.Vector), maxVectorLength)
		}
		vectorLength = uint32(len(ko.Vector))
		pm.vector = ko.Vector
	}

	className := string(ko.Class())
	if len(className) > maxClassNameLength {
		return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "className", len(className), maxClassNameLength)
	}
	if !skipClassName {
		pm.className = className
	}

	// Conditionally include properties based on addProps.NoProps
	if !addProps.NoProps {
		pm.schema, err = json.Marshal(ko.Properties())
		if err != nil {
			return pm, err
		}
		if len(pm.schema) > maxSchemaLength {
			return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "schema", len(pm.schema), maxSchemaLength)
		}
	} else {
		// send empty object so that we don't break unmarshalling during upgrades
		// where some nodes don't have the empty check on the unmarshal side yet
		pm.schema = emptySchemaJSON
	}

	pm.meta, err = json.Marshal(ko.AdditionalProperties())
	if err != nil {
		return pm, err
	}
	if len(pm.meta) > maxMetaLength {
		return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "meta", len(pm.meta), maxMetaLength)
	}

	pm.vectorWeights, err = json.Marshal(ko.VectorWeights())
	if err != nil {
		return pm, err
	}
	if len(pm.vectorWeights) > maxVectorWeightsLength {
		return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "vectorWeights", len(pm.vectorWeights), maxVectorWeightsLength)
	}

	// Determine which target vectors to include:
	// - IncludeAllTargetVectors: true means include ALL vectors (used by MarshalBinary)
	// - IncludeAllTargetVectors: false (default) + empty Vectors means include NO vectors
	// - IncludeAllTargetVectors: false + non-empty Vectors means include only specified vectors
	includeAllTargetVectors := addProps.IncludeAllTargetVectors
	includeSpecificTargetVectors := len(addProps.Vectors) > 0

	// Build a set of requested vectors for quick lookup (only if filtering)
	var requestedVectors map[string]struct{}
	if includeSpecificTargetVectors {
		requestedVectors = make(map[string]struct{}, len(addProps.Vectors))
		for _, v := range addProps.Vectors {
			requestedVectors[v] = struct{}{}
		}
	}

	var targetVectorsSegmentLength int
	if (includeAllTargetVectors || includeSpecificTargetVectors) && len(ko.Vectors) > 0 {
		offsetsMap := map[string]uint32{}
		pm.targetVectors = make([][]float32, 0, len(ko.Vectors))
		for name, vec := range ko.Vectors {
			// Skip if we're filtering and this vector wasn't requested
			if includeSpecificTargetVectors {
				if _, ok := requestedVectors[name]; !ok {
					continue
				}
			}
			if len(vec) > maxVectorLength {
				return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "vector", len(vec), maxVectorLength)
			}

			offsetsMap[name] = uint32(targetVectorsSegmentLength)
			targetVectorsSegmentLength += 2 + 4*len(vec) // 2 for vec length + vec bytes

			if targetVectorsSegmentLength > maxTargetVectorsSegmentLength {
				return pm,
					fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)",
						"targetVectorsSegmentLength", targetVectorsSegmentLength, maxTargetVectorsSegmentLength)
			}

			pm.targetVectors = append(pm.targetVectors, vec)
		}

		if len(offsetsMap) > 0 {
			pm.targetVectorsOffsets, err = msgpack.Marshal(offsetsMap)
			if err != nil {
				return pm, fmt.Errorf("could not marshal target vectors offsets: %w", err)
			}
			if len(pm.targetVectorsOffsets) > maxTargetVectorsOffsetsLength {
				return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "targetVectorsOffsets", len(pm.targetVectorsOffsets), maxTargetVectorsOffsetsLength)
			}
		}
	}
	pm.targetVectorsSegmentLength = uint32(targetVectorsSegmentLength)

	var multiVectorsSegmentLength int
	if (includeAllTargetVectors || includeSpecificTargetVectors) && len(ko.MultiVectors) > 0 {
		offsetsMap := map[string]uint32{}
		pm.multiVectors = make([][][]float32, 0, len(ko.MultiVectors))
		for name, vecs := range ko.MultiVectors {
			// Skip if we're filtering and this vector wasn't requested
			if includeSpecificTargetVectors {
				if _, ok := requestedVectors[name]; !ok {
					continue
				}
			}
			offsetsMap[name] = uint32(multiVectorsSegmentLength)
			// 4 bytes for number of vectors
			multiVectorsSegmentLength += 4
			for _, vec := range vecs {
				if len(vec) > maxVectorLength {
					return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "vector", len(vec), maxVectorLength)
				}
				// 2 bytes for vec length and 4 bytes per float32
				multiVectorsSegmentLength += 2 + 4*len(vec)

				if multiVectorsSegmentLength > maxMultiVectorsSegmentLength {
					return pm,
						fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)",
							"multiVectorsSegmentLength", multiVectorsSegmentLength, maxMultiVectorsSegmentLength)
				}
			}
			pm.multiVectors = append(pm.multiVectors, vecs)
		}

		if len(offsetsMap) > 0 {
			pm.multiVectorsOffsets, err = msgpack.Marshal(offsetsMap)
			if err != nil {
				return pm, fmt.Errorf("could not marshal multi vectors offsets: %w", err)
			}
			if len(pm.multiVectorsOffsets) > maxMultiVectorsOffsetsLength {
				return pm, fmt.Errorf("could not marshal '%s' max length exceeded (%d/%d)", "multiVectorsOffsets", len(pm.multiVectorsOffsets), maxMultiVectorsOffsetsLength)
			}
		}
	}
	pm.multiVectorsSegmentLength = uint32(multiVectorsSegmentLength)

	totalBufferLength := 1 + 8 + 1 + 16 + 8 + 8 +
		2 + vectorLength*4 +
		2 + uint32(len(pm.className)) +
		4 + uint32(len(pm.schema)) +
		4 + uint32(len(pm.meta)) +
		4 + uint32(len(pm.vectorWeights)) +
		4 + uint32(len(pm.targetVectorsOffsets)) +
		4 + pm.targetVectorsSegmentLength +
		4 + uint32(len(pm.multiVectorsOffsets)) +
		4 + pm.multiVectorsSegmentLength
	pm.size = int(totalBufferLength)

	return pm, nil
}

// MarshalTo writes the serialized object into buf, which must be exactly
// Len() bytes long, producing the same bytes as MarshalBinaryOptional for
// the addProps the PreparedMarshal was prepared with.
func (pm *PreparedMarshal) MarshalTo(buf []byte) error {
	if len(buf) != pm.size {
		return errors.Errorf("prepared marshal requires a buffer of exactly %d bytes, got %d", pm.size, len(buf))
	}

	rw := byteops.NewReadWriter(buf)
	rw.WriteByte(pm.version)
	rw.WriteUint64(pm.docID)
	rw.WriteByte(pm.kind)

	rw.CopyBytesToBuffer(pm.id[:])

	rw.WriteUint64(pm.creationTime)
	rw.WriteUint64(pm.updateTime)

	vectorLength := len(pm.vector)
	rw.WriteUint16(uint16(vectorLength))
	if vectorLength > 0 {
		byteops.CopySliceToBytes(rw.Buffer[rw.Position:rw.Position+uint64(vectorLength)*byteops.Uint32Len], pm.vector)
		rw.MoveBufferPositionForward(uint64(vectorLength) * byteops.Uint32Len)
	}

	rw.WriteUint16(uint16(len(pm.className)))
	if len(pm.className) > 0 {
		// copy the string directly instead of going through a []byte
		// conversion, which would allocate
		copy(rw.Buffer[rw.Position:rw.Position+uint64(len(pm.className))], pm.className)
		rw.MoveBufferPositionForward(uint64(len(pm.className)))
	}

	rw.WriteUint32(uint32(len(pm.schema)))
	if len(pm.schema) > 0 {
		if err := rw.CopyBytesToBuffer(pm.schema); err != nil {
			return errors.Wrap(err, "Could not copy schema")
		}
	}

	rw.WriteUint32(uint32(len(pm.meta)))
	if err := rw.CopyBytesToBuffer(pm.meta); err != nil {
		return errors.Wrap(err, "Could not copy meta")
	}

	rw.WriteUint32(uint32(len(pm.vectorWeights)))
	if err := rw.CopyBytesToBuffer(pm.vectorWeights); err != nil {
		return errors.Wrap(err, "Could not copy vectorWeights")
	}

	rw.WriteUint32(uint32(len(pm.targetVectorsOffsets)))
	if len(pm.targetVectorsOffsets) > 0 {
		if err := rw.CopyBytesToBuffer(pm.targetVectorsOffsets); err != nil {
			return errors.Wrap(err, "Could not copy targetVectorsOffsets")
		}
	}

	rw.WriteUint32(pm.targetVectorsSegmentLength)
	for _, vec := range pm.targetVectors {
		vecLen := len(vec)

		rw.WriteUint16(uint16(vecLen))
		byteops.CopySliceToBytes(rw.Buffer[rw.Position:rw.Position+uint64(vecLen)*byteops.Uint32Len], vec)
		rw.MoveBufferPositionForward(uint64(vecLen) * byteops.Uint32Len)
	}

	rw.WriteUint32(uint32(len(pm.multiVectorsOffsets)))
	if len(pm.multiVectorsOffsets) > 0 {
		if err := rw.CopyBytesToBuffer(pm.multiVectorsOffsets); err != nil {
			return errors.Wrap(err, "Could not copy multiVectorsOffsets")
		}
	}

	rw.WriteUint32(pm.multiVectorsSegmentLength)
	for _, vecs := range pm.multiVectors {
		rw.WriteUint32(uint32(len(vecs)))
		for _, vec := range vecs {
			vecLen := len(vec)
			rw.WriteUint16(uint16(vecLen))
			byteops.CopySliceToBytes(rw.Buffer[rw.Position:rw.Position+uint64(vecLen)*byteops.Uint32Len], vec)
			rw.MoveBufferPositionForward(uint64(vecLen) * byteops.Uint32Len)
		}
	}

	return nil
}

func (ko *Object) MarshalBinary() ([]byte, error) {
	// Delegate to MarshalBinaryOptional with "include everything" config:
	// Vector: true, NoProps: false (default), IncludeAllTargetVectors: true
	return ko.MarshalBinaryOptional(additional.Properties{
		Vector:                  true,
		IncludeAllTargetVectors: true,
	})
}

// MarshalBinaryDisk produces the on-disk representation of the object. When
// skipClassName is true, the className body is omitted (the 2-byte length
// prefix is written as 0). Disk readers stamp the className from the bucket
// onto the decoded object via FromBinaryDisk.
func (ko *Object) MarshalBinaryDisk(skipClassName bool) ([]byte, error) {
	return ko.marshalBinaryInternal(additional.Properties{
		Vector:                  true,
		IncludeAllTargetVectors: true,
	}, skipClassName)
}

// UnmarshalPropertiesFromObject accepts marshaled object as data and populates resultProperties map with the properties specified by propertyPaths.
//
// Check MarshalBinary for the order of elements in the input array
func UnmarshalPropertiesFromObject(data []byte, resultProperties map[string]interface{}, propertyPaths [][]string) error {
	if data[0] != uint8(1) {
		return errors.Errorf("unsupported binary marshaller version %d", data[0])
	}

	// clear out old values in case an object misses values. This should NOT shrink the capacity of the map, eg there
	// are no allocations when adding the resultProperties of the next object again
	clear(resultProperties)

	startPos := uint64(1 + 8 + 1 + 16 + 8 + 8) // elements at the start
	rw := byteops.NewReadWriterWithPosition(data, startPos)
	// get the length of the vector, each element is a float32 (4 bytes)
	vectorLength := uint64(rw.ReadUint16())
	rw.MoveBufferPositionForward(vectorLength * 4)
	classnameLength := uint64(rw.ReadUint16())
	rw.MoveBufferPositionForward(classnameLength)
	propertyLength := uint64(rw.ReadUint32())

	return UnmarshalProperties(rw.Buffer[rw.Position:rw.Position+propertyLength], resultProperties, propertyPaths)
}

// UnmarshalProperties accepts serialized properties as data and populates resultProperties map with the properties specified by propertyPaths.
// Every value it writes is copied out of data, which the caller may then overwrite.
func UnmarshalProperties(data []byte, properties map[string]interface{}, propertyPaths [][]string) error {
	var returnError error
	jsonparser.EachKey(data, func(idx int, value []byte, dataType jsonparser.ValueType, err error) {
		if idx < 0 {
			// data the parser cannot walk at all: it reports that without a path
			returnError = fmt.Errorf("malformed property json: %w", err)
			return
		}

		val, err := unmarshalPropertyValue(value, dataType)
		if err != nil {
			returnError = err
			return
		}
		properties[propertyPaths[idx][len(propertyPaths[idx])-1]] = val
	}, propertyPaths...)

	return returnError
}

// unmarshalStoredProperties decodes every key of data as json.Unmarshal does, without
// reflection, except that a non-empty reference list comes back as models.MultipleRef.
// An object stored without properties holds null.
func unmarshalStoredProperties(data []byte) (map[string]interface{}, error) {
	if string(data) == "null" {
		return nil, nil
	}
	properties := map[string]interface{}{}
	err := jsonparser.ObjectEach(data, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
		val, err := unmarshalPropertyValue(value, dataType)
		if err != nil {
			return err
		}
		properties[string(key)] = val
		return nil
	})
	if err != nil {
		return nil, err
	}
	return properties, nil
}

// unmarshalPropertyValue decodes one top-level property value, copying it out of value.
func unmarshalPropertyValue(value []byte, dataType jsonparser.ValueType) (interface{}, error) {
	switch dataType {
	case jsonparser.Number, jsonparser.String, jsonparser.Boolean:
		return parseValues(dataType, value)
	case jsonparser.Null:
		return nil, nil
	case jsonparser.Array:
		return unmarshalPropertyArray(value)
	case jsonparser.Object:
		return unmarshalObject(value)
	default:
		return nil, fmt.Errorf("unknown data type %v", dataType)
	}
}

// unmarshalObject decodes nested objects, geo coordinates and phone numbers with
// json.Unmarshal, since jsonparser could walk them only with their schema.
func unmarshalObject(value []byte) (map[string]interface{}, error) {
	out := map[string]interface{}{}
	if err := json.Unmarshal(value, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// unmarshalPropertyArray returns a non-empty array parseCrossRef accepts as
// models.MultipleRef, and any other array as []interface{}.
func unmarshalPropertyArray(value []byte) (interface{}, error) {
	count, maybeRefs := countArrayEntries(value[1 : len(value)-1])
	if maybeRefs {
		if refs, ok := unmarshalRefs(value, count); ok {
			return refs, nil
		}
	}

	array := make([]interface{}, 0, count)
	var elemErr error
	_, err := jsonparser.ArrayEach(value, func(innerValue []byte, innerDataType jsonparser.ValueType, _ int, _ error) {
		if elemErr != nil {
			return
		}

		var val interface{}
		switch innerDataType {
		case jsonparser.Number, jsonparser.String, jsonparser.Boolean:
			val, elemErr = parseValues(innerDataType, innerValue)
		case jsonparser.Object:
			val, elemErr = unmarshalObject(innerValue)
		default:
			elemErr = fmt.Errorf("unknown data type ArrayEach %v", innerDataType)
		}
		array = append(array, val)
	})
	if err != nil {
		return nil, err
	}
	if elemErr != nil {
		return nil, elemErr
	}
	return array, nil
}

// countArrayEntries counts the elements of a JSON array given without its
// brackets. Commas inside strings, objects and nested arrays separate nothing.
// maybeRefs is false when no string in the array can decode to beacon, so the
// array holds no reference and unmarshalRefs need not walk its first element.
func countArrayEntries(entries []byte) (count int, maybeRefs bool) {
	if len(entries) == 0 {
		return 0, false
	}
	count = 1
	depth := 0
	for i := 0; i < len(entries); i++ {
		switch entries[i] {
		case '"':
			end := closingQuote(entries, i+1)
			maybeRefs = maybeRefs || mayDecodeToBeacon(entries[i+1:end])
			i = end
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case ',':
			if depth == 0 {
				count++
			}
		}
	}
	return count, maybeRefs
}

// mayDecodeToBeacon reports whether a JSON string body can decode to beacon.
// Only a 6-byte escape encodes a letter, so an escaped beacon takes 11 to 36 bytes.
func mayDecodeToBeacon(body []byte) bool {
	if len(body) == len("beacon") {
		return string(body) == "beacon"
	}
	return len(body) >= 11 && len(body) <= 36 && bytes.IndexByte(body, '\\') >= 0
}

// closingQuote returns the index of the quote that ends the string whose body
// starts at start, or len(b) if none does. Beacons and text are mostly string
// body, which IndexByte skips far faster than a byte loop.
func closingQuote(b []byte, start int) int {
	for i := start; ; {
		j := bytes.IndexByte(b[i:], '"')
		if j < 0 {
			return len(b)
		}
		quote := i + j
		backslashes := 0
		for k := quote - 1; k >= start && b[k] == '\\'; k-- {
			backslashes++
		}
		if backslashes%2 == 0 { // an odd run ends in \" and escapes the quote
			return quote
		}
		i = quote + 1
	}
}

var errNotRef = errors.New("not a reference")

// unmarshalRefs builds the MultipleRef parseCrossRef would build from json.Unmarshal's
// decode of value, without a map per reference. ok is false for an empty array
// and for any array parseCrossRef refuses.
func unmarshalRefs(value []byte, count int) (models.MultipleRef, bool) {
	// a peek at the first element keeps ArrayEach from walking a primitive array twice
	if count == 0 || bytes.TrimLeft(value[1:], " \t\r\n")[0] != '{' {
		return nil, false
	}

	var refs models.MultipleRef
	_, err := jsonparser.ArrayEachErr(value, func(elem []byte, dt jsonparser.ValueType, _ int, _ error) error {
		ref, ok := unmarshalRef(elem, dt)
		if !ok {
			return errNotRef
		}
		if refs == nil {
			refs = make(models.MultipleRef, 0, count)
		}
		refs = append(refs, ref)
		return nil
	})
	if err != nil {
		return nil, false
	}
	return refs, true
}

// unmarshalRef accepts the elements parseCrossRef accepts, an object with a string
// beacon and an optional classification that parseRefClassificationMeta parses.
// It ignores any other key, and of a repeated key it keeps the last, as json.Unmarshal does.
func unmarshalRef(elem []byte, dt jsonparser.ValueType) (*models.SingleRef, bool) {
	if dt != jsonparser.Object {
		return nil, false
	}

	var beacon, classification []byte
	var beaconType, classificationType jsonparser.ValueType // NotExist until seen
	if jsonparser.ObjectEach(elem, func(key, value []byte, vt jsonparser.ValueType, _ int) error {
		switch string(key) {
		case "beacon":
			beacon, beaconType = value, vt
		case "classification":
			classification, classificationType = value, vt
		}
		return nil
	}) != nil || beaconType != jsonparser.String {
		return nil, false
	}

	s, err := jsonparser.ParseString(beacon)
	if err != nil {
		return nil, false
	}
	ref := &models.SingleRef{Beacon: strfmt.URI(s)}

	switch classificationType {
	case jsonparser.NotExist:
		return ref, true
	case jsonparser.Object:
		asMap, err := unmarshalObject(classification)
		if err != nil {
			return nil, false
		}
		if ref.Classification, err = parseRefClassificationMeta(asMap); err != nil {
			return nil, false
		}
		return ref, true
	default:
		return nil, false
	}
}

func parseValues(dt jsonparser.ValueType, value []byte) (interface{}, error) {
	switch dt {
	case jsonparser.Number:
		return jsonparser.ParseFloat(value)
	case jsonparser.String:
		return jsonparser.ParseString(value)
	case jsonparser.Boolean:
		return jsonparser.ParseBoolean(value)
	default:
		panic("Unknown data type") // returning an error would be better
	}
}

// UnmarshalBinaryNetwork is the object-method form of FromBinaryNetwork: it
// decodes onto ko and reads Object.Class from the data bytes.
// Network methods are used for node to node communication.
// Use UnmarshalBinaryDisk when reading from disk, as the on-disk class-name
// may be empty.
func (ko *Object) UnmarshalBinaryNetwork(data []byte) error {
	return ko.unmarshalInternal(data, "", nil)
}

// UnmarshalBinaryDisk decodes onto ko and stamps the supplied className on
// Object.Class, skipping the on-disk class-name bytes. className must be
// non-empty.
func (ko *Object) UnmarshalBinaryDisk(data []byte, className string) error {
	return ko.UnmarshalBinaryDiskWithProps(data, className, nil)
}

// UnmarshalBinaryDiskWithProps is UnmarshalBinaryDisk that decodes properties with
// jsonparser when properties is non-nil. Any extraction but StoredPropertiesExtraction
// drops the names it does not list, so its callers must list every stored property.
func (ko *Object) UnmarshalBinaryDiskWithProps(data []byte, className string, properties *PropertyExtraction) error {
	if className == "" {
		return errors.New("className is required for UnmarshalBinaryDisk; use UnmarshalBinaryNetwork to fall back to the on-disk value")
	}
	return ko.unmarshalInternal(data, className, properties)
}

// unmarshalInternal is the shared decoder behind UnmarshalBinaryDisk and
// UnmarshalBinaryNetwork. A non-empty className stamps Object.Class; an empty
// className falls back to the on-disk value.
func (ko *Object) unmarshalInternal(data []byte, className string, properties *PropertyExtraction) error {
	if len(data) == 0 {
		return errors.New("cannot decode an empty object")
	}

	version := data[0]
	if version != 1 {
		return errors.Errorf("unsupported binary marshaller version %d", version)
	}
	ko.MarshallerVersion = version

	// only the fixed-width header may be read unchecked; every length past it
	// comes from the data itself
	if len(data) < marshallerV1HeaderLen {
		return errors.Errorf("object of %d bytes is too short to hold a header", len(data))
	}

	rw := byteops.NewReadWriterWithPosition(data, 1)
	ko.DocID = rw.ReadUint64()
	rw.MoveBufferPositionForward(1) // kind-byte

	uuidParsed, err := uuid.FromBytes(rw.ReadBytesFromBuffer(16))
	if err != nil {
		return err
	}

	createTime := int64(rw.ReadUint64())
	updateTime := int64(rw.ReadUint64())

	vectorLength, err := rw.ReadUint16Checked()
	if err != nil {
		return errors.Wrap(err, "read vector length")
	}
	vectorBytes, err := rw.ReadBytesFromBufferChecked(uint64(vectorLength) * byteops.Uint32Len)
	if err != nil {
		return errors.Wrap(err, "read vector")
	}
	ko.VectorLen = int(vectorLength)
	ko.Vector = make([]float32, vectorLength)
	byteops.CopyBytesToSlice(ko.Vector, vectorBytes)

	// className precedence: a non-empty caller-supplied className wins and
	// the on-disk class-name bytes are skipped. An empty caller className
	// falls back to the on-disk value (the UnmarshalBinaryNetwork path). If
	// both are empty there is no class to attach to the decoded object —
	// return an error rather than produce a silent empty Class.
	classNameLength, err := rw.ReadUint16Checked()
	if err != nil {
		return errors.Wrap(err, "read class name length")
	}
	if className == "" {
		if classNameLength == 0 {
			return errors.New("storobj: cannot decode object with empty className: caller supplied no className and on-disk class-name field is empty")
		}
		classNameBytes, err := rw.ReadBytesFromBufferChecked(uint64(classNameLength))
		if err != nil {
			return errors.Wrap(err, "read class name")
		}
		className = string(classNameBytes)
	} else if err := rw.SkipChecked(uint64(classNameLength)); err != nil {
		return errors.Wrap(err, "skip class name")
	}

	schemaLength, err := rw.ReadUint32Checked()
	if err != nil {
		return errors.Wrap(err, "read schema length")
	}
	schema, err := rw.ReadBytesFromBufferChecked(uint64(schemaLength))
	if err != nil {
		return errors.Wrap(err, "read schema")
	}

	metaLength, err := rw.ReadUint32Checked()
	if err != nil {
		return errors.Wrap(err, "read meta length")
	}
	meta, err := rw.ReadBytesFromBufferChecked(uint64(metaLength))
	if err != nil {
		return errors.Wrap(err, "read meta")
	}

	vectorWeightsLength, err := rw.ReadUint32Checked()
	if err != nil {
		return errors.Wrap(err, "read vector weights length")
	}
	vectorWeights, err := rw.ReadBytesFromBufferChecked(uint64(vectorWeightsLength))
	if err != nil {
		return errors.Wrap(err, "read vector weights")
	}

	vectors, err := unmarshalTargetVectors(&rw)
	if err != nil {
		return errors.Wrap(err, "unmarshal target vectors")
	}
	ko.Vectors = vectors

	multiVectors, err := unmarshalMultiVectors(&rw, nil)
	if err != nil {
		return errors.Wrap(err, "unmarshal multi vectors")
	}
	ko.MultiVectors = multiVectors

	return ko.parseObject(
		strfmt.UUID(uuidParsed.String()),
		createTime,
		updateTime,
		className,
		schema,
		meta,
		vectorWeights, properties, uint32(schemaLength),
	)
}

// vectorSegment is the framing shared by the target-vector and multi-vector
// sections: a msgpack name->offset map, then a run of vectors whose declared
// length delimits the section. Offsets are relative to start.
//
// Reads are bounded by end, not by the buffer. It is the tighter limit, and the
// only one that tells a corrupt offset apart from a vector that legitimately
// runs to the end of the value.
type vectorSegment struct {
	offsetsBlob []byte
	start, end  uint64
}

// readVectorSegment leaves the cursor at start. present is false when there is
// nothing to decode — the value ends before the section, as it does for objects
// written before this vector kind existed, or the section declares no offsets —
// and the cursor is left past the declared section so the next one starts in the
// right place.
func readVectorSegment(rw *byteops.ReadWriter, kind string) (vectorSegment, bool, error) {
	if rw.Remaining() == 0 {
		return vectorSegment{}, false, nil
	}

	offsetsBlob, err := rw.ReadBytesFromBufferWithUint32LengthIndicatorChecked()
	if err != nil {
		return vectorSegment{}, false, fmt.Errorf("%s offsets: %w", kind, err)
	}

	segmentLength, err := rw.ReadUint32Checked()
	if err != nil {
		return vectorSegment{}, false, fmt.Errorf("%s segment length: %w", kind, err)
	}

	seg := vectorSegment{
		offsetsBlob: offsetsBlob,
		start:       rw.Position,
		end:         rw.Position + uint64(segmentLength),
	}
	if seg.end > uint64(len(rw.Buffer)) {
		return vectorSegment{}, false, fmt.Errorf("%s segment length %d exceeds buffer", kind, segmentLength)
	}

	if len(offsetsBlob) == 0 {
		rw.MoveBufferToAbsolutePosition(seg.end)
		return seg, false, nil
	}
	return seg, true, nil
}

func (seg vectorSegment) decodeOffsets(kind string) (map[string]uint32, error) {
	var offsets map[string]uint32
	if err := msgpack.Unmarshal(seg.offsetsBlob, &offsets); err != nil {
		return nil, fmt.Errorf("could not unmarshal %s offset: %w", kind, err)
	}
	return offsets, nil
}

func skipVectorSegment(rw *byteops.ReadWriter, kind string) error {
	seg, present, err := readVectorSegment(rw, kind)
	if err != nil {
		return err
	}
	if present {
		rw.MoveBufferToAbsolutePosition(seg.end)
	}
	return nil
}

// The four readers below name no vector in their errors: they run per document
// inside the multi-vector loop, where building a label would allocate on every
// successful passage. Callers hold the names and wrap.

// seekToVector requires room for the vector's headerLen-byte count prefix.
// Offsets are read out of the value itself, so one landing outside the section
// must fail here rather than decode the neighbouring section as a vector.
func seekToVector(rw *byteops.ReadWriter, seg vectorSegment, offset uint32, headerLen uint64) error {
	start := seg.start + uint64(offset)
	if start+headerLen > seg.end {
		return fmt.Errorf("offset %d out of segment bounds", offset)
	}
	rw.MoveBufferToAbsolutePosition(start)
	return nil
}

// readVectorBytes widens dims before scaling it to bytes: the on-disk field is a
// uint16 and the writer permits maxVectorLength dimensions, so a uint16
// multiplication wraps from 16384 dimensions upwards.
func readVectorBytes(rw *byteops.ReadWriter, seg vectorSegment) ([]byte, uint64, error) {
	if rw.Position+byteops.Uint16Len > seg.end {
		return nil, 0, errors.New("truncated at segment end")
	}
	dims := uint64(rw.ReadUint16())
	if rw.Position+dims*byteops.Uint32Len > seg.end {
		return nil, 0, fmt.Errorf("length %d exceeds segment", dims)
	}
	return rw.ReadBytesFromBuffer(dims * byteops.Uint32Len), dims, nil
}

// readVectorInto reuses buffer when it has the capacity. A nil buffer always
// allocates, even for a zero-length vector: nil[:0] is nil, which a caller
// holding the result in a map cannot tell apart from an absent vector.
func readVectorInto(rw *byteops.ReadWriter, seg vectorSegment, buffer []float32) ([]float32, error) {
	vecBytes, dims, err := readVectorBytes(rw, seg)
	if err != nil {
		return nil, err
	}

	var out []float32
	if buffer != nil && uint64(cap(buffer)) >= dims {
		out = buffer[:dims]
	} else {
		out = make([]float32, dims)
	}
	byteops.CopyBytesToSlice(out, vecBytes)
	return out, nil
}

// readMultiVector decodes one multi-vector (a uint32 token count, then per
// token a uint16 length and that many float32s) into one backing array, so a
// read costs one allocation for the document instead of one per token. A
// rescore reads hundreds of documents of tens to thousands of tokens each, and
// the per-token allocations are most of the read cost.
//
// Arguments:
//   - rw: the reader over the object's bytes.
//   - seg: the multi-vector segment; every read is bounded by seg.end.
//   - offset: the document's offset inside the segment.
//   - buffer: the backing array to decode into, reused when its capacity
//     holds the whole document (like readVectorInto). nil always allocates.
//
// It returns the tokens, which are sub-slices of one backing array, and that
// array itself. The array is returned because it may be a new, larger one
// when the document did not fit in buffer; the caller passes it in again on
// its next read. It is returned at its full capacity. The tokens are valid
// until the caller reuses the array, and holding on to one token keeps the
// whole array alive. Each token slice has its capacity limited to its own
// length (the three-index slice below), so appending to a token allocates a
// new slice instead of overwriting the token that follows it in the array.
//
// The tokens are walked twice. The first walk only sums their lengths, under
// the same segment bound the copy applies, so the array is sized from checked
// lengths and not from uint16 fields read straight out of the data. The first
// walk reads two bytes per token, the second reads the coordinates.
func readMultiVector(rw *byteops.ReadWriter, seg vectorSegment, offset uint32, buffer []float32) ([][]float32, []float32, error) {
	if err := seekToVector(rw, seg, offset, byteops.Uint32Len); err != nil {
		return nil, buffer, err
	}
	numVecs := uint64(rw.ReadUint32())

	// every token carries at least a length prefix, so the remaining segment
	// caps the count. Without this the allocation below would be sized by a
	// uint32 read straight out of the data.
	maxVecs := (seg.end - rw.Position) / byteops.Uint16Len
	if numVecs > maxVecs {
		return nil, buffer, fmt.Errorf("truncated at document count: declares %d documents, segment holds at most %d",
			numVecs, maxVecs)
	}

	// first walk: sum the token lengths, then rewind
	start := rw.Position
	var total uint64
	for i := uint64(0); i < numVecs; i++ {
		_, dims, err := readVectorBytes(rw, seg)
		if err != nil {
			return nil, buffer, fmt.Errorf("document %d %w", i, err)
		}
		total += dims
	}
	rw.MoveBufferToAbsolutePosition(start)

	var flat []float32
	if buffer != nil && uint64(cap(buffer)) >= total {
		flat = buffer[:cap(buffer)]
	} else {
		flat = make([]float32, total)
	}

	// second walk: copy each token into its slice of the array
	vecs := make([][]float32, numVecs)
	var off uint64
	for i := range vecs {
		vecBytes, dims, err := readVectorBytes(rw, seg)
		if err != nil {
			return nil, buffer, fmt.Errorf("document %d %w", i, err)
		}
		vecs[i] = flat[off : off+dims : off+dims]
		byteops.CopyBytesToSlice(vecs[i], vecBytes)
		off += dims
	}
	return vecs, flat, nil
}

func unmarshalTargetVectors(rw *byteops.ReadWriter) (map[string][]float32, error) {
	seg, present, err := readVectorSegment(rw, "target vectors")
	if err != nil || !present {
		return nil, err
	}

	offsets, err := seg.decodeOffsets("target vectors")
	if err != nil {
		return nil, err
	}

	targetVectors := make(map[string][]float32, len(offsets))
	for name, offset := range offsets {
		if err := seekToVector(rw, seg, offset, byteops.Uint16Len); err != nil {
			return nil, fmt.Errorf("target vector %q %w", name, err)
		}
		vec, err := readVectorInto(rw, seg, nil)
		if err != nil {
			return nil, fmt.Errorf("target vector %q %w", name, err)
		}
		targetVectors[name] = vec
	}

	rw.MoveBufferToAbsolutePosition(seg.end)
	return targetVectors, nil
}

// unmarshalSingleTargetVector unmarshals only the requested target vector, reusing the
// provided buffer if it has sufficient capacity. This avoids allocating memory for all
// target vectors when only one is needed (e.g., during HNSW rescoring).
func unmarshalSingleTargetVector(rw *byteops.ReadWriter, targetVector string, buffer []float32) ([]float32, error) {
	seg, present, err := readVectorSegment(rw, "target vectors")
	if err != nil || !present {
		return nil, err
	}

	offsets, err := seg.decodeOffsets("target vectors")
	if err != nil {
		return nil, err
	}

	offset, ok := offsets[targetVector]
	if !ok {
		rw.MoveBufferToAbsolutePosition(seg.end)
		return nil, ErrTargetVectorNotFound{TargetVector: targetVector}
	}

	if err := seekToVector(rw, seg, offset, byteops.Uint16Len); err != nil {
		return nil, fmt.Errorf("target vector %q %w", targetVector, err)
	}
	out, err := readVectorInto(rw, seg, buffer)
	if err != nil {
		return nil, fmt.Errorf("target vector %q %w", targetVector, err)
	}

	rw.MoveBufferToAbsolutePosition(seg.end)
	return out, nil
}

// unmarshalMultiVectors unmarshals the multi vectors from the buffer. If onlyUnmarshalNames is set and non-empty,
// then only the multivectors which names specified as the map's keys will be unmarshaled.
func unmarshalMultiVectors(
	rw *byteops.ReadWriter,
	onlyUnmarshalNames map[string]interface{},
) (map[string][][]float32, error) {
	seg, present, err := readVectorSegment(rw, "multi vectors")
	if err != nil || !present {
		return nil, err
	}

	offsets, err := seg.decodeOffsets("multi vectors")
	if err != nil {
		return nil, err
	}

	// NOTE if you sort offsets by offset, you may be able to speed this up via
	// sequential reads, haven't tried this yet
	multiVectors := make(map[string][][]float32, len(offsets))
	for name, offset := range offsets {
		// if onlyUnmarshalNames is not nil and non-empty, only unmarshal the vectors
		// for the names in the map
		if len(onlyUnmarshalNames) > 0 {
			if _, ok := onlyUnmarshalNames[name]; !ok {
				continue
			}
		}

		vecs, _, err := readMultiVector(rw, seg, offset, nil)
		if err != nil {
			return nil, fmt.Errorf("multi vector %q %w", name, err)
		}
		multiVectors[name] = vecs
	}

	rw.MoveBufferToAbsolutePosition(seg.end)
	return multiVectors, nil
}

// unmarshalSingleMultiVector reads one named multi-vector out of the
// multi-vector segment and leaves the cursor past the segment. It is the
// single-name counterpart of unmarshalMultiVectors, which reads every name
// into a map with a fresh array per document; both decode a document through
// readMultiVector. It mirrors unmarshalSingleTargetVector, which does the same
// for a single vector.
//
// Arguments:
//   - rw: the reader, positioned at the start of the multi-vector segment.
//   - targetVector: the name of the multi-vector to read.
//   - buffer: the backing array to decode into; see readMultiVector.
//
// It returns the tokens and their backing array, as readMultiVector does. An
// absent target vector is ErrTargetVectorNotFound, which the shard's vector
// readers report as an object not found, as for a single vector.
func unmarshalSingleMultiVector(rw *byteops.ReadWriter, targetVector string, buffer []float32) ([][]float32, []float32, error) {
	seg, present, err := readVectorSegment(rw, "multi vectors")
	if err != nil {
		return nil, buffer, err
	}
	if !present {
		return nil, buffer, ErrTargetVectorNotFound{TargetVector: targetVector}
	}

	offsets, err := seg.decodeOffsets("multi vectors")
	if err != nil {
		return nil, buffer, err
	}

	offset, ok := offsets[targetVector]
	if !ok {
		rw.MoveBufferToAbsolutePosition(seg.end)
		return nil, buffer, ErrTargetVectorNotFound{TargetVector: targetVector}
	}

	vecs, buffer, err := readMultiVector(rw, seg, offset, buffer)
	if err != nil {
		return nil, buffer, fmt.Errorf("multi vector %q %w", targetVector, err)
	}

	rw.MoveBufferToAbsolutePosition(seg.end)
	return vecs, buffer, nil
}

func VectorFromBinary(in []byte, buffer []float32, targetVector string) ([]float32, error) {
	if len(in) == 0 {
		return nil, nil
	}

	version := in[0]
	if version != 1 {
		return nil, errors.Errorf("unsupported marshaller version %d", version)
	}

	if targetVector != "" {
		rw := byteops.NewReadWriterWithPosition(in, marshallerV1HeaderLen)
		if err := skipToVectorSections(&rw); err != nil {
			return nil, err
		}
		return unmarshalSingleTargetVector(&rw, targetVector, buffer)
	}

	vecStart, vecEnd, vecLen, err := legacyVectorBounds(in)
	if err != nil {
		return nil, err
	}
	if vecLen == 0 {
		return nil, ErrNoVector
	}

	var out []float32
	if cap(buffer) >= vecLen {
		out = buffer[:vecLen]
	} else {
		out = make([]float32, vecLen)
	}

	byteops.CopyBytesToSlice(out, in[vecStart:vecEnd])

	return out, nil
}

// legacyVectorBounds widens dims before scaling it to bytes: the on-disk field
// is a uint16 and the writer permits maxVectorLength dimensions, so a uint16
// multiplication wraps from 16384 dimensions upwards.
func legacyVectorBounds(in []byte) (start, end, dims int, err error) {
	if len(in) < marshallerV1HeaderLen+2 {
		return 0, 0, 0, fmt.Errorf("object of %d bytes is too short to hold a vector length", len(in))
	}

	dims = int(binary.LittleEndian.Uint16(in[marshallerV1HeaderLen : marshallerV1HeaderLen+2]))
	start = marshallerV1HeaderLen + 2
	end = start + dims*byteops.Uint32Len

	if end > len(in) {
		return 0, 0, 0, fmt.Errorf("legacy vector of %d dimensions exceeds the %d byte object",
			dims, len(in))
	}
	return start, end, dims, nil
}

// skipToVectorSections walks the five length-prefixed fields between the fixed
// header and the target-vector section.
func skipToVectorSections(rw *byteops.ReadWriter) error {
	vectorLength, err := rw.ReadUint16Checked()
	if err != nil {
		return fmt.Errorf("vector length: %w", err)
	}
	if err := rw.SkipChecked(uint64(vectorLength) * byteops.Uint32Len); err != nil {
		return fmt.Errorf("vector: %w", err)
	}

	classNameLength, err := rw.ReadUint16Checked()
	if err != nil {
		return fmt.Errorf("class name length: %w", err)
	}
	if err := rw.SkipChecked(uint64(classNameLength)); err != nil {
		return fmt.Errorf("class name: %w", err)
	}

	for _, field := range []string{"schema", "meta", "vector weights"} {
		length, err := rw.ReadUint32Checked()
		if err != nil {
			return fmt.Errorf("%s length: %w", field, err)
		}
		if err := rw.SkipChecked(uint64(length)); err != nil {
			return fmt.Errorf("%s: %w", field, err)
		}
	}
	return nil
}

// MultiVectorFromBinary returns the multi-vector named targetVector of the
// marshalled object in. The tokens share a fresh backing array the caller then
// owns. Callers that read many objects through one buffer use
// MultiVectorFromBinaryInto.
func MultiVectorFromBinary(in []byte, targetVector string) ([][]float32, error) {
	out, _, err := MultiVectorFromBinaryInto(in, nil, targetVector)
	return out, err
}

// MultiVectorFromBinaryInto is MultiVectorFromBinary reading into a caller
// owned buffer, as VectorFromBinary does for a single vector.
//
// Arguments:
//   - in: the marshalled object.
//   - buffer: the backing array to decode into. It is used when its capacity
//     holds the whole document; otherwise a larger one is allocated.
//   - targetVector: the name of the multi-vector to read.
//
// It returns the tokens, which are sub-slices of one backing array, and that
// array, which the caller passes in on its next read. This is the same shape
// as the bucket's GetBySecondaryWithBuffer: the array grows to the largest
// document seen and is then reused. The tokens are valid until the caller
// reuses the array.
func MultiVectorFromBinaryInto(in []byte, buffer []float32, targetVector string) ([][]float32, []float32, error) {
	if len(in) == 0 {
		return nil, buffer, nil
	}

	version := in[0]
	if version != 1 {
		return nil, buffer, errors.Errorf("unsupported marshaller version %d", version)
	}

	rw := byteops.NewReadWriterWithPosition(in, marshallerV1HeaderLen)
	if err := skipToVectorSections(&rw); err != nil {
		return nil, buffer, err
	}
	if err := skipVectorSegment(&rw, "target vectors"); err != nil {
		return nil, buffer, err
	}
	return unmarshalSingleMultiVector(&rw, targetVector, buffer)
}

func (ko *Object) parseObject(uuid strfmt.UUID, create, update int64, className string,
	propsB []byte, additionalB []byte, vectorWeightsB []byte, properties *PropertyExtraction, propLength uint32,
) error {
	var returnProps map[string]interface{}
	if len(propsB) > 0 {
		if properties == nil || propLength == 0 {
			if err := json.Unmarshal(propsB, &returnProps); err != nil {
				return errors.Wrapf(err, "unmarshal property bytes: size %d", len(propsB))
			}
		} else if properties.allStored {
			var err error
			if returnProps, err = unmarshalStoredProperties(propsB); err != nil {
				return errors.Wrapf(err, "unmarshal property bytes: size %d", len(propsB))
			}
		} else if len(propsB) >= int(propLength) {
			// the properties are not read in all cases, skip if not needed
			returnProps = make(map[string]interface{}, len(properties.PropertyPaths))
			if err := UnmarshalProperties(propsB[:propLength], returnProps, properties.PropertyPaths); err != nil {
				return errors.Wrapf(err, "unmarshal property bytes: size %d and property length %d", len(propsB), int(propLength))
			}
		}
	}

	if err := enrichSchemaTypes(returnProps, false); err != nil {
		return errors.Wrap(err, "enrich schema datatypes")
	}

	var additionalProperties models.AdditionalProperties
	if len(additionalB) > 0 {
		if err := json.Unmarshal(additionalB, &additionalProperties); err != nil {
			return err
		}

		if prop, ok := additionalProperties["classification"]; ok {
			if classificationMap, ok := prop.(map[string]interface{}); ok {
				marshalled, err := json.Marshal(classificationMap)
				if err != nil {
					return err
				}
				var classification additional.Classification
				err = json.Unmarshal(marshalled, &classification)
				if err != nil {
					return err
				}
				additionalProperties["classification"] = &classification
			}
		}

		if prop, ok := additionalProperties["group"]; ok {
			if groupMap, ok := prop.(map[string]interface{}); ok {
				marshalled, err := json.Marshal(groupMap)
				if err != nil {
					return err
				}
				var group additional.Group
				err = json.Unmarshal(marshalled, &group)
				if err != nil {
					return err
				}

				for i, hit := range group.Hits {
					if groupHitAdditionalMap, ok := hit["_additional"].(map[string]interface{}); ok {
						marshalled, err := json.Marshal(groupHitAdditionalMap)
						if err != nil {
							return err
						}
						var groupHitsAdditional additional.GroupHitAdditional
						err = json.Unmarshal(marshalled, &groupHitsAdditional)
						if err != nil {
							return err
						}
						group.Hits[i]["_additional"] = &groupHitsAdditional
					}
				}

				additionalProperties["group"] = &group
			}
		}
	}

	var vectorWeights interface{}
	if err := json.Unmarshal(vectorWeightsB, &vectorWeights); err != nil {
		return err
	}

	ko.Object = models.Object{
		Class:              className,
		CreationTimeUnix:   create,
		LastUpdateTimeUnix: update,
		ID:                 uuid,
		Properties:         returnProps,
		VectorWeights:      vectorWeights,
		Additional:         additionalProperties,
	}

	return nil
}

// DeepCopyDangerous creates a deep copy of the underlying Object
// WARNING: This was purpose built for the batch ref usecase and only covers
// the situations that are required there. This means that cases which aren't
// reflected in that usecase may still contain references. Thus the suffix
// "Dangerous". If needed, make sure everything is copied and remove the
// suffix.
func (ko *Object) DeepCopyDangerous() *Object {
	o := &Object{
		MarshallerVersion: ko.MarshallerVersion,
		DocID:             ko.DocID,
		Object:            deepCopyObject(ko.Object),
		Vector:            deepCopyVector(ko.Vector),
		Vectors:           deepCopyVectorsMap(ko.Vectors),
		MultiVectors:      deepCopyMultiVectorsMap(ko.MultiVectors),
	}

	return o
}

func AddOwnership(objs []*Object, node, shard string) {
	for i := range objs {
		objs[i].BelongsToNode = node
		objs[i].BelongsToShard = shard
	}
}

func deepCopyVector(orig []float32) []float32 {
	out := make([]float32, len(orig))
	copy(out, orig)
	return out
}

func deepCopyMultiVector(orig [][]float32) [][]float32 {
	out := make([][]float32, len(orig))
	copy(out, orig)
	return out
}

func deepCopyVectors(orig models.Vectors) models.Vectors {
	out := make(models.Vectors, len(orig))
	for key, vec := range orig {
		switch v := any(vec).(type) {
		case []float32:
			out[key] = deepCopyVector(v)
		case [][]float32:
			out[key] = deepCopyMultiVector(v)
		default:
			// do nothing
		}
	}
	return out
}

func deepCopyVectorsMap(orig map[string][]float32) map[string][]float32 {
	out := make(map[string][]float32, len(orig))
	for key, vec := range orig {
		switch v := any(vec).(type) {
		case []float32:
			out[key] = deepCopyVector(v)
		default:
			// do nothing
		}
	}
	return out
}

func deepCopyMultiVectorsMap(orig map[string][][]float32) map[string][][]float32 {
	out := make(map[string][][]float32, len(orig))
	for key, vec := range orig {
		switch v := any(vec).(type) {
		case [][]float32:
			out[key] = deepCopyMultiVector(v)
		default:
			// do nothing
		}
	}
	return out
}

func deepCopyObject(orig models.Object) models.Object {
	return models.Object{
		Class:              orig.Class,
		ID:                 orig.ID,
		CreationTimeUnix:   orig.CreationTimeUnix,
		LastUpdateTimeUnix: orig.LastUpdateTimeUnix,
		Vector:             deepCopyVector(orig.Vector),
		VectorWeights:      orig.VectorWeights,
		Additional:         orig.Additional, // WARNING: not a deep copy!!
		Properties:         deepCopyProperties(orig.Properties),
		Vectors:            deepCopyVectors(orig.Vectors),
	}
}

func deepCopyProperties(orig models.PropertySchema) models.PropertySchema {
	if orig == nil {
		return nil
	}

	asMap, ok := orig.(map[string]interface{})
	if !ok {
		// not a map, don't know what to do with this
		return nil
	}

	out := map[string]interface{}{}

	for key, value := range asMap {
		if mref, ok := value.(models.MultipleRef); ok {
			out[key] = deepCopyMRef(mref)
			continue
		}

		// Note: This is not a true deep copy, value could still be a pointer type,
		// such as *models.GeoCoordinates, thus leading to passing a reference
		// instead of actually making a copy. However, for the purposes we need
		// this method for this is acceptable based on our current knowledge
		out[key] = value
	}

	return out
}

func deepCopyMRef(orig models.MultipleRef) models.MultipleRef {
	if orig == nil {
		return nil
	}

	out := make(models.MultipleRef, len(orig))
	for i, ref := range orig {
		// models.SingleRef contains only pass-by-value props, so a simple deref as
		// the struct creates a copy
		copiedRef := *ref
		out[i] = &copiedRef
	}

	return out
}
