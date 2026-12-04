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

package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	"github.com/weaviate/weaviate/adapters/repos/db/inverted"
	"github.com/weaviate/weaviate/adapters/repos/db/lsmkv"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/config"
	schemaUC "github.com/weaviate/weaviate/usecases/schema"
)

// A retire deletes a folder only after this view and every older one are released.
type shardView struct {
	shard  *Shard
	store  *lsmkv.Store
	props  map[string]reindexPropView
	served map[string]*lsmkv.Bucket // keyed by the plain name; nil while off, missing for the store's plain folder
	staged []*stagedBuild

	refs       atomic.Int64
	superseded atomic.Bool
	isDrained  atomic.Bool
	drained    chan struct{}
	prev, next atomic.Pointer[shardView]
}

type stagedBuild struct {
	taskID    string
	gen       uint64
	prop      string
	indexType string
	name      string
	bucket    *lsmkv.Bucket

	target   *models.Property
	strategy MigrationStrategy
	add      onAddToPropertyValueIndex
	del      onDeleteFromPropertyValueIndex
	scanned  atomic.Bool
	dirty    atomic.Bool // the folder may hold an earlier attempt's scan, which a new scan would stack on
}

var _ inverted.IndexView = (*shardView)(nil)

func newShardView(s *Shard, props map[string]reindexPropView) *shardView {
	return &shardView{shard: s, store: s.store, props: props, served: map[string]*lsmkv.Bucket{}, drained: make(chan struct{})}
}

func (v *shardView) Tokenization(propName, schemaTokenization string) string {
	if pv, ok := v.props[propName]; ok {
		return pv.tokenization
	}
	return schemaTokenization
}

func (v *shardView) RangeableReady(prop *models.Property) bool {
	name := helpers.BucketRangeableFromPropNameLSM(prop.Name)
	if b, ok := v.served[name]; ok {
		return b != nil
	}
	return inverted.HasRangeableIndex(prop) && v.Bucket(name) != nil
}

func (v *shardView) FallbackToSearchable() bool {
	return v.shard.isFallbackToSearchable()
}

func (v *shardView) servesBlockmax(propName string) bool {
	b := v.Bucket(helpers.BucketSearchableFromPropNameLSM(propName))
	return b != nil && b.Strategy() == lsmkv.StrategyInverted
}

func (v *shardView) Bucket(name string) *lsmkv.Bucket {
	if b, ok := v.served[name]; ok {
		return b
	}
	return v.store.Bucket(name)
}

// AcquireBucketForRead needs no pin for a served index: the view's reference holds off its retire.
func (v *shardView) AcquireBucketForRead(name string) (*lsmkv.Bucket, func()) {
	if b, ok := v.served[name]; ok {
		return b, func() {}
	}
	return v.store.AcquireBucketForRead(name)
}

func (s *Shard) loadView() *shardView {
	if v := s.view.current.Load(); v != nil {
		return v
	}
	return newShardView(s, nil)
}

func (s *Shard) acquireView() *shardView {
	for {
		v := s.view.current.Load()
		if v == nil {
			return newShardView(s, nil)
		}
		v.refs.Add(1)
		if s.view.current.Load() == v {
			return v
		}
		v.release()
	}
}

func (v *shardView) release() {
	v.refs.Add(-1)
	v.tryDrain()
}

func (v *shardView) tryDrain() {
	for v != nil {
		if !v.superseded.Load() || v.refs.Load() > 0 {
			return
		}
		if p := v.prev.Load(); p != nil && !p.isDrained.Load() {
			return
		}
		if !v.isDrained.CompareAndSwap(false, true) {
			return
		}
		v.prev.Store(nil)
		close(v.drained)
		v = v.next.Load()
	}
}

func (s *Shard) publishView(next *shardView) {
	cur := s.view.current.Load()
	next.prev.Store(cur)
	if cur != nil {
		cur.next.Store(next)
	}
	s.view.current.Store(next)
	if cur != nil {
		cur.superseded.Store(true)
		cur.tryDrain()
	}
}

func viewProperty(prop *models.Property, pv reindexPropView, ok bool) *models.Property {
	if !ok {
		return prop
	}
	q := *prop
	filterable, searchable, rangeable := pv.on[indexTypeFilterable], pv.on[indexTypeSearchable], pv.on[indexTypeRangeable]
	q.IndexFilterable, q.IndexSearchable, q.IndexRangeFilters = &filterable, &searchable, &rangeable
	q.Tokenization = pv.tokenization
	if pv.blockmax {
		blockmax := true
		q.SearchableBlockmax = &blockmax
	}
	return &q
}

// readOnlyClass lays this view's flags and tokenization over the class, so they always match its folders.
func (v *shardView) readOnlyClass(name string) *models.Class {
	c := v.shard.index.getSchema.ReadOnlyClass(name)
	if c == nil || len(v.props) == 0 || name != v.shard.index.Config.ClassName.String() {
		return c
	}
	out := *c
	out.Properties = make([]*models.Property, len(c.Properties))
	for i, p := range c.Properties {
		pv, governed := v.props[p.Name]
		out.Properties[i] = viewProperty(p, pv, governed)
	}
	return &out
}

type viewSchema struct {
	schemaUC.SchemaGetter
	view *shardView
}

func (s viewSchema) ReadOnlyClass(name string) *models.Class { return s.view.readOnlyClass(name) }

func (s *Shard) withViewIndexes(prop *models.Property) *models.Property {
	pv, ok := s.loadView().props[prop.Name]
	return viewProperty(prop, pv, ok)
}

func (s *Shard) servedIndexName(propName, indexType string) string {
	return reindexBucketName(propName, indexType, s.loadView().props[propName].gen[indexType])
}

func (s *Shard) loadReindexView(loading *models.Class, keep map[string]bool) (*models.Class, error) {
	class, props, err := s.readReindexView()
	if err != nil {
		return nil, fmt.Errorf("read reindex state: %w", err)
	}
	if class == nil {
		class = loading
	}
	for _, prop := range class.Properties {
		for _, t := range reindexIndexTypes {
			if err := s.refuseMissingServedFolder(prop.Name, t, props[prop.Name]); err != nil {
				return nil, err
			}
		}
	}
	s.sweepUnnamedIndexFolders(class, props, keep)
	s.view.current.Store(newShardView(s, props))
	return class, nil
}

// sweepUnnamedIndexFolders deletes what a crash before a retire or an unloaded index-off left; it skips every folder
// the view names or keeps, so it never deletes one the load opened.
func (s *Shard) sweepUnnamedIndexFolders(class *models.Class, props map[string]reindexPropView, keep map[string]bool) {
	entries, err := os.ReadDir(s.pathLSM())
	if err != nil {
		s.index.logger.WithField("action", "reindex_load_sweep").Errorf("cannot list the shard's folders: %v", err)
		return
	}
	named := namedIndexFolders(class, props)
	failed, first := 0, error(nil)
	for _, e := range entries {
		if !e.IsDir() || named[e.Name()] || keep[e.Name()] || !isIndexFolderOf(class, e.Name()) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(s.pathLSM(), e.Name())); err != nil {
			failed, first = failed+1, cmp.Or(first, err)
		}
	}
	if failed > 0 {
		s.index.logger.WithField("action", "reindex_load_sweep").WithField("shard", s.name).WithField("failed", failed).
			Errorf("cannot delete %d index folders no view names: %v", failed, first)
	}
}

func namedIndexFolders(class *models.Class, props map[string]reindexPropView) map[string]bool {
	named := map[string]bool{}
	for _, prop := range class.Properties {
		pv, governed := props[prop.Name]
		for _, t := range reindexIndexTypes {
			switch {
			case governed && pv.on[t]:
				named[reindexBucketName(prop.Name, t, pv.gen[t])] = true
			case !governed && classIndexOn(prop, t):
				named[reindexBucketName(prop.Name, t, 0)] = true
			}
		}
		for _, st := range pv.staged {
			for _, t := range st.target.indexTypes {
				named[reindexBucketName(prop.Name, t, st.gen)] = true
			}
		}
	}
	return named
}

func isIndexFolderOf(class *models.Class, name string) bool {
	if prop, rest, ok := strings.Cut(strings.TrimPrefix(name, "property_"), "."); ok {
		return strings.HasPrefix(name, "property_") && strings.HasPrefix(rest, "gen") &&
			slices.ContainsFunc(class.Properties, func(p *models.Property) bool { return p.Name == prop })
	}
	for _, prop := range class.Properties {
		for _, t := range reindexIndexTypes {
			if plain := reindexBucketName(prop.Name, t, 0); name == plain || isSidecarDirOf(name, plain) {
				return true
			}
		}
	}
	return false
}

// A build that cannot open fails the load when any build here has a started unit, since writes must reach its kept
// folder.
func (s *Shard) finishViewLoad(ctx context.Context, class *models.Class) error {
	s.view.mu.Lock()
	defer s.view.mu.Unlock()
	cur := s.loadView()
	next := newShardView(s, cur.props)
	var opened []string
	if err := s.resolveServed(ctx, class, next, &opened); err != nil {
		s.closeUnpublished(opened)
		return err
	}
	served := len(opened)
	if _, err := s.resolveStaged(ctx, class, cur, next, &opened); err != nil {
		if taskID, started := startedUnitTask(next); started {
			s.closeUnpublished(opened)
			var se *stagingError
			if errors.As(err, &se) {
				taskID = se.taskID
			}
			return fmt.Errorf("open the build folders of reindex task %s: %w; "+
				"if a folder stays unopenable, cancel the task", taskID, err)
		}
		s.closeUnpublished(opened[served:])
		next.staged = nil
		s.index.buildOpenWarnings().WithSampling(func(l logrus.FieldLogger) {
			l.WithField("shard", s.name).Warnf("cannot open a build folder at load, the refresh loop retries: %v", err)
		})
		s.notifyViewRefresh()
	}
	s.publishView(next)
	return nil
}

func startedUnitTask(v *shardView) (string, bool) {
	for _, pv := range v.props {
		for _, st := range pv.staged {
			if st.unitStarted {
				return st.taskID, true
			}
		}
	}
	return "", false
}

func (s *Shard) refuseMissingServedFolder(prop, indexType string, pv reindexPropView) error {
	if !pv.on[indexType] || pv.gen[indexType] == 0 {
		return nil
	}
	name := reindexBucketName(prop, indexType, pv.gen[indexType])
	if _, err := os.Stat(filepath.Join(s.pathLSM(), name)); !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	holds, err := s.holdsObjects()
	if err != nil {
		return fmt.Errorf("property %q %s index: served folder %q is missing and the shard's objects cannot be listed: %w",
			prop, indexType, name, err)
	}
	if !holds {
		return nil
	}
	return fmt.Errorf("property %q %s index: served folder %q is missing", prop, indexType, name)
}

// Only a missing objects folder means no objects: any other read error could hide objects an empty index would miss.
func (s *Shard) holdsObjects() (bool, error) {
	entries, err := os.ReadDir(filepath.Join(s.pathLSM(), helpers.ObjectsBucketLSM))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(entries, func(e os.DirEntry) bool {
		return filepath.Ext(e.Name()) == ".db" || filepath.Ext(e.Name()) == ".wal"
	}), nil
}

var (
	errViewNotReady = errors.New("a folder the view names is still being retired")
	errViewsClosed  = errors.New("the shard closed")
)

type stagingError struct {
	taskID string
	err    error
}

func (e *stagingError) Error() string { return e.err.Error() }
func (e *stagingError) Unwrap() error { return e.err }

func (s *Shard) refreshView(ctx context.Context) error {
	s.view.mu.Lock()
	defer s.view.mu.Unlock()
	if s.view.closed {
		return nil
	}
	err := s.refreshViewLocked(ctx)
	s.view.wait.noteRefresh(err)
	return err
}

func (s *Shard) refreshViewLocked(ctx context.Context) error {
	class, props, err := s.readReindexView()
	if err != nil {
		return fmt.Errorf("read reindex state: %w", err)
	}
	if class == nil {
		return nil
	}
	cur := s.loadView()
	next := newShardView(s, props)
	var opened []string
	if err := s.resolveServed(ctx, class, next, &opened); err != nil {
		s.closeUnpublished(opened)
		return err
	}
	ready, err := s.resolveStaged(ctx, class, cur, next, &opened)
	if err != nil {
		s.closeUnpublished(opened)
		return err
	}
	if !sameView(cur, next) {
		s.publishView(next)
		s.retireBuckets(replacedBuckets(cur, next), cur)
	}
	if !ready {
		return errViewNotReady
	}
	return nil
}

func (s *Shard) resolveServed(ctx context.Context, class *models.Class, next *shardView, opened *[]string) error {
	owned := ownedPlainNames(class, next.props)
	for _, prop := range class.Properties {
		pv, governed := next.props[prop.Name]
		if !governed {
			for _, t := range reindexIndexTypes {
				if plain := reindexBucketName(prop.Name, t, 0); !classIndexOn(prop, t) && !owned[plain] {
					next.served[plain] = nil
				}
			}
			if err := s.openBucketNeeds(ctx, s.propertyBucketNeeds(prop, nil, s.makeDefaultBucketOptions), opened); err != nil {
				return err
			}
			continue
		}
		for _, t := range reindexIndexTypes {
			plain := reindexBucketName(prop.Name, t, 0)
			if !pv.on[t] {
				if !owned[plain] {
					next.served[plain] = nil
				}
				continue
			}
			name := reindexBucketName(prop.Name, t, pv.gen[t])
			if s.retirePending(name) {
				return errViewNotReady
			}
			if s.store.Bucket(name) == nil {
				if err := s.refuseMissingServedFolder(prop.Name, t, pv); err != nil {
					return err
				}
				opts := s.propertyIndexOptions(viewProperty(prop, pv, true), t, s.makeDefaultBucketOptions)
				if err := s.store.CreateOrLoadBucket(ctx, name, opts...); err != nil {
					return fmt.Errorf("open served folder %q: %w", name, err)
				}
				*opened = append(*opened, name)
			}
			if pv.gen[t] > 0 {
				next.served[plain] = s.store.Bucket(name)
			}
		}
	}
	return nil
}

// Before v1.35.20 a property's index folder could be another property's plain name, which an off index must not hide.
func ownedPlainNames(class *models.Class, props map[string]reindexPropView) map[string]bool {
	owned := map[string]bool{}
	for _, prop := range class.Properties {
		pv, governed := props[prop.Name]
		for _, t := range reindexIndexTypes {
			if (governed && pv.on[t]) || (!governed && classIndexOn(prop, t)) {
				owned[reindexBucketName(prop.Name, t, 0)] = true
			}
		}
	}
	return owned
}

func (s *Shard) openBucketNeeds(ctx context.Context, needs []bucketNeed, opened *[]string) error {
	for _, need := range needs {
		if s.store.Bucket(need.name) != nil {
			continue
		}
		if s.retirePending(need.name) {
			return errViewNotReady
		}
		if err := s.openBucketNeed(ctx, need); err != nil {
			return fmt.Errorf("open %q: %w", need.name, err)
		}
		*opened = append(*opened, need.name)
	}
	return nil
}

func withIndexOn(prop *models.Property, indexType string) *models.Property {
	on := true
	q := *prop
	switch indexType {
	case indexTypeSearchable:
		q.IndexSearchable = &on
	case indexTypeRangeable:
		q.IndexRangeFilters = &on
	default:
		q.IndexFilterable = &on
	}
	return &q
}

func (s *Shard) openBuildLengthAndNull(ctx context.Context, prop *models.Property, indexType string, opened *[]string) error {
	needs := slices.DeleteFunc(s.propertyBucketNeeds(withIndexOn(prop, indexType), nil, s.makeDefaultBucketOptions), func(n bucketNeed) bool {
		return n.kind != bucketNeedNull && n.kind != bucketNeedLength
	})
	return s.openBucketNeeds(ctx, needs, opened)
}

func (s *Shard) resolveStaged(ctx context.Context, class *models.Class, cur, next *shardView, opened *[]string,
) (ready bool, err error) {
	ready = true
	named := map[string]bool{}
	for _, prop := range class.Properties {
		for _, st := range next.props[prop.Name].staged {
			for _, t := range st.target.indexTypes {
				b := &stagedBuild{
					taskID: st.taskID, gen: st.gen, prop: prop.Name, indexType: t,
					name: reindexBucketName(prop.Name, t, st.gen),
				}
				named[b.name] = true
				i := slices.IndexFunc(cur.staged, func(o *stagedBuild) bool { return o.name == b.name })
				switch {
				case i >= 0 && cur.staged[i].taskID == b.taskID && !s.view.emptying[b.name]:
					next.staged = append(next.staged, cur.staged[i])
				case i >= 0 || s.retirePending(b.name):
					ready = false
				default:
					if err := s.openStagedBuild(ctx, prop, next, st, b); err != nil {
						return false, &stagingError{taskID: st.taskID, err: err}
					}
					*opened = append(*opened, b.name)
					next.staged = append(next.staged, b)
					if err := s.openBuildLengthAndNull(ctx, prop, t, opened); err != nil {
						return false, &stagingError{taskID: st.taskID, err: err}
					}
				}
			}
		}
	}
	s.dropUnstagedResets(named)
	return ready, nil
}

// A reset build no longer staged is never reopened, so once its retire shut it down nothing else empties its folder.
func (s *Shard) dropUnstagedResets(named map[string]bool) {
	for name := range s.view.emptying {
		if named[name] || s.retirePending(name) || s.store.Bucket(name) != nil {
			continue
		}
		if err := s.emptyBuildFolder(name, true); err != nil {
			s.index.logger.WithField("action", "reindex_reset").WithField("bucket", name).
				Errorf("cannot delete a build no longer staged, the next load deletes it: %v", err)
		}
		delete(s.view.emptying, name)
	}
}

func (s *Shard) openStagedBuild(ctx context.Context, prop *models.Property, next *shardView, st reindexStaged,
	b *stagedBuild,
) error {
	if s.store.Bucket(b.name) != nil {
		return fmt.Errorf("build folder %q is open outside the view", b.name)
	}
	switch reset := s.view.emptying[b.name]; {
	case reset || !st.unitStarted:
		if err := s.emptyBuildFolder(b.name, reset); err != nil {
			return err
		}
		delete(s.view.emptying, b.name)
	default:
		b.dirty.Store(true)
	}
	target := viewProperty(prop, next.props[prop.Name], true)
	if st.target.tokenization != "" {
		target.Tokenization = st.target.tokenization
	}
	blockmax := st.target.blockmax
	if served := next.Bucket(helpers.BucketSearchableFromPropNameLSM(prop.Name)); !blockmax && served != nil {
		blockmax = served.Strategy() == lsmkv.StrategyInverted
	}
	target.SearchableBlockmax = &blockmax
	opts := append(s.propertyIndexOptions(target, b.indexType, s.makeDefaultBucketOptions),
		lsmkv.WithKeepLevelCompaction(true), lsmkv.WithKeepTombstones(true), lsmkv.WithKeepSegmentsInMemory(false))
	if err := s.store.CreateOrLoadBucket(ctx, b.name, opts...); err != nil {
		return fmt.Errorf("open build folder %q: %w", b.name, err)
	}
	b.bucket = s.store.Bucket(b.name)
	strategy, err := stagedStrategy(s.index.Config.ClassName.String(), target, st, b)
	if err != nil {
		return err
	}
	// The class flag stays off until the flip, and the analyzer skips an index whose flag is off.
	b.target, b.strategy = withIndexOn(target, b.indexType), strategy
	namer := func(string) string { return b.name }
	armed := armedMirror{props: map[string]struct{}{prop.Name: {}}, buckets: map[string]*lsmkv.Bucket{prop.Name: b.bucket}}
	b.add, b.del = strategy.MakeAddCallback(namer, armed), strategy.MakeDeleteCallback(namer, armed)
	return nil
}

// A reset moves the folder aside first, as a load keeps a started unit's folder and must never find it half deleted.
func (s *Shard) emptyBuildFolder(name string, reset bool) error {
	dir := filepath.Join(s.pathLSM(), name)
	if !reset {
		if err := os.RemoveAll(dir); err != nil {
			return fmt.Errorf("empty build folder %q: %w", name, err)
		}
		return nil
	}
	gone := dir + reindexResetSuffix
	if err := os.Rename(dir, gone); err != nil {
		return fmt.Errorf("move aside build folder %q: %w", name, err)
	}
	if err := os.RemoveAll(gone); err != nil {
		s.index.logger.WithField("action", "reindex_reset").WithField("dir", gone).
			Errorf("cannot delete a reset build folder, the next load deletes it: %v", err)
	}
	return nil
}

func stagedStrategy(className string, target *models.Property, st reindexStaged, b *stagedBuild,
) (MigrationStrategy, error) {
	gen, props := int(b.gen), []string{b.prop}
	switch st.target.migrationType {
	case ReindexTypeChangeTokenization, ReindexTypeChangeTokenizationFilterable, ReindexTypeChangeTokenizationSearchable:
		if b.indexType == indexTypeFilterable {
			return &FilterableRetokenizeStrategy{
				propName: b.prop, targetTokenization: target.Tokenization,
				className: className, generation: gen,
			}, nil
		}
		return &SearchableRetokenizeStrategy{
			propName: b.prop, targetTokenization: target.Tokenization,
			className: className, bucketStrategy: b.bucket.Strategy(), generation: gen,
		}, nil
	case ReindexTypeEnableFilterable:
		return &EnableFilterableStrategy{propNames: props, generation: gen}, nil
	case ReindexTypeEnableSearchable:
		return &EnableSearchableStrategy{propNames: props, generation: gen}, nil
	case ReindexTypeEnableRangeable, ReindexTypeRepairRangeable:
		return &FilterableToRangeableStrategy{propNames: props, generation: gen}, nil
	case ReindexTypeChangeAlgorithm:
		return &MapToBlockmaxStrategy{generation: gen}, nil
	case ReindexTypeRebuildSearchable:
		return &RebuildSearchableStrategy{propNames: props, generation: gen}, nil
	case ReindexTypeRepairFilterable:
		return &RoaringSetRefreshStrategy{generation: gen}, nil
	default:
		return nil, fmt.Errorf("build %q: unknown migration type %q", b.name, st.target.migrationType)
	}
}

func (s *Shard) writeStaged(v *shardView, object, prev *storobj.Object, docID, prevDocID uint64) error {
	for _, b := range v.staged {
		if prev != nil {
			if err := s.mirrorStaged(b, prev, prevDocID, b.del); err != nil {
				return err
			}
		}
		if object != nil {
			if err := s.mirrorStaged(b, object, docID, b.add); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Shard) mirrorStaged(b *stagedBuild, obj *storobj.Object, docID uint64,
	write func(*Shard, uint64, *inverted.Property) error,
) error {
	props, err := s.analyzeForBuild(b, obj)
	if err != nil {
		return err
	}
	for i := range props {
		if err := write(s, docID, &props[i]); err != nil {
			return fmt.Errorf("write into build %q: %w", b.name, err)
		}
	}
	return nil
}

// analyzeForBuild uses the settings served once b switches, not the class's, which an earlier run may differ from.
func (s *Shard) analyzeForBuild(b *stagedBuild, obj *storobj.Object) ([]inverted.Property, error) {
	className := s.index.Config.ClassName.String()
	c := s.index.getSchema.ReadOnlyClass(className)
	if c == nil {
		return nil, fmt.Errorf("analyze for build %q: class %s not in schema", b.name, className)
	}
	schemaMap, _, err := s.analyzeObjectCommon(obj, c)
	if err != nil {
		return nil, fmt.Errorf("analyze for build %q: %w", b.name, err)
	}
	analyzer := inverted.NewAnalyzerWithRawValues(s.isFallbackToSearchable, className)
	props, _, err := analyzer.Object(schemaMap, []*models.Property{b.target}, obj.ID())
	if err != nil {
		return nil, fmt.Errorf("analyze for build %q: %w", b.name, err)
	}
	return slices.DeleteFunc(props, func(p inverted.Property) bool { return p.Name != b.prop }), nil
}

const (
	reindexBuildSuffix = ".build"
	reindexResetSuffix = ".gone"
)

// started runs before the scan; after it, a relaunch resets builds that may hold an earlier attempt's scan. The scan
// waits until no write that loaded a view without the builds still runs.
func (s *Shard) ReindexBuild(ctx context.Context, taskID string, gen uint64, prop string,
	started func(context.Context) error,
) error {
	builds, err := s.awaitStagedBuilds(ctx, taskID, gen, prop)
	if err != nil {
		return err
	}
	if err := started(ctx); err != nil {
		return err
	}
	if builds, err = s.resetDirtyBuilds(ctx, builds, taskID, gen, prop); err != nil {
		return err
	}
	v := s.acquireView()
	defer v.release()
	for _, b := range builds {
		if !slices.Contains(v.staged, b) {
			return fmt.Errorf("build %q is no longer staged", b.name)
		}
	}
	if prev := v.prev.Load(); prev != nil {
		select {
		case <-prev.drained:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for _, b := range builds {
		if b.scanned.Load() {
			continue
		}
		if err := s.scanIntoBuild(ctx, b); err != nil {
			return fmt.Errorf("build %q: %w", b.name, err)
		}
		// Only after the last prepend, which refuses a bucket that has it.
		if b.indexType == indexTypeRangeable && s.index.Config.keepRangeableInMemory(prop) {
			if err := b.bucket.RebuildRangeableSegmentInMemory(ctx); err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return fmt.Errorf("build %q: %w: %w", b.name, ctxErr, err)
				}
				s.index.logger.WithField("action", "reindex_build").WithField("property", prop).WithField("bucket", b.name).
					Errorf("rangeable in-memory rebuild failed, serving from disk: %v", err)
			}
		}
		b.scanned.Store(true)
	}
	return nil
}

// It runs before the scan acquires a view, which the retire would wait for. It relies on the scheduler running at most
// one attempt of a task per process, so no other attempt scans into these builds meanwhile.
func (s *Shard) resetDirtyBuilds(ctx context.Context, builds []*stagedBuild, taskID string, gen uint64, prop string,
) ([]*stagedBuild, error) {
	s.view.mu.Lock()
	reset := false
	for _, b := range builds {
		if b.dirty.Load() && !b.scanned.Load() {
			if s.view.emptying == nil {
				s.view.emptying = map[string]bool{}
			}
			s.view.emptying[b.name], reset = true, true
		}
	}
	s.view.mu.Unlock()
	if !reset {
		return builds, nil
	}
	return s.awaitStagedBuilds(ctx, taskID, gen, prop)
}

func (s *Shard) scanIntoBuild(ctx context.Context, b *stagedBuild) error {
	name := b.name + reindexBuildSuffix
	dir := filepath.Join(s.pathLSM(), name)
	if s.store.Bucket(name) != nil {
		if err := s.store.ShutdownBucket(context.Background(), name); err != nil {
			return fmt.Errorf("close stale scratch: %w", err)
		}
	}
	if err := os.RemoveAll(dir); err != nil {
		return fmt.Errorf("empty scratch: %w", err)
	}
	if err := s.store.CreateOrLoadBucket(ctx, name, s.makeDefaultBucketOptions(b.strategy.TargetStrategy(),
		lsmkv.WithKeepSegmentsInMemory(false))...); err != nil {
		return fmt.Errorf("open scratch: %w", err)
	}
	defer func() {
		if s.store.Bucket(name) != nil {
			if err := s.store.ShutdownBucket(context.Background(), name); err != nil {
				s.index.logger.WithField("action", "reindex_build").WithField("bucket", name).
					Errorf("cannot close the scan scratch: %v", err)
			}
		}
		if err := os.RemoveAll(dir); err != nil {
			s.scratchDropSampler.WithSampling(func(l logrus.FieldLogger) {
				l.WithField("action", "reindex_build").WithField("dir", dir).
					Errorf("cannot delete the scan scratch: %v", err)
			})
		}
	}()
	scratch := s.store.Bucket(name)
	if err := s.scanObjects(ctx, b, scratch); err != nil {
		return err
	}
	if err := scratch.FlushAndSwitch(); err != nil {
		return fmt.Errorf("flush scratch: %w", err)
	}
	// Not ctx: a failed close keeps the folder claimed and drops the store entry, so nothing retries it.
	if err := s.store.ShutdownBucket(context.Background(), name); err != nil {
		return fmt.Errorf("close scratch: %w", err)
	}
	b.dirty.Store(true)
	if err := b.bucket.PrependSegmentsFromBucket(ctx, dir); err != nil {
		return fmt.Errorf("place the scan under live writes: %w", err)
	}
	return b.bucket.FlushAndSwitch()
}

// scanObjects has no time filter: update times are on the coordinator's clock, not this node's.
func (s *Shard) scanObjects(ctx context.Context, b *stagedBuild, scratch *lsmkv.Bucket) error {
	objects, release := s.store.AcquireBucketForRead(helpers.ObjectsBucketLSM)
	if objects == nil {
		return fmt.Errorf("objects bucket: %w", lsmkv.ErrBucketNotFound)
	}
	defer release()
	c := objects.Cursor()
	defer c.Close()
	className := s.index.Config.ClassName.String()
	for k, val := c.First(); k != nil; k, val = c.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		obj, err := storobj.FromBinaryDisk(val, className)
		if err != nil {
			return fmt.Errorf("decode object: %w", err)
		}
		props, err := s.analyzeForBuild(b, obj)
		if err != nil {
			return err
		}
		for _, p := range props {
			if err := b.strategy.WriteToReindexBucket(s, scratch, obj.DocID, p); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Shard) closeUnpublished(names []string) {
	for _, name := range names {
		if err := s.store.ShutdownBucket(context.Background(), name); err != nil {
			s.index.logger.WithField("action", "reindex_refresh").WithField("bucket", name).
				Errorf("cannot close a folder a failed refresh opened: %v", err)
		}
	}
}

func replacedBuckets(cur, next *shardView) []*lsmkv.Bucket {
	names := slices.Collect(maps.Keys(cur.served))
	for plain := range next.served {
		if _, ok := cur.served[plain]; !ok {
			names = append(names, plain)
		}
	}
	kept := map[*lsmkv.Bucket]bool{}
	for _, plain := range names {
		kept[next.Bucket(plain)] = true
	}
	for _, b := range next.staged {
		kept[b.bucket] = true
	}
	var out []*lsmkv.Bucket
	for _, plain := range names {
		if b := cur.Bucket(plain); b != nil && !kept[b] {
			out = append(out, b)
		}
	}
	for _, b := range cur.staged {
		if !kept[b.bucket] {
			out = append(out, b.bucket)
		}
	}
	return out
}

func (s *Shard) retirePending(name string) bool {
	s.view.retireMu.Lock()
	defer s.view.retireMu.Unlock()
	_, ok := s.view.retiring[filepath.Join(s.store.GetDir(), name)]
	return ok
}

func (s *Shard) retireBuckets(buckets []*lsmkv.Bucket, replaced *shardView) {
	if len(buckets) == 0 {
		return
	}
	s.view.retireMu.Lock()
	if s.view.retiring == nil {
		s.view.retiring = map[string]struct{}{}
	}
	for _, b := range buckets {
		s.view.retiring[b.GetDir()] = struct{}{}
	}
	s.view.retireMu.Unlock()
	s.view.retires.Add(1)
	enterrors.GoWrapper(func() {
		defer s.view.retires.Done()
		select {
		case <-replaced.drained:
			for _, b := range buckets {
				s.retireBucket(b)
			}
		case <-s.shutCtx.Done():
		}
		s.view.retireMu.Lock()
		for _, b := range buckets {
			delete(s.view.retiring, b.GetDir())
		}
		s.view.retireMu.Unlock()
		s.notifyViewRefresh()
	}, s.index.logger)
}

func (s *Shard) retireBucket(b *lsmkv.Bucket) {
	dir := b.GetDir()
	log := s.index.logger.WithField("action", "reindex_retire").WithField("dir", dir)
	if err := s.store.ShutdownBucket(context.Background(), filepath.Base(dir)); err != nil {
		log.Errorf("cannot shut down a replaced index: %v", err)
		return
	}
	s.view.mu.Lock()
	reset := s.view.emptying[filepath.Base(dir)]
	s.view.mu.Unlock()
	if reset {
		return
	}
	if err := os.RemoveAll(dir); err != nil {
		log.Errorf("cannot delete a replaced index: %v", err)
	}
}

func (s *Shard) closeViews() {
	s.view.mu.Lock()
	s.view.closed = true
	s.view.mu.Unlock()
	s.view.wait.wake()
	s.view.retires.Wait()
}

func (s *Shard) notifyViewRefresh() {
	s.index.db.reindexRefresher().notify(s.index.Config.ClassName.String(), []string{s.name})
}

type shardViewState struct {
	current atomic.Pointer[shardView]

	mu       sync.Mutex
	closed   bool
	emptying map[string]bool

	retireMu sync.Mutex
	retiring map[string]struct{}
	retires  sync.WaitGroup

	wait stagingWait
}

type stagingWait struct {
	mu           sync.Mutex
	changed      chan struct{}
	failingTask  string
	failingSince time.Time
	failingErr   error
	waiting      map[string]int
}

func (w *stagingWait) noteRefresh(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var se *stagingError
	switch {
	case !errors.As(err, &se):
		w.failingTask, w.failingErr = "", nil
	case se.taskID != w.failingTask:
		w.failingTask, w.failingSince, w.failingErr = se.taskID, time.Now(), se.err
	default:
		w.failingErr = se.err
	}
	w.wakeLocked()
}

func (w *stagingWait) wake() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.wakeLocked()
}

func (w *stagingWait) wakeLocked() {
	if w.changed != nil {
		close(w.changed)
		w.changed = nil
	}
}

func (w *stagingWait) check(taskID string, limit time.Duration) (<-chan struct{}, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.changed == nil {
		w.changed = make(chan struct{})
	}
	if w.failingTask == taskID && time.Since(w.failingSince) >= limit {
		return w.changed, fmt.Errorf("cannot open the build folder for %s: %w", limit, w.failingErr)
	}
	return w.changed, nil
}

func (w *stagingWait) addWaiter(taskID string, delta int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.waiting == nil {
		w.waiting = map[string]int{}
	}
	if w.waiting[taskID] += delta; w.waiting[taskID] <= 0 {
		delete(w.waiting, taskID)
	}
}

func (w *stagingWait) waitingTasks() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, 0, len(w.waiting))
	for id := range w.waiting {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (s *Shard) awaitStagedBuilds(ctx context.Context, taskID string, gen uint64, prop string,
) ([]*stagedBuild, error) {
	limit := s.index.db.config.ReindexStagingFailureTimeout
	if limit <= 0 {
		limit = config.DefaultReindexStagingFailureTimeout
	}
	s.view.wait.addWaiter(taskID, 1)
	defer s.view.wait.addWaiter(taskID, -1)
	s.notifyViewRefresh()
	for {
		changed, stagingErr := s.view.wait.check(taskID, limit)
		var builds []*stagedBuild
		s.view.mu.Lock()
		closed := s.view.closed
		for _, b := range s.loadView().staged {
			if b.taskID == taskID && b.gen == gen && b.prop == prop && !s.view.emptying[b.name] {
				builds = append(builds, b)
			}
		}
		s.view.mu.Unlock()
		if closed {
			return nil, fmt.Errorf("shard %q: %w", s.name, errViewsClosed)
		}
		if len(builds) > 0 {
			return builds, nil
		}
		if stagingErr != nil {
			return nil, stagingErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}
