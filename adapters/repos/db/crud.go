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
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/adapters/repos/db/refcache"
	"github.com/weaviate/weaviate/entities/additional"
	"github.com/weaviate/weaviate/entities/errorcompounder"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/multi"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

func (db *DB) PutObject(ctx context.Context, obj *models.Object,
	vector []float32, vectors map[string][]float32, multivectors map[string][][]float32,
	repl *additional.ReplicationProperties,
	schemaVersion uint64,
) error {
	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return err
	}

	object := storobj.FromObject(obj, vector, vectors, multivectors)
	idx := db.GetIndex(ctx, object.Class())
	if idx == nil {
		return fmt.Errorf("import into non-existing index for %s", object.Class())
	}

	if err := idx.putObject(ctx, object, repl, obj.Tenant, schemaVersion); err != nil {
		return fmt.Errorf("import into index %s: %w", idx.ID(), err)
	}

	return nil
}

// DeleteObject from of a specific class giving its ID
func (db *DB) DeleteObject(ctx context.Context, class string, id strfmt.UUID,
	deletionTime time.Time, repl *additional.ReplicationProperties, tenant string, schemaVersion uint64,
) error {
	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return err
	}

	idx := db.GetIndex(ctx, schema.ClassName(class))
	if idx == nil {
		return fmt.Errorf("delete from non-existing index for %s", class)
	}

	err := idx.deleteObject(ctx, id, deletionTime, repl, tenant, schemaVersion)
	if err != nil {
		return fmt.Errorf("delete from index %q: %w", idx.ID(), err)
	}

	return nil
}

func (db *DB) DeleteExpiredObjects(ctx context.Context, eg *enterrors.ErrorGroupWrapper, ec errorcompounder.ErrorCompounder,
	className, deleteOnPropName string, ttlThreshold, deletionTime time.Time, countDeleted func(int32), schemaVersion uint64,
) {
	var (
		index  *Index
		exists bool
	)
	func() {
		db.indexLock.RLock()
		defer db.indexLock.RUnlock()

		index, exists = db.indices[indexID(schema.ClassName(className))]
		if exists {
			index.dropIndex.RLock()
		}
	}()

	if !exists {
		return
	}

	defer func() {
		index.dropIndex.RUnlock()
	}()

	// TODO aliszka:ttl handle graceful index close / drop
	index.IncomingDeleteObjectsExpired(ctx, eg, ec, deleteOnPropName, ttlThreshold, deletionTime, countDeleted, schemaVersion)
}

func (db *DB) MultiGet(ctx context.Context, query []multi.Identifier,
	additional additional.Properties, tenant string,
) ([]search.Result, error) {
	byIndex := map[string][]multi.Identifier{}
	// Not under indexLock: a remote owner takes its own, so two peers can deadlock.
	indices := db.copyIndices()

	for i, q := range query {
		// store original position to make assembly easier later
		q.OriginalPosition = i

		for _, index := range indices {
			if index.Config.ClassName != schema.ClassName(q.ClassName) {
				continue
			}

			queue := byIndex[index.ID()]
			queue = append(queue, q)
			byIndex[index.ID()] = queue
		}
	}

	out := make(search.Results, len(query))
	for indexID, queries := range byIndex {
		index := indices[indexID]
		indexRes, err := index.multiObjectByID(ctx, queries, tenant)
		if err != nil {
			if ctx.Err() == nil && index.beingDropped() {
				continue
			}
			return nil, fmt.Errorf("index %q: %w", indexID, err)
		}

		for i, obj := range indexRes {
			if obj == nil {
				continue
			}
			res := obj.SearchResult(additional, tenant)
			out[queries[i].OriginalPosition] = *res
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err // an entry left empty would read as a miss
	}

	return out, nil
}

// ObjectByID returns the first object ObjectsByID finds outside every namespace.
//
// @warning: this function is deprecated by Object()
func (db *DB) ObjectByID(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	tenant string,
) (*search.Result, error) {
	results, err := db.ObjectsByID(ctx, id, props, additional, tenant, "")
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, nil
	}
	return &results[0], nil
}

// ObjectsByID returns every object with the given id in the collections of
// namespace, "" meaning those outside any namespace. Without a tenant it skips
// multi-tenant collections.
func (db *DB) ObjectsByID(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	tenant, namespace string,
) (search.Results, error) {
	return db.objectsByID(ctx, id, props, additional, tenant, namespace, nil)
}

// ObjectsByIDWithClassCheck calls check before each eligible collection read.
// A false result skips that collection.
func (db *DB) ObjectsByIDWithClassCheck(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	tenant, namespace string, check func(class string) (bool, error),
) (search.Results, error) {
	return db.objectsByID(ctx, id, props, additional, tenant, namespace, check)
}

func (db *DB) objectsByID(ctx context.Context, id strfmt.UUID,
	props search.SelectProperties, additional additional.Properties,
	tenant, namespace string, check func(class string) (bool, error),
) (search.Results, error) {
	var result []*storobj.Object
	// TODO: Search in parallel, rather than sequentially or this will be
	// painfully slow on large schemas
	// Not under indexLock: a replicated lookup takes it again on the local replica.
	for _, index := range db.copyIndices() {
		if index.namespace != namespace {
			continue
		}
		if tenant == "" && index.partitioningEnabled {
			// A multi-tenant collection holds nothing a lookup without a tenant can reach.
			continue
		}
		if check != nil {
			allowed, err := check(string(index.Config.ClassName))
			if err != nil {
				return nil, err
			}
			if !allowed {
				continue
			}
		}
		res, err := index.objectByID(ctx, id, props, additional, nil, tenant)
		if err != nil {
			if ctx.Err() == nil && index.beingDropped() {
				continue
			}
			switch {
			case errors.As(err, &objects.ErrMultiTenancy{}):
				return nil, objects.NewErrMultiTenancy(fmt.Errorf("search index %s: %w", index.ID(), err))
			default:
				return nil, fmt.Errorf("search index %s: %w", index.ID(), err)
			}
		}

		if res != nil {
			result = append(result, res)
		}
	}

	if result == nil {
		return nil, ctx.Err() // a cancelled caller gets no answer, never a miss
	}

	return db.ResolveReferences(ctx,
		storobj.SearchResults(result, additional, tenant), props, nil, additional, tenant)
}

// Object gets object with id from index of specified class.
func (db *DB) Object(ctx context.Context, class string, id strfmt.UUID,
	props search.SelectProperties, addl additional.Properties,
	repl *additional.ReplicationProperties, tenant string,
) (*search.Result, error) {
	idx, err := db.indexForRead(ctx, schema.ClassName(class))
	if err != nil {
		return nil, err
	}
	if idx == nil {
		return nil, nil
	}

	obj, err := idx.objectByID(ctx, id, props, addl, repl, tenant)
	if err != nil {
		var errMultiTenancy objects.ErrMultiTenancy
		switch {
		case errors.As(err, &errMultiTenancy):
			return nil, objects.NewErrMultiTenancy(fmt.Errorf("search index %s: %w", idx.ID(), err))
		default:
			return nil, fmt.Errorf("search index %s: %w", idx.ID(), err)
		}
	}
	var r *search.Result
	if obj != nil {
		r = obj.SearchResult(addl, tenant)
	}
	if r == nil {
		return nil, nil
	}
	return db.enrichRefsForSingle(ctx, r, props, addl, tenant)
}

func (db *DB) enrichRefsForSingle(ctx context.Context, obj *search.Result,
	props search.SelectProperties, additional additional.Properties, tenant string,
) (*search.Result, error) {
	res, err := refcache.NewResolver(refcache.NewCacher(db, db.logger, tenant)).
		Do(ctx, []search.Result{*obj}, props, additional)
	if err != nil {
		return nil, fmt.Errorf("resolve cross-refs: %w", err)
	}

	return &res[0], nil
}

func (db *DB) Exists(ctx context.Context, class string, id strfmt.UUID,
	repl *additional.ReplicationProperties, tenant string,
) (bool, error) {
	if class == "" {
		return db.anyExists(ctx, id, repl)
	}
	index, err := db.indexForRead(ctx, schema.ClassName(class))
	if err != nil {
		return false, err
	}
	if index == nil {
		return false, nil
	}
	return index.exists(ctx, id, repl, tenant)
}

// errLookupWithoutClass refuses a lookup naming no collection on a node with
// NAMESPACES_ENABLED. Every caller refuses such a request before it reaches the
// DB, so this error means a caller lacks that gate.
var errLookupWithoutClass = errors.New("a lookup without a class is not supported with NAMESPACES_ENABLED")

// anyExists reports whether any single-tenant collection holds id. It refuses
// with NAMESPACES_ENABLED. It must not name a collection: the caller may not be
// allowed to read it.
// A hit or failure starts no further lookup; running ones are not cancelled, as a cancelled replica read logs as failed.
func (db *DB) anyExists(ctx context.Context, id strfmt.UUID,
	repl *additional.ReplicationProperties,
) (bool, error) {
	if db.config.NamespacesEnabled {
		return false, errLookupWithoutClass
	}
	var found, failed atomic.Bool
	eg := enterrors.NewErrorGroupWrapper(db.logger)
	eg.SetLimit(_NUMCPU)
	// Not under indexLock: a replicated lookup takes it again on the local replica.
	for _, index := range db.copyIndices() {
		if found.Load() || failed.Load() {
			break
		}
		if index.partitioningEnabled {
			continue
		}
		collection := index.Config.ClassName.String()
		eg.Go(func() error {
			if found.Load() || failed.Load() {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			ok, err := index.exists(ctx, id, repl, "")
			if ok {
				found.Store(true)
				return nil
			}
			if err == nil || (ctx.Err() == nil && index.beingDropped()) {
				return nil
			}
			failed.Store(true)
			db.logger.WithField("action", "exists_any_collection").
				WithField("collection", collection).
				Warnf("look up %s without a collection: %v", id, err)
			return err
		}, collection)
	}
	err := eg.Wait()
	if found.Load() {
		return true, nil
	}
	if err == nil {
		err = ctx.Err() // a cancelled caller gets no answer, never a miss
	}
	if err != nil {
		return false, anyExistsError{err: err}
	}
	return false, nil
}

// anyExistsError hides the cause's text, which names a collection, but unwraps to it.
type anyExistsError struct{ err error }

func (e anyExistsError) Error() string {
	return "look up id without a collection: a collection could not be searched, see the server log"
}

func (e anyExistsError) Unwrap() error { return e.err }

func (db *DB) AddReference(ctx context.Context, source *crossref.RefSource, target *crossref.Ref,
	repl *additional.ReplicationProperties, tenant string, schemaVersion uint64,
) error {
	return db.Merge(ctx, objects.MergeDocument{
		Class:      source.Class.String(),
		ID:         source.TargetID,
		UpdateTime: time.Now().UnixMilli(),
		References: objects.BatchReferences{
			objects.BatchReference{
				From: source,
				To:   target,
			},
		},
	}, repl, tenant, schemaVersion)
}

func (db *DB) Merge(ctx context.Context, merge objects.MergeDocument,
	repl *additional.ReplicationProperties, tenant string, schemaVersion uint64,
) error {
	if err := db.schemaReader.WaitForUpdate(ctx, schemaVersion); err != nil {
		return err
	}

	idx := db.GetIndex(ctx, schema.ClassName(merge.Class))
	if idx == nil {
		return fmt.Errorf("merge from non-existing index for %s", merge.Class)
	}

	err := idx.mergeObject(ctx, merge, repl, tenant, schemaVersion)
	if err != nil {
		return fmt.Errorf("merge into index %s: %w", idx.ID(), err)
	}

	return nil
}
