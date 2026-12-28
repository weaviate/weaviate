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

package namespacing

import (
	"slices"
	"strings"

	"github.com/go-openapi/strfmt"

	"github.com/weaviate/weaviate/cluster/schema/local"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
)

// QualifiedName joins a namespace and a name with NamespaceSeparator. If
// namespace is empty, name is returned unchanged. Used to qualify class
// names, alias names, DB user IDs, and OIDC usernames — anything keyed by
// "<namespace>:<entity>" on namespace-enabled clusters.
func QualifiedName(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + schema.NamespaceSeparator + name
}

// NamespaceFromQualified returns the namespace portion of a qualified name
// ("<ns>:<entity>"). Names without the separator are unnamespaced and
// return "".
func NamespaceFromQualified(name string) string {
	if ns, _, ok := strings.Cut(name, schema.NamespaceSeparator); ok {
		return ns
	}
	return ""
}

// StripQualification returns the entity portion of a qualified name
// ("<ns>:<entity>") — the substring after the first namespace separator.
// Names without the separator are returned unchanged. Used at write
// boundaries that must persist a short, namespace-portable form (e.g.
// cross-reference beacons) regardless of which form the caller submitted.
func StripQualification(name string) string {
	if _, entity, ok := strings.Cut(name, schema.NamespaceSeparator); ok {
		return entity
	}
	return name
}

// IsClassified reports whether principal carries exactly one of a namespace and
// the global-operator flag. Callers apply it only on namespace-enabled clusters,
// where every authenticated principal must satisfy it.
func IsClassified(principal *models.Principal) bool {
	return principal != nil && (principal.Namespace != "") != principal.IsGlobalOperator
}

// ConfinedNamespace returns the namespace a caller's RBAC reads and writes are
// confined to, or "" when the caller is nil, a global operator whatever its
// namespace, or namespace-less. On a namespace-enabled cluster, "" for a non-nil
// caller means a global operator only because the caller already passed IsClassified.
func ConfinedNamespace(principal *models.Principal) string {
	if principal == nil || principal.IsGlobalOperator {
		return ""
	}
	return principal.Namespace
}

// KeepOwnNamespace returns a new slice of the items in a confined principal's
// namespace, dropping unnamespaced ones, so a listing's RBAC filter sees only
// the caller's own entries. An unconfined principal gets items itself.
func KeepOwnNamespace[T any](principal *models.Principal, items []T, namespaceOf func(T) string) []T {
	ns := ConfinedNamespace(principal)
	if ns == "" {
		return items
	}
	return slices.DeleteFunc(slices.Clone(items), func(item T) bool {
		return namespaceOf(item) != ns
	})
}

// QualifyRefTarget normalises a cross-reference target. Refs can't cross
// namespaces, so the source class's namespace is the authority — never the
// principal's.
//
// Returns:
//   - qualified: for authz, schema lookup, MT validation, shard routing
//   - short: for the stored beacon (portable on export/import)
//
// Rejects with `<name> is not a valid class name`:
//   - any prefix from a namespaced principal (resolver adds it for them)
//   - a prefix naming a different namespace from sourceClass
//   - an empty target, or a prefix with no class after it
//
// NS-disabled: pass-through. Centralises the policy shared by
// every reference write and by QualifyPropertyDataTypes. Callers handle an
// error from q as Qualifier describes.
func QualifyRefTarget(principal *models.Principal, q Qualifier, sourceClass, target string) (qualified, short string, err error) {
	if !q.NamespacesEnabled() {
		return target, target, nil
	}
	// Reject namespaced principals typing any prefix, and validate prefix
	// syntax for global principals (so admin typos surface a specific
	// "invalid namespace prefix" error instead of the generic mismatch one).
	if err := ValidateNamespacePrefix(principal, q.NamespacesEnabled(), target, "class"); err != nil {
		return "", "", err
	}
	return q.QualifyRefTarget(sourceClass, target)
}

// QualifyUserIDForLookup returns raw prefixed with a namespaced principal's
// namespace, and raw unchanged otherwise. It refuses a ':' in a namespaced
// principal's raw ID, since no user ID inside a namespace holds one.
func QualifyUserIDForLookup(principal *models.Principal, namespacesEnabled bool, raw string) (string, error) {
	if !namespacesEnabled || ConfinedNamespace(principal) == "" {
		return raw, nil
	}
	if err := ValidateNamespacePrefix(principal, namespacesEnabled, raw, "user"); err != nil {
		return "", err
	}
	return QualifiedName(principal.Namespace, raw), nil
}

// Resolve is the read-side entry point used everywhere a user-supplied
// class/alias name needs to become an internal class name:
//
//  1. Reject inputs whose "<namespace>:" prefix is not syntactically a valid
//     namespace name (lowercase letters/digits/hyphens, length bounds).
//  2. Uppercase the class portion of the input so storage lookups hit the
//     canonical case. UppercaseClassName preserves a leading "<namespace>:"
//     prefix verbatim and only touches the class portion.
//  3. Pass the uppercased input to q.Qualify.
//  4. Look the (possibly qualified) name up as an alias via the existing
//     in-memory resolver; if it matches an alias, return the alias target.
//
// Returns (class, qualifiedAlias, err). qualifiedAlias is the
// namespace-prefixed alias used for lookup when an alias was hit (raw for
// global principals), "" otherwise — used by the objects layer to preserve
// existing alias-aware flows. Callers handle an error from q as Qualifier
// describes.
func Resolve(principal *models.Principal, sm local.AliasReader, q Qualifier, name string) (class, qualifiedAlias string, err error) {
	if err := ValidateNamespacePrefix(principal, q.NamespacesEnabled(), name, "class"); err != nil {
		return "", "", err
	}
	qualified, err := q.Qualify(principal, schema.UppercaseClassName(name))
	if err != nil {
		return "", "", err
	}

	// Check if the qualified name is an alias
	if resolvedClass := sm.ResolveAlias(qualified); resolvedClass != "" {
		return resolvedClass, qualified, nil
	}

	// Not an alias, return the qualified name
	return qualified, "", nil
}

// QualifyClass uppercases the class portion of name and passes it to
// q.Qualify. Aliases are not resolved. It rejects a user-supplied name whose
// "<namespace>:" prefix is not syntactically valid. Callers handle an error
// from q as Qualifier describes.
func QualifyClass(principal *models.Principal, q Qualifier, name string) (string, error) {
	if err := ValidateNamespacePrefix(principal, q.NamespacesEnabled(), name, "class"); err != nil {
		return "", err
	}
	return q.Qualify(principal, schema.UppercaseClassName(name))
}

// QualifyPropertyDataTypes runs each cross-reference DataType through
// QualifyRefTarget with className as the source class, for every principal,
// so no caller can declare a reference to a class in another namespace.
// Primitive and nested-object DataTypes pass through unchanged.
//
// Mutates properties[i].DataType slices in place. No-op when namespaces are
// disabled. A namespaced principal's entries must be short names, because
// QualifyRefTarget rejects any prefix from one. Callers handle an error from
// q as Qualifier describes.
//
// Scope: top-level properties only. NestedProperty.DataType cross-refs are
// rejected upstream.
//
// # Storage-shape rule for ref-property readers
//
// After AddClass on an NS-enabled cluster, every cross-ref Property.DataType
// entry is stored qualified ("customer1:Animal"). Downstream readers must:
//   - in-memory ops (authz, schema lookup, MT validation, shard routing):
//     use the stored DataType as-is; re-qualifying produces
//     "customer1:customer1:Foo".
//   - storage-shape outputs (beacons, filter values compared against stored
//     beacons): StripQualification first so the on-disk URI stays portable.
//
// Call sites referencing the split point at this comment.
func QualifyPropertyDataTypes(
	principal *models.Principal,
	q Qualifier,
	className string,
	properties []*models.Property,
) error {
	if !q.NamespacesEnabled() {
		return nil
	}
	return walkCrossRefDataTypes(properties, func(p *models.Property) error {
		for i, dt := range p.DataType {
			if dt == "" {
				continue
			}
			qualified, _, err := QualifyRefTarget(principal, q, className, dt)
			if err != nil {
				return err
			}
			p.DataType[i] = qualified
		}
		return nil
	})
}

func walkCrossRefDataTypes(props []*models.Property, mutate func(p *models.Property) error) error {
	for _, p := range props {
		if p == nil || len(p.DataType) == 0 {
			continue
		}
		if _, ok := schema.AsPrimitive(p.DataType); ok {
			continue
		}
		if _, ok := schema.AsNested(p.DataType); ok {
			continue
		}
		if err := mutate(p); err != nil {
			return err
		}
	}
	return nil
}

// StripOwnNamespace removes the principal's own namespace prefix from name
// when present. Returns name unchanged when principal.Namespace is empty
// (global principal; also the case on NS-disabled clusters, where principals
// never carry a namespace) or when the prefix does not match (foreign prefix
// or short input). A foreign prefix is left intact so downstream
// ValidateClassName fails closed on the embedded ":".
func StripOwnNamespace(principal *models.Principal, name string) string {
	if ConfinedNamespace(principal) == "" {
		return name
	}
	return strings.TrimPrefix(name, principal.Namespace+schema.NamespaceSeparator)
}

// StripPropertyDataTypes removes the "<namespace>:" prefix from cross-ref
// Property.DataTypes in place — the graduation-restore inverse of
// [QualifyPropertyDataTypes].
func StripPropertyDataTypes(properties []*models.Property) {
	walkCrossRefDataTypes(properties, func(p *models.Property) error {
		for i, dt := range p.DataType {
			p.DataType[i] = StripQualification(dt)
		}
		return nil
	})
}

// StripClassResponse returns a shallow copy of src with the top-level Class
// name and every property/nested-property DataType entry stripped of the
// principal's own namespace prefix. Returns src unchanged when the principal
// has no namespace, so global callers (and NS-disabled clusters) get a
// pass-through. The input is never mutated: callers can safely pass cached
// schema pointers without affecting concurrent readers.
func StripClassResponse(principal *models.Principal, src *models.Class) *models.Class {
	if src == nil || ConfinedNamespace(principal) == "" {
		return src
	}
	out := *src
	out.Class = StripOwnNamespace(principal, src.Class)
	if len(src.Properties) > 0 {
		out.Properties = make([]*models.Property, len(src.Properties))
		for i, p := range src.Properties {
			out.Properties[i] = StripPropertyResponse(principal, p)
		}
	}
	return &out
}

// StripPropertyResponse returns a shallow copy of src with every DataType
// entry and nested-property DataType entry stripped of the principal's own
// namespace prefix. Primitive types (text, int, …) never carry a namespace
// prefix, so StripOwnNamespace is a no-op on them. The input is never mutated.
func StripPropertyResponse(principal *models.Principal, src *models.Property) *models.Property {
	if src == nil || ConfinedNamespace(principal) == "" {
		return src
	}
	out := *src
	out.DataType = stripDataTypes(principal, src.DataType)
	if len(src.NestedProperties) > 0 {
		out.NestedProperties = make([]*models.NestedProperty, len(src.NestedProperties))
		for i, np := range src.NestedProperties {
			out.NestedProperties[i] = stripNestedPropertyResponse(principal, np)
		}
	}
	return &out
}

func stripNestedPropertyResponse(principal *models.Principal, src *models.NestedProperty) *models.NestedProperty {
	if src == nil {
		return nil
	}
	out := *src
	out.DataType = stripDataTypes(principal, src.DataType)
	if len(src.NestedProperties) > 0 {
		out.NestedProperties = make([]*models.NestedProperty, len(src.NestedProperties))
		for i, np := range src.NestedProperties {
			out.NestedProperties[i] = stripNestedPropertyResponse(principal, np)
		}
	}
	return &out
}

func stripDataTypes(principal *models.Principal, src []string) []string {
	if len(src) == 0 {
		return src
	}
	out := make([]string, len(src))
	for i, dt := range src {
		out[i] = StripOwnNamespace(principal, dt)
	}
	return out
}

// StripAliasResponse returns a shallow copy of src with both Alias and Class
// stripped of the principal's own namespace prefix. The input is never
// mutated: callers can safely pass cached schema pointers without affecting
// concurrent readers.
func StripAliasResponse(principal *models.Principal, src *models.Alias) *models.Alias {
	if src == nil || ConfinedNamespace(principal) == "" {
		return src
	}
	out := *src
	out.Alias = StripOwnNamespace(principal, src.Alias)
	out.Class = StripOwnNamespace(principal, src.Class)
	return &out
}

// StripObjectResponseClass mutates obj.Class in place to remove the
// principal's own namespace prefix. Objects flow per-request from the
// objects manager — there are no shared pointers to protect — so in-place
// mutation is safe.
func StripObjectResponseClass(principal *models.Principal, obj *models.Object) {
	if obj == nil || ConfinedNamespace(principal) == "" {
		return
	}
	obj.Class = StripOwnNamespace(principal, obj.Class)
}

// StripRefSourceBeacon returns the RefSource as a beacon URI with the
// caller's own namespace stripped from the class. resolveNS qualifies the
// From class before the response is built, so without this the From beacon
// echoes the prefix back. Input is not mutated.
func StripRefSourceBeacon(principal *models.Principal, src *crossref.RefSource) strfmt.URI {
	if src == nil {
		return ""
	}
	if ConfinedNamespace(principal) == "" {
		return strfmt.URI(src.String())
	}
	out := *src
	out.Class = schema.ClassName(StripOwnNamespace(principal, string(src.Class)))
	return strfmt.URI(out.String())
}

// StripRefBeacon is the To-side counterpart of StripRefSourceBeacon.
// Defense in depth: the target class is already short at the call site
// (QualifyRefTarget normalises it on the write path), but a future change
// that forgets to short-form it won't leak through here. Input is not mutated.
func StripRefBeacon(principal *models.Principal, r *crossref.Ref) strfmt.URI {
	if r == nil {
		return ""
	}
	if ConfinedNamespace(principal) == "" {
		return strfmt.URI(r.String())
	}
	out := *r
	out.Class = StripOwnNamespace(principal, r.Class)
	return strfmt.URI(out.String())
}

// StripPointingTo strips the caller's own NS from each entry of the gRPC
// Reference.PointingTo field. Entries come in two shapes:
//   - Beacon URI ("weaviate://localhost/<class>/<uuid>") — populated by
//     refAggregator from MultipleRef.Beacon for the PointingTo aggregator.
//     Writes normalize beacons short, but a stray qualified one is stripped
//     here as defense in depth.
//   - Bare class name ("customer1:Animal") — populated from property.DataType
//     by the TypeAggregator path in traverser_aggregate.go. DataType is stored
//     qualified on NS clusters, so this entry IS a live leak vector.
//
// Tries crossref.Parse first; on parse failure, falls back to treating the
// entry as a bare class name and stripping own NS as a string prefix. Input
// is not mutated.
func StripPointingTo(principal *models.Principal, entries []string) []string {
	if len(entries) == 0 || ConfinedNamespace(principal) == "" {
		return entries
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		if ref, err := crossref.Parse(e); err == nil {
			ref.Class = StripOwnNamespace(principal, ref.Class)
			out[i] = ref.String()
			continue
		}
		out[i] = StripOwnNamespace(principal, e)
	}
	return out
}

// StripErrorMessage removes every occurrence of the principal's own
// "<namespace>:" prefix from msg. Returns msg unchanged when principal is
// nil or has no namespace.
func StripErrorMessage(principal *models.Principal, msg string) string {
	if ConfinedNamespace(principal) == "" {
		return msg
	}
	return strings.ReplaceAll(msg, principal.Namespace+schema.NamespaceSeparator, "")
}

// StripErrForPrincipal returns an error whose Error() has the principal's
// own namespace prefix removed. The original error is held via Unwrap so
// errors.As keeps matching. Returns err unchanged when nothing was stripped.
func StripErrForPrincipal(principal *models.Principal, err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	stripped := StripErrorMessage(principal, msg)
	if stripped == msg {
		return err
	}
	return &strippedErr{msg: stripped, orig: err}
}

// strippedErr overrides Error() while keeping the original reachable via Unwrap.
type strippedErr struct {
	msg  string
	orig error
}

func (e *strippedErr) Error() string { return e.msg }
func (e *strippedErr) Unwrap() error { return e.orig }
