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

package schema

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/pkg/errors"
)

// Canonical suffixes appended to property names to form internal bucket or
// directory names for inverted and auxiliary indices. Also re-exported from
// entities/filters (InternalPropertyLength, InternalNullIndex) for API
// stability.
const (
	InternalPropertyLengthSuffix = "_propertyLength"
	InternalNullStateSuffix      = "_nullState"
	InternalSearchableSuffix     = "_searchable"
	InternalRangeableSuffix      = "_rangeable"
	InternalTempSuffix           = "_temp"
	InternalMetaCountSuffix      = "__meta_count"
)

// These name the internal timestamp indexes and are re-exported from entities/filters.
const (
	InternalPropCreationTimeUnix   = "_creationTimeUnix"
	InternalPropLastUpdateTimeUnix = "_lastUpdateTimeUnix"
)

var (
	validateClassNameRegex          = regexp.MustCompile(`^` + ClassNameRegexCore + `$`)
	validateQualifiedClassNameRegex = regexp.MustCompile(`^` + IndexNameRegexCore + `$`)
	validateTenantNameRegex         = regexp.MustCompile(`^` + ShardNameRegexCore + `$`)
	validatePropertyNameRegex       = regexp.MustCompile(`^` + PropertyNameRegex + `$`)
	validateNestedPropertyNameRegex = regexp.MustCompile(`^` + NestedPropertyNameRegex + `$`)
	validateTargetVectorNameRegex   = regexp.MustCompile(`^` + TargetVectorNameRegex + `$`)
	validateNamespaceNameRegex      = regexp.MustCompile(`^` + NamespaceNameRegexCore + `$`)
	// ValidateReservedPropertyName refuses these on restore too, so no schema holds them.
	// A newly reserved name goes in propertyNamesReservedOnCreate.
	propertyNamesReservedEverywhere = []string{"_additional", "_id", "id"}
	// Only ValidateReservedPropertyNameIgnoringCase refuses these, for new properties,
	// because existing schemas may hold them and must keep loading.
	propertyNamesReservedOnCreate = []string{InternalPropCreationTimeUnix, InternalPropLastUpdateTimeUnix}
	// reservedPropertyNameSuffixes lists the suffixes a user property may not
	// end in — each would collide with a bucket derived from another property.
	reservedPropertyNameSuffixes = []string{
		InternalSearchableSuffix,
		InternalRangeableSuffix,
		InternalTempSuffix,
		InternalMetaCountSuffix,
		InternalPropertyLengthSuffix,
		InternalNullStateSuffix,
	}

	// NamespaceNameRegexCore is the single source of truth for the namespace
	// name character set + length contract: lowercase letter/digit edges,
	// hyphens only internally, total length in [NamespaceMinLength,
	// NamespaceMaxLength]. The {N,M} middle bound subtracts 2 to account for
	// the required leading and trailing [a-z0-9] characters.
	//
	// Used both by the anchored validateNamespaceNameRegex (callers that
	// receive a bare namespace name) and by IndexNameRegexCore (the
	// cluster-API URL router, which needs the same syntax embedded in a
	// larger pattern). Do not duplicate this regex elsewhere — extend or
	// reuse this constant so the contract stays in one place.
	NamespaceNameRegexCore = fmt.Sprintf(`[a-z0-9][a-z0-9-]{%d,%d}[a-z0-9]`,
		NamespaceMinLength-2, NamespaceMaxLength-2)

	// IndexNameRegexCore matches an internal index name: an optional
	// "<namespace>:" prefix followed by a ClassNameRegexCore class name.
	//
	// Used by cluster-API URL routing and by ValidateQualifiedClassName
	// at post-resolver boundaries (filter parser). User-facing class-name
	// validation continues to use ClassNameRegexCore (which rejects ":").
	IndexNameRegexCore = `(?:` + NamespaceNameRegexCore + NamespaceSeparator + `)?` + ClassNameRegexCore
)

const (
	// ClassNameMaxLength is restricted by the max length allowed for a
	// directory name (255 chars). As the dir containing class data is named
	// after the class, 255 chars are allowed.
	ClassNameMaxLength = 255
	ClassNameRegexCore = `[A-Z][_0-9A-Za-z]{0,254}`
	// ClassNameRegexAllowRegex allowed chars in class name including regex patterns, 255 chars are allowed
	ClassNameRegexAllowRegex = `^(\*|[A-Z][_0-9A-Za-z\-.*+?^$()|{}\[\]\\]{0,254})$`
	// ShardNameRegexCore allowed chars in shard name, 64 chars are allowed
	ShardNameRegexCore = `[A-Za-z0-9\-\_]{1,64}`
	// ShardNameRegexAllowRegex allowed chars in shard name including regex patterns, 64 chars are allowed
	ShardNameRegexAllowRegex = `^[A-Za-z0-9\-_.*+?^$()|{}\[\]\\*]{1,64}$`
	// Restricted by max length allowed for dir name (255 chars)
	// Property name is used to build dir names of various purposes containing property
	// related data. Among them might be (depending on the settings):
	// - geo.{property_name}.hnsw.commitlog.d
	// - property_{property_name}__meta_count
	// - property_{property_name}_propertyLength
	// Last one seems to add the most additional characters (24) to property name,
	// therefore poperty max lentgh should not exceed 255 - 24 = 231 chars.
	propertyNameMaxLength = 231
	PropertyNameRegex     = `[_A-Za-z][_0-9A-Za-z]{0,230}`
	// Nested properties names are not used to build directory names (yet),
	// no max length restriction is imposed
	NestedPropertyNameRegex = `[_A-Za-z][_0-9A-Za-z]*`
	// Target vector names must be GraphQL compliant names no longer then 230 characters
	TargetVectorNameMaxLength = 230
	TargetVectorNameRegex     = `[_A-Za-z][_0-9A-Za-z]{0,229}`

	// NamespaceSeparator is the reserved character used to qualify class names
	// with their owning namespace ("<namespace>:<ClassName>"). Plain class names
	// must NOT contain this character — the ClassNameRegexCore character class
	// [_0-9A-Za-z] excludes it, so any name passing ValidateClassName cannot
	// contain one.
	//
	// The namespace startup invariant and the name resolver both depend on
	// this contract. If ClassNameRegexCore is ever loosened to allow ":",
	// audit all consumers of NamespaceSeparator and update them atomically.
	// TestValidateClassName_RejectsNamespaceSeparator locks the contract.
	NamespaceSeparator = ":"

	// Namespace name validation contract (kept tight so the operator API gives
	// predictable results and so name-in-URL round-tripping is unambiguous):
	//
	//   - Contains only lowercase ASCII letters, digits, and hyphens.
	//   - Must start and end with a lowercase letter or digit (no leading or
	//     trailing hyphens).
	//   - Length in [NamespaceMinLength, NamespaceMaxLength].
	//   - Must not collide with a reserved name.
	//
	// The regex and reserved-name list live in usecases/namespaces alongside
	// ValidateName; only the length bounds are shared here so both the
	// namespace controller and the syntactic qualification helpers
	// (usecases/schema/namespacing) read from a single source of truth.
	// Reserved names are held back for platform/system use (e.g. a future
	// "default" namespace or routing sentinels) and are refused at Create time.
	NamespaceMinLength = 3
	NamespaceMaxLength = 36
)

// ValidateNamespaceNameSyntax checks the syntax of a namespace name: length
// bounds, lowercase ASCII letters/digits/hyphens, no leading/trailing hyphen.
// It does NOT check reserved names — that policy lives in usecases/namespaces
// alongside ValidateName and is enforced at Create time. This split lets the
// name-resolver (usecases/schema/namespacing) reuse the syntactic part without
// importing the namespace controller (which would form a cycle via the apikey
// dependency chain).
func ValidateNamespaceNameSyntax(name string) error {
	if l := len(name); l < NamespaceMinLength || l > NamespaceMaxLength {
		return fmt.Errorf("namespace name %q must be %d-%d characters", name, NamespaceMinLength, NamespaceMaxLength)
	}
	if !validateNamespaceNameRegex.MatchString(name) {
		return fmt.Errorf("namespace name %q must contain only lowercase letters, digits, and hyphens, must start and end with a letter or digit, and must not contain ':'", name)
	}
	return nil
}

// ValidateClassName validates that this string is a valid class name (format wise)
func ValidateClassName(name string) (ClassName, error) {
	c, err := validateClassOrAliasName(name, false)
	if err != nil {
		return "", err
	}
	return ClassName(c), nil
}

// ValidateQualifiedClassName validates that name is either a plain class
// name matching ClassNameRegexCore, or a namespace-qualified name
// "<namespace>:<Class>" where the namespace portion matches the shared
// namespace-name contract (lowercase ASCII letter/digit edges, hyphens
// only internally, length NamespaceMinLength..NamespaceMaxLength) and the
// class portion matches ClassNameRegexCore. The full qualified name is
// returned unchanged.
//
// Use at post-resolver boundaries (e.g. the filter parser, cross-ref
// DataType validation) where a qualified class name is a legitimate
// input that has already been produced by namespacing.Resolve or
// namespacing.QualifyPropertyDataTypes. User-facing inputs (schema
// create, alias create) must continue to call ValidateClassName, which
// rejects ":".
func ValidateQualifiedClassName(name string) (ClassName, error) {
	if len(name) > NamespaceMaxLength+len(NamespaceSeparator)+ClassNameMaxLength {
		return "", fmt.Errorf("'%s' is not a valid class name", name)
	}
	if !validateQualifiedClassNameRegex.MatchString(name) {
		return "", fmt.Errorf("'%s' is not a valid class name", name)
	}
	return ClassName(name), nil
}

func ValidateAliasName(name string) (string, error) {
	return validateClassOrAliasName(name, true)
}

// ValidateClassNameIncludesRegex validates that this string is a valid class name (format wise)
// can include regex pattern
func ValidateClassNameIncludesRegex(name string) (ClassName, error) {
	if len(name) > ClassNameMaxLength {
		return "", fmt.Errorf("'%s' is not a valid class name. Name should not be longer than %d characters",
			name, ClassNameMaxLength)
	}
	if !regexp.MustCompile(ClassNameRegexAllowRegex).MatchString(name) {
		return "", fmt.Errorf("'%s' is not a valid class name", name)
	}
	return ClassName(name), nil
}

func validateClassOrAliasName(name string, isAlias bool) (string, error) {
	typ := "class"
	if isAlias {
		typ = "alias"
	}

	if len(name) > ClassNameMaxLength {
		return "", fmt.Errorf("'%s' is not a valid %s name. Name should not be longer than %d characters",
			name, typ, ClassNameMaxLength)
	}
	if !validateClassNameRegex.MatchString(name) {
		return "", fmt.Errorf("'%s' is not a valid %s name", name, typ)
	}
	return name, nil
}

// ValidateTenantName validates that this string is a valid tenant name (format wise)
func ValidateTenantName(name string) error {
	if !validateTenantNameRegex.MatchString(name) {
		var msg string
		if name == "" {
			msg = "empty tenant name"
		} else {
			msg = fmt.Sprintf(
				" '%s' is not a valid tenant name. should only contain alphanumeric characters (a-z, A-Z, 0-9), "+
					"underscore (_), and hyphen (-), with a length between 1 and 64 characters",
				name,
			)
		}
		return fmt.Errorf("%s", msg)
	}
	return nil
}

// ValidateTenantNameIncludesRegex validates that this string is a valid tenant name (format wise)
// can include regex pattern
func ValidateTenantNameIncludesRegex(name string) error {
	if !regexp.MustCompile(ShardNameRegexAllowRegex).MatchString(name) {
		var msg string
		if name == "" {
			msg = "empty tenant name"
		} else {
			msg = fmt.Sprintf(
				" '%s' is not a valid tenant name. should only contain alphanumeric characters (a-z, A-Z, 0-9), "+
					"underscore (_), and hyphen (-), with a length between 1 and 64 characters",
				name,
			)
		}
		return fmt.Errorf("%s", msg)
	}
	return nil
}

// ValidatePropertyName validates that this string is a valid property name
func ValidatePropertyName(name string) (PropertyName, error) {
	if len(name) > propertyNameMaxLength {
		return "", fmt.Errorf("'%s' is not a valid property name. Name should not be longer than %d characters",
			name, propertyNameMaxLength)
	}
	if !validatePropertyNameRegex.MatchString(name) {
		return "", fmt.Errorf("'%s' is not a valid property name. "+
			"Property names in Weaviate are restricted to valid GraphQL names, "+
			"which must be “/%s/”", name, PropertyNameRegex)
	}
	return PropertyName(name), nil
}

// ValidateTargetVectorName validates a named-vector name. The name becomes
// part of on-disk paths (index, commit log and bucket directories) and of
// GraphQL identifiers, so anything outside the regex must never be stored.
func ValidateTargetVectorName(targetVector string) error {
	if len(targetVector) > TargetVectorNameMaxLength {
		return errors.Errorf("class.VectorConfig target vector name %q is not valid. "+
			"Target vector name should not be longer than %d characters.",
			targetVector, TargetVectorNameMaxLength)
	}
	if !validateTargetVectorNameRegex.MatchString(targetVector) {
		return errors.Errorf("class.VectorConfig target vector name %q is not valid, "+
			"in Weaviate target vector names are restricted to valid GraphQL names, "+
			"which must be “/%s/”.", targetVector, TargetVectorNameRegex)
	}
	return nil
}

// ValidateTargetVectorVectorizer validates the vectorizer of a named vector,
// which must be an object naming exactly one module.
func ValidateTargetVectorVectorizer(vectorizer any) error {
	modules, ok := vectorizer.(map[string]interface{})
	if !ok {
		return errors.Errorf("class.VectorConfig.Vectorizer must be an object, got %T", vectorizer)
	}
	if len(modules) != 1 {
		return errors.Errorf("class.VectorConfig.Vectorizer must consist only 1 configuration, got: %v", len(modules))
	}
	return nil
}

// maxLoggedTargetVectorNameLen bounds a named-vector name in a log line: a
// stored name that never passed ValidateTargetVectorName has no length limit.
const maxLoggedTargetVectorNameLen = 64

// TargetVectorNameForLog returns targetVector cut to a bounded length.
func TargetVectorNameForLog(targetVector string) string {
	if len(targetVector) <= maxLoggedTargetVectorNameLen {
		return targetVector
	}
	return targetVector[:maxLoggedTargetVectorNameLen] + "..."
}

// ValidateNestedPropertyName validates that this string is a valid nested property name
func ValidateNestedPropertyName(name, prefix string) error {
	if !validateNestedPropertyNameRegex.MatchString(name) {
		return fmt.Errorf("'%s' is not a valid nested property name of '%s'. "+
			"NestedProperty names in Weaviate are restricted to valid GraphQL names, "+
			"which must be “/%s/”", name, prefix, NestedPropertyNameRegex)
	}
	return nil
}

// ValidateReservedPropertyName rejects, by exact match, a name no schema may hold.
// It accepts propertyNamesReservedOnCreate, which existing schemas may hold.
func ValidateReservedPropertyName(name string) error {
	for i := range propertyNamesReservedEverywhere {
		if name == propertyNamesReservedEverywhere[i] {
			return fmt.Errorf("'%s' is a reserved property name", name)
		}
	}
	return nil
}

// ValidateReservedPropertyNameIgnoringCase rejects a reserved or internal timestamp name
// in any letter case, as "_ID" shares the "_id" bucket directory on a case-insensitive
// filesystem. "id" and "_additional" are refused too, for consistency. Only creation paths call it.
func ValidateReservedPropertyNameIgnoringCase(name string) error {
	for _, list := range [][]string{propertyNamesReservedEverywhere, propertyNamesReservedOnCreate} {
		for _, reserved := range list {
			if strings.EqualFold(name, reserved) {
				return fmt.Errorf("'%s' is a reserved property name", name)
			}
		}
	}
	return nil
}

// ValidateReservedPropertyNameSuffix rejects property names that would collide
// with an internal bucket or directory name derived from another property: a
// reserved suffix, the displaced-bucket suffix [ReplacedBucketDirSuffix], or the
// shape a migration gives its own working directories
// ([PropertyNameIsSidecarShaped]).
// Matching is case-insensitive: bucket directories collide on case-insensitive
// filesystems.
// Only applied on creation paths — existing schemas (backup restore, startup)
// must continue to load even if they contain legacy names matching these suffixes.
func ValidateReservedPropertyNameSuffix(name string) error {
	lower := strings.ToLower(name)
	for _, suffix := range reservedPropertyNameSuffixes {
		if strings.HasSuffix(lower, strings.ToLower(suffix)) {
			return fmt.Errorf("'%s' is not a valid property name: suffix '%s' is reserved for internal indices", name, suffix)
		}
	}
	if strings.HasSuffix(lower, ReplacedBucketDirSuffix) {
		return fmt.Errorf("'%s' is not a valid property name: suffix '%s' is reserved for internal indices", name, ReplacedBucketDirSuffix)
	}
	if PropertyNameIsSidecarShaped(lower) {
		return fmt.Errorf("'%s' is not a valid property name: it reads as a working directory a migration derives from another property's name", name)
	}
	return nil
}

// ReplacedBucketDirSuffix is appended to a bucket's directory name while a
// displaced bucket waits for removal.
const ReplacedBucketDirSuffix = "___del"

// CaseVariantConflict refuses incoming property names that would be merged into
// or shadow a property of class whose name differs only in letter case. The
// schema merge resolves a name to the last-listed spelling in existing, so an
// incoming name is refused when:
//   - another incoming name differs from it only in case;
//   - an existing name differs from it only in case and it matches none exactly;
//   - it matches an existing name exactly but the class holds another spelling
//     listed after it.
//
// Names are compared as given; callers normalize them first.
func CaseVariantConflict(class string, existing, incoming []string) error {
	lastOf := make(map[string]string, len(existing))
	for _, n := range existing {
		lastOf[strings.ToLower(n)] = n
	}
	seen := make(map[string]string, len(incoming))
	for _, n := range incoming {
		lower := strings.ToLower(n)
		if other, ok := seen[lower]; ok && other != n {
			return caseVariantError(class, n, fmt.Sprintf("differs only in letter case from property %q in the same request", other))
		}
		seen[lower] = n

		last, ok := lastOf[lower]
		switch {
		case !ok || last == n:
		case slices.Contains(existing, n):
			return caseVariantError(class, n, fmt.Sprintf("class holds case variants %q and %q; only %q can be updated", n, last, last))
		default:
			return caseVariantError(class, n, fmt.Sprintf("differs only in letter case from existing property %q", last))
		}
	}
	return nil
}

func caseVariantError(class, name, detail string) error {
	return fmt.Errorf("class %q: conflict for property %q: already in use or provided multiple times (%s)", class, name, detail)
}

// ReservedSuffixCandidates returns the names in existing that
// [ReservedSuffixCollision] can match for some new name: those that end in a
// reserved suffix or contain "__" (the displaced-bucket and sidecar shapes).
// Reduce a class's names once with it, then check each new name against the
// result.
func ReservedSuffixCandidates(existing []string) []string {
	var out []string
	for _, m := range existing {
		lower := strings.ToLower(m)
		if strings.Contains(lower, "__") || hasReservedSuffixFold(lower) {
			out = append(out, m)
		}
	}
	return out
}

func hasReservedSuffixFold(s string) bool {
	for _, suffix := range reservedPropertyNameSuffixes {
		if len(s) >= len(suffix) && strings.EqualFold(s[len(s)-len(suffix):], suffix) {
			return true
		}
	}
	return false
}

// ReservedSuffixCollision returns the first existing property whose bucket
// would read as a reserved-suffix, displaced-bucket ([ReplacedBucketDirSuffix])
// or migration-sidecar bucket of a property called name. It is the reverse of
// [ValidateReservedPropertyNameSuffix], for schemas that already hold such
// names.
func ReservedSuffixCollision(name string, existing []string) (string, bool) {
	lowerName := strings.ToLower(name)
	bases := [...]string{
		lowerName,
		lowerName + InternalSearchableSuffix,
		lowerName + InternalRangeableSuffix,
	}
	for _, m := range existing {
		if len(m) > len(name) && strings.EqualFold(m[:len(name)], name) {
			tail := m[len(name):]
			for _, suffix := range reservedPropertyNameSuffixes {
				if strings.EqualFold(tail, suffix) {
					return m, true
				}
			}
		}
		lower := strings.ToLower(m)
		for _, base := range bases {
			if IsSidecarDirOf(lower, base) {
				return m, true
			}
		}
	}
	return "", false
}

// IsSidecarDirOf reports whether name is a per-property sidecar of
// mainBucketName: the displaced-bucket directory or a migration's working
// directory. "__" alone isn't enough: property names may contain "__" too, so
// "property_a__b" is "a__b"'s own main bucket, not a sidecar of "a"; the
// trailing role word decides instead. Both arguments are compared exactly.
//
// Still too weak: a property named "a__<word>_<role>" reads as a sidecar of "a"
// on all three index types, so sweeping "a" deletes that property's live
// bucket. weaviate/weaviate#12621
func IsSidecarDirOf(name, mainBucketName string) bool {
	rest, ok := strings.CutPrefix(name, mainBucketName)
	if !ok {
		return false
	}
	if rest == ReplacedBucketDirSuffix {
		return true
	}
	suffix, ok := strings.CutPrefix(rest, "__")
	return ok && slices.Contains(SidecarRoleWords, SidecarRoleWord(suffix))
}

// SidecarRoleWords are the words every migration sidecar suffix ends in, once
// the numeric generation tail is off. Kept here so this name check and
// adapters/repos/db, which builds and sweeps those directories, read one list.
var SidecarRoleWords = []string{"reindex", "ingest", "backup", "map"}

// PropertyNameIsSidecarShaped reports whether a property called name would own
// a bucket ("property_<name>") that reads as a working directory some other
// property's migration derives, e.g. "title__enable_filterable_ingest_3" is
// where a migration on "title" works.
func PropertyNameIsSidecarShaped(name string) bool {
	i := strings.Index(name, "__")
	if i < 0 {
		return false
	}
	return slices.Contains(SidecarRoleWords, SidecarRoleWord(name[i+2:]))
}

// SidecarRoleWord returns a sidecar suffix's trailing word, ignoring the
// "_<gen>" generation tail. Only an all-digit tail is dropped: a non-numeric
// tail is part of the property's own name, not a generation.
func SidecarRoleWord(suffix string) string {
	if i := strings.LastIndexByte(suffix, '_'); i >= 0 && isAllDigits(suffix[i+1:]) {
		suffix = suffix[:i]
	}
	return suffix[strings.LastIndexByte(suffix, '_')+1:]
}

func isAllDigits(s string) bool {
	return s != "" && strings.TrimLeft(s, "0123456789") == ""
}

// AssertValidClassName assert that this string is a valid class name or
// panics and should therefore most likely not be used
func AssertValidClassName(name string) ClassName {
	n, err := ValidateClassName(name)
	if err != nil {
		panic(fmt.Sprintf("Did not expect to be handled '%s', an invalid class name", name))
	}
	return n
}

// AssertValidPropertyName asserts that this string is a valid property name or
// panics and should therefore most likely never be used.
func AssertValidPropertyName(name string) PropertyName {
	n, err := ValidatePropertyName(name)
	if err != nil {
		panic(fmt.Sprintf("Did not expect to be handled '%s', an invalid property name", name))
	}
	return n
}
