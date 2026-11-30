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

// Package version parses and orders Weaviate version strings. A version
// string is a Semantic Versioning 2.0.0 version without a leading v.
package version

import (
	"strings"

	"golang.org/x/mod/semver"
)

// unparseable is what String returns for an unparseable Version. It is not a
// valid version, so Parse turns it back into an unparseable Version.
const unparseable = "unparseable"

// Version is a version as Parse reads it. The zero value means no version.
// Values are comparable with ==, and two parsed values are equal exactly when
// Compare gives 0.
type Version struct {
	// s is "" for no version, unparseable for an unparseable version, and
	// otherwise the parsed version with a leading v and without build metadata,
	// as semver.Compare takes it.
	s string
}

// Parse reads s as a Semantic Versioning 2.0.0 version without a leading v.
// It drops build metadata. An empty s gives Version{}; any other string that
// is not such a version gives an unparseable Version.
func Parse(s string) Version {
	if s == "" {
		return Version{}
	}
	vs := "v" + s
	if !semver.IsValid(vs) {
		return Version{s: unparseable}
	}
	// semver accepts the shorthands vX and vX.Y. Canonical pads them to
	// vX.Y.Z, so this check rejects them.
	c := semver.Canonical(vs)
	if c+semver.Build(vs) != vs {
		return Version{s: unparseable}
	}
	return Version{s: c}
}

func (v Version) parsed() bool {
	return v.s != "" && v.s != unparseable
}

// Compare returns -1, 0 or +1 when v is below, equal to or above w in
// Semantic Versioning 2.0.0 precedence. It returns 0, false when either side
// is not a parsed version.
func (v Version) Compare(w Version) (c int, ok bool) {
	if !v.parsed() || !w.parsed() {
		return 0, false
	}
	return semver.Compare(v.s, w.s), true
}

// AtLeast reports whether v is equal to or above min, using the order Compare
// defines. It returns false when either side is not a parsed version.
func (v Version) AtLeast(min Version) bool {
	c, ok := v.Compare(min)
	return ok && c >= 0
}

// String gives a parsed version without its leading v or build metadata, ""
// for no version, and "unparseable" for an unparseable one.
func (v Version) String() string {
	return strings.TrimPrefix(v.s, "v")
}
