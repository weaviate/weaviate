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

package version

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/mod/semver"
)

const unparseable = "unparseable"

var (
	ErrNoVersion   = errors.New("no version")
	ErrUnparseable = errors.New("unparseable version")
)

type Version struct {
	s string
}

// Parse reads s as a Semantic Versioning 2.0.0 version without a leading v.
//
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

// err is nil for a parsed version.
func (v Version) err() error {
	switch v.s {
	case "":
		return ErrNoVersion
	case unparseable:
		return ErrUnparseable
	}
	return nil
}

// AtLeast reports whether v is equal to or above w. When w has no
// pre-release, it compares only v's X.Y.Z with w. So 1.42.0-rc.0 and
// 1.42.0-dev are at least 1.42.0.
//
// When w has a pre-release, it uses the order semver.Compare defines.
//
// It returns false and an error wrapping ErrNoVersion or ErrUnparseable when
// v or w is not a parsed version. v is checked first.
func (v Version) AtLeast(w Version) (bool, error) {
	if err := v.err(); err != nil {
		return false, fmt.Errorf("version: %w", err)
	}
	if err := w.err(); err != nil {
		return false, fmt.Errorf("minimum: %w", err)
	}
	if semver.Prerelease(w.s) == "" {
		return semver.Compare(v.release(), w.s) >= 0, nil
	}
	return semver.Compare(v.s, w.s) >= 0, nil
}

func (v Version) release() string {
	return strings.TrimSuffix(v.s, semver.Prerelease(v.s))
}

// String gives a parsed version without its leading v or build metadata, ""
// for no version, and "unparseable" for an unparseable one.
func (v Version) String() string {
	return strings.TrimPrefix(v.s, "v")
}
