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

// Package version parses and orders Weaviate version strings of the forms
// X.Y.Z and X.Y.Z-<pre>.N.
package version

import (
	"cmp"
	"strconv"
	"strings"
)

type state uint8

const (
	stateNone state = iota
	stateUnparseable
	stateParsed
)

// unparseable is what String returns for an unparseable Version. It matches
// neither accepted form, so Parse turns it back into an unparseable Version.
const unparseable = "unparseable"

// Version is a parsed version. The zero value means no version. Values are
// comparable with ==. A release has an empty pre.
type Version struct {
	state  state
	major  uint32
	minor  uint32
	patch  uint32
	pre    string
	preNum uint32
}

// Parse reads s as X.Y.Z or X.Y.Z-<pre>.N. An empty s gives Version{};
// any other string in neither form gives an unparseable Version.
func Parse(s string) Version {
	if s == "" {
		return Version{}
	}
	head, tail, isPre := strings.Cut(s, "-")
	v, ok := parseRelease(head)
	if !ok {
		return Version{state: stateUnparseable}
	}
	if !isPre {
		return v
	}
	pre, num, found := strings.Cut(tail, ".")
	if !found || pre == "" {
		return Version{state: stateUnparseable}
	}
	n, err := strconv.ParseUint(num, 10, 32)
	if err != nil {
		return Version{state: stateUnparseable}
	}
	v.pre = pre
	v.preNum = uint32(n)
	return v
}

func parseRelease(s string) (Version, bool) {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	var nums [3]uint32
	for i, p := range parts {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return Version{}, false
		}
		nums[i] = uint32(n)
	}
	return Version{state: stateParsed, major: nums[0], minor: nums[1], patch: nums[2]}, true
}

// Compare returns -1, 0 or +1 when v is below, equal to or above w. It
// returns 0, false when either side is not a parsed version. A release ranks
// above any pre-release of the same X.Y.Z.
func (v Version) Compare(w Version) (c int, ok bool) {
	if v.state != stateParsed || w.state != stateParsed {
		return 0, false
	}
	if c := cmp.Compare(v.major, w.major); c != 0 {
		return c, true
	}
	if c := cmp.Compare(v.minor, w.minor); c != 0 {
		return c, true
	}
	if c := cmp.Compare(v.patch, w.patch); c != 0 {
		return c, true
	}
	switch {
	case v.pre == "" && w.pre == "":
		return 0, true
	case v.pre == "":
		return 1, true
	case w.pre == "":
		return -1, true
	}
	if c := strings.Compare(v.pre, w.pre); c != 0 {
		return c, true
	}
	return cmp.Compare(v.preNum, w.preNum), true
}

// AtLeast reports whether v is equal to or above min, using the order Compare
// defines. It returns false when either side is not a parsed version.
func (v Version) AtLeast(min Version) bool {
	c, ok := v.Compare(min)
	return ok && c >= 0
}

// String gives X.Y.Z or X.Y.Z-<pre>.N for a parsed version, "" for no
// version, and "unparseable" for an unparseable one.
func (v Version) String() string {
	if v.state == stateNone {
		return ""
	}
	if v.state == stateUnparseable {
		return unparseable
	}
	s := strconv.FormatUint(uint64(v.major), 10) + "." +
		strconv.FormatUint(uint64(v.minor), 10) + "." +
		strconv.FormatUint(uint64(v.patch), 10)
	if v.pre == "" {
		return s
	}
	return s + "-" + v.pre + "." + strconv.FormatUint(uint64(v.preNum), 10)
}
