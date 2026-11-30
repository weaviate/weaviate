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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParse(t *testing.T) {
	parsed := []struct {
		name string
		in   string
		want Version
	}{
		{"release", "1.39.17", Version{s: "v1.39.17"}},
		{"rc pre-release", "1.41.0-rc.0", Version{s: "v1.41.0-rc.0"}},
		{"other pre-release label", "1.41.0-beta.3", Version{s: "v1.41.0-beta.3"}},
		{"pre-release without a number", "1.41.0-dev", Version{s: "v1.41.0-dev"}},
		{"multi-part pre-release", "1.41.0-rc.1.2", Version{s: "v1.41.0-rc.1.2"}},
		{"build metadata is dropped", "1.41.0+sha", Version{s: "v1.41.0"}},
		{"empty is none", "", Version{}},
	}
	for _, tt := range parsed {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, Parse(tt.in))
		})
	}

	t.Run("pre-release distinct from release", func(t *testing.T) {
		assert.NotEqual(t, Parse("1.41.0"), Parse("1.41.0-rc.0"))
	})

	t.Run("unparseable", func(t *testing.T) {
		for _, in := range []string{
			"1.41", "1", "1.41+sha", "1.41.0.1", "v1.41.0", "01.41.0",
			"1.041.0", "1.41.0-rc.01", "1.41.0-", "1.41.0-.0", "1.41.0-rc..1",
			"+1.41.0", " 1.41.0", "1.41.0 ", "1.41.00", "a.b.c",
		} {
			got := Parse(in)
			assert.Equal(t, Version{s: unparseable}, got, in)
			assert.NotEqual(t, Version{}, got, in)
		}
	})
}

func TestCompare(t *testing.T) {
	ordered := []struct {
		name string
		a, b string
		want int
	}{
		{"patch orders", "1.41.0", "1.41.1", -1},
		{"minor outranks patch", "1.40.9", "1.41.0", -1},
		{"major outranks minor", "1.99.0", "2.0.0", -1},
		{"equal", "1.41.0", "1.41.0", 0},
		{"pre-release below its release", "1.41.0-rc.0", "1.41.0", -1},
		{"pre-release above previous patch", "1.40.9", "1.41.0-rc.0", -1},
		{"pre-release number orders", "1.41.0-rc.0", "1.41.0-rc.1", -1},
		{"pre-release label orders", "1.41.0-beta.3", "1.41.0-rc.0", -1},
		{"minor orders numerically", "1.9.0", "1.10.0", -1},
		{"pre-release number orders numerically", "1.41.0-rc.2", "1.41.0-rc.10", -1},
		{"longer pre-release outranks its prefix", "1.41.0-rc.1", "1.41.0-rc.1.2", -1},
		{"build metadata has no order", "1.41.0+a", "1.41.0+b", 0},
		{"number beyond 32 bits orders", "9999999999.0.0", "10000000000.0.0", -1},
	}
	for _, tt := range ordered {
		t.Run(tt.name, func(t *testing.T) {
			a, b := Parse(tt.a), Parse(tt.b)
			c, ok := a.Compare(b)
			assert.True(t, ok)
			assert.Equal(t, tt.want, c)
			c, ok = b.Compare(a)
			assert.True(t, ok)
			assert.Equal(t, -tt.want, c)
		})
	}

	t.Run("equal by order is equal by value", func(t *testing.T) {
		ins := []string{"1.41.0", "1.41.0+a", "1.41.0+b", "1.41.0-rc.0", "1.41.0-rc.0+a", "1.41.1"}
		for _, a := range ins {
			for _, b := range ins {
				va, vb := Parse(a), Parse(b)
				c, ok := va.Compare(vb)
				assert.True(t, ok, "%s vs %s", a, b)
				assert.Equal(t, c == 0, va == vb, "%s vs %s", a, b)
			}
		}
	})

	release, garbage := Parse("1.41.0"), Parse("garbage")
	unordered := []struct {
		name  string
		pairs [][2]Version
	}{
		{"no version has no order", [][2]Version{
			{Version{}, release}, {release, Version{}}, {Version{}, Version{}},
		}},
		{"unparseable has no order", [][2]Version{
			{garbage, release},
			{release, garbage},
			{garbage, Version{}},
			{Version{}, garbage},
			{garbage, garbage},
		}},
	}
	for _, tt := range unordered {
		t.Run(tt.name, func(t *testing.T) {
			for _, p := range tt.pairs {
				c, ok := p[0].Compare(p[1])
				assert.False(t, ok, "%#v vs %#v", p[0], p[1])
				assert.Zero(t, c)
			}
		})
	}
}

func TestAtLeast(t *testing.T) {
	release, garbage := Parse("1.41.0"), Parse("garbage")
	tests := []struct {
		name  string
		pairs [][2]Version
		want  bool
	}{
		{"equal", [][2]Version{{release, Parse("1.41.0")}}, true},
		{"greater", [][2]Version{{Parse("1.41.1"), release}}, true},
		{"lesser", [][2]Version{{Parse("1.40.9"), release}}, false},
		{"pre-release is not at least its release", [][2]Version{{Parse("1.41.0-rc.0"), release}}, false},
		{"release is at least its pre-release", [][2]Version{{release, Parse("1.41.0-rc.0")}}, true},
		{"no version is never at least", [][2]Version{{Version{}, release}, {Version{}, Version{}}}, false},
		{"unparseable is never at least", [][2]Version{{garbage, release}, {garbage, garbage}}, false},
		{"non-parsed minimum", [][2]Version{{release, Version{}}, {release, garbage}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, p := range tt.pairs {
				assert.Equal(t, tt.want, p[0].AtLeast(p[1]), "%#v vs %#v", p[0], p[1])
			}
		})
	}
}

func TestString(t *testing.T) {
	tests := []struct {
		name string
		in   Version
		want string
	}{
		{"release", Parse("1.39.17"), "1.39.17"},
		{"pre-release", Parse("1.41.0-rc.0"), "1.41.0-rc.0"},
		{"build metadata is dropped", Parse("1.41.0+sha"), "1.41.0"},
		{"no version", Version{}, ""},
		{"unparseable", Parse("garbage"), "unparseable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.String())
		})
	}

	t.Run("round trip", func(t *testing.T) {
		for _, s := range []string{
			"1.39.17", "1.41.0-rc.0", "1.41.0-beta.3", "1.41.0-dev", "1.41.0-rc.1.2", "1.41.0+sha", "", "garbage",
		} {
			v := Parse(s)
			assert.Equal(t, v, Parse(v.String()), s)
		}
	})
}
