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

package version_test

import (
	"testing"

	"github.com/weaviate/weaviate/entities/version"

	"github.com/stretchr/testify/assert"
)

func TestParse(t *testing.T) {
	parsed := []struct {
		name string
		in   string
		want string
	}{
		{"release", "1.39.17", "1.39.17"},
		{"rc pre-release", "1.41.0-rc.0", "1.41.0-rc.0"},
		{"other pre-release label", "1.41.0-beta.3", "1.41.0-beta.3"},
		{"pre-release without a number", "1.41.0-dev", "1.41.0-dev"},
		{"multi-part pre-release", "1.41.0-rc.1.2", "1.41.0-rc.1.2"},
		{"build metadata is dropped", "1.41.0+sha", "1.41.0"},
		{"empty is none", "", ""},
	}
	for _, tt := range parsed {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, version.Parse(tt.in).String())
		})
	}

	t.Run("pre-release distinct from release", func(t *testing.T) {
		assert.NotEqual(t, version.Parse("1.41.0"), version.Parse("1.41.0-rc.0"))
	})

	t.Run("unparseable", func(t *testing.T) {
		for _, in := range []string{
			"1.41", "1", "1.41+sha", "1.41.0.1", "v1.41.0", "01.41.0",
			"1.041.0", "1.41.0-rc.01", "1.41.0-", "1.41.0-.0", "1.41.0-rc..1",
			"+1.41.0", " 1.41.0", "1.41.0 ", "1.41.00", "a.b.c",
		} {
			got := version.Parse(in)
			assert.Equal(t, "unparseable", got.String(), in)
			assert.NotEqual(t, version.Version{}, got, in)
		}
	})
}

func TestAtLeast(t *testing.T) {
	release, garbage := version.Parse("1.41.0"), version.Parse("garbage")
	tests := []struct {
		name    string
		pairs   [][2]version.Version
		want    bool
		wantErr error
	}{
		{"equal", [][2]version.Version{{release, version.Parse("1.41.0")}}, true, nil},
		{"greater", [][2]version.Version{{version.Parse("1.41.1"), release}}, true, nil},
		{"lesser", [][2]version.Version{{version.Parse("1.40.9"), release}}, false, nil},
		{"minor and patch order numerically", [][2]version.Version{
			{version.Parse("1.10.0"), version.Parse("1.9.0")}, {version.Parse("1.39.10"), version.Parse("1.39.9")},
		}, true, nil},
		{"pre-release is at least its release", [][2]version.Version{
			{version.Parse("1.42.0-rc.0"), version.Parse("1.42.0")}, {version.Parse("1.42.0-dev"), version.Parse("1.42.0")},
		}, true, nil},
		{"release is at least its pre-release", [][2]version.Version{{release, version.Parse("1.41.0-rc.0")}}, true, nil},
		{"pre-release of a later release is at least", [][2]version.Version{{version.Parse("1.42.1-rc.0"), version.Parse("1.42.0")}}, true, nil},
		{"pre-release of an earlier release is not at least", [][2]version.Version{
			{version.Parse("1.42.0-rc.0"), version.Parse("1.42.1")}, {version.Parse("1.41.9-rc.0"), version.Parse("1.42.0")},
		}, false, nil},
		{"earlier pre-release is not at least a pre-release minimum", [][2]version.Version{{version.Parse("1.42.0-rc.1"), version.Parse("1.42.0-rc.2")}}, false, nil},
		{"pre-release minimum orders by pre-release", [][2]version.Version{
			{version.Parse("1.42.0-rc.2"), version.Parse("1.42.0-rc.2")}, {version.Parse("1.42.0-rc.3"), version.Parse("1.42.0-rc.2")},
		}, true, nil},
		{"later release is at least a pre-release minimum", [][2]version.Version{{version.Parse("1.43.0-dev"), version.Parse("1.42.0-rc.2")}}, true, nil},
		{"dev build is not at least an rc minimum", [][2]version.Version{{version.Parse("1.42.0-dev"), version.Parse("1.42.0-rc.0")}}, false, nil},
		{"no version is never at least", [][2]version.Version{{version.Version{}, release}, {version.Version{}, version.Version{}}}, false, version.ErrNoVersion},
		{"unparseable is never at least", [][2]version.Version{{garbage, release}, {garbage, garbage}}, false, version.ErrUnparseable},
		{"no-version minimum", [][2]version.Version{{release, version.Version{}}}, false, version.ErrNoVersion},
		{"unparseable minimum", [][2]version.Version{{release, garbage}}, false, version.ErrUnparseable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, p := range tt.pairs {
				got, err := p[0].AtLeast(p[1])
				assert.Equal(t, tt.want, got, "%s vs %s", p[0], p[1])
				assert.ErrorIs(t, err, tt.wantErr, "%s vs %s", p[0], p[1])
			}
		})
	}
}

func TestString(t *testing.T) {
	tests := []struct {
		name string
		in   version.Version
		want string
	}{
		{"release", version.Parse("1.39.17"), "1.39.17"},
		{"pre-release", version.Parse("1.41.0-rc.0"), "1.41.0-rc.0"},
		{"build metadata is dropped", version.Parse("1.41.0+sha"), "1.41.0"},
		{"no version", version.Version{}, ""},
		{"unparseable", version.Parse("garbage"), "unparseable"},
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
			v := version.Parse(s)
			assert.Equal(t, v, version.Parse(v.String()), s)
		}
	})
}
