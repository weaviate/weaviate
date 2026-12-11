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

package config

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"
)

// sizeUnits lists longer suffixes first, as "KiB" and "KB" also end in "B".
var sizeUnits = []struct {
	suffix     string
	multiplier int64
}{
	{"KiB", 1 << 10},
	{"MiB", 1 << 20},
	{"GiB", 1 << 30},
	{"TiB", 1 << 40},
	{"KB", 1e3},
	{"MB", 1e6},
	{"GB", 1e9},
	{"TB", 1e12},
	{"B", 1},
}

// sizeNumber is a decimal with an optional sign, "_" between digits outside the exponent, a fraction and an
// exponent of at most two digits, which keeps the exact arithmetic below cheap.
var sizeNumber = regexp.MustCompile(`^[+-]?(\d+(_\d+)*(\.(\d+(_\d+)*)?)?|\.\d+(_\d+)*)([eE][+-]?\d{1,2})?$`)

// ParseResourceString converts a size such as "1024", "1_000", "1.5GiB" or "1e9" to bytes, rounded half up to
// the nearest byte. It returns math.MaxInt64 for "unlimited" or "nolimit". It returns an error for a
// negative or non-decimal number, a positive size that rounds to zero bytes, or a size that does not fit int64.
func ParseResourceString(resource string) (int64, error) {
	resource = strings.TrimSpace(resource)

	if strings.EqualFold(resource, "unlimited") || strings.EqualFold(resource, "nolimit") {
		return math.MaxInt64, nil
	}

	number, multiplier := resource, int64(1)
	for _, u := range sizeUnits {
		if n, ok := strings.CutSuffix(resource, u.suffix); ok {
			number, multiplier = n, u.multiplier
			break
		}
	}

	number = strings.TrimSpace(number)
	if !sizeNumber.MatchString(number) {
		return 0, fmt.Errorf("%q: invalid size", resource)
	}
	size, _ := new(big.Rat).SetString(strings.ReplaceAll(number, "_", ""))
	if size.Sign() < 0 {
		return 0, fmt.Errorf("%q is negative; a size must not be negative", resource)
	}
	positive := size.Sign() > 0

	size.Mul(size, new(big.Rat).SetInt64(multiplier))
	size.Add(size, big.NewRat(1, 2))
	bytes := new(big.Int).Quo(size.Num(), size.Denom())
	if !bytes.IsInt64() {
		return 0, fmt.Errorf("%q exceeds the maximum of %d bytes; use \"unlimited\" for no limit", resource, int64(math.MaxInt64))
	}
	if positive && bytes.Sign() == 0 {
		return 0, fmt.Errorf("%q rounds to zero bytes; use 0 for none", resource)
	}
	return bytes.Int64(), nil
}
