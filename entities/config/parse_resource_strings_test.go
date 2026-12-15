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
	"math"
	"testing"
)

func TestParseResourceString(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected int64
		err      bool
	}{
		{"ValidBytes", "1024", 1024, false},
		{"ValidKiB", "1KiB", 1024, false},
		{"ValidMiB", "500MiB", 500 * 1024 * 1024, false},
		{"ValidTiB", "43TiB", 43 * 1024 * 1024 * 1024 * 1024, false},
		{"ValidKB", "1KB", 1000, false},
		{"ValidMB", "500MB", 500 * 1e6, false},
		{"ValidTB", "43TB", 43 * 1e12, false},
		{"InvalidUnit", "100GiL", 0, true},
		{"InvalidNumber", "tenKiB", 0, true},
		{"InvalidFormat", "1024 KiB", 1024 * 1024, false},
		{"EmptyString", "", 0, true},
		{"NoUnit", "12345", 12345, false},
		{"Unlimited lower case", "unlimited", math.MaxInt64, false},
		{"Unlimited unlimited upper case", "UNLIMITED", math.MaxInt64, false},
		{"Nolimit lower case", "nolimit", math.MaxInt64, false},
		{"Nolimit upper case", "NOLIMIT", math.MaxInt64, false},

		// Each unit gets the largest value that fits int64 and one past it, which must error rather than wrap.
		{"LargestNoUnit", "9223372036854775807", math.MaxInt64, false},
		{"OverflowNoUnit", "9223372036854775808", 0, true},
		{"LargestB", "9223372036854775807B", math.MaxInt64, false},
		{"OverflowB", "9223372036854775808B", 0, true},
		{"LargestKiB", "9007199254740991KiB", 9223372036854774784, false},
		{"OverflowKiB", "9007199254740992KiB", 0, true},
		{"LargestMiB", "8796093022207MiB", 9223372036853727232, false},
		{"OverflowMiB", "8796093022208MiB", 0, true},
		{"LargestGiB", "8589934591GiB", 9223372035781033984, false},
		{"OverflowGiB", "8589934592GiB", 0, true},
		{"LargestTiB", "8388607TiB", 9223370937343148032, false},
		{"OverflowTiB", "8388608TiB", 0, true},
		{"OverflowTiBWrapsToExactlyOneTiB", "16777217TiB", 0, true},
		{"LargestKB", "9223372036854775KB", 9223372036854775000, false},
		{"OverflowKB", "9223372036854776KB", 0, true},
		{"LargestMB", "9223372036854MB", 9223372036854000000, false},
		{"OverflowMB", "9223372036855MB", 0, true},
		{"LargestGB", "9223372036GB", 9223372036000000000, false},
		{"OverflowGB", "9223372037GB", 0, true},
		{"LargestTB", "9223372TB", 9223372000000000000, false},
		{"OverflowTB", "9223373TB", 0, true},

		{"Underscores", "1_000", 1000, false},
		{"UnderscoresWithUnit", "1_000MiB", 1000 * 1024 * 1024, false},
		{"UnderscoresInFraction", "1.000_5KB", 1001, false},
		{"UnderscoresInFractionOnly", ".000_5KB", 1, false},
		{"UnderscoreAfterPoint", "1._5", 0, true},
		{"UnderscoreInExponent", "1e0_8", 0, true},
		{"LeadingZeroIsDecimal", "010", 10, false},
		{"Exponent", "1e9", 1e9, false},
		{"UpperCaseExponent", "1E9", 1e9, false},
		{"SignedExponent", "1e+9", 1e9, false},
		{"FractionWithExponent", "1.5e9", 1.5e9, false},
		{"NegativeExponentToWhole", "2000e-3", 2, false},
		{"FractionWithUnit", "1.5GiB", 1.5 * 1024 * 1024 * 1024, false},
		{"FractionWithSpacedUnit", "1.5 KB", 1500, false},
		{"ExponentWithUnit", "1e3KiB", 1000 * 1024, false},
		{"LargestAsExponentIsExact", "9.223372036854775807e18", math.MaxInt64, false},
		{"OverflowAsExponent", "1e19", 0, true},
		{"HalfRoundsUp", "1.5", 2, false},
		{"FractionBelowHalfRoundsDown", "1.1", 1, false},
		{"FractionWithUnitRounds", "0.3KiB", 307, false},
		{"NegativeExponentRounds", "15e-1", 2, false},
		{"FractionWithDecimalUnitIsExact", "4.3TB", 4300000000000, false},
		{"FractionWithDecimalUnitIsExactKB", "1.1KB", 1100, false},
		{"RoundingToLargest", "9223372036854775806.6", math.MaxInt64, false},
		{"RoundingDownToLargest", "9223372036854775807.1", math.MaxInt64, false},
		{"RoundingPastLargest", "9223372036854775807.5", 0, true},
		{"Zero", "0", 0, false},
		{"ZeroFraction", "0.0", 0, false},
		{"ZeroWithUnit", "0KiB", 0, false},
		{"BelowHalfByte", "0.4", 0, true},
		{"BelowHalfByteWithUnit", "0.0004KB", 0, true},
		{"HalfByteRoundsToOne", "0.5", 1, false},
		{"HalfByteWithUnit", "0.0005KB", 1, false},
		{"ExactlyOneByteWithUnit", "0.001KB", 1, false},
		{"HugeExponent", "1e999999999", 0, true},
		{"TinyExponent", "1e-600000000", 0, true},
		{"UnderflowingExponent", "1e-700000000", 0, true},
		{"NegativeUnderflowingExponent", "-1e-999999999", 0, true},
		{"NegativeZero", "-0", 0, false},
		{"ThreeDigitExponent", "0e100", 0, true},
		{"TwoToThe63", "9223372036854775808", 0, true},
		{"Infinity", "inf", 0, true},
		{"Negative", "-1", 0, true},
		{"LeadingPlus", "+5", 5, false},
		{"Hex", "0x10", 0, true},
		{"Binary", "0b1", 0, true},
		{"Octal", "0o7", 0, true},
		{"DoubleUnderscore", "1__0", 0, true},
		{"LeadingUnderscore", "_1", 0, true},
		{"TrailingUnderscore", "1_", 0, true},
		{"FractionWithoutDigits", "1.GiB", 1 << 30, false},
		{"FractionWithoutIntegerPart", ".5GiB", 1 << 29, false},
		{"UnitStartingWithE", "1EB", 0, true},
		{"HexEndingInB", "0x1B", 0, true},
		{"HexEndingInLetter", "0xFF", 0, true},
		{"Fraction", "1/3", 0, true},
		{"DecimalHalfByteTieWithUnit", "0.2505KB", 251, false},
		{"DecimalHalfByteTie", "250.5", 251, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err := ParseResourceString(tc.input)
			if (err != nil) != tc.err {
				t.Errorf("ParseResourceString(%s) expected error: %v, got: %v", tc.input, tc.err, err != nil)
			}
			if result != tc.expected {
				t.Errorf("ParseResourceString(%s) expected %d, got %d", tc.input, tc.expected, result)
			}
		})
	}
}
