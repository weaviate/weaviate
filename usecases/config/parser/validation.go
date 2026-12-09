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

package parser

import (
	"fmt"
	"time"

	"github.com/weaviate/weaviate/entities/cron"
	configRuntime "github.com/weaviate/weaviate/usecases/config/runtime"
)

func ValidateFloatGreaterThan0(val float64) error {
	if val > 0 {
		return nil
	}
	return fmt.Errorf("float greater than 0 expected, got %v", val)
}

func ValidateFloatGreaterThanEqual0(val float64) error {
	if val >= 0 {
		return nil
	}
	return fmt.Errorf("float greater than equal 0 expected, got %v", val)
}

func ValidateIntGreaterThan0(val int) error {
	if val > 0 {
		return nil
	}
	return fmt.Errorf("int greater than 0 expected, got %v", val)
}

func ValidateIntGreaterThanEqual0(val int) error {
	if val >= 0 {
		return nil
	}
	return fmt.Errorf("int greater than equal 0 expected, got %v", val)
}

func ValidateByteSizeGreaterThanEqual0(val configRuntime.ByteSize) error {
	if val >= 0 {
		return nil
	}
	return fmt.Errorf("byte size greater than equal 0 expected, got %d", int64(val))
}

func ValidateDurationGreaterThan0(val time.Duration) error {
	if val > 0 {
		return nil
	}
	return fmt.Errorf("duration greater than 0 expected, got %v", val)
}

func ValidateDurationGreaterThanEqual0(val time.Duration) error {
	if val >= 0 {
		return nil
	}
	return fmt.Errorf("duration greater than equal 0 expected, got %v", val)
}

// ValidateDurationZeroOrInRange accepts exactly 0 (a disable sentinel) or a
// value within [min, max].
func ValidateDurationZeroOrInRange(min, max time.Duration) func(time.Duration) error {
	return func(val time.Duration) error {
		if val == 0 || (val >= min && val <= max) {
			return nil
		}
		return fmt.Errorf("duration 0 (disabled) or within [%v, %v] expected, got %v", min, max, val)
	}
}

// ValidateCronInterval passes a value at or below zero, which asks the caller to
// apply its own default, and otherwise requires an interval the scheduler can run.
func ValidateCronInterval(val time.Duration) error {
	if val <= 0 {
		return nil
	}
	return ValidateGocronSchedule(cron.EverySpec(val))
}

func ValidateGocronSchedule(val string) error {
	if val != "" {
		if _, err := cron.Parser().Parse(val); err != nil {
			return err
		}
	}
	return nil
}
