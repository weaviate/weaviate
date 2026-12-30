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

package runtime

import (
	"encoding/json"
	"fmt"
	"math"

	"github.com/dustin/go-humanize"
	"gopkg.in/yaml.v3"

	entcfg "github.com/weaviate/weaviate/entities/config"
)

// ByteSize is a number of bytes that YAML accepts in the same forms as the
// environment variables, such as "1024", "10GiB", "500MB" or "unlimited".
type ByteSize int64

func (b *ByteSize) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("byte size must be a scalar, got %s", node.ShortTag())
	}
	v, err := entcfg.ParseResourceString(node.Value)
	if err != nil {
		return fmt.Errorf("parse byte size %q: %w", node.Value, err)
	}
	*b = ByteSize(v)
	return nil
}

// UnmarshalJSON accepts a JSON number or string, parsed the same way as YAML.
func (b *ByteSize) UnmarshalJSON(data []byte) error {
	text := string(data)
	if len(data) > 0 && data[0] == '"' {
		if err := json.Unmarshal(data, &text); err != nil {
			return err
		}
	}
	v, err := entcfg.ParseResourceString(text)
	if err != nil {
		return fmt.Errorf("parse byte size %s: %w", data, err)
	}
	*b = ByteSize(v)
	return nil
}

func (b ByteSize) String() string {
	if b == math.MaxInt64 {
		return "unlimited"
	}
	// From 1 KiB up IBytes rounds, so the exact count is appended or the audit log would hide a change.
	if b < 1<<10 {
		return humanize.IBytes(uint64(b))
	}
	return fmt.Sprintf("%s (%d B)", humanize.IBytes(uint64(b)), int64(b))
}
