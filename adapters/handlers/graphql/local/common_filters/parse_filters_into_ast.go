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

package common_filters

import (
	"encoding/json"
	"fmt"

	"github.com/weaviate/weaviate/adapters/handlers/rest/filterext"
	"github.com/weaviate/weaviate/entities/filters"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

// Extract the filters from the arguments of a Local->Get or Local->Meta query.
func ExtractFilters(args map[string]interface{}, rootClass string) (*filters.LocalFilter, error) {
	where, wherePresent := args["where"]
	if !wherePresent {
		// No filters; all is fine!
		return nil, nil
	} else {
		whereMap := where.(map[string]interface{}) // guaranteed by GraphQL to be a map.
		filter, err := filterMapToModel(whereMap)
		if err != nil {
			return nil, fmt.Errorf("failed to extract filters: %w", err)
		}

		// GraphQL is disabled on namespace-enabled clusters, so Parse leaves
		// the classes on a filter's reference path unqualified.
		return filterext.Parse(filter, rootClass, namespacing.Disabled, nil)
	}
}

func filterMapToModel(m map[string]interface{}) (*models.WhereFilter, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("failed convert map to models.WhereFilter: %w", err)
	}

	var filter WhereFilter
	err = json.Unmarshal(b, &filter)
	if err != nil {
		return nil, fmt.Errorf("failed convert map to models.WhereFilter: %w", err)
	}

	return newConverter().do(&filter)
}

type converter struct{}

func newConverter() *converter {
	return &converter{}
}

func (c *converter) do(in *WhereFilter) (*models.WhereFilter, error) {
	whereFilter := &models.WhereFilter{
		Operator: in.Operator,
		Path:     in.Path,
	}

	if in.ValueInt != nil {
		switch v := in.ValueInt.(type) {
		case float64:
			val := int64(v)
			whereFilter.ValueInt = &val
		case []interface{}:
			ints := make([]int64, len(v))
			for i := range v {
				ints[i] = int64(v[i].(float64))
			}
			whereFilter.ValueIntArray = ints
		default:
			return nil, fmt.Errorf("unsupported type: '%T'", in.ValueInt)
		}
	}
	if in.ValueNumber != nil {
		switch v := in.ValueNumber.(type) {
		case float64:
			whereFilter.ValueNumber = &v
		case []interface{}:
			numbers := make([]float64, len(v))
			for i := range v {
				numbers[i] = v[i].(float64)
			}
			whereFilter.ValueNumberArray = numbers
		default:
			return nil, fmt.Errorf("unsupported type: '%T'", in.ValueNumber)
		}
	}
	if in.ValueBoolean != nil {
		switch v := in.ValueBoolean.(type) {
		case bool:
			whereFilter.ValueBoolean = &v
		case []interface{}:
			bools := make([]bool, len(v))
			for i := range v {
				bools[i] = v[i].(bool)
			}
			whereFilter.ValueBooleanArray = bools
		default:
			return nil, fmt.Errorf("unsupported type: '%T'", in.ValueBoolean)
		}
	}
	if in.ValueString != nil {
		value, valueArray, err := c.parseString(in.ValueString)
		if err != nil {
			return nil, err
		}
		whereFilter.ValueString = value
		whereFilter.ValueStringArray = valueArray
	}
	if in.ValueText != nil {
		value, valueArray, err := c.parseString(in.ValueText)
		if err != nil {
			return nil, err
		}
		whereFilter.ValueText = value
		whereFilter.ValueTextArray = valueArray
	}
	if in.ValueDate != nil {
		value, valueArray, err := c.parseString(in.ValueDate)
		if err != nil {
			return nil, err
		}
		whereFilter.ValueDate = value
		whereFilter.ValueDateArray = valueArray
	}
	if in.ValueGeoRange != nil {
		geoRange, err := c.parseGeoRange(in.ValueGeoRange)
		if err != nil {
			return nil, err
		}
		whereFilter.ValueGeoRange = geoRange
	}

	// recursively build operands
	for i, op := range in.Operands {
		whereFilterOp, err := c.do(op)
		if err != nil {
			return nil, fmt.Errorf("operands[%v]: %w", i, err)
		}
		whereFilter.Operands = append(whereFilter.Operands, whereFilterOp)
	}

	return whereFilter, nil
}

func (c *converter) parseString(in interface{}) (value *string, valueArray []string, err error) {
	switch v := in.(type) {
	case string:
		value = &v
	case []interface{}:
		valueArray = make([]string, len(v))
		for i := range v {
			valueArray[i] = v[i].(string)
		}
	default:
		err = fmt.Errorf("unsupported type: '%T'", in)
	}
	return value, valueArray, err
}

// parseGeoRange validates the center before narrowing it to the
// float32 coordinates of models.GeoCoordinates: a latitude of
// 90.000001 would otherwise round to exactly 90 and pass the range
// check in filterext.Parse even though it is out of range.
func (c *converter) parseGeoRange(in *whereFilterGeoRange) (*models.WhereFilterGeoRange, error) {
	out := &models.WhereFilterGeoRange{Distance: in.Distance}
	if in.GeoCoordinates == nil {
		return out, nil
	}
	lat := in.GeoCoordinates.Latitude
	if lat != nil && !(*lat >= -90 && *lat <= 90) {
		return nil, fmt.Errorf("valueGeoRange: field 'geoCoordinates.latitude' must be within [-90, 90]")
	}
	lon := in.GeoCoordinates.Longitude
	if lon != nil && !(*lon >= -180 && *lon <= 180) {
		return nil, fmt.Errorf("valueGeoRange: field 'geoCoordinates.longitude' must be within [-180, 180]")
	}
	coords := &models.GeoCoordinates{}
	if lat != nil {
		v := float32(*lat)
		coords.Latitude = &v
	}
	if lon != nil {
		v := float32(*lon)
		coords.Longitude = &v
	}
	out.GeoCoordinates = coords
	return out, nil
}

// whereFilterGeoRange mirrors models.WhereFilterGeoRange but keeps
// the coordinates at float64 precision until they are validated.
type whereFilterGeoRange struct {
	Distance       *models.WhereFilterGeoRangeDistance `json:"distance,omitempty"`
	GeoCoordinates *struct {
		Latitude  *float64 `json:"latitude,omitempty"`
		Longitude *float64 `json:"longitude,omitempty"`
	} `json:"geoCoordinates,omitempty"`
}

type WhereFilter struct {
	Operands      []*WhereFilter              `json:"operands"`
	Operator      string                      `json:"operator,omitempty"`
	Path          []string                    `json:"path"`
	ValueBoolean  interface{}                 `json:"valueBoolean,omitempty"`
	ValueDate     interface{}                 `json:"valueDate,omitempty"`
	ValueInt      interface{}                 `json:"valueInt,omitempty"`
	ValueNumber   interface{}                 `json:"valueNumber,omitempty"`
	ValueString   interface{}                 `json:"valueString,omitempty"`
	ValueText     interface{}                 `json:"valueText,omitempty"`
	ValueGeoRange *whereFilterGeoRange `json:"valueGeoRange,omitempty"`
}
