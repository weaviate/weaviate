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

package db

import (
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/storobj"
	"github.com/weaviate/weaviate/usecases/objects"
)

// An object[] whose elements carry a text "beacon" must not be rewritten as
// references when another property is patched.
func TestMergeKeepsObjectArrayWithBeaconKey(t *testing.T) {
	const id = strfmt.UUID("73f2eb5f-5abf-447a-81ca-74b1dd168247")
	devices := []interface{}{map[string]interface{}{"beacon": "abc", "rssi": float64(-41)}}
	cls := &models.Class{Class: "C", Properties: []*models.Property{
		{Name: "name", DataType: schema.DataTypeText.PropString()},
		{Name: "devices", DataType: schema.DataTypeObjectArray.PropString(), NestedProperties: []*models.NestedProperty{
			{Name: "beacon", DataType: schema.DataTypeText.PropString()},
			{Name: "rssi", DataType: schema.DataTypeNumber.PropString()},
		}},
	}}
	stored := storobj.FromObject(&models.Object{
		Class: "C", ID: id,
		Properties: map[string]interface{}{"name": "a", "devices": devices},
	}, nil, nil, nil)
	asBinary, err := stored.MarshalBinary()
	require.NoError(t, err)
	prev, err := storobj.FromBinaryDisk(asBinary, "C")
	require.NoError(t, err)

	next := mergeProps(prev, objects.MergeDocument{
		Class: "C", ID: id, PrimitiveSchema: map[string]interface{}{"name": "b"},
	}, cls)

	assert.Equal(t, devices, next.Properties().(map[string]interface{})["devices"])
}
