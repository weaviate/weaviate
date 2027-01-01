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

package objects

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/entities/schema/test_utils"
	"github.com/weaviate/weaviate/entities/search"
	"github.com/weaviate/weaviate/entities/versioned"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authmocks "github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/objects/validation"
)

func Test_autoSchemaManager_determineType(t *testing.T) {
	type fields struct {
		config config.AutoSchema
	}
	type args struct {
		value interface{}
	}

	autoSchemaEnabledFields := fields{
		config: config.AutoSchema{
			Enabled: runtime.NewDynamicValue(true),
		},
	}

	tests := []struct {
		name    string
		fields  fields
		args    args
		want    []schema.DataType
		errMsgs []string
	}{
		{
			name: "fail determining type of nested array (1)",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
			},
			args: args{
				value: []interface{}{[]interface{}{"panic"}},
			},
			errMsgs: []string{"unrecognized data type"},
		},
		{
			name: "fail determining type of nested array (2)",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
			},
			args: args{
				value: []interface{}{[]string{}},
			},
			errMsgs: []string{"unrecognized data type"},
		},
		{
			name: "fail determining type of mixed elements in array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
			},
			args: args{
				value: []interface{}{"something", false},
			},
			errMsgs: []string{"mismatched data type", "'text' expected, got 'boolean'"},
		},
		{
			name: "fail determining type of mixed refs and objects (1)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					map[string]interface{}{"beacon": "weaviate://localhost/df48b9f6-ba48-470c-bf6a-57657cb07390"},
					map[string]interface{}{"propOfObject": "something"},
				},
			},
			errMsgs: []string{"mismatched data type", "reference expected, got 'object'"},
		},
		{
			name: "fail determining type of mixed refs and objects (2)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					map[string]interface{}{"propOfObject": "something"},
					map[string]interface{}{"beacon": "weaviate://localhost/df48b9f6-ba48-470c-bf6a-57657cb07390"},
				},
			},
			errMsgs: []string{"mismatched data type", "'object' expected, got reference"},
		},
		{
			name: "determine text",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
			},
			args: args{
				value: "string",
			},
			want: []schema.DataType{schema.DataTypeText},
		},
		{
			name: "determine text (implicit)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "string",
			},
			want: []schema.DataType{schema.DataTypeText},
		},
		{
			// Passes the RFC3339 shape guard but fails the parse (month 13) - must
			// still fall through to text, not be treated as a date.
			name: "determine text for date-shaped invalid string",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "2002-13-02T15:00:00Z",
			},
			want: []schema.DataType{schema.DataTypeText},
		},
		{
			// Passes the uuid length guard (36) but fails the parse (non-hex) - must
			// still fall through to text, not be treated as a uuid.
			name: "determine text for uuid-shaped invalid string",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz",
			},
			want: []schema.DataType{schema.DataTypeText},
		},
		{
			name: "determine date",
			fields: fields{
				config: config.AutoSchema{
					Enabled:     runtime.NewDynamicValue(true),
					DefaultDate: "date",
				},
			},
			args: args{
				value: "2002-10-02T15:00:00Z",
			},
			want: []schema.DataType{schema.DataTypeDate},
		},
		{
			name: "determine uuid (1)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa",
			},
			want: []schema.DataType{schema.DataTypeUUID},
		},
		{
			name: "determine uuid (2)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "5b2cbe85c38a41f79e8c7406ff6d15aa",
			},
			want: []schema.DataType{schema.DataTypeUUID},
		},
		{
			name: "determine uuid (braced)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "{5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa}",
			},
			want: []schema.DataType{schema.DataTypeUUID},
		},
		{
			name: "determine uuid (urn)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: "urn:uuid:5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa",
			},
			want: []schema.DataType{schema.DataTypeUUID},
		},
		{
			name: "determine date with numeric offset",
			fields: fields{
				config: config.AutoSchema{
					Enabled:     runtime.NewDynamicValue(true),
					DefaultDate: "date",
				},
			},
			args: args{
				value: "2002-10-02T15:00:00+07:00",
			},
			want: []schema.DataType{schema.DataTypeDate},
		},
		{
			name: "determine int",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultNumber: "int",
				},
			},
			args: args{
				value: json.Number("1"),
			},
			want: []schema.DataType{schema.DataTypeInt},
		},
		{
			name: "determine number",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultNumber: "number",
				},
			},
			args: args{
				value: json.Number("1"),
			},
			want: []schema.DataType{schema.DataTypeNumber},
		},
		{
			name: "determine boolean",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultNumber: "number",
				},
			},
			args: args{
				value: true,
			},
			want: []schema.DataType{schema.DataTypeBoolean},
		},
		{
			name: "determine geoCoordinates",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: map[string]interface{}{
					"latitude":  json.Number("1.1"),
					"longitude": json.Number("1.1"),
				},
			},
			want: []schema.DataType{schema.DataTypeGeoCoordinates},
		},
		{
			name: "determine phoneNumber",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: map[string]interface{}{
					"input": "020 1234567",
				},
			},
			want: []schema.DataType{schema.DataTypePhoneNumber},
		},
		{
			name: "determine phoneNumber (2)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: map[string]interface{}{
					"input":          "020 1234567",
					"defaultCountry": "nl",
				},
			},
			want: []schema.DataType{schema.DataTypePhoneNumber},
		},
		{
			name: "determine cross reference",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					map[string]interface{}{"beacon": "weaviate://localhost/df48b9f6-ba48-470c-bf6a-57657cb07390"},
				},
			},
			want: []schema.DataType{schema.DataType("Publication")},
		},
		{
			name: "determine cross references",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					map[string]interface{}{"beacon": "weaviate://localhost/df48b9f6-ba48-470c-bf6a-57657cb07390"},
					map[string]interface{}{"beacon": "weaviate://localhost/df48b9f6-ba48-470c-bf6a-57657cb07391"},
				},
			},
			want: []schema.DataType{schema.DataType("Publication"), schema.DataType("Article")},
		},
		{
			name: "determine text array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
			},
			args: args{
				value: []interface{}{"a", "b"},
			},
			want: []schema.DataType{schema.DataTypeTextArray},
		},
		{
			name: "determine text array (implicit)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{"a", "b"},
			},
			want: []schema.DataType{schema.DataTypeTextArray},
		},
		{
			name: "determine int array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultNumber: "int",
				},
			},
			args: args{
				value: []interface{}{json.Number("11"), json.Number("12")},
			},
			want: []schema.DataType{schema.DataTypeIntArray},
		},
		{
			name: "determine number array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultNumber: "number",
				},
			},
			args: args{
				value: []interface{}{json.Number("1.1"), json.Number("1.2")},
			},
			want: []schema.DataType{schema.DataTypeNumberArray},
		},
		{
			name: "determine boolean array",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{true, false},
			},
			want: []schema.DataType{schema.DataTypeBooleanArray},
		},
		{
			name: "determine date array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:     runtime.NewDynamicValue(true),
					DefaultDate: "date",
				},
			},
			args: args{
				value: []interface{}{"2002-10-02T15:00:00Z", "2002-10-02T15:01:00Z"},
			},
			want: []schema.DataType{schema.DataTypeDateArray},
		},
		{
			name: "determine uuid array (1)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa",
					"57a8564d-089b-4cd9-be39-56681605e0da",
				},
			},
			want: []schema.DataType{schema.DataTypeUUIDArray},
		},
		{
			name: "determine uuid array (2)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"5b2cbe85c38a41f79e8c7406ff6d15aa",
					"57a8564d089b4cd9be3956681605e0da",
				},
			},
			want: []schema.DataType{schema.DataTypeUUIDArray},
		},
		{
			name: "determine uuid array (braced and urn forms)",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"{5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa}",
					"urn:uuid:57a8564d-089b-4cd9-be39-56681605e0da",
				},
			},
			want: []schema.DataType{schema.DataTypeUUIDArray},
		},
		{
			name: "determine date array with numeric offset",
			fields: fields{
				config: config.AutoSchema{
					Enabled:     runtime.NewDynamicValue(true),
					DefaultDate: "date",
				},
			},
			args: args{
				value: []interface{}{"2002-10-02T15:00:00+07:00", "2002-10-02T15:01:00+07:00"},
			},
			want: []schema.DataType{schema.DataTypeDateArray},
		},
		{
			name: "determine mixed string arrays, string first",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"string",
					"57a8564d089b4cd9be3956681605e0da",
				},
			},
			want: []schema.DataType{schema.DataTypeTextArray},
		},
		{
			name: "determine mixed string/UUID arrays, string later",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"57a8564d089b4cd9be3956681605e0da",
					"string",
				},
			},
			want: []schema.DataType{schema.DataTypeTextArray},
		},
		{
			name: "determine mixed string/date arrays, string later",
			fields: fields{
				config: config.AutoSchema{
					Enabled: runtime.NewDynamicValue(true),
				},
			},
			args: args{
				value: []interface{}{
					"2002-10-02T15:00:00Z",
					"string",
				},
			},
			want: []schema.DataType{schema.DataTypeTextArray},
		},
		{
			name: "[deprecated string] determine string",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeString.String(),
				},
			},
			args: args{
				value: "string",
			},
			want: []schema.DataType{schema.DataTypeString},
		},
		{
			name: "[deprecated string] determine string array",
			fields: fields{
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeString.String(),
				},
			},
			args: args{
				value: []interface{}{"a", "b"},
			},
			want: []schema.DataType{schema.DataTypeStringArray},
		},
		{
			name:   "determine object",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"some_number": 1.23,
					"some_bool":   false,
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
		{
			name:   "determine object array",
			fields: autoSchemaEnabledFields,
			args: args{
				value: []interface{}{
					map[string]interface{}{
						"some_number": 1.23,
						"some_bool":   false,
					},
				},
			},
			want: []schema.DataType{schema.DataTypeObjectArray},
		},
		{
			name:   "determine object, not geoCoordinates (too few props 1)",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"latitude": json.Number("1.1"),
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
		{
			name:   "determine object, not geoCoordinates (too few props 2)",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"longitude": json.Number("1.1"),
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
		{
			name:   "determine object, not geoCoordinates (too many props)",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"latitude":   json.Number("1.1"),
					"longitude":  json.Number("1.1"),
					"unrelevant": "some text",
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
		{
			name:   "determine object, not phoneNumber (too few props)",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"defaultCountry": "nl",
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
		{
			name:   "determine object, not phoneNumber (too many props)",
			fields: autoSchemaEnabledFields,
			args: args{
				value: map[string]interface{}{
					"input":                  "020 1234567",
					"defaultCountry":         "nl",
					"internationalFormatted": "+31 20 1234567",
					"countryCode":            31,
					"national":               201234567,
					"nationalFormatted":      "020 1234567",
					"valid":                  true,
				},
			},
			want: []schema.DataType{schema.DataTypeObject},
		},
	}
	for _, tt := range tests {
		vectorRepo := &fakeObjectFinder{}
		vectorRepo.On("ObjectsByID", strfmt.UUID("df48b9f6-ba48-470c-bf6a-57657cb07390"), mock.Anything, mock.Anything, "", "").
			Return(searchResults([]string{"Publication"}), nil).Once()
		vectorRepo.On("ObjectsByID", strfmt.UUID("df48b9f6-ba48-470c-bf6a-57657cb07391"), mock.Anything, mock.Anything, "", "").
			Return(searchResults([]string{"Article"}), nil).Once()
		logger, _ := test.NewNullLogger()
		m := &AutoSchemaManager{
			schemaManager: &fakeSchemaManager{},
			objectFinder:  vectorRepo,
			logger:        logger,
			config:        tt.fields.config,
		}
		t.Run(tt.name, func(t *testing.T) {
			got, err := m.determineType(context.Background(), refTarget{
				authorizer: &authorization.DummyAuthorizer{},
			}, tt.args.value, false)
			if len(tt.errMsgs) == 0 {
				require.NoError(t, err)
				if !reflect.DeepEqual(got, tt.want) {
					t.Errorf("autoSchemaManager.determineType() = %v, want %v", got, tt.want)
				}
			} else {
				for _, errMsg := range tt.errMsgs {
					require.ErrorContains(t, err, errMsg)
				}
				assert.Nil(t, got)
			}
		})
	}
}

func Test_couldBeRFC3339(t *testing.T) {
	// Guard must accept every string time.Parse(RFC3339) can accept and may be
	// broader; it must never reject a valid timestamp.
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "minimal Zulu", value: "2002-10-02T15:00:00Z", want: true},
		{name: "numeric offset", value: "2002-10-02T15:00:00+07:00", want: true},
		{name: "fractional seconds", value: "2002-10-02T15:00:00.123Z", want: true},
		{name: "lowercase t accepted", value: "2002-10-02t15:00:00z", want: true},
		{name: "too short", value: "2002-10-02T15:00:0", want: false},
		{name: "wrong separator at 4", value: "2002/10-02T15:00:00Z", want: false},
		{name: "wrong separator at 7", value: "2002-10/02T15:00:00Z", want: false},
		{name: "wrong separator at 10", value: "2002-10-02 15:00:00Z", want: false},
		{name: "plain text", value: "just a sentence value", want: false},
		{name: "empty", value: "", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, couldBeRFC3339(tt.value))
		})
	}
}

func Test_couldBeUUID(t *testing.T) {
	// Guard must accept every length uuid.Parse can accept (32, 36, 38, 45) and
	// may be broader; it must never reject a valid UUID.
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "no hyphens (32)", value: "5b2cbe85c38a41f79e8c7406ff6d15aa", want: true},
		{name: "canonical (36)", value: "5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa", want: true},
		{name: "braced (38)", value: "{5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa}", want: true},
		{name: "urn (45)", value: "urn:uuid:5b2cbe85-c38a-41f7-9e8c-7406ff6d15aa", want: true},
		{name: "too short (31)", value: "5b2cbe85c38a41f79e8c7406ff6d15a", want: false},
		{name: "too long (46)", value: "urn:uuid:5b2cbe85-c38a-41f7-9e8c-7406ff6d15aax", want: false},
		{name: "plain text", value: "string", want: false},
		{name: "empty", value: "", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, couldBeUUID(tt.value))
		})
	}
}

func Test_autoSchemaManager_autoSchema_emptyRequest(t *testing.T) {
	// given
	vectorRepo := &fakeObjectFinder{}
	vectorRepo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(&search.Result{ClassName: "Publication"}, nil).Once()
	schemaManager := &fakeSchemaManager{}
	logger, _ := test.NewNullLogger()
	autoSchemaManager := &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  vectorRepo,
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultString: schema.DataTypeText.String(),
			DefaultNumber: "number",
			DefaultDate:   "date",
		},
		logger: logger,
	}

	var obj *models.Object

	knownClasses := map[string]versioned.Class{}

	_, err := autoSchemaManager.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, knownClasses, obj)
	assert.EqualError(t, fmt.Errorf(validation.ErrorMissingObject), err.Error())
}

func Test_autoSchemaManager_autoSchema_create(t *testing.T) {
	// given
	vectorRepo := &fakeObjectFinder{}
	vectorRepo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(&search.Result{ClassName: "Publication"}, nil).Once()
	schemaManager := &fakeSchemaManager{}
	logger, _ := test.NewNullLogger()
	autoSchemaManager := &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  vectorRepo,
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultString: schema.DataTypeText.String(),
			DefaultNumber: "number",
			DefaultDate:   "date",
		},
		logger: logger,
	}
	obj := &models.Object{
		Class: "Publication",
		Properties: map[string]interface{}{
			"name":            "Jodie Sparrow",
			"age":             json.Number("30"),
			"publicationDate": "2002-10-02T15:00:00Z",
			"textArray":       []interface{}{"a", "b"},
			"numberArray":     []interface{}{json.Number("30")},
		},
	}
	knownClasses := map[string]versioned.Class{}

	// when
	schemaBefore := schemaManager.GetSchemaResponse
	_, err := autoSchemaManager.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, knownClasses, obj)
	schemaAfter := schemaManager.GetSchemaResponse

	// then
	require.Nil(t, schemaBefore.Objects)
	require.Nil(t, err)
	require.NotNil(t, schemaAfter.Objects)
	assert.Equal(t, 1, len(schemaAfter.Objects.Classes))

	class := schemaAfter.Objects.Classes[0]
	assert.Equal(t, "Publication", class.Class)
	assert.Equal(t, 5, len(class.Properties))
	require.NotNil(t, getProperty(class.Properties, "name"))
	assert.Equal(t, "name", getProperty(class.Properties, "name").Name)
	assert.Equal(t, "text", getProperty(class.Properties, "name").DataType[0])
	require.NotNil(t, getProperty(class.Properties, "age"))
	assert.Equal(t, "age", getProperty(class.Properties, "age").Name)
	assert.Equal(t, "number", getProperty(class.Properties, "age").DataType[0])
	require.NotNil(t, getProperty(class.Properties, "publicationDate"))
	assert.Equal(t, "publicationDate", getProperty(class.Properties, "publicationDate").Name)
	assert.Equal(t, "date", getProperty(class.Properties, "publicationDate").DataType[0])
	require.NotNil(t, getProperty(class.Properties, "textArray"))
	assert.Equal(t, "textArray", getProperty(class.Properties, "textArray").Name)
	assert.Equal(t, "text[]", getProperty(class.Properties, "textArray").DataType[0])
	require.NotNil(t, getProperty(class.Properties, "numberArray"))
	assert.Equal(t, "numberArray", getProperty(class.Properties, "numberArray").Name)
	assert.Equal(t, "number[]", getProperty(class.Properties, "numberArray").DataType[0])
	assert.Empty(t, class.VectorIndexType)
	assert.Empty(t, class.Vectorizer)
	assert.Nil(t, class.VectorIndexConfig)
	require.Len(t, class.VectorConfig, 1)
	defaultVector, ok := class.VectorConfig[modelsext.DefaultNamedVectorName]
	require.True(t, ok)
	assert.Equal(t, map[string]interface{}{"none": map[string]interface{}{}}, defaultVector.Vectorizer)
	assert.Equal(t, "hnsw", defaultVector.VectorIndexType)
	assert.NotNil(t, defaultVector.VectorIndexConfig)
}

func Test_autoSchemaManager_autoSchema_update(t *testing.T) {
	// given
	vectorRepo := &fakeObjectFinder{}
	vectorRepo.On("ObjectByID", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(&search.Result{ClassName: "Publication"}, nil).Once()
	logger, _ := test.NewNullLogger()

	class := &models.Class{
		Class: "Publication",
		Properties: []*models.Property{
			{
				Name:     "age",
				DataType: []string{"int"},
			},
		},
	}
	schemaManager := &fakeSchemaManager{
		GetSchemaResponse: schema.Schema{
			Objects: &models.Schema{
				Classes: []*models.Class{class},
			},
		},
	}
	autoSchemaManager := &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  vectorRepo,
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultString: schema.DataTypeText.String(),
			DefaultNumber: "int",
			DefaultDate:   "date",
		},
		logger: logger,
	}
	obj := &models.Object{
		Class: "Publication",
		Properties: map[string]interface{}{
			"name":            "Jodie Sparrow",
			"age":             json.Number("30"),
			"publicationDate": "2002-10-02T15:00:00Z",
			"textArray":       []interface{}{"a", "b"},
			"numberArray":     []interface{}{json.Number("30")},
		},
	}
	// when
	// then
	schemaBefore := schemaManager.GetSchemaResponse
	require.NotNil(t, schemaBefore.Objects)
	assert.Equal(t, 1, len(schemaBefore.Objects.Classes))
	assert.Equal(t, "Publication", schemaBefore.Objects.Classes[0].Class)
	assert.Equal(t, 1, len(schemaBefore.Objects.Classes[0].Properties))
	assert.Equal(t, "age", schemaBefore.Objects.Classes[0].Properties[0].Name)
	assert.Equal(t, "int", schemaBefore.Objects.Classes[0].Properties[0].DataType[0])

	knownClasses := map[string]versioned.Class{
		class.Class: {Version: 0, Class: class},
	}

	_, err := autoSchemaManager.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, knownClasses, obj)
	require.Nil(t, err)

	schemaAfter := schemaManager.GetSchemaResponse
	require.NotNil(t, schemaAfter.Objects)
	assert.Equal(t, 1, len(schemaAfter.Objects.Classes))
	assert.Equal(t, "Publication", schemaAfter.Objects.Classes[0].Class)
	assert.Equal(t, 5, len(schemaAfter.Objects.Classes[0].Properties))
	require.NotNil(t, getProperty(schemaAfter.Objects.Classes[0].Properties, "age"))
	assert.Equal(t, "age", getProperty(schemaAfter.Objects.Classes[0].Properties, "age").Name)
	assert.Equal(t, "int", getProperty(schemaAfter.Objects.Classes[0].Properties, "age").DataType[0])
	require.NotNil(t, getProperty(schemaAfter.Objects.Classes[0].Properties, "name"))
	assert.Equal(t, "name", getProperty(schemaAfter.Objects.Classes[0].Properties, "name").Name)
	assert.Equal(t, "text", getProperty(schemaAfter.Objects.Classes[0].Properties, "name").DataType[0])
	require.NotNil(t, getProperty(schemaAfter.Objects.Classes[0].Properties, "publicationDate"))
	assert.Equal(t, "publicationDate", getProperty(schemaAfter.Objects.Classes[0].Properties, "publicationDate").Name)
	assert.Equal(t, "date", getProperty(schemaAfter.Objects.Classes[0].Properties, "publicationDate").DataType[0])
	require.NotNil(t, getProperty(schemaAfter.Objects.Classes[0].Properties, "textArray"))
	assert.Equal(t, "textArray", getProperty(schemaAfter.Objects.Classes[0].Properties, "textArray").Name)
	assert.Equal(t, "text[]", getProperty(schemaAfter.Objects.Classes[0].Properties, "textArray").DataType[0])
	require.NotNil(t, getProperty(schemaAfter.Objects.Classes[0].Properties, "numberArray"))
	assert.Equal(t, "numberArray", getProperty(schemaAfter.Objects.Classes[0].Properties, "numberArray").Name)
	assert.Equal(t, "int[]", getProperty(schemaAfter.Objects.Classes[0].Properties, "numberArray").DataType[0])
}

// laggingSchemaManager holds one class on a node whose local schema lags the
// leader. Its AddClassProperty reads the class as of the last version
// WaitForUpdate caught up to.
type laggingSchemaManager struct {
	fakeSchemaManager
	snapshots []*models.Class // the class after each write; version i+1 wrote snapshots[i]
	applied   uint64
}

func (l *laggingSchemaManager) write(class *models.Class) uint64 {
	l.snapshots = append(l.snapshots, class)
	return uint64(len(l.snapshots))
}

func (l *laggingSchemaManager) AddClass(_ context.Context, _ *models.Principal,
	class *models.Class,
) (*models.Class, uint64, error) {
	return class, l.write(class), nil
}

func (l *laggingSchemaManager) AddClassProperty(_ context.Context, _ *models.Principal,
	className string, _ bool, props ...*models.Property,
) (*models.Class, uint64, error) {
	if l.applied == 0 {
		return nil, 0, fmt.Errorf("class %q: not found", className)
	}
	local := *l.snapshots[l.applied-1]
	local.Properties = append(slices.Clone(local.Properties), props...)
	leader := *l.snapshots[len(l.snapshots)-1]
	leader.Properties = append(slices.Clone(leader.Properties), props...)
	return &local, l.write(&leader), nil
}

func (l *laggingSchemaManager) WaitForUpdate(_ context.Context, version uint64) error {
	if version > l.applied && l.WaitForUpdateErr != nil {
		return l.WaitForUpdateErr
	}
	l.applied = max(l.applied, version)
	return nil
}

func Test_autoSchemaManager_autoSchema_laggingLocalSchema(t *testing.T) {
	const className = "Movie"
	errNeverApplied := errors.New("local schema never reaches the version")
	tests := []struct {
		name string
		// classOnLeader creates the class with a title property before the
		// batch. classApplied says whether this node has applied it.
		classOnLeader, classApplied bool
		waitErr                     error
		objects                     []map[string]interface{}
		wantProps                   []string
	}{
		{
			name:          "class fetched from the leader, not applied here",
			classOnLeader: true,
			objects:       []map[string]interface{}{{"title": "Heat", "director": "Mann"}},
			wantProps:     []string{"title", "director"},
		},
		{
			name:          "property added by an earlier object in the batch",
			classOnLeader: true,
			classApplied:  true,
			objects: []map[string]interface{}{
				{"title": "Heat", "director": "Mann"},
				{"title": "Ronin", "genre": "thriller"},
			},
			wantProps: []string{"title", "director", "genre"},
		},
		{
			name:          "class never applied here before the wait gives up",
			classOnLeader: true,
			waitErr:       errNeverApplied,
			objects:       []map[string]interface{}{{"title": "Heat", "director": "Mann"}},
			wantProps:     []string{"title"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &laggingSchemaManager{}
			sm.WaitForUpdateErr = tt.waitErr
			classes := map[string]versioned.Class{}
			if tt.classOnLeader {
				class := &models.Class{
					Class:      className,
					Properties: []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
				}
				version := sm.write(class)
				classes[className] = versioned.Class{Class: class, Version: version}
				if tt.classApplied {
					sm.applied = version
				}
			}
			logger, _ := test.NewNullLogger()
			m := &AutoSchemaManager{
				schemaManager: sm,
				objectFinder:  &fakeObjectFinder{},
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
				logger: logger,
			}

			// validateAndGetVector calls autoSchema once per object.
			var err error
			for _, props := range tt.objects {
				if _, err = m.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, classes,
					&models.Object{Class: className, Properties: props}); err != nil {
					break
				}
			}
			if tt.waitErr != nil {
				require.ErrorIs(t, err, tt.waitErr)
			} else {
				require.NoError(t, err)
			}

			var gotProps []string
			for _, p := range classes[className].Properties {
				gotProps = append(gotProps, p.Name)
			}
			assert.ElementsMatch(t, tt.wantProps, gotProps)
		})
	}
}

// The batch must stay gated on the version the class was fetched at when
// AddClassProperty reports none (0-weaviate-issues#697).
func Test_autoSchemaManager_autoSchema_keepsFetchedVersionWhenNothingIsAdded(t *testing.T) {
	class := &models.Class{
		Class:      "Movie",
		Properties: []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
	}
	schemaManager := &fakeSchemaManager{
		GetSchemaResponse: schema.Schema{Objects: &models.Schema{Classes: []*models.Class{class}}},
		AutoSchemaVersion: 0,
	}
	logger, _ := test.NewNullLogger()
	m := &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  &fakeObjectFinder{},
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultString: schema.DataTypeText.String(),
		},
		logger: logger,
	}
	const fetchedAt uint64 = 17
	classes := map[string]versioned.Class{class.Class: {Class: class, Version: fetchedAt}}

	version, err := m.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, classes,
		&models.Object{Class: class.Class, Properties: map[string]interface{}{"title": "Heat", "director": "Mann"}})
	require.NoError(t, err)
	assert.Equal(t, fetchedAt, version)
	assert.Equal(t, fetchedAt, classes[class.Class].Version)
}

func Test_autoSchemaManager_getProperties(t *testing.T) {
	type testCase struct {
		name               string
		valProperties      map[string]interface{}
		expectedProperties []*models.Property
	}

	testCases := []testCase{
		{
			name: "mixed 1",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_int":  json.Number("123"),
					"nested_text": "some text",
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_bool_lvl2": false,
							"nested_numbers_lvl2": []interface{}{
								json.Number("11.11"),
							},
						},
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_int",
							DataType: schema.DataTypeNumber.PropString(),
						},
						{
							Name:     "nested_text",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_bool_lvl2",
									DataType: schema.DataTypeBoolean.PropString(),
								},
								{
									Name:     "nested_numbers_lvl2",
									DataType: schema.DataTypeNumberArray.PropString(),
								},
							},
						},
					},
				},
			},
		},
		{
			name: "mixed 2",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_number": json.Number("123"),
					"nested_text":   "some text",
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_date_lvl2": "2022-01-01T00:00:00+02:00",
							"nested_numbers_lvl2": []interface{}{
								json.Number("11.11"),
							},
						},
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_number",
							DataType: schema.DataTypeNumber.PropString(),
						},
						{
							Name:     "nested_text",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_date_lvl2",
									DataType: schema.DataTypeDate.PropString(),
								},
								{
									Name:     "nested_numbers_lvl2",
									DataType: schema.DataTypeNumberArray.PropString(),
								},
							},
						},
					},
				},
			},
		},
		{
			name: "ref",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_ref_wannabe": []interface{}{
						map[string]interface{}{
							"beacon": "weaviate://localhost/Soup/8c156d37-81aa-4ce9-a811-621e2702b825",
						},
					},
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_ref_wannabe_lvl2": []interface{}{
								map[string]interface{}{
									"beacon": "weaviate://localhost/Soup/8c156d37-81aa-4ce9-a811-621e2702b825",
								},
							},
						},
					},
				},
				"ref": []interface{}{
					map[string]interface{}{
						"beacon": "weaviate://localhost/Soup/8c156d37-81aa-4ce9-a811-621e2702b825",
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_ref_wannabe",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "beacon",
									DataType: schema.DataTypeText.PropString(),
								},
							},
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_ref_wannabe_lvl2",
									DataType: schema.DataTypeObjectArray.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "beacon",
											DataType: schema.DataTypeText.PropString(),
										},
									},
								},
							},
						},
					},
				},
				{
					Name:     "ref",
					DataType: []string{"Soup"},
				},
			},
		},
		{
			name: "phone",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_phone_wannabe": map[string]interface{}{
						"input":          "020 1234567",
						"defaultCountry": "nl",
					},
					"nested_phone_wannabes": []interface{}{
						map[string]interface{}{
							"input":          "020 1234567",
							"defaultCountry": "nl",
						},
					},
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_phone_wannabe_lvl2": map[string]interface{}{
								"input":          "020 1234567",
								"defaultCountry": "nl",
							},
							"nested_phone_wannabes_lvl2": []interface{}{
								map[string]interface{}{
									"input":          "020 1234567",
									"defaultCountry": "nl",
								},
							},
						},
					},
				},
				"phone": map[string]interface{}{
					"input":          "020 1234567",
					"defaultCountry": "nl",
				},
				"phone_wannabes": []interface{}{
					map[string]interface{}{
						"input":          "020 1234567",
						"defaultCountry": "nl",
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_phone_wannabe",
							DataType: schema.DataTypeObject.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "input",
									DataType: schema.DataTypeText.PropString(),
								},
								{
									Name:     "defaultCountry",
									DataType: schema.DataTypeText.PropString(),
								},
							},
						},
						{
							Name:     "nested_phone_wannabes",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "input",
									DataType: schema.DataTypeText.PropString(),
								},
								{
									Name:     "defaultCountry",
									DataType: schema.DataTypeText.PropString(),
								},
							},
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_phone_wannabe_lvl2",
									DataType: schema.DataTypeObject.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "input",
											DataType: schema.DataTypeText.PropString(),
										},
										{
											Name:     "defaultCountry",
											DataType: schema.DataTypeText.PropString(),
										},
									},
								},
								{
									Name:     "nested_phone_wannabes_lvl2",
									DataType: schema.DataTypeObjectArray.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "input",
											DataType: schema.DataTypeText.PropString(),
										},
										{
											Name:     "defaultCountry",
											DataType: schema.DataTypeText.PropString(),
										},
									},
								},
							},
						},
					},
				},
				{
					Name:     "phone",
					DataType: schema.DataTypePhoneNumber.PropString(),
				},
				{
					Name:     "phone_wannabes",
					DataType: schema.DataTypeObjectArray.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "input",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "defaultCountry",
							DataType: schema.DataTypeText.PropString(),
						},
					},
				},
			},
		},
		{
			name: "geo",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_geo_wannabe": map[string]interface{}{
						"latitude":  json.Number("1.1"),
						"longitude": json.Number("2.2"),
					},
					"nested_geo_wannabes": []interface{}{
						map[string]interface{}{
							"latitude":  json.Number("1.1"),
							"longitude": json.Number("2.2"),
						},
					},
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_geo_wannabe_lvl2": map[string]interface{}{
								"latitude":  json.Number("1.1"),
								"longitude": json.Number("2.2"),
							},
							"nested_geo_wannabes_lvl2": []interface{}{
								map[string]interface{}{
									"latitude":  json.Number("1.1"),
									"longitude": json.Number("2.2"),
								},
							},
						},
					},
				},
				"geo": map[string]interface{}{
					"latitude":  json.Number("1.1"),
					"longitude": json.Number("2.2"),
				},
				"geo_wannabes": []interface{}{
					map[string]interface{}{
						"latitude":  json.Number("1.1"),
						"longitude": json.Number("2.2"),
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_geo_wannabe",
							DataType: schema.DataTypeObject.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "latitude",
									DataType: schema.DataTypeNumber.PropString(),
								},
								{
									Name:     "longitude",
									DataType: schema.DataTypeNumber.PropString(),
								},
							},
						},
						{
							Name:     "nested_geo_wannabes",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "latitude",
									DataType: schema.DataTypeNumber.PropString(),
								},
								{
									Name:     "longitude",
									DataType: schema.DataTypeNumber.PropString(),
								},
							},
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_geo_wannabe_lvl2",
									DataType: schema.DataTypeObject.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "latitude",
											DataType: schema.DataTypeNumber.PropString(),
										},
										{
											Name:     "longitude",
											DataType: schema.DataTypeNumber.PropString(),
										},
									},
								},
								{
									Name:     "nested_geo_wannabes_lvl2",
									DataType: schema.DataTypeObjectArray.PropString(),
									NestedProperties: []*models.NestedProperty{
										{
											Name:     "latitude",
											DataType: schema.DataTypeNumber.PropString(),
										},
										{
											Name:     "longitude",
											DataType: schema.DataTypeNumber.PropString(),
										},
									},
								},
							},
						},
					},
				},
				{
					Name:     "geo",
					DataType: schema.DataTypeGeoCoordinates.PropString(),
				},
				{
					Name:     "geo_wannabes",
					DataType: schema.DataTypeObjectArray.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "latitude",
							DataType: schema.DataTypeNumber.PropString(),
						},
						{
							Name:     "longitude",
							DataType: schema.DataTypeNumber.PropString(),
						},
					},
				},
			},
		},
		{
			name: "case more than 1 item in slice",
			valProperties: map[string]interface{}{
				"name": "someName",
				"objectProperty": map[string]interface{}{
					"nested_int":  json.Number("123"),
					"nested_text": "some text",
					"nested_objects": []interface{}{
						map[string]interface{}{
							"nested_bool_lvl2": false,
							"nested_numbers_lvl2": []interface{}{
								json.Number("11.11"),
								float64(100),
							},
						},
						map[string]interface{}{
							"nested_bool_lvl3": false,
							"nested_numbers_lvl3": []interface{}{
								float64(100),
							},
						},
					},
				},
			},
			expectedProperties: []*models.Property{
				{
					Name:     "name",
					DataType: schema.DataTypeText.PropString(),
				},
				{
					Name:     "objectProperty",
					DataType: schema.DataTypeObject.PropString(),
					NestedProperties: []*models.NestedProperty{
						{
							Name:     "nested_int",
							DataType: schema.DataTypeNumber.PropString(),
						},
						{
							Name:     "nested_text",
							DataType: schema.DataTypeText.PropString(),
						},
						{
							Name:     "nested_objects",
							DataType: schema.DataTypeObjectArray.PropString(),
							NestedProperties: []*models.NestedProperty{
								{
									Name:     "nested_bool_lvl2",
									DataType: schema.DataTypeBoolean.PropString(),
								},
								{
									Name:     "nested_numbers_lvl2",
									DataType: schema.DataTypeNumberArray.PropString(),
								},
								{
									Name:     "nested_bool_lvl3",
									DataType: schema.DataTypeBoolean.PropString(),
								},
								{
									Name:     "nested_numbers_lvl3",
									DataType: schema.DataTypeNumberArray.PropString(),
								},
							},
						},
					},
				},
			},
		},
	}

	manager := &AutoSchemaManager{
		schemaManager: &fakeSchemaManager{},
		objectFinder:  &fakeObjectFinder{},
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultNumber: schema.DataTypeNumber.String(),
			DefaultString: schema.DataTypeText.String(),
			DefaultDate:   schema.DataTypeDate.String(),
		},
	}

	for i, tc := range testCases {
		t.Run(fmt.Sprintf("testCase_%d", i), func(t *testing.T) {
			properties, _ := manager.getProperties(context.Background(), &models.Object{
				Class:      "ClassWithObjectProps",
				Properties: tc.valProperties,
			}, nil, &authorization.DummyAuthorizer{}, nil)

			assertPropsMatch(t, tc.expectedProperties, properties)
		})
	}
}

// Test_autoSchemaManager_getProperties_beaconWithoutClass pins how auto-schema
// types a beacon that omits its class. A property that exists is typed by what
// it records, and a new one by the id looked up in the source namespace.
func Test_autoSchemaManager_getProperties_beaconWithoutClass(t *testing.T) {
	confinedPrincipal := &models.Principal{Username: "u", Namespace: "customer1"}
	globalOperator := &models.Principal{Username: "admin", IsGlobalOperator: true}
	cases := []struct {
		name             string
		principal        *models.Principal
		sourceClass      string
		tenant           string        // the object's tenant, which the lookup must not carry
		schemaClass      *models.Class // what the collection already holds, nil while it is new
		schemaAnswers    bool          // the schema types the property, so no id lookup may run
		beaconClass      string        // the class the beacon names, "" for none
		lookupIn         string        // the namespace the lookup has to search
		repoClasses      []string      // what ObjectsByID finds there, in the order it lists them
		repoErr          error
		authorizerErr    error
		deniedResources  []string
		checkedClasses   []string
		expectedDataType []string
		expectedErr      string
	}{
		{
			// The validator rewrites the beacon with this same class, so
			// searching for the id would answer an answered question.
			name:             "existing reference property answers without a lookup",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "customer1:Movies"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"Movies"},
		},
		{
			name:             "existing multi-target property answers without a lookup",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "customer1:Movies", "customer1:Shows"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"Movies"},
		},
		{
			name:             "existing primitive property types the beacon as an object",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "text"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"object[]"},
		},
		{
			name:             "existing object property types the beacon as an object",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "object"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"object[]"},
		},
		{
			// The beacon has to reach the nested merge, which adds it to the
			// property's nested properties so validation accepts it.
			name:             "existing object[] property types the beacon as an object",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "object[]"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"object[]"},
		},
		{
			name:             "existing object[] property types a beacon naming its class as an object",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "object[]"),
			beaconClass:      "Ledger",
			lookupIn:         "customer1",
			schemaAnswers:    true,
			expectedDataType: []string{"object[]"},
		},
		{
			name:             "collection holding another property still looks the id up",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("other", "customer1:Movies"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			checkedClasses:   []string{"customer1:Ledger"},
			expectedDataType: []string{"Ledger"},
		},
		{
			name:             "own namespace resolves, prefix stripped",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Movies"},
			checkedClasses:   []string{"customer1:Movies"},
			expectedDataType: []string{"Movies"},
		},
		{
			name:             "a later readable collection resolves",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Movies", "customer1:Shows"},
			deniedResources:  authorization.Collections("customer1:Movies"),
			checkedClasses:   []string{"customer1:Movies", "customer1:Shows"},
			expectedDataType: []string{"Shows"},
		},
		{
			// Asking a multi-tenant collection for the tenant would activate it
			// there, in a collection the write never named.
			name:             "multi-tenant object looks the id up without its tenant",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			tenant:           "tenant1",
			schemaClass:      &models.Class{MultiTenancyConfig: &models.MultiTenancyConfig{Enabled: true}},
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Movies"},
			checkedClasses:   []string{"customer1:Movies"},
			expectedDataType: []string{"Movies"},
		},
		{
			name:        "unknown uuid does not resolve",
			principal:   confinedPrincipal,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			expectedErr: "name it in the beacon",
		},
		{
			// A recorded target outside the source namespace is no reference this
			// write may use, and no class name from it may reach the caller.
			name:             "property recording another namespace answers without a lookup",
			principal:        confinedPrincipal,
			sourceClass:      "customer1:Library",
			schemaClass:      classWithProperty("watched", "customer2:Secret"),
			lookupIn:         "customer1",
			repoClasses:      []string{"customer1:Ledger"},
			schemaAnswers:    true,
			expectedDataType: []string{"object[]"},
		},
		{
			// Typing the property from a failed lookup would store every later
			// beacon on it as text, so the object fails instead.
			name:        "failed lookup fails the object",
			principal:   confinedPrincipal,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			repoErr:     assert.AnError,
			expectedErr: "cannot resolve the collection of beacon",
		},
		{
			name:        "suspended namespace is named as the reason",
			principal:   globalOperator,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			repoErr:     fmt.Errorf("search index customer1_movies: %w", namespaces.ErrNamespaceSuspended),
			expectedErr: "element [0]: namespace is suspended",
		},
		{
			name:        "resuming namespace is named as the reason",
			principal:   globalOperator,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			repoErr:     fmt.Errorf("search index customer1_movies: %w", namespaces.ErrNamespaceResuming),
			expectedErr: "element [0]: namespace is resuming",
		},
		{
			name:        "deleting namespace is named as the reason",
			principal:   globalOperator,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			repoErr:     fmt.Errorf("search index customer1_movies: %w", namespaces.ErrNamespaceDeleting),
			expectedErr: "element [0]: namespace is being deleted",
		},
		{
			name:        "a refusal another node answered is named as the reason",
			principal:   globalOperator,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			repoErr:     errors.New("search index customer1_movies: get remote object: shard=s1: unexpected status code 500 (namespace is suspended\n)"),
			expectedErr: "element [0]: namespace is suspended",
		},
		{
			name:           "authorization backend failure is returned",
			principal:      confinedPrincipal,
			sourceClass:    "customer1:Library",
			lookupIn:       "customer1",
			repoClasses:    []string{"customer1:Movies"},
			authorizerErr:  errors.New("authorization backend failed"),
			checkedClasses: []string{"customer1:Movies"},
			expectedErr:    "authorization backend failed",
		},
		{
			// A reference may not cross namespaces, and an operator writing
			// into a namespaced collection is bound by that too.
			name:        "global operator looks the id up in the source namespace",
			principal:   globalOperator,
			sourceClass: "customer1:Library",
			lookupIn:    "customer1",
			expectedErr: "name it in the beacon",
		},
		{
			name:             "global operator resolves an unqualified class",
			principal:        globalOperator,
			sourceClass:      "Library",
			repoClasses:      []string{"Movies"},
			checkedClasses:   []string{"Movies"},
			expectedDataType: []string{"Movies"},
		},
		{
			name:             "principal-less caller resolves an unqualified class",
			sourceClass:      "Library",
			repoClasses:      []string{"Movies"},
			checkedClasses:   []string{"Movies"},
			expectedDataType: []string{"Movies"},
		},
	}
	id := strfmt.UUID("00000000-1111-2222-3333-444444444444")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vectorRepo := &fakeObjectFinder{}
			vectorRepo.On("ObjectsByID", id, mock.Anything, mock.Anything, "", tc.lookupIn).
				Return(searchResults(tc.repoClasses), tc.repoErr).Once()
			manager := newBeaconTestManager(vectorRepo)
			authorizer := authmocks.NewMockAuthorizer()
			if tc.authorizerErr != nil {
				authorizer.SetErr(tc.authorizerErr)
			}
			authorizer.Deny(tc.deniedResources...)

			properties, err := manager.getProperties(context.Background(), &models.Object{
				Class:  tc.sourceClass,
				Tenant: tc.tenant,
				Properties: map[string]interface{}{
					"watched": []interface{}{
						map[string]interface{}{"beacon": crossref.NewLocalhost(tc.beaconClass, id).String()},
					},
				},
			}, tc.principal, authorizer, tc.schemaClass)

			if tc.expectedErr != "" {
				require.ErrorContains(t, err, tc.expectedErr)
				if tc.authorizerErr != nil {
					require.ErrorIs(t, err, tc.authorizerErr)
				}
				if tc.repoErr != nil {
					assert.NotContains(t, err.Error(), tc.repoErr.Error(),
						"the repo error names the index it failed on, so it must not reach the caller")
				}
			} else {
				require.NoError(t, err)
				require.Len(t, properties, 1)
				assert.Equal(t, "watched", properties[0].Name)
				assert.Equal(t, tc.expectedDataType, properties[0].DataType)
			}

			require.Len(t, authorizer.Calls(), len(tc.checkedClasses))
			for i, class := range tc.checkedClasses {
				call := authorizer.Calls()[i]
				assert.Equal(t, authorization.READ, call.Verb)
				assert.Equal(t, authorization.Collections(class), call.Resources)
				assert.Equal(t, authmocks.MethodAuthorizeSilent, call.Method)
			}
			if tc.schemaAnswers {
				vectorRepo.AssertNotCalled(t, "ObjectsByID",
					mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			}
		})
	}
}

// Test_autoSchemaManager_getProperties_beaconWithoutClassMixedArray pins the
// error for a list mixing a beacon whose id the source namespace holds with
// one whose id it does not. Only the first types as a reference.
func Test_autoSchemaManager_getProperties_beaconWithoutClassMixedArray(t *testing.T) {
	ownID := strfmt.UUID("00000000-1111-2222-3333-444444444444")
	otherID := strfmt.UUID("00000000-1111-2222-3333-555555555555")
	cases := []struct {
		name    string
		beacons []strfmt.UUID
		errMsg  string
	}{
		{
			name:    "own namespace first",
			beacons: []strfmt.UUID{ownID, otherID},
			errMsg:  "element [1]: cannot resolve the collection of beacon",
		},
		{
			name:    "other namespace first",
			beacons: []strfmt.UUID{otherID, ownID},
			errMsg:  "element [0]: cannot resolve the collection of beacon",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vectorRepo := &fakeObjectFinder{}
			vectorRepo.On("ObjectsByID", ownID, mock.Anything, mock.Anything, "", "customer1").
				Return(searchResults([]string{"customer1:Movies"}), nil)
			vectorRepo.On("ObjectsByID", otherID, mock.Anything, mock.Anything, "", "customer1").
				Return(searchResults(nil), nil)
			manager := newBeaconTestManager(vectorRepo)

			values := make([]interface{}, len(tc.beacons))
			for i, id := range tc.beacons {
				values[i] = map[string]interface{}{"beacon": "weaviate://localhost/" + id.String()}
			}
			_, err := manager.getProperties(context.Background(), &models.Object{
				Class:      "customer1:Library",
				Properties: map[string]interface{}{"watched": values},
			}, &models.Principal{Username: "u", Namespace: "customer1"}, &authorization.DummyAuthorizer{}, nil)
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

// classWithProperty builds the collection a caller writes into, holding one
// property under the given data types.
func classWithProperty(name string, dataType ...string) *models.Class {
	return &models.Class{Properties: []*models.Property{{Name: name, DataType: dataType}}}
}

// searchResults builds what ObjectsByID returns for the given class names, and
// nil for none so the fake reports the not-found answer.
func searchResults(classNames []string) search.Results {
	if len(classNames) == 0 {
		return nil
	}
	results := make(search.Results, len(classNames))
	for i, name := range classNames {
		results[i] = search.Result{ClassName: name}
	}
	return results
}

func newBeaconTestManager(vectorRepo *fakeObjectFinder) *AutoSchemaManager {
	logger, _ := test.NewNullLogger()
	return &AutoSchemaManager{
		schemaManager: &fakeSchemaManager{},
		objectFinder:  vectorRepo,
		logger:        logger,
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultNumber: schema.DataTypeNumber.String(),
			DefaultString: schema.DataTypeText.String(),
			DefaultDate:   schema.DataTypeDate.String(),
		},
	}
}

func Test_autoSchemaManager_perform_withNested(t *testing.T) {
	logger, _ := test.NewNullLogger()
	className := "ClassWithObjectProps"

	class := &models.Class{
		Class: className,
		Properties: []*models.Property{
			{
				Name:     "name",
				DataType: schema.DataTypeText.PropString(),
			},
			{
				Name:     "objectProperty",
				DataType: schema.DataTypeObject.PropString(),
				NestedProperties: []*models.NestedProperty{
					{
						Name:     "nested_int",
						DataType: schema.DataTypeNumber.PropString(),
					},
					{
						Name:     "nested_text",
						DataType: schema.DataTypeText.PropString(),
					},
					{
						Name:     "nested_objects",
						DataType: schema.DataTypeObjectArray.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "nested_bool_lvl2",
								DataType: schema.DataTypeBoolean.PropString(),
							},
							{
								Name:     "nested_numbers_lvl2",
								DataType: schema.DataTypeNumberArray.PropString(),
							},
						},
					},
				},
			},
		},
	}
	object := &models.Object{
		Class: className,
		Properties: map[string]interface{}{
			"name": "someName",
			"objectProperty": map[string]interface{}{
				"nested_number": json.Number("123"),
				"nested_text":   "some text",
				"nested_objects": []interface{}{
					map[string]interface{}{
						"nested_date_lvl2": "2022-01-01T00:00:00+02:00",
						"nested_numbers_lvl2": []interface{}{
							json.Number("11.11"),
						},
						"nested_phone_wannabe_lvl2": map[string]interface{}{
							"input":          "020 1234567",
							"defaultCountry": "nl",
						},
						"nested_phone_wannabes_lvl2": []interface{}{
							map[string]interface{}{
								"input":          "020 1234567",
								"defaultCountry": "nl",
							},
						},
					},
				},
				"nested_phone_wannabe": map[string]interface{}{
					"input":          "020 1234567",
					"defaultCountry": "nl",
				},
				"nested_phone_wannabes": []interface{}{
					map[string]interface{}{
						"input":          "020 1234567",
						"defaultCountry": "nl",
					},
				},
			},
			"phone": map[string]interface{}{
				"input":          "020 1234567",
				"defaultCountry": "nl",
			},
			"phone_wannabes": []interface{}{
				map[string]interface{}{
					"input":          "020 1234567",
					"defaultCountry": "nl",
				},
			},
			"objectPropertyGeo": map[string]interface{}{
				"nested_objects": []interface{}{
					map[string]interface{}{
						"nested_geo_wannabe_lvl2": map[string]interface{}{
							"latitude":  json.Number("1.1"),
							"longitude": json.Number("2.2"),
						},
						"nested_geo_wannabes_lvl2": []interface{}{
							map[string]interface{}{
								"latitude":  json.Number("1.1"),
								"longitude": json.Number("2.2"),
							},
						},
					},
				},
				"nested_geo_wannabe": map[string]interface{}{
					"latitude":  json.Number("1.1"),
					"longitude": json.Number("2.2"),
				},
				"nested_geo_wannabes": []interface{}{
					map[string]interface{}{
						"latitude":  json.Number("1.1"),
						"longitude": json.Number("2.2"),
					},
				},
			},
			"geo": map[string]interface{}{
				"latitude":  json.Number("1.1"),
				"longitude": json.Number("2.2"),
			},
			"geo_wannabes": []interface{}{
				map[string]interface{}{
					"latitude":  json.Number("1.1"),
					"longitude": json.Number("2.2"),
				},
			},
		},
	}
	expectedClass := &models.Class{
		Class: className,
		Properties: []*models.Property{
			{
				Name:     "name",
				DataType: schema.DataTypeText.PropString(),
			},
			{
				Name:     "objectProperty",
				DataType: schema.DataTypeObject.PropString(),
				NestedProperties: []*models.NestedProperty{
					{
						Name:     "nested_int",
						DataType: schema.DataTypeNumber.PropString(),
					},
					{
						Name:     "nested_number",
						DataType: schema.DataTypeNumber.PropString(),
					},
					{
						Name:     "nested_text",
						DataType: schema.DataTypeText.PropString(),
					},
					{
						Name:     "nested_phone_wannabe",
						DataType: schema.DataTypeObject.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "input",
								DataType: schema.DataTypeText.PropString(),
							},
							{
								Name:     "defaultCountry",
								DataType: schema.DataTypeText.PropString(),
							},
						},
					},
					{
						Name:     "nested_phone_wannabes",
						DataType: schema.DataTypeObjectArray.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "input",
								DataType: schema.DataTypeText.PropString(),
							},
							{
								Name:     "defaultCountry",
								DataType: schema.DataTypeText.PropString(),
							},
						},
					},
					{
						Name:     "nested_objects",
						DataType: schema.DataTypeObjectArray.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "nested_bool_lvl2",
								DataType: schema.DataTypeBoolean.PropString(),
							},
							{
								Name:     "nested_date_lvl2",
								DataType: schema.DataTypeDate.PropString(),
							},
							{
								Name:     "nested_numbers_lvl2",
								DataType: schema.DataTypeNumberArray.PropString(),
							},
							{
								Name:     "nested_phone_wannabe_lvl2",
								DataType: schema.DataTypeObject.PropString(),
								NestedProperties: []*models.NestedProperty{
									{
										Name:     "input",
										DataType: schema.DataTypeText.PropString(),
									},
									{
										Name:     "defaultCountry",
										DataType: schema.DataTypeText.PropString(),
									},
								},
							},
							{
								Name:     "nested_phone_wannabes_lvl2",
								DataType: schema.DataTypeObjectArray.PropString(),
								NestedProperties: []*models.NestedProperty{
									{
										Name:     "input",
										DataType: schema.DataTypeText.PropString(),
									},
									{
										Name:     "defaultCountry",
										DataType: schema.DataTypeText.PropString(),
									},
								},
							},
						},
					},
				},
			},
			{
				Name:     "phone",
				DataType: schema.DataTypePhoneNumber.PropString(),
			},
			{
				Name:     "phone_wannabes",
				DataType: schema.DataTypeObjectArray.PropString(),
				NestedProperties: []*models.NestedProperty{
					{
						Name:     "input",
						DataType: schema.DataTypeText.PropString(),
					},
					{
						Name:     "defaultCountry",
						DataType: schema.DataTypeText.PropString(),
					},
				},
			},
			{
				Name:     "objectPropertyGeo",
				DataType: schema.DataTypeObject.PropString(),
				NestedProperties: []*models.NestedProperty{
					{
						Name:     "nested_geo_wannabe",
						DataType: schema.DataTypeObject.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "latitude",
								DataType: schema.DataTypeNumber.PropString(),
							},
							{
								Name:     "longitude",
								DataType: schema.DataTypeNumber.PropString(),
							},
						},
					},
					{
						Name:     "nested_geo_wannabes",
						DataType: schema.DataTypeObjectArray.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "latitude",
								DataType: schema.DataTypeNumber.PropString(),
							},
							{
								Name:     "longitude",
								DataType: schema.DataTypeNumber.PropString(),
							},
						},
					},
					{
						Name:     "nested_objects",
						DataType: schema.DataTypeObjectArray.PropString(),
						NestedProperties: []*models.NestedProperty{
							{
								Name:     "nested_geo_wannabe_lvl2",
								DataType: schema.DataTypeObject.PropString(),
								NestedProperties: []*models.NestedProperty{
									{
										Name:     "latitude",
										DataType: schema.DataTypeNumber.PropString(),
									},
									{
										Name:     "longitude",
										DataType: schema.DataTypeNumber.PropString(),
									},
								},
							},
							{
								Name:     "nested_geo_wannabes_lvl2",
								DataType: schema.DataTypeObjectArray.PropString(),
								NestedProperties: []*models.NestedProperty{
									{
										Name:     "latitude",
										DataType: schema.DataTypeNumber.PropString(),
									},
									{
										Name:     "longitude",
										DataType: schema.DataTypeNumber.PropString(),
									},
								},
							},
						},
					},
				},
			},
			{
				Name:     "geo",
				DataType: schema.DataTypeGeoCoordinates.PropString(),
			},
			{
				Name:     "geo_wannabes",
				DataType: schema.DataTypeObjectArray.PropString(),
				NestedProperties: []*models.NestedProperty{
					{
						Name:     "latitude",
						DataType: schema.DataTypeNumber.PropString(),
					},
					{
						Name:     "longitude",
						DataType: schema.DataTypeNumber.PropString(),
					},
				},
			},
		},
	}

	schemaManager := &fakeSchemaManager{
		GetSchemaResponse: schema.Schema{
			Objects: &models.Schema{
				Classes: []*models.Class{class},
			},
		},
	}
	manager := &AutoSchemaManager{
		schemaManager: schemaManager,
		objectFinder:  &fakeObjectFinder{},
		config: config.AutoSchema{
			Enabled:       runtime.NewDynamicValue(true),
			DefaultNumber: schema.DataTypeNumber.String(),
			DefaultString: schema.DataTypeText.String(),
			DefaultDate:   schema.DataTypeDate.String(),
		},
		logger: logger,
	}

	knownClasses := map[string]versioned.Class{
		class.Class: {Version: 0, Class: class},
	}

	_, err := manager.autoSchema(context.Background(), &models.Principal{}, &authorization.DummyAuthorizer{}, true, knownClasses, object)
	require.NoError(t, err)

	schemaAfter := schemaManager.GetSchemaResponse
	require.NotNil(t, schemaAfter.Objects)
	require.Len(t, schemaAfter.Objects.Classes, 1)
	require.Equal(t, className, schemaAfter.Objects.Classes[0].Class)

	assertPropsMatch(t, expectedClass.Properties, schemaAfter.Objects.Classes[0].Properties)
}

func getProperty(properties []*models.Property, name string) *models.Property {
	for _, prop := range properties {
		if prop.Name == name {
			return prop
		}
	}
	return nil
}

func assertPropsMatch(t *testing.T, propsA, propsB []*models.Property) {
	require.Len(t, propsB, len(propsA), "props: different length")

	pMap := map[string]int{}
	for index, p := range propsA {
		pMap[p.Name] = index
	}

	for _, pB := range propsB {
		require.Contains(t, pMap, pB.Name)
		pA := propsA[pMap[pB.Name]]

		assert.Equal(t, pA.DataType, pB.DataType)
		test_utils.AssertNestedPropsMatch(t, pA.NestedProperties, pB.NestedProperties)
	}
}

// racedSchemaManager models a class that a concurrent request created after
// the batch read its schema snapshot: AddClass fails as it does on the leader,
// and a fresh read returns the class (0-weaviate-issues#679).
type racedSchemaManager struct {
	fakeSchemaManager
	existing      map[string]*models.Class // keyed by the name a read resolves
	version       uint64
	addClassCalls int
}

func (r *racedSchemaManager) AddClass(_ context.Context, _ *models.Principal,
	class *models.Class,
) (*models.Class, uint64, error) {
	r.addClassCalls++
	return nil, 0, fmt.Errorf("class name %s already exists", class.Class)
}

func (r *racedSchemaManager) GetCachedClassNoAuth(_ context.Context, names ...string,
) (map[string]versioned.Class, error) {
	res := map[string]versioned.Class{}
	for _, name := range names {
		if class, ok := r.existing[name]; ok {
			res[name] = versioned.Class{Class: class, Version: r.version}
		}
	}
	return res, nil
}

func (r *racedSchemaManager) AddClassProperty(_ context.Context, _ *models.Principal,
	className string, _ bool, props ...*models.Property,
) (*models.Class, uint64, error) {
	class := *r.existing[className]
	class.Properties = append(slices.Clone(class.Properties), props...)
	r.existing[className] = &class
	r.version++
	return &class, r.version, nil
}

func Test_autoSchemaManager_autoSchema_classCreatedConcurrently(t *testing.T) {
	const className = "Movie"
	titleOnly := func(name string) *models.Class {
		return &models.Class{
			Class:      name,
			Properties: []*models.Property{{Name: "title", DataType: schema.DataTypeText.PropString()}},
		}
	}
	tests := []struct {
		name      string
		existing  map[string]*models.Class
		wantErr   string
		wantProps []string
	}{
		{
			name:      "class created by a concurrent request",
			existing:  map[string]*models.Class{className: titleOnly(className)},
			wantProps: []string{"title", "director", "genre"},
		},
		{
			name:    "create failed and the class does not exist",
			wantErr: "auto-schema: create collection: class name Movie already exists",
		},
		{
			name:     "name resolves to a different class",
			existing: map[string]*models.Class{className: titleOnly("Film")},
			wantErr:  "auto-schema: create collection: class name Movie already exists",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const fetchedAt = 7
			sm := &racedSchemaManager{existing: tt.existing, version: fetchedAt}
			logger, _ := test.NewNullLogger()
			m := &AutoSchemaManager{
				schemaManager: sm,
				objectFinder:  &fakeObjectFinder{},
				config: config.AutoSchema{
					Enabled:       runtime.NewDynamicValue(true),
					DefaultString: schema.DataTypeText.String(),
				},
				logger: logger,
			}

			// The batch read its snapshot before the class existed.
			classes := map[string]versioned.Class{}
			var maxVersion uint64
			var err error
			for _, props := range []map[string]interface{}{
				{"title": "Heat", "director": "Mann"},
				{"title": "Ronin", "genre": "thriller"},
			} {
				var version uint64
				version, err = m.autoSchema(context.Background(), &models.Principal{}, true, classes,
					&models.Object{Class: className, Properties: props})
				if err != nil {
					break
				}
				maxVersion = max(maxVersion, version)
			}

			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 1, sm.addClassCalls, "later objects must use the class that now exists")
			assert.GreaterOrEqual(t, maxVersion, uint64(fetchedAt))
			var gotProps []string
			for _, p := range classes[className].Properties {
				gotProps = append(gotProps, p.Name)
			}
			assert.ElementsMatch(t, tt.wantProps, gotProps)
		})
	}
}
