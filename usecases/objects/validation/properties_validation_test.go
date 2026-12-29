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

package validation

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"testing"
	"time"
	"unicode"

	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/additional"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/entities/schema/crossref"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	authzmocks "github.com/weaviate/weaviate/usecases/auth/authorization/mocks"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/config/runtime"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
	wlnamespaces "github.com/weaviate/weaviate/wl/namespaces"
)

func TestValidator_extractAndValidateProperty(t *testing.T) {
	type fields struct {
		schema schema.Schema
		exists exists
		config *config.WeaviateConfig
	}
	type args struct {
		ctx          context.Context
		propertyName string
		pv           interface{}
		className    string
		dataType     *schema.DataType
	}
	validatorFields := fields{
		schema: schema.Schema{
			Objects: &models.Schema{
				Classes: []*models.Class{
					{
						Class: "BlobClass",
						Properties: []*models.Property{
							{
								DataType: []string{"blob"},
								Name:     "blobProperty",
							},
						},
					},
				},
			},
		},
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		want    interface{}
		wantErr bool
	}{
		{
			name:   "Validate blob - empty base64 encoded image string",
			fields: validatorFields,
			args: args{
				ctx:          context.Background(),
				propertyName: "blobProperty",
				pv:           "",
				className:    "BlobClass",
				dataType:     getDataType(schema.DataTypeBlob),
			},
			want:    nil,
			wantErr: true,
		},
		{
			name:   "Validate blob - invalid base64 encoded image string",
			fields: validatorFields,
			args: args{
				ctx:          context.Background(),
				propertyName: "blobProperty",
				pv:           "image",
				className:    "BlobClass",
				dataType:     getDataType(schema.DataTypeBlob),
			},
			want:    nil,
			wantErr: true,
		},
		{
			name:   "Validate blob - valid base64 encoded string but with type definition before image string",
			fields: validatorFields,
			args: args{
				ctx:          context.Background(),
				propertyName: "blobProperty",
				pv:           "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAGAAAAA/CAYAAAAfQM0aAAAAGXRFWHRTb2Z0d2FyZQBBZG9iZSBJbWFnZVJlYWR5ccllPAAAAyRpVFh0WE1MOmNvbS5hZG9iZS54bXAAAAAAADw/eHBhY2tldCBiZWdpbj0i77u/IiBpZD0iVzVNME1wQ2VoaUh6cmVTek5UY3prYzlkIj8+IDx4OnhtcG1ldGEgeG1sbnM6eD0iYWRvYmU6bnM6bWV0YS8iIHg6eG1wdGs9IkFkb2JlIFhNUCBDb3JlIDUuMy1jMDExIDY2LjE0NTY2MSwgMjAxMi8wMi8wNi0xNDo1NjoyNyAgICAgICAgIj4gPHJkZjpSREYgeG1sbnM6cmRmPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5LzAyLzIyLXJkZi1zeW50YXgtbnMjIj4gPHJkZjpEZXNjcmlwdGlvbiByZGY6YWJvdXQ9IiIgeG1sbnM6eG1wPSJodHRwOi8vbnMuYWRvYmUuY29tL3hhcC8xLjAvIiB4bWxuczp4bXBNTT0iaHR0cDovL25zLmFkb2JlLmNvbS94YXAvMS4wL21tLyIgeG1sbnM6c3RSZWY9Imh0dHA6Ly9ucy5hZG9iZS5jb20veGFwLzEuMC9zVHlwZS9SZXNvdXJjZVJlZiMiIHhtcDpDcmVhdG9yVG9vbD0iQWRvYmUgUGhvdG9zaG9wIENTNiAoTWFjaW50b3NoKSIgeG1wTU06SW5zdGFuY2VJRD0ieG1wLmlpZDpCRjQ5NEM3RDI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSIgeG1wTU06RG9jdW1lbnRJRD0ieG1wLmRpZDpCRjQ5NEM3RTI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSI+IDx4bXBNTTpEZXJpdmVkRnJvbSBzdFJlZjppbnN0YW5jZUlEPSJ4bXAuaWlkOkJGNDk0QzdCMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5IiBzdFJlZjpkb2N1bWVudElEPSJ4bXAuZGlkOkJGNDk0QzdDMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5Ii8+IDwvcmRmOkRlc2NyaXB0aW9uPiA8L3JkZjpSREY+IDwveDp4bXBtZXRhPiA8P3hwYWNrZXQgZW5kPSJyIj8+WeGRxAAAB2hJREFUeNrUXFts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",
				className:    "BlobClass",
				dataType:     getDataType(schema.DataTypeBlob),
			},
			want:    nil,
			wantErr: true,
		},
		{
			name:   "Validate blob - valid base64 encoded string",
			fields: validatorFields,
			args: args{
				ctx:          context.Background(),
				propertyName: "blobProperty",
				pv:           "iVBORw0KGgoAAAANSUhEUgAAAGAAAAA/CAYAAAAfQM0aAAAAGXRFWHRTb2Z0d2FyZQBBZG9iZSBJbWFnZVJlYWR5ccllPAAAAyRpVFh0WE1MOmNvbS5hZG9iZS54bXAAAAAAADw/eHBhY2tldCBiZWdpbj0i77u/IiBpZD0iVzVNME1wQ2VoaUh6cmVTek5UY3prYzlkIj8+IDx4OnhtcG1ldGEgeG1sbnM6eD0iYWRvYmU6bnM6bWV0YS8iIHg6eG1wdGs9IkFkb2JlIFhNUCBDb3JlIDUuMy1jMDExIDY2LjE0NTY2MSwgMjAxMi8wMi8wNi0xNDo1NjoyNyAgICAgICAgIj4gPHJkZjpSREYgeG1sbnM6cmRmPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5LzAyLzIyLXJkZi1zeW50YXgtbnMjIj4gPHJkZjpEZXNjcmlwdGlvbiByZGY6YWJvdXQ9IiIgeG1sbnM6eG1wPSJodHRwOi8vbnMuYWRvYmUuY29tL3hhcC8xLjAvIiB4bWxuczp4bXBNTT0iaHR0cDovL25zLmFkb2JlLmNvbS94YXAvMS4wL21tLyIgeG1sbnM6c3RSZWY9Imh0dHA6Ly9ucy5hZG9iZS5jb20veGFwLzEuMC9zVHlwZS9SZXNvdXJjZVJlZiMiIHhtcDpDcmVhdG9yVG9vbD0iQWRvYmUgUGhvdG9zaG9wIENTNiAoTWFjaW50b3NoKSIgeG1wTU06SW5zdGFuY2VJRD0ieG1wLmlpZDpCRjQ5NEM3RDI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSIgeG1wTU06RG9jdW1lbnRJRD0ieG1wLmRpZDpCRjQ5NEM3RTI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSI+IDx4bXBNTTpEZXJpdmVkRnJvbSBzdFJlZjppbnN0YW5jZUlEPSJ4bXAuaWlkOkJGNDk0QzdCMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5IiBzdFJlZjpkb2N1bWVudElEPSJ4bXAuZGlkOkJGNDk0QzdDMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5Ii8+IDwvcmRmOkRlc2NyaXB0aW9uPiA8L3JkZjpSREY+IDwveDp4bXBtZXRhPiA8P3hwYWNrZXQgZW5kPSJyIj8+WeGRxAAAB2hJREFUeNrUXFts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",
				className:    "BlobClass",
				dataType:     getDataType(schema.DataTypeBlob),
			},
			want:    "iVBORw0KGgoAAAANSUhEUgAAAGAAAAA/CAYAAAAfQM0aAAAAGXRFWHRTb2Z0d2FyZQBBZG9iZSBJbWFnZVJlYWR5ccllPAAAAyRpVFh0WE1MOmNvbS5hZG9iZS54bXAAAAAAADw/eHBhY2tldCBiZWdpbj0i77u/IiBpZD0iVzVNME1wQ2VoaUh6cmVTek5UY3prYzlkIj8+IDx4OnhtcG1ldGEgeG1sbnM6eD0iYWRvYmU6bnM6bWV0YS8iIHg6eG1wdGs9IkFkb2JlIFhNUCBDb3JlIDUuMy1jMDExIDY2LjE0NTY2MSwgMjAxMi8wMi8wNi0xNDo1NjoyNyAgICAgICAgIj4gPHJkZjpSREYgeG1sbnM6cmRmPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5LzAyLzIyLXJkZi1zeW50YXgtbnMjIj4gPHJkZjpEZXNjcmlwdGlvbiByZGY6YWJvdXQ9IiIgeG1sbnM6eG1wPSJodHRwOi8vbnMuYWRvYmUuY29tL3hhcC8xLjAvIiB4bWxuczp4bXBNTT0iaHR0cDovL25zLmFkb2JlLmNvbS94YXAvMS4wL21tLyIgeG1sbnM6c3RSZWY9Imh0dHA6Ly9ucy5hZG9iZS5jb20veGFwLzEuMC9zVHlwZS9SZXNvdXJjZVJlZiMiIHhtcDpDcmVhdG9yVG9vbD0iQWRvYmUgUGhvdG9zaG9wIENTNiAoTWFjaW50b3NoKSIgeG1wTU06SW5zdGFuY2VJRD0ieG1wLmlpZDpCRjQ5NEM3RDI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSIgeG1wTU06RG9jdW1lbnRJRD0ieG1wLmRpZDpCRjQ5NEM3RTI5QTkxMUUyOTc1NENCMzI4N0QwNDNCOSI+IDx4bXBNTTpEZXJpdmVkRnJvbSBzdFJlZjppbnN0YW5jZUlEPSJ4bXAuaWlkOkJGNDk0QzdCMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5IiBzdFJlZjpkb2N1bWVudElEPSJ4bXAuZGlkOkJGNDk0QzdDMjlBOTExRTI5NzU0Q0IzMjg3RDA0M0I5Ii8+IDwvcmRmOkRlc2NyaXB0aW9uPiA8L3JkZjpSREY+IDwveDp4bXBtZXRhPiA8P3hwYWNrZXQgZW5kPSJyIj8+WeGRxAAAB2hJREFUeNrUXFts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",
			wantErr: false,
		},
		{
			name:   "Validate blob - nil entry",
			fields: validatorFields,
			args: args{
				ctx:          context.Background(),
				propertyName: "blobProperty",
				pv:           nil,
				className:    "BlobClass",
				dataType:     getDataType(schema.DataTypeBlob),
			},
			want:    nil,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := &Validator{
				exists: tt.fields.exists,
				config: tt.fields.config,
			}
			got, err := v.extractAndValidateProperty(tt.args.ctx, tt.args.propertyName, tt.args.pv, tt.args.className, tt.args.dataType, "", nil)
			if (err != nil) != tt.wantErr {
				t.Errorf("Validator.extractAndValidateProperty() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Validator.extractAndValidateProperty() = %v, want %v", got, tt.want)
			}
		})
	}
}

func getDataType(dataType schema.DataType) *schema.DataType {
	return &dataType
}

func TestParseAndValidateSingleRefAuthorizesTarget(t *testing.T) {
	const refID = "8e555f0d-8590-48c2-a9a6-70772ed14c0a"
	type probe struct{ class, tenant string }
	tests := []struct {
		name        string
		principal   *models.Principal
		qualifier   namespacing.Qualifier
		sourceClass string
		beacon      string
		refTargets  []string
		deny        []string
		missingIn   string
		tenantRetry bool
		wantForbid  bool
		wantAuth    [][]string
		wantProbed  []probe
		wantBeacon  string
	}{
		{
			name:        "qualified namespace target",
			principal:   &models.Principal{Username: "writer", Namespace: "customer1"},
			qualifier:   wlnamespaces.NewPrefixing(),
			sourceClass: "customer1:Zoo",
			beacon:      "weaviate://localhost/Animal/" + refID,
			wantAuth:    [][]string{authorization.ShardsData("customer1:Animal", "tenantA")},
			wantProbed:  []probe{{"customer1:Animal", "tenantA"}},
			wantBeacon:  "weaviate://localhost/Animal/" + refID,
		},
		{
			// Denying every collection pins that only the property's targets are needed.
			name:        "classless target is checked in the property's targets",
			sourceClass: "Source",
			beacon:      "weaviate://localhost/" + refID,
			refTargets:  []string{"Alpha", "Beta"},
			deny:        authorization.ShardsData("", ""),
			missingIn:   "Alpha",
			wantAuth: [][]string{append(authorization.ShardsData("Alpha", ""),
				authorization.ShardsData("Beta", "")...)},
			wantProbed: []probe{{"Alpha", "tenantA"}, {"Beta", "tenantA"}},
			wantBeacon: "weaviate://localhost/" + refID,
		},
		{
			name:        "denied target is not probed",
			sourceClass: "Zoo",
			beacon:      "weaviate://localhost/Animal/" + refID,
			deny:        authorization.ShardsData("Animal", "tenantA"),
			wantForbid:  true,
			wantAuth:    [][]string{authorization.ShardsData("Animal", "tenantA")},
		},
		{
			name:        "denied tenantless retry is not probed",
			sourceClass: "Zoo",
			beacon:      "weaviate://localhost/Animal/" + refID,
			deny:        authorization.ShardsData("Animal", ""),
			tenantRetry: true,
			wantForbid:  true,
			wantAuth: [][]string{
				authorization.ShardsData("Animal", "tenantA"),
				authorization.ShardsData("Animal", ""),
			},
			wantProbed: []probe{{"Animal", "tenantA"}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.qualifier == nil {
				tc.qualifier = namespacing.Disabled
			}
			authorizer := authzmocks.NewMockAuthorizer()
			authorizer.Deny(tc.deny...)
			var probed []probe
			validator := &Validator{
				principal:  tc.principal,
				qualifier:  tc.qualifier,
				authorizer: authorizer,
				exists: func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, tenant string) (bool, error) {
					probed = append(probed, probe{class, tenant})
					if tc.tenantRetry && tenant != "" {
						return false, fmt.Errorf("class %s %w", class, enterrors.ErrTenantForNonMultiTenantClass)
					}
					return class != tc.missingIn, nil
				},
			}

			ref, err := validator.parseAndValidateSingleRef(context.Background(), "hasTarget",
				map[string]interface{}{"beacon": tc.beacon}, tc.sourceClass, "tenantA", tc.refTargets)
			if tc.wantForbid {
				require.ErrorAs(t, err, &authzerrors.Forbidden{})
			} else {
				require.NoError(t, err)
				require.Equal(t, strfmt.URI(tc.wantBeacon), ref.Beacon)
			}
			require.Equal(t, tc.wantProbed, probed)

			var gotAuth [][]string
			for _, call := range authorizer.Calls() {
				require.Equal(t, authorization.READ, call.Verb)
				gotAuth = append(gotAuth, call.Resources)
			}
			require.Equal(t, tc.wantAuth, gotAuth)
		})
	}
}

func TestParseAndValidateSingleRefAuthorizesEachTargetOnce(t *testing.T) {
	const refID = "8e555f0d-8590-48c2-a9a6-70772ed14c0a"
	type step struct {
		beacon     string
		tenant     string
		refTargets []string
		wantForbid bool
	}
	animal := "weaviate://localhost/Animal/" + refID
	plant := "weaviate://localhost/Plant/" + refID
	classless := "weaviate://localhost/" + refID

	tests := []struct {
		name     string
		deny     []string
		steps    []step
		wantAuth [][]string
	}{
		{
			name:     "same target twice",
			steps:    []step{{beacon: animal, tenant: "t"}, {beacon: animal, tenant: "t"}},
			wantAuth: [][]string{authorization.ShardsData("Animal", "t")},
		},
		{
			name:  "different targets",
			steps: []step{{beacon: animal, tenant: "t"}, {beacon: plant, tenant: "t"}},
			wantAuth: [][]string{
				authorization.ShardsData("Animal", "t"),
				authorization.ShardsData("Plant", "t"),
			},
		},
		{
			name:  "different tenants",
			steps: []step{{beacon: animal, tenant: "t1"}, {beacon: animal, tenant: "t2"}},
			wantAuth: [][]string{
				authorization.ShardsData("Animal", "t1"),
				authorization.ShardsData("Animal", "t2"),
			},
		},
		{
			name: "classless targets authorize only the classes not yet authorized",
			steps: []step{
				{beacon: animal},
				{beacon: classless, refTargets: []string{"Animal", "Plant"}},
				{beacon: classless, refTargets: []string{"Animal", "Plant"}},
			},
			wantAuth: [][]string{
				authorization.ShardsData("Animal", ""),
				authorization.ShardsData("Plant", ""),
			},
		},
		{
			name:  "denied target is checked and denied again",
			deny:  authorization.ShardsData("Animal", "t"),
			steps: []step{{beacon: animal, tenant: "t", wantForbid: true}, {beacon: animal, tenant: "t", wantForbid: true}},
			wantAuth: [][]string{
				authorization.ShardsData("Animal", "t"),
				authorization.ShardsData("Animal", "t"),
			},
		},
		{
			name: "denial of one target does not discard another's authorization",
			deny: authorization.ShardsData("Plant", "t"),
			steps: []step{
				{beacon: animal, tenant: "t"},
				{beacon: plant, tenant: "t", wantForbid: true},
				{beacon: animal, tenant: "t"},
			},
			wantAuth: [][]string{
				authorization.ShardsData("Animal", "t"),
				authorization.ShardsData("Plant", "t"),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			authorizer := authzmocks.NewMockAuthorizer()
			authorizer.Deny(tc.deny...)
			validator := &Validator{
				qualifier:  namespacing.Disabled,
				authorizer: authorizer,
				exists: func(context.Context, string, strfmt.UUID, *additional.ReplicationProperties, string) (bool, error) {
					return true, nil
				},
			}
			for _, st := range tc.steps {
				_, err := validator.parseAndValidateSingleRef(context.Background(), "hasTarget",
					map[string]interface{}{"beacon": st.beacon}, "Source", st.tenant, st.refTargets)
				if st.wantForbid {
					require.ErrorAs(t, err, &authzerrors.Forbidden{})
				} else {
					require.NoError(t, err)
				}
			}

			var gotAuth [][]string
			for _, call := range authorizer.Calls() {
				require.Equal(t, authorization.READ, call.Verb)
				gotAuth = append(gotAuth, call.Resources)
			}
			require.Equal(t, tc.wantAuth, gotAuth)
		})
	}
}

func TestTargetExistsAuthorizesTenantlessRetryOnce(t *testing.T) {
	authorizer := authzmocks.NewMockAuthorizer()
	validator := &Validator{
		qualifier:  namespacing.Disabled,
		authorizer: authorizer,
		exists: func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, tenant string) (bool, error) {
			if tenant != "" {
				return false, fmt.Errorf("class %s %w", class, enterrors.ErrTenantForNonMultiTenantClass)
			}
			return true, nil
		},
	}
	ref := &crossref.Ref{Class: "Animal", TargetID: "8e555f0d-8590-48c2-a9a6-70772ed14c0a"}
	for range 3 {
		ok, err := validator.targetExists(context.Background(), ref, "t")
		require.NoError(t, err)
		require.True(t, ok)
	}

	var gotAuth [][]string
	for _, call := range authorizer.Calls() {
		gotAuth = append(gotAuth, call.Resources)
	}
	require.Equal(t, [][]string{authorization.ShardsData("Animal", "")}, gotAuth)
}

func TestProperties(t *testing.T) {
	const myBeacon = "weaviate://localhost/things/8e555f0d-8590-48c2-a9a6-70772ed14c0a"
	myJournalClass := &models.Class{
		Properties: []*models.Property{
			{Name: "inJournal", DataType: []string{"Journal"}},
			{
				Name:             "nested",
				DataType:         schema.DataTypeObject.PropString(),
				NestedProperties: []*models.NestedProperty{{Name: "nested2", DataType: schema.DataTypeObject.PropString()}},
			},
		},
	}
	specs := map[string]struct {
		class     *models.Class
		obj       *models.Object
		expErr    bool
		expBeacon strfmt.URI
	}{
		"incorrect cref body - example from issue #1253": {
			class: myJournalClass,
			obj: &models.Object{
				Properties: map[string]any{"inJournal": []any{map[string]any{
					"beacon": map[string]any{"beacon": myBeacon},
				}}},
			},
			expErr: true,
		},
		"complete beacon": {
			class: myJournalClass,
			obj: &models.Object{
				Properties: map[string]any{"inJournal": []any{map[string]any{
					"beacon": myBeacon,
				}}},
			},
			expBeacon: myBeacon,
		},
		"beacon without class": {
			class: myJournalClass,
			obj: &models.Object{
				Properties: map[string]any{"inJournal": []any{map[string]any{
					"beacon": "weaviate://foo/8e555f0d-8590-48c2-a9a6-70772ed14c0a",
				}}},
			},
			expBeacon: "weaviate://localhost/Journal/8e555f0d-8590-48c2-a9a6-70772ed14c0a",
		},
		"nested with nil": {
			class: myJournalClass,
			obj: &models.Object{
				Properties: map[string]interface{}{"nested": map[string]interface{}{
					"nested2": nil,
				}},
			},
		},
	}
	for name, spec := range specs {
		t.Run(name, func(t *testing.T) {
			validator := &Validator{
				authorizer: &authorization.DummyAuthorizer{},
				qualifier:  namespacing.Disabled,
				exists: func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, _ string) (bool, error) {
					return true, nil
				},
			}
			gotErr := validator.properties(context.Background(), spec.class, spec.obj, nil)
			if spec.expErr {
				require.Error(t, gotErr)
				return
			}
			require.NoError(t, gotErr)
			props := spec.obj.Properties
			if spec.expBeacon != "" {
				gotBeacon := extractBeacon(t, props)
				assert.Equal(t, spec.expBeacon, gotBeacon)

			}
		})
	}
}

type countingRefCounter struct{ n int }

func (c *countingRefCounter) MultiTargetRefWithoutClassInc() { c.n++ }

// An inline classless beacon on a multi-target property is always counted.
// Namespaces or DisableMultiTargetReferencesWithoutClass refuse it before
// Exists, which otherwise runs with an empty class and searches every collection.
func TestProperties_MultiTargetClasslessBeacon(t *testing.T) {
	const refID = "8e555f0d-8590-48c2-a9a6-70772ed14c0a"
	classWithMulti := &models.Class{
		Class: "Source",
		Properties: []*models.Property{
			{Name: "hasOther", DataType: []string{"Alpha", "Beta"}}, // multi-target
		},
	}

	tests := []struct {
		name        string
		config      config.Config
		qualifier   namespacing.Qualifier
		wantRefused bool
	}{
		{
			name:        "namespaces enabled",
			config:      config.Config{Namespaces: config.Namespaces{Enabled: true}},
			qualifier:   wlnamespaces.NewPrefixing(),
			wantRefused: true,
		},
		{
			name:        "DisableMultiTargetReferencesWithoutClass set",
			config:      config.Config{DisableMultiTargetReferencesWithoutClass: runtime.NewDynamicValue(true)},
			wantRefused: true,
		},
		{name: "neither"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.qualifier == nil {
				tt.qualifier = namespacing.Disabled
			}
			var existsClasses []string
			counter := &countingRefCounter{}
			v := &Validator{
				config:     &config.WeaviateConfig{Config: tt.config},
				authorizer: &authorization.DummyAuthorizer{},
				qualifier:  tt.qualifier,
				refCounter: counter,
				exists: func(_ context.Context, class string, _ strfmt.UUID, _ *additional.ReplicationProperties, _ string) (bool, error) {
					existsClasses = append(existsClasses, class)
					return true, nil
				},
			}
			obj := &models.Object{
				Class: "Source",
				Properties: map[string]any{"hasOther": []any{map[string]any{
					"beacon": "weaviate://localhost/" + refID,
				}}},
			}

			err := v.properties(context.Background(), classWithMulti, obj, nil)

			assert.Equal(t, 1, counter.n)
			if tt.wantRefused {
				require.ErrorIs(t, err, ErrMultiTargetRefWithoutClass)
				assert.Empty(t, existsClasses)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{"Alpha"}, existsClasses)
		})
	}
}

func extractBeacon(t *testing.T, props models.PropertySchema) strfmt.URI {
	require.IsType(t, map[string]any{}, props)
	require.Contains(t, props.(map[string]any), "inJournal")
	journalProp := props.(map[string]any)["inJournal"]
	require.IsType(t, models.MultipleRef{}, journalProp)
	require.Len(t, journalProp.(models.MultipleRef), 1)
	gotBeacon := journalProp.(models.MultipleRef)[0].Beacon
	return gotBeacon
}

func TestValidator_ValuesCasting(t *testing.T) {
	t.Run("int(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue float64
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         json.Number("123"),
				expectedValue: float64(123),
				expectedErr:   false,
			},
			{
				value:         int64(123),
				expectedValue: float64(123),
				expectedErr:   false,
			},
			{
				value:         float64(123),
				expectedValue: float64(123),
				expectedErr:   false,
			},

			{
				value:         json.Number("123.5"),
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         float64(123.5),
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         "123.5",
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         "something",
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         true,
				expectedValue: float64(0),
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("int #%d", i), func(t *testing.T) {
				value, err := intVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("ints (single) #%d", i), func(t *testing.T) {
				value, err := intArrayVal(tc.value)

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("ints (array) #%d", i), func(t *testing.T) {
				value, err := intArrayVal([]interface{}{tc.value})

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []float64{tc.expectedValue}, value)
				}
			})
		}
	})

	t.Run("number(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue float64
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         json.Number("123"),
				expectedValue: float64(123),
				expectedErr:   false,
			},
			{
				value:         int64(123),
				expectedValue: float64(123),
				expectedErr:   false,
			},
			{
				value:         float64(123),
				expectedValue: float64(123),
				expectedErr:   false,
			},
			{
				value:         json.Number("123.5"),
				expectedValue: float64(123.5),
				expectedErr:   false,
			},
			{
				value:         float64(123.5),
				expectedValue: float64(123.5),
				expectedErr:   false,
			},

			{
				value:         "123.5",
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         "something",
				expectedValue: float64(0),
				expectedErr:   true,
			},
			{
				value:         true,
				expectedValue: float64(0),
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("number #%d", i), func(t *testing.T) {
				value, err := numberVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("numbers (single) #%d", i), func(t *testing.T) {
				value, err := numberArrayVal(tc.value)

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("numbers (array) #%d", i), func(t *testing.T) {
				value, err := numberArrayVal([]interface{}{tc.value})

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []float64{tc.expectedValue}, value)
				}
			})
		}
	})

	t.Run("string(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue string
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         "123.5",
				expectedValue: "123.5",
				expectedErr:   false,
			},
			{
				value:         "something",
				expectedValue: "something",
				expectedErr:   false,
			},

			{
				value:         json.Number("123"),
				expectedValue: "",
				expectedErr:   true,
			},
			{
				value:         int64(123),
				expectedValue: "",
				expectedErr:   true,
			},
			{
				value:         float64(123),
				expectedValue: "",
				expectedErr:   true,
			},
			{
				value:         []byte("something"),
				expectedValue: "",
				expectedErr:   true,
			},
			{
				value:         true,
				expectedValue: "",
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("string #%d", i), func(t *testing.T) {
				value, err := stringVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("strings (single) #%d", i), func(t *testing.T) {
				value, err := stringArrayVal(tc.value, "text")

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("strings (array) #%d", i), func(t *testing.T) {
				value, err := stringArrayVal([]interface{}{tc.value}, "text")

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []string{tc.expectedValue}, value)
				}
			})
		}
	})

	t.Run("bool(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue bool
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         true,
				expectedValue: true,
				expectedErr:   false,
			},
			{
				value:         false,
				expectedValue: false,
				expectedErr:   false,
			},

			{
				value:         float64(1),
				expectedValue: false,
				expectedErr:   true,
			},
			{
				value:         int64(1),
				expectedValue: false,
				expectedErr:   true,
			},
			{
				value:         "1",
				expectedValue: false,
				expectedErr:   true,
			},
			{
				value:         "true",
				expectedValue: false,
				expectedErr:   true,
			},
			{
				value:         "something",
				expectedValue: false,
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("bool #%d", i), func(t *testing.T) {
				value, err := boolVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("bools (single) #%d", i), func(t *testing.T) {
				value, err := boolArrayVal(tc.value)

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("bools (array) #%d", i), func(t *testing.T) {
				value, err := boolArrayVal([]interface{}{tc.value})

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []bool{tc.expectedValue}, value)
				}
			})
		}
	})

	t.Run("uuid(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue uuid.UUID
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         "e780b0a4-8d0e-4c09-898e-19d6b81e1e63",
				expectedValue: uuid.MustParse("e780b0a4-8d0e-4c09-898e-19d6b81e1e63"),
				expectedErr:   false,
			},
			{
				value:         "e780b0a48d0e4c09898e19d6b81e1e63",
				expectedValue: uuid.MustParse("e780b0a4-8d0e-4c09-898e-19d6b81e1e63"),
				expectedErr:   false,
			},

			{
				value:         float64(123),
				expectedValue: [16]byte{},
				expectedErr:   true,
			},
			{
				value:         int64(123),
				expectedValue: [16]byte{},
				expectedErr:   true,
			},
			{
				value:         "123",
				expectedValue: [16]byte{},
				expectedErr:   true,
			},
			{
				value:         "something",
				expectedValue: [16]byte{},
				expectedErr:   true,
			},
			{
				value:         true,
				expectedValue: [16]byte{},
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("uuid #%d", i), func(t *testing.T) {
				value, err := uuidVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("uuids (single) #%d", i), func(t *testing.T) {
				value, err := uuidArrayVal(tc.value)

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("uuids (array) #%d", i), func(t *testing.T) {
				value, err := uuidArrayVal([]interface{}{tc.value})

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []uuid.UUID{tc.expectedValue}, value)
				}
			})
		}
	})

	t.Run("date(s)", func(t *testing.T) {
		type testCase struct {
			value         interface{}
			expectedValue time.Time
			expectedErr   bool
		}

		testCases := []testCase{
			{
				value:         "2024-01-02T03:04:05.00Z",
				expectedValue: time.Unix(1704164645, 0).UTC(),
				expectedErr:   false,
			},

			{
				value:         float64(123),
				expectedValue: time.Time{},
				expectedErr:   true,
			},
			{
				value:         int64(123),
				expectedValue: time.Time{},
				expectedErr:   true,
			},
			{
				value:         "123",
				expectedValue: time.Time{},
				expectedErr:   true,
			},
			{
				value:         "something",
				expectedValue: time.Time{},
				expectedErr:   true,
			},
			{
				value:         true,
				expectedValue: time.Time{},
				expectedErr:   true,
			},
		}

		for i, tc := range testCases {
			t.Run(fmt.Sprintf("date #%d", i), func(t *testing.T) {
				value, err := dateVal(tc.value)

				if tc.expectedErr {
					assert.Error(t, err)
				} else {
					assert.NoError(t, err)
				}
				assert.Equal(t, tc.expectedValue, value)
			})
		}
		for i, tc := range testCases {
			t.Run(fmt.Sprintf("dates (single) #%d", i), func(t *testing.T) {
				value, err := dateArrayVal(tc.value)

				assert.Error(t, err)
				assert.Nil(t, value)
			})
			t.Run(fmt.Sprintf("dates (array) #%d", i), func(t *testing.T) {
				value, err := dateArrayVal([]interface{}{tc.value})

				if tc.expectedErr {
					assert.Error(t, err)
					assert.Nil(t, value)
				} else {
					assert.NoError(t, err)
					assert.Equal(t, []time.Time{tc.expectedValue}, value)
				}
			})
		}
	})
}

func Test_blobVal(t *testing.T) {
	for _, tt := range []struct {
		name  string
		s     string
		valid bool
	}{
		{name: "ok image", s: image, valid: true},
		{name: "extra character", s: "a" + image, valid: false},
		{name: "extra padding", s: image + "==", valid: false},
		{
			name:  "invalid character",
			s:     "@" + image[1:],
			valid: false,
		},
		{
			name:  "whitespace",
			s:     "  " + image[0:10] + "\n\n\n \r\t" + image[10:],
			valid: true,
		},

		{s: "aaa\n", valid: false},
		{s: "aaaa\n", valid: true},
		{s: "", valid: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := blobVal2(tt.s)
			if tt.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func Fuzz_blobVal(f *testing.F) {
	base64Re := regexp.MustCompile(`^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{4})$`)
	sentinel := func(s string) bool {
		trim := slices.DeleteFunc([]rune(s), unicode.IsSpace)
		return base64Re.MatchString(string(trim))
	}

	f.Fuzz(func(t *testing.T, b []byte, s string, replace bool) {
		v := base64.StdEncoding.EncodeToString(b)
		if replace {
			v = string(b)
		}
		want := sentinel(v)

		_, err := blobVal2(v)
		got := err == nil

		require.Equalf(t, want, got, "v=%q", v)
	})
}

func Benchmark_blobVal(b *testing.B) {
	for range b.N {
		blobVal2(image)
	}
}

const image = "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"
