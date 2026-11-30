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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
)

func Test_classSettings_Validate(t *testing.T) {
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, "https://api.cohere.ai,http://custom-url.com")
	tests := []struct {
		name              string
		cfg               moduletools.ClassConfig
		wantModel         string
		wantMaxTokens     int
		wantTemperature   float64
		wantK             int
		wantStopSequences []string
		wantBaseURL       string
		wantErr           error
	}{
		{
			name: "default settings",
			cfg: fakeClassConfig{
				classConfig: map[string]interface{}{},
			},
			wantModel:         "command-a-03-2025",
			wantMaxTokens:     2048,
			wantTemperature:   0,
			wantK:             0,
			wantStopSequences: []string{},
			wantBaseURL:       "https://api.cohere.ai",
			wantErr:           nil,
		},
		{
			name: "everything non default configured",
			cfg: fakeClassConfig{
				classConfig: map[string]interface{}{
					"model":         "command-xlarge",
					"maxTokens":     2048,
					"temperature":   1,
					"k":             2,
					"stopSequences": []string{"stop1", "stop2"},
				},
			},
			wantModel:         "command-xlarge",
			wantMaxTokens:     2048,
			wantTemperature:   1,
			wantK:             2,
			wantStopSequences: []string{"stop1", "stop2"},
			wantBaseURL:       "https://api.cohere.ai",
			wantErr:           nil,
		},
		{
			name: "default settings with command-light-nightly",
			cfg: fakeClassConfig{
				classConfig: map[string]interface{}{
					"model": "command-light-nightly",
				},
			},
			wantModel:         "command-light-nightly",
			wantMaxTokens:     2048,
			wantTemperature:   0,
			wantK:             0,
			wantStopSequences: []string{},
			wantBaseURL:       "https://api.cohere.ai",
			wantErr:           nil,
		},
		{
			name: "default settings with command-light-nightly and baseURL",
			cfg: fakeClassConfig{
				classConfig: map[string]interface{}{
					"model":   "command-light-nightly",
					"baseURL": "http://custom-url.com",
				},
			},
			wantModel:         "command-light-nightly",
			wantMaxTokens:     2048,
			wantTemperature:   0,
			wantK:             0,
			wantStopSequences: []string{},
			wantBaseURL:       "http://custom-url.com",
			wantErr:           nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ic := NewClassSettings(tt.cfg)
			if tt.wantErr != nil {
				assert.Equal(t, tt.wantErr.Error(), ic.Validate(nil).Error())
			} else {
				assert.NoError(t, ic.Validate(nil))
				assert.Equal(t, tt.wantModel, ic.Model())
				assert.Equal(t, tt.wantMaxTokens, ic.MaxTokens())
				assert.Equal(t, tt.wantTemperature, ic.Temperature())
				assert.Equal(t, tt.wantK, ic.K())
				assert.Equal(t, tt.wantStopSequences, ic.StopSequences())
			}
		})
	}
}

type fakeClassConfig struct {
	classConfig map[string]interface{}
}

func (f fakeClassConfig) Class() map[string]interface{} {
	return f.classConfig
}

func (f fakeClassConfig) Tenant() string {
	return ""
}

func (f fakeClassConfig) ClassByModuleName(moduleName string) map[string]interface{} {
	return f.classConfig
}

func (f fakeClassConfig) Property(propName string) map[string]interface{} {
	return nil
}

func (f fakeClassConfig) TargetVector() string {
	return ""
}

func (f fakeClassConfig) PropertiesDataTypes() map[string]schema.DataType {
	return nil
}

func (f fakeClassConfig) Config() *config.Config {
	return nil
}

func Test_classSettings_ValidateBaseURL(t *testing.T) {
	t.Setenv(modulecomponents.AllowedBaseURLsEnv, "https://api.openai.com,http://api.example.com,https://127.0.0.1,https://192.168.1.1,https://localhost,https://myhost.local")
	t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
	tests := []struct {
		name    string
		baseURL string
		wantErr bool
	}{
		{
			name:    "valid HTTPS URL",
			baseURL: "https://api.openai.com",
			wantErr: false,
		},
		{
			name:    "HTTP URL is rejected",
			baseURL: "http://api.example.com",
			wantErr: true,
		},
		{
			name:    "loopback address is rejected",
			baseURL: "https://127.0.0.1",
			wantErr: true,
		},
		{
			name:    "private network address is rejected",
			baseURL: "https://192.168.1.1",
			wantErr: true,
		},
		{
			name:    "empty host is rejected",
			baseURL: "https://",
			wantErr: true,
		},
		{
			name:    "localhost is rejected",
			baseURL: "https://localhost",
			wantErr: true,
		},
		{
			name:    "local domain is rejected",
			baseURL: "https://myhost.local",
			wantErr: true,
		},
		{
			name:    "default URL is valid",
			baseURL: DefaultBaseURL,
			wantErr: false,
		},
		{
			name:    "other Cohere host is valid",
			baseURL: "https://api.cohere.com",
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ic := NewClassSettings(fakeClassConfig{
				classConfig: map[string]interface{}{
					"baseURL": tt.baseURL,
				},
			})
			err := ic.Validate(nil)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
