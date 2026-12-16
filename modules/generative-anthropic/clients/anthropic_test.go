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

package clients

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
	anthropicparams "github.com/weaviate/weaviate/modules/generative-anthropic/parameters"
	"github.com/weaviate/weaviate/usecases/config"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/credentialtest"
)

func nullLogger() logrus.FieldLogger {
	l, _ := test.NewNullLogger()
	return l
}

func TestGenerate(t *testing.T) {
	properties := []*modulecapabilities.GenerateProperties{{Text: map[string]string{"prop": "My name is John"}}}

	apiError := func(message string) generateResponse {
		return generateResponse{Type: "error", Error: errorMessage{Type: "api_error", Message: message}}
	}

	tests := []struct {
		name           string
		status         int
		answer         generateResponse
		timeout        time.Duration
		delay          time.Duration
		expectedResult string
		expectedErr    string
	}{
		{
			name: "when the server has a successful answer",
			answer: generateResponse{
				Content: []content{{Text: "John"}},
			},
			expectedResult: "John",
		},
		{
			name:        "when the server has an error",
			status:      http.StatusInternalServerError,
			answer:      apiError("some error from the server"),
			expectedErr: "Anthropic API error: api_error - some error from the server",
		},
		{
			name:        "when the server answers 200 with an error",
			answer:      apiError("some error from the server"),
			expectedErr: "Anthropic API error: api_error - some error from the server",
		},
		{
			name:        "when the server answers a non-200 status without an error type",
			status:      http.StatusBadGateway,
			answer:      generateResponse{},
			expectedErr: "connection to Anthropic API failed with status: 502",
		},
		{
			name:        "when the server answers with no content",
			answer:      generateResponse{},
			expectedErr: "Anthropic API returned no content",
		},
		{
			name: "when the server does not respond in time",
			answer: generateResponse{
				Content: []content{{Text: "John"}},
			},
			timeout:     time.Millisecond,
			delay:       50 * time.Millisecond,
			expectedErr: "context deadline exceeded",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := &testAnthropicHandler{
				t:      t,
				status: test.status,
				answer: test.answer,
				delay:  test.delay,
			}
			server := httptest.NewServer(handler)
			t.Setenv(modulecomponents.AllowedBaseURLsEnv, server.URL)
			defer server.Close()

			a := New("apiKey", test.timeout, nullLogger())

			settings := &fakeClassConfig{baseURL: server.URL}
			res, err := a.GenerateAllResults(context.Background(), properties, "What is my name?", nil, false, settings)

			if test.expectedErr != "" {
				require.ErrorContains(t, err, test.expectedErr)
				assert.Nil(t, res)
			} else {
				require.NoError(t, err)
				assert.Equal(t, test.expectedResult, *res.Result)
			}
		})
	}

	t.Run("when X-Anthropic-BaseURL header is passed", func(t *testing.T) {
		a := New("apiKey", 5*time.Second, nullLogger())

		baseURL := "http://default-url.com"
		ctxWithValue := context.WithValue(context.Background(),
			"X-Anthropic-Baseurl", []string{"http://base-url-passed-in-header.com"})
		ctxWithValue = context.WithValue(ctxWithValue, "X-Anthropic-Api-Key", []string{"callerKey"})

		buildURL, err := a.getAnthropicURL(ctxWithValue, baseURL, baseURL)
		require.NoError(t, err)
		assert.Equal(t, "http://base-url-passed-in-header.com/v1/messages", buildURL)

		buildURL, err = a.getAnthropicURL(context.TODO(), baseURL, baseURL)
		require.NoError(t, err)
		assert.Equal(t, "http://default-url.com/v1/messages", buildURL)
	})
}

func TestGenerateSingleResultImageMediaTypes(t *testing.T) {
	png := "iVBO\r\nRw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGAAAAAEAAH2FzhVAAAAAElFTkSuQmCC"
	gif := base64.StdEncoding.EncodeToString([]byte("GIF89a"))
	webp := base64.StdEncoding.EncodeToString([]byte("RIFF\x1a\x00\x00\x00WEBPVP8L"))
	jpeg := base64.StdEncoding.EncodeToString([]byte{0xff, 0xd8, 0xff, 0xe0})
	bmp := base64.StdEncoding.EncodeToString([]byte("BM"))
	malformed := "%%%%"

	transport := credentialtest.NewTransport(t, generateResponse{Content: []content{{Text: "ok"}}})
	client := New("apiKey", 0, nullLogger())
	client.httpClient = &http.Client{Transport: transport}
	options := anthropicparams.Params{Images: []*string{&png, &gif, &webp, &jpeg, &bmp, &malformed, nil}}
	_, err := client.GenerateSingleResult(t.Context(), nil, "Describe the images", options, false, nil)
	require.NoError(t, err)

	requests := transport.Requests()
	require.Len(t, requests, 1)
	var body struct {
		Messages []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	require.NoError(t, json.NewDecoder(requests[0].Body).Decode(&body))
	require.Len(t, body.Messages, 1)
	assert.JSONEq(t, fmt.Sprintf(`[
		{"type":"text","text":"Image 1:"},
		{"type":"image","source":{"type":"base64","media_type":"image/png","data":%q}},
		{"type":"text","text":"Image 2:"},
		{"type":"image","source":{"type":"base64","media_type":"image/gif","data":%q}},
		{"type":"text","text":"Image 3:"},
		{"type":"image","source":{"type":"base64","media_type":"image/webp","data":%q}},
		{"type":"text","text":"Image 4:"},
		{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":%q}},
		{"type":"text","text":"Image 5:"},
		{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":%q}},
		{"type":"text","text":"Image 6:"},
		{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":%q}},
		{"type":"text","text":"Image 7:"},
		{"type":"image","source":{"type":"base64","media_type":"image/jpeg"}},
		{"type":"text","text":"Describe the images"}
	]`, png, gif, webp, jpeg, bmp, malformed), string(body.Messages[0].Content))
}

type testAnthropicHandler struct {
	t      *testing.T
	status int
	answer generateResponse
	delay  time.Duration
}

func (f *testAnthropicHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	assert.Equal(f.t, "/v1/messages", r.URL.String())
	assert.Equal(f.t, http.MethodPost, r.Method)

	time.Sleep(f.delay)

	bodyBytes, err := io.ReadAll(r.Body)
	require.Nil(f.t, err)
	defer r.Body.Close()

	var b generateInput
	require.Nil(f.t, json.Unmarshal(bodyBytes, &b))

	outBytes, err := json.Marshal(f.answer)
	require.Nil(f.t, err)

	if f.status != 0 {
		w.WriteHeader(f.status)
	}
	w.Write(outBytes)
}

type fakeClassConfig struct {
	baseURL string
}

func (cfg *fakeClassConfig) Tenant() string {
	return ""
}

func (cfg *fakeClassConfig) Class() map[string]interface{} {
	return nil
}

func (cfg *fakeClassConfig) ClassByModuleName(moduleName string) map[string]interface{} {
	settings := map[string]interface{}{
		"baseURL": cfg.baseURL,
	}
	return settings
}

func (cfg *fakeClassConfig) Property(propName string) map[string]interface{} {
	return nil
}

func (f fakeClassConfig) TargetVector() string {
	return ""
}

func (f fakeClassConfig) Config() *config.Config {
	return nil
}

// Add more methods to implement the moduletools.ClassConfig interface
func (f fakeClassConfig) BaseURL() string {
	return f.baseURL
}

func (f fakeClassConfig) Model() string {
	return "claude-2"
}

func (f fakeClassConfig) MaxTokens() int {
	return 100
}

func (f fakeClassConfig) StopSequences() []string {
	return []string{}
}

func (f fakeClassConfig) Temperature() float64 {
	return 0.7
}

func (f fakeClassConfig) K() int {
	return 0
}

func (f fakeClassConfig) P() float64 {
	return 1.0
}

func (f fakeClassConfig) PropertiesDataTypes() map[string]schema.DataType {
	return nil
}
