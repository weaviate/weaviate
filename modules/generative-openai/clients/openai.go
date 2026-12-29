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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	"github.com/weaviate/weaviate/usecases/modulecomponents/generative"
	"github.com/weaviate/weaviate/usecases/monitoring"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/modules/generative-openai/config"
	openaiparams "github.com/weaviate/weaviate/modules/generative-openai/parameters"
)

func buildUrlFn(isLegacy, isAzure bool, resourceName, deploymentID, baseURL, apiVersion string) (string, error) {
	if isAzure {
		host := baseURL
		if host == "" || host == "https://api.openai.com" {
			if err := modulecomponents.ValidateAzureResourceName(resourceName); err != nil {
				return "", enterrors.NewErrModulePrecondition(err)
			}
			// Fall back to old assumption
			host = "https://" + resourceName + ".openai.azure.com"
		}
		if err := modulecomponents.ValidateAzureDeploymentID(deploymentID); err != nil {
			return "", enterrors.NewErrModulePrecondition(err)
		}
		path := "openai/deployments/" + deploymentID + "/chat/completions"
		queryParam := fmt.Sprintf("api-version=%s", apiVersion)
		return fmt.Sprintf("%s/%s?%s", host, path, queryParam), nil
	}
	path := "/v1/chat/completions"
	if isLegacy {
		path = "/v1/completions"
	}
	return url.JoinPath(baseURL, path)
}

type openai struct {
	openAIApiKey       string
	openAIOrganization string
	azureApiKey        string
	buildUrl           func(isLegacy, isAzure bool, resourceName, deploymentID, baseURL, apiVersion string) (string, error)
	httpClient         *http.Client
	logger             logrus.FieldLogger
}

func New(openAIApiKey, openAIOrganization, azureApiKey string, timeout time.Duration, logger logrus.FieldLogger) *openai {
	return &openai{
		openAIApiKey:       openAIApiKey,
		openAIOrganization: openAIOrganization,
		azureApiKey:        azureApiKey,
		httpClient:         modulecomponents.NewBaseHttpClient(timeout),
		buildUrl:           buildUrlFn,
		logger:             logger,
	}
}

func (v *openai) GenerateSingleResult(ctx context.Context, properties *modulecapabilities.GenerateProperties, prompt string, options interface{}, debug bool, cfg moduletools.ClassConfig) (*modulecapabilities.GenerateResponse, error) {
	monitoring.GetMetrics().ModuleExternalRequestSingleCount.WithLabelValues("generate", "openai").Inc()
	forPrompt, err := generative.MakeSinglePrompt(generative.Text(properties), prompt)
	if err != nil {
		return nil, err
	}
	return v.generate(ctx, cfg, forPrompt, generative.Blobs([]*modulecapabilities.GenerateProperties{properties}), options, debug)
}

func (v *openai) GenerateAllResults(ctx context.Context, properties []*modulecapabilities.GenerateProperties, task string, options interface{}, debug bool, cfg moduletools.ClassConfig) (*modulecapabilities.GenerateResponse, error) {
	monitoring.GetMetrics().ModuleExternalRequestBatchCount.WithLabelValues("generate", "openai").Inc()
	forTask, err := generative.MakeTaskPrompt(generative.Texts(properties), task)
	if err != nil {
		return nil, err
	}
	return v.generate(ctx, cfg, forTask, generative.Blobs(properties), options, debug)
}

func (v *openai) generate(ctx context.Context, cfg moduletools.ClassConfig, prompt string, imageProperties []map[string]*string, options interface{}, debug bool) (*modulecapabilities.GenerateResponse, error) {
	monitoring.GetMetrics().ModuleExternalRequests.WithLabelValues("generate", "openai").Inc()
	startTime := time.Now()
	params := v.getParameters(cfg, options, imageProperties)
	debugInformation := v.getDebugInformation(debug, prompt)

	oaiUrl, isAzure, err := v.buildOpenAIUrl(ctx, params, config.NewClassSettings(cfg))
	if err != nil {
		return nil, err
	}

	input, err := v.generateInput(prompt, params, isAzure)
	if err != nil {
		return nil, errors.Wrap(err, "generate input")
	}

	defer func() {
		monitoring.GetMetrics().ModuleExternalRequestDuration.WithLabelValues("generate", oaiUrl).Observe(time.Since(startTime).Seconds())
	}()

	body, err := json.Marshal(input)
	if err != nil {
		return nil, errors.Wrap(err, "marshal body")
	}

	monitoring.GetMetrics().ModuleExternalRequestSize.WithLabelValues("generate", oaiUrl).Observe(float64(len(body)))

	req, err := http.NewRequestWithContext(ctx, "POST", oaiUrl,
		bytes.NewReader(body))
	if err != nil {
		return nil, errors.Wrap(err, "create POST request")
	}
	apiKey, err := v.getApiKey(ctx, isAzure)
	if err != nil {
		return nil, errors.Wrapf(err, "OpenAI API Key")
	}
	if err := modulecomponents.RequireServerKeyHost(apiKey, v.apiKeyHeader(isAzure), oaiUrl,
		[]string{v.openAIApiKey, v.azureApiKey},
		modulecomponents.OpenAIServerKeyHosts(isAzure, config.NewClassSettings(cfg).ResourceName(), config.DefaultOpenAIBaseURL)...); err != nil {
		return nil, err
	}
	req.Header.Add(v.getApiKeyHeaderAndValue(apiKey, isAzure))
	if openAIOrganization := v.getOpenAIOrganization(ctx); openAIOrganization != "" {
		req.Header.Add("OpenAI-Organization", openAIOrganization)
	}
	req.Header.Add("Content-Type", "application/json")

	res, err := v.httpClient.Do(req)
	if res != nil {
		vrst := monitoring.GetMetrics().ModuleExternalResponseStatus
		vrst.WithLabelValues("generate", oaiUrl, fmt.Sprintf("%v", res.StatusCode)).Inc()
	}
	if err != nil {
		code := -1
		if res != nil {
			code = res.StatusCode
		}
		monitoring.GetMetrics().ModuleExternalError.WithLabelValues("generate", "openai", "OpenAI API", fmt.Sprintf("%v", code)).Inc()
		return nil, errors.Wrap(err, "send POST request")
	}
	defer res.Body.Close()

	requestID := res.Header.Get("x-request-id")
	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, errors.Wrap(err, "read response body")
	}

	monitoring.GetMetrics().ModuleExternalResponseSize.WithLabelValues("generate", oaiUrl).Observe(float64(len(bodyBytes)))
	vrst := monitoring.GetMetrics().ModuleExternalResponseStatus
	vrst.WithLabelValues("generate", oaiUrl, fmt.Sprintf("%v", res.StatusCode)).Inc()

	var resBody generateResponse
	if err := json.Unmarshal(bodyBytes, &resBody); err != nil {
		return nil, fmt.Errorf("failed to parse generative response (status %d): %w", res.StatusCode, err)
	}

	if res.StatusCode != 200 || resBody.Error != nil {
		return nil, v.getError(res.StatusCode, requestID, resBody.Error, isAzure)
	}
	if len(resBody.Choices) == 0 {
		return nil, errors.Errorf("%s returned no choices (request-id: %q)", apiName(isAzure), requestID)
	}

	responseParams := v.getResponseParams(resBody.Usage)
	textResponse := resBody.Choices[0].Text
	if textResponse != "" {
		trimmedResponse := strings.Trim(textResponse, "\n")
		return &modulecapabilities.GenerateResponse{
			Result: &trimmedResponse,
			Debug:  debugInformation,
			Params: responseParams,
		}, nil
	}

	message := resBody.Choices[0].Message
	if message != nil {
		textResponse = message.Content
		trimmedResponse := strings.Trim(textResponse, "\n")
		return &modulecapabilities.GenerateResponse{
			Result: &trimmedResponse,
			Debug:  debugInformation,
			Params: responseParams,
		}, nil
	}

	return &modulecapabilities.GenerateResponse{
		Result: nil,
		Debug:  debugInformation,
	}, nil
}

func (v *openai) getParameters(cfg moduletools.ClassConfig, options interface{}, imagePropertiesArray []map[string]*string) openaiparams.Params {
	settings := config.NewClassSettings(cfg)

	var params openaiparams.Params
	if p, ok := options.(openaiparams.Params); ok {
		params = p
	}

	if params.BaseURL == "" {
		params.BaseURL = settings.BaseURL()
	}
	if params.ApiVersion == "" {
		params.ApiVersion = settings.ApiVersion()
	}
	if params.ResourceName == "" {
		params.ResourceName = settings.ResourceName()
	}
	if params.DeploymentID == "" {
		params.DeploymentID = settings.DeploymentID()
	}
	if !params.IsAzure {
		params.IsAzure = settings.IsAzure()
	}
	if params.Model == "" {
		params.Model = settings.Model()
	}
	if params.Temperature == nil {
		temperature := settings.Temperature()
		if temperature != nil {
			params.Temperature = temperature
		}
	}
	if params.TopP == nil {
		topP := settings.TopP()
		params.TopP = &topP
	}
	if params.FrequencyPenalty == nil {
		frequencyPenalty := settings.FrequencyPenalty()
		params.FrequencyPenalty = &frequencyPenalty
	}
	if params.PresencePenalty == nil {
		presencePenalty := settings.PresencePenalty()
		params.PresencePenalty = &presencePenalty
	}
	if params.MaxTokens == nil {
		if settings.MaxTokens() != nil && *settings.MaxTokens() != -1 {
			maxTokens := int(*settings.MaxTokens())
			params.MaxTokens = &maxTokens
		}
	}
	if params.ReasoningEffort == nil {
		params.ReasoningEffort = settings.ReasoningEffort()
	}
	if params.Verbosity == nil {
		params.Verbosity = settings.Verbosity()
	}

	params.Images = generative.ParseImageProperties(params.Images, params.ImageProperties, imagePropertiesArray)

	return params
}

func (v *openai) getDebugInformation(debug bool, prompt string) *modulecapabilities.GenerateDebugInformation {
	if debug {
		return &modulecapabilities.GenerateDebugInformation{
			Prompt: prompt,
		}
	}
	return nil
}

func (v *openai) getResponseParams(usage *usage) map[string]interface{} {
	if usage != nil {
		return map[string]interface{}{openaiparams.Name: map[string]interface{}{"usage": usage}}
	}
	return nil
}

func GetResponseParams(result map[string]interface{}) *responseParams {
	if params, ok := result[openaiparams.Name].(map[string]interface{}); ok {
		if usage, ok := params["usage"].(*usage); ok {
			return &responseParams{Usage: usage}
		}
	}
	return nil
}

// buildOpenAIUrl returns the URL and whether it is an Azure one. isAzure
// includes the X-Azure-* headers, so the key lookup must use it.
func (v *openai) buildOpenAIUrl(ctx context.Context, params openaiparams.Params, settings config.ClassSettings,
) (endpoint string, isAzure bool, err error) {
	deploymentID := params.DeploymentID
	if headerDeploymentID := modulecomponents.GetValueFromContext(ctx, "X-Azure-Deployment-Id"); headerDeploymentID != "" {
		deploymentID = headerDeploymentID
	}

	resourceName := params.ResourceName
	if headerResourceName := modulecomponents.GetValueFromContext(ctx, "X-Azure-Resource-Name"); headerResourceName != "" {
		resourceName = headerResourceName
	}

	isAzure = config.IsAzure(params.IsAzure, resourceName, deploymentID)

	baseURL, err := modulecomponents.RequestBaseURL(ctx, "X-Openai-Baseurl", params.BaseURL, settings.BaseURL(), v.apiKeyHeader(isAzure))
	if err != nil {
		return "", false, err
	}
	// A request that turns Azure on for a non-Azure collection would send the
	// server's Azure key to the collection's host.
	if isAzure && !settings.IsAzure() {
		if err := modulecomponents.RequireRequestAPIKey(ctx, "a request that turns on Azure", v.apiKeyHeader(isAzure)); err != nil {
			return "", false, err
		}
	}

	endpoint, err = v.buildUrl(config.IsLegacy(params.Model), isAzure, resourceName, deploymentID, baseURL, params.ApiVersion)
	return endpoint, isAzure, err
}

func (v *openai) generateInput(prompt string, params openaiparams.Params, isAzure bool) (generateInput, error) {
	if config.IsLegacy(params.Model) {
		return generateInput{
			Prompt:              prompt,
			Model:               params.Model,
			FrequencyPenalty:    params.FrequencyPenalty,
			MaxCompletionTokens: params.MaxTokens,
			N:                   params.N,
			PresencePenalty:     params.PresencePenalty,
			Stop:                params.Stop,
			Temperature:         params.Temperature,
			TopP:                params.TopP,
		}, nil
	} else {
		var input generateInput

		var content any
		if len(params.Images) > 0 {
			imageInput := contentImageInput{}
			imageInput = append(imageInput, contentText{
				Type: "text",
				Text: prompt,
			})
			for i := range params.Images {
				url := fmt.Sprintf("data:image/jpeg;base64,%s", *params.Images[i])
				imageInput = append(imageInput, contentImage{
					Type:     "image_url",
					ImageURL: contentImageURL{URL: &url},
				})
			}
			content = imageInput
		} else {
			content = prompt
		}

		messages := []message{{
			Role:    "user",
			Content: content,
		}}

		var tokens *int
		var err error
		maxTokensForModel := config.GetMaxTokensForModel(params.Model)
		if config.IsThirdPartyProvider(params.BaseURL, params.IsAzure, params.ResourceName, params.DeploymentID) && maxTokensForModel != nil {
			tokens, err = v.determineTokens(*maxTokensForModel, params.MaxTokens, params.Model, messages)
			if err != nil {
				return input, errors.Wrap(err, "determine tokens count")
			}
		} else {
			tokens = params.MaxTokens
		}

		input = generateInput{
			Messages:            messages,
			Stream:              false,
			MaxCompletionTokens: tokens,
			FrequencyPenalty:    params.FrequencyPenalty,
			N:                   params.N,
			PresencePenalty:     params.PresencePenalty,
			Stop:                params.Stop,
			Temperature:         params.Temperature,
			TopP:                params.TopP,
			ReasoningEffort:     params.ReasoningEffort,
			Verbosity:           params.Verbosity,
		}
		if !isAzure {
			// model is mandatory for OpenAI calls, but obsolete for Azure calls
			input.Model = params.Model
			if strings.HasPrefix(input.Model, "gpt-4o") {
				input.MaxCompletionTokens = nil
				input.MaxTokens = tokens
			}
		}
		return input, nil
	}
}

func apiName(isAzure bool) string {
	if isAzure {
		return "Azure OpenAI API"
	}
	return "OpenAI API"
}

func (v *openai) getError(statusCode int, requestID string, resBodyError *openAIApiError, isAzure bool) error {
	endpoint := apiName(isAzure)
	errorMsg := fmt.Sprintf("connection to: %s failed with status: %d", endpoint, statusCode)
	if requestID != "" {
		errorMsg = fmt.Sprintf("%s request-id: %s", errorMsg, requestID)
	}
	if resBodyError != nil {
		errorMsg = fmt.Sprintf("%s error: %v", errorMsg, resBodyError.Message)
	}
	monitoring.GetMetrics().ModuleExternalError.WithLabelValues("generate", "openai", endpoint, fmt.Sprintf("%v", statusCode)).Inc()
	return errors.New(errorMsg)
}

func (v *openai) determineTokens(maxTokensSetting float64, classSetting *int, model string, messages []message) (*int, error) {
	monitoring.GetMetrics().ModuleExternalBatchLength.WithLabelValues("generate", "openai").Observe(float64(len(messages)))
	tokenMessagesCount, err := getTokensCount(model, messages)
	if err != nil {
		return nil, err
	}
	if classSetting == nil {
		// if class setting is not set, assume that max value was requested
		maxTokens := int(maxTokensSetting)
		classSetting = &maxTokens
	}
	messageTokens := tokenMessagesCount
	if *classSetting+messageTokens >= int(maxTokensSetting) {
		// max token limit must be in range: [1, maxTokensSetting) that's why -1 is added
		maxTokens := int(maxTokensSetting) - messageTokens - 1
		return &maxTokens, nil
	}
	return &messageTokens, nil
}

func (v *openai) getApiKeyHeaderAndValue(apiKey string, isAzure bool) (string, string) {
	if isAzure {
		return "api-key", apiKey
	}
	return "Authorization", fmt.Sprintf("Bearer %s", apiKey)
}

func (v *openai) apiKeyHeader(isAzure bool) string {
	if isAzure {
		return "X-Azure-Api-Key"
	}
	return "X-Openai-Api-Key"
}

func (v *openai) getApiKey(ctx context.Context, isAzure bool) (string, error) {
	envVar, envVarValue := "OPENAI_APIKEY", v.openAIApiKey
	if isAzure {
		envVar, envVarValue = "AZURE_APIKEY", v.azureApiKey
	}
	return v.getApiKeyFromContext(ctx, v.apiKeyHeader(isAzure), envVarValue, envVar)
}

func (v *openai) getApiKeyFromContext(ctx context.Context, apiKey, envVarValue, envVar string) (string, error) {
	if apiKeyValue := modulecomponents.GetValueFromContext(ctx, apiKey); apiKeyValue != "" {
		return apiKeyValue, nil
	}
	if envVarValue != "" {
		return envVarValue, nil
	}
	return "", fmt.Errorf("no api key found neither in request header: %s nor in environment variable under %s", apiKey, envVar)
}

func (v *openai) getOpenAIOrganization(ctx context.Context) string {
	if value := modulecomponents.GetValueFromContext(ctx, "X-Openai-Organization"); value != "" {
		return value
	}
	return v.openAIOrganization
}

type generateInput struct {
	Prompt              string    `json:"prompt,omitempty"`
	Messages            []message `json:"messages,omitempty"`
	Stream              bool      `json:"stream,omitempty"`
	Model               string    `json:"model,omitempty"`
	FrequencyPenalty    *float64  `json:"frequency_penalty,omitempty"`
	Logprobs            *bool     `json:"logprobs,omitempty"`
	TopLogprobs         *int      `json:"top_logprobs,omitempty"`
	MaxCompletionTokens *int      `json:"max_completion_tokens,omitempty"`
	MaxTokens           *int      `json:"max_tokens,omitempty"`
	N                   *int      `json:"n,omitempty"`
	PresencePenalty     *float64  `json:"presence_penalty,omitempty"`
	Stop                []string  `json:"stop,omitempty"`
	Temperature         *float64  `json:"temperature,omitempty"`
	TopP                *float64  `json:"top_p,omitempty"`
	ReasoningEffort     *string   `json:"reasoning_effort,omitempty"`
	Verbosity           *string   `json:"verbosity,omitempty"`
}

type responseMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
	Name    string `json:"name,omitempty"`
}

type message struct {
	Role    string      `json:"role"`
	Content interface{} `json:"content"` // string or array of contentText and contentImage
	Name    string      `json:"name,omitempty"`
}

type contentImageInput []interface{}

type contentText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type contentImage struct {
	Type     string          `json:"type"`
	ImageURL contentImageURL `json:"image_url,omitempty"`
}

type contentImageURL struct {
	URL *string `json:"url"`
}

type generateResponse struct {
	Choices []choice
	Usage   *usage          `json:"usage,omitempty"`
	Error   *openAIApiError `json:"error,omitempty"`
}

type choice struct {
	FinishReason string
	Index        float32
	Text         string           `json:"text,omitempty"`
	Message      *responseMessage `json:"message,omitempty"`
}

type openAIApiError struct {
	Message string     `json:"message"`
	Type    string     `json:"type"`
	Param   string     `json:"param"`
	Code    openAICode `json:"code"`
}

type usage struct {
	PromptTokens     *int `json:"prompt_tokens,omitempty"`
	CompletionTokens *int `json:"completion_tokens,omitempty"`
	TotalTokens      *int `json:"total_tokens,omitempty"`
}

type openAICode string

func (c *openAICode) String() string {
	if c == nil {
		return ""
	}
	return string(*c)
}

func (c *openAICode) UnmarshalJSON(data []byte) (err error) {
	if number, err := strconv.Atoi(string(data)); err == nil {
		str := strconv.Itoa(number)
		*c = openAICode(str)
		return nil
	}
	var str string
	err = json.Unmarshal(data, &str)
	if err != nil {
		return err
	}
	*c = openAICode(str)
	return nil
}

type responseParams struct {
	Usage *usage `json:"usage,omitempty"`
}
