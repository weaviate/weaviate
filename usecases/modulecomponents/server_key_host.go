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

package modulecomponents

import (
	"fmt"
	"slices"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// RequireServerKeyHost refuses to send apiKey to a host outside defaults and
// AllowedBaseURLsEnv when it is one of serverKeys, the keys from the server's
// environment. A caller who puts a server key in the header is checked too.
// apiKeyHeader names the header for the caller's own key in the error.
func RequireServerKeyHost(apiKey, apiKeyHeader, requestURL string, serverKeys []string, defaults ...string) error {
	if apiKey == "" || !slices.Contains(serverKeys, apiKey) {
		return nil
	}
	origin, ok := BaseURLOrigin(requestURL)
	if !ok || !hasASCIIHost(requestURL) {
		return enterrors.NewErrModulePrecondition(fmt.Errorf(
			"request URL is not a valid ASCII scheme://host[:port] URL; send the %s header", apiKeyHeader))
	}
	if originAllowed(origin, defaults) {
		return nil
	}
	return enterrors.NewErrModulePrecondition(fmt.Errorf(
		"custom base URL %q needs the %s header, or list it in %s",
		withoutDefaultPort(origin), apiKeyHeader, AllowedBaseURLsEnv))
}

// ServerKeyMayReach reports whether RequireServerKeyHost lets a server key go
// to requestURL.
func ServerKeyMayReach(requestURL string, defaults ...string) bool {
	origin, ok := BaseURLOrigin(requestURL)
	return ok && hasASCIIHost(requestURL) && originAllowed(origin, defaults)
}

// OpenAIServerKeyHosts returns the hosts an OpenAI-compatible client may send
// the server's key to without a listing. On Azure that is only the collection's
// stored resource, so a resource a request names needs the caller's own key.
func OpenAIServerKeyHosts(isAzure bool, storedResourceName, openAIDefault string) []string {
	if !isAzure {
		return []string{openAIDefault}
	}
	if origin, ok := azureOpenAIOrigin(storedResourceName); ok {
		return []string{origin}
	}
	return nil
}

// azureOpenAIOrigin returns the origin of the Azure OpenAI resource
// resourceName, if the name is a single DNS label.
func azureOpenAIOrigin(resourceName string) (string, bool) {
	if !dnsLabelPattern.MatchString(resourceName) {
		return "", false
	}
	return "https://" + resourceName + ".openai.azure.com", true
}
