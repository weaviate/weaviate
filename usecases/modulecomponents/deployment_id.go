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
	"regexp"
	"strings"
)

var deploymentIDPartPattern = regexp.MustCompile(`^[A-Za-z0-9._~:@-]+$`)

// ValidateAzureDeploymentID rejects a deployment ID that could move the
// request, and the server's Azure key, out of the path its base URL sets. The
// Azure OpenAI path is <baseURL>/openai/deployments/<deploymentID>/..., and a
// base URL can be a gateway that serves several teams under different paths.
// Gateways such as LiteLLM accept model names with "/" there ("azure/gpt-4o"),
// so the ID may hold several "/"-separated parts. Each part must be non-empty,
// not "." or "..", and use only letters, digits and "-", ".", "_", "~", ":",
// "@". That leaves out "%", "\" and ";", which some servers turn into a ".."
// part, and "?" and "#", which end the path. An empty ID passes: the module
// settings decide whether one is required.
func ValidateAzureDeploymentID(deploymentID string) error {
	if deploymentID == "" {
		return nil
	}
	for part := range strings.SplitSeq(deploymentID, "/") {
		if part == "." || part == ".." || !deploymentIDPartPattern.MatchString(part) {
			return fmt.Errorf(`deploymentId %q is not valid: each "/"-separated part must be non-empty, not "." or "..", and use only letters, digits and "-", ".", "_", "~", ":", "@"`, deploymentID)
		}
	}
	return nil
}
