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
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A client package that reads a key header may send the server's key in its
// place, so it must check the request host with one of serverKeyHostChecks.
var serverKeyHeaderPattern = regexp.MustCompile(`(?i)"X-[A-Za-z]+-(Api-Key|Token|Access-Key|Secret-Key)"`)

var serverKeyHostChecks = regexp.MustCompile(`modulecomponents\.(RequireServerKeyHost|ValidateAWSRegion)\(`)

var serverKeyHostExemptions = map[string]string{
	"reranker-contextualai": "sends only to a host fixed in code",
	"reranker-jinaai":       "sends only to a host fixed in code",
	"reranker-voyageai":     "sends only to a host fixed in code",
	"generative-google":     "googlecommon.ValidateApiEndpoint and ValidateLocation keep every request under googleapis.com",
	"multi2vec-google":      "googlecommon.ValidateApiEndpoint and ValidateLocation keep every request under googleapis.com",
	"text2vec-google":       "googlecommon.ValidateApiEndpoint and ValidateLocation keep every request under googleapis.com",
	"googlecommon":          "reads Google credentials, whose requests stay under googleapis.com",
}

func TestEveryServerKeyClientChecksTheRequestHost(t *testing.T) {
	var dirs []string
	for _, pattern := range []string{"../../modules/*/clients", "clients/*", "googlecommon"} {
		matches, err := filepath.Glob(pattern)
		require.NoError(t, err)
		dirs = append(dirs, matches...)
	}

	var missing, staleExemptions []string
	scanned := map[string]bool{}
	for _, dir := range dirs {
		name := strings.TrimSuffix(strings.TrimPrefix(dir, "../../modules/"), "/clients")
		scanned[name] = true
		readsKey, checks := scanClientSources(t, dir)
		_, exempt := serverKeyHostExemptions[name]
		switch {
		case readsKey && !checks && !exempt:
			missing = append(missing, name)
		case exempt && (!readsKey || checks):
			staleExemptions = append(staleExemptions, name)
		}
	}
	for name := range serverKeyHostExemptions {
		if !scanned[name] {
			staleExemptions = append(staleExemptions, name)
		}
	}
	require.Greater(t, len(dirs), 40, "the client directories were not found")
	require.Empty(t, missing, "call RequireServerKeyHost after the key is picked, or add an exemption with its reason")
	require.Empty(t, staleExemptions, "remove exemptions that no longer apply")
}

func scanClientSources(t *testing.T, dir string) (readsKey, checks bool) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		readsKey = readsKey || serverKeyHeaderPattern.Match(src)
		checks = checks || serverKeyHostChecks.Match(src)
		return nil
	})
	require.NoError(t, err)
	return readsKey, checks
}
