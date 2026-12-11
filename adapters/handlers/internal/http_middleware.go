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

package internal

import (
	"encoding/json"
	"net"
	"net/http"
	"strings"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
)

// VerityHost returns a handler that checks that the Host header matches
// the server's host, or one of the allowed hosts. Requests with invalid
// Host are rejected with HTTP 400 Bad Request.
func VerifyHost(next http.Handler, appState *state.State) http.Handler {
	var allowAll bool
	var allowHosts []string
	var allowWHosts []wildcard
	for _, v := range strings.Split(appState.ServerConfig.Config.AllowHosts, ",") {
		h := strings.ToLower(strings.TrimSpace(v))
		if h == "*" {
			allowAll = true
			allowHosts = nil
			allowWHosts = nil
			break
		} else if i := strings.IndexByte(h, '*'); i >= 0 {
			// Split the host in two: start and end string without the *
			w := wildcard{h[0:i], h[i+1:]}
			allowWHosts = append(allowWHosts, w)
		} else if h != "" {
			allowHosts = append(allowHosts, h)
		}
	}

	brackets := strings.NewReplacer("[", "", "]", "")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqHost := brackets.Replace(r.Host)
		if h, _, err := net.SplitHostPort(r.Host); err == nil {
			reqHost = h
		}
		reqHost = strings.ToLower(reqHost)

		// A host whose address is known in advance does not need public DNS resolution
		// and, as such, cannot be used in a DNS rebinding attack. An IP address and hosts
		// on TLDs reserved for private/internal use are safe to accept.
		knownHost := net.ParseIP(reqHost) != nil ||
			strings.HasSuffix(reqHost, ".localhost") ||
			strings.HasSuffix(reqHost, ".local") ||
			strings.HasSuffix(reqHost, ".internal")

		if !allowAll && !knownHost {
			var ok bool
			for _, h := range allowHosts {
				if h == reqHost {
					ok = true
				}
			}
			if !ok {
				for _, w := range allowWHosts {
					if w.match(reqHost) {
						ok = true
					}
				}
			}
			if !ok {
				appState.Logger.WithFields(logrus.Fields{
					"Host":       r.Host,
					"allowAll":   allowAll,
					"allowHosts": allowHosts,
				}).Warn("request Host header not allowed, env: ALLOW_HOSTS")
				herr, _ := json.Marshal(models.ErrorResponse{
					Error: []*models.ErrorResponseErrorItems0{
						{Message: "invalid host"},
					},
				})
				http.Error(w, string(herr), http.StatusBadRequest)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// wildcard matches patterns with 1 or less "*" glob.
type wildcard struct{ prefix, suffix string }

func (w wildcard) match(s string) bool {
	return len(s) >= len(w.prefix+w.suffix) && strings.HasPrefix(s, w.prefix) && strings.HasSuffix(s, w.suffix)
}
