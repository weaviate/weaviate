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
	"sync"

	"github.com/sirupsen/logrus"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
)

// VerityHost returns a handler that checks that the Host header matches
// the server's host, or one of the allowed hosts. Requests with invalid
// Host are rejected with HTTP 400 Bad Request.
func VerifyHost(next http.Handler, appState *state.State) http.Handler {
	allowAll := appState.ServerConfig.Config.AllowHosts == "*"

	var allowHosts []string
	if !allowAll {
		for _, v := range strings.Split(appState.ServerConfig.Config.AllowHosts, ",") {
			if h := strings.TrimSpace(v); h != "" {
				allowHosts = append(allowHosts, h)
			}
		}
	}

	// Server's hostname is set after the middleware is attached,
	// but is known by the time the first request is served.
	serverHost := sync.OnceValue(func() (host string) {
		host = appState.ServerConfig.Hostname
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		return
	})
	brackets := strings.NewReplacer("[", "", "]", "")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srvHost := serverHost()
		reqHost := brackets.Replace(r.Host)
		if h, _, err := net.SplitHostPort(r.Host); err == nil {
			reqHost = h
		}
		if !allowAll && !strings.EqualFold(reqHost, srvHost) {
			var ok bool
			for _, h := range allowHosts {
				if strings.EqualFold(h, reqHost) {
					ok = true
				}
			}
			if !ok {
				appState.Logger.WithFields(logrus.Fields{
					"Host":       r.Host,
					"allowAll":   allowAll,
					"allowHosts": allowHosts,
					"serverHost": srvHost,
				}).Debug("request has invalid Host header")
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
