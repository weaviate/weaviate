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
	allowAll := appState.ServerConfig.Config.AllowHosts == "*"
	allowHosts := strings.Split(appState.ServerConfig.Config.AllowHosts, ",")
	serverHostname := appState.ServerConfig.Hostname
	serverHost, _, _ := net.SplitHostPort(serverHostname)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowAll && r.Host != serverHostname && r.Host != serverHost {
			var ok bool
			for _, h := range allowHosts {
				if r.Host == h {
					ok = true
				}
			}
			if !ok {
				appState.Logger.WithFields(logrus.Fields{
					"Host":           r.Host,
					"allowAll":       allowAll,
					"allowHosts":     allowHosts,
					"serverHost":     serverHost,
					"serverHostname": serverHostname,
				})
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
