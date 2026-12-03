package internal

import (
	"net"
	"net/http"
	"strings"

	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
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
				http.Error(w, "invalid host", http.StatusBadRequest)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
