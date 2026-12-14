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
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// Cases use IP literals and blocked hostnames/suffixes (which short-circuit
// before the DNS step) so the test stays hermetic — no live DNS.
func TestValidateBaseURL(t *testing.T) {
	tests := []struct {
		name    string
		baseURL string
		wantErr bool
		reason  string
		omits   []string // must not appear in the error
	}{
		{name: "empty baseURL is allowed", baseURL: "", wantErr: false},
		{name: "http scheme rejected", baseURL: "http://example.com", wantErr: true},
		{name: "no scheme rejected", baseURL: "example.com", wantErr: true},
		{name: "empty host rejected", baseURL: "https://", wantErr: true},
		{name: "loopback IPv4 rejected", baseURL: "https://127.0.0.1", wantErr: true},
		{name: "loopback IPv6 rejected", baseURL: "https://[::1]", wantErr: true},
		{name: "private 10/8 rejected", baseURL: "https://10.0.0.1", wantErr: true},
		{name: "private 192.168 rejected", baseURL: "https://192.168.1.1:8080", wantErr: true},
		{name: "private 172.16 rejected", baseURL: "https://172.16.0.5", wantErr: true},
		{name: "cloud metadata IP rejected", baseURL: "https://169.254.169.254", wantErr: true},
		{name: "unspecified addr rejected", baseURL: "https://0.0.0.0", wantErr: true},
		{name: "localhost rejected", baseURL: "https://localhost", wantErr: true},
		{name: ".local suffix rejected", baseURL: "https://myhost.local", wantErr: true},
		{name: ".internal suffix rejected", baseURL: "https://svc.internal", wantErr: true},
		{name: ".localdomain suffix rejected", baseURL: "https://box.localdomain", wantErr: true},
		{name: "zoned mapped loopback rejected", baseURL: "https://[::ffff:127.0.0.1%25x]:443", wantErr: true, reason: "IPv6 zone"},
		{name: "zoned mapped CGNAT rejected", baseURL: "https://[::ffff:100.64.0.1%25x]", wantErr: true, reason: "IPv6 zone"},
		{name: "zoned IPv6 loopback rejected", baseURL: "https://[::1%25lo0]", wantErr: true, reason: "IPv6 zone"},
		// Misses blockedHostnames and resolves from /etc/hosts, so no live DNS.
		{
			name: "DNS answer refused without revealing it", baseURL: "https://localhost.", wantErr: true,
			reason: "localhost. resolves to a loopback address", omits: []string{"127.0.0.1", "::1"},
		},
		// A routable public IP literal is allowed (no DNS needed).
		{name: "public IP literal allowed", baseURL: "https://8.8.8.8", wantErr: false},
	}

	t.Run("validation disabled (default) is a no-op", func(t *testing.T) {
		// Unset → every URL is accepted, preserving backwards compatibility.
		for _, tt := range tests {
			assert.NoError(t, ValidateBaseURL(tt.baseURL), tt.name)
		}
		assert.NoError(t, ValidateBaseURL("http://169.254.169.254"))
	})

	t.Run("validation enabled", func(t *testing.T) {
		t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
		for _, tt := range tests {
			err := ValidateBaseURL(tt.baseURL)
			if tt.wantErr {
				require.ErrorContains(t, err, tt.reason, tt.name)
				for _, s := range tt.omits {
					assert.NotContains(t, err.Error(), s, tt.name)
				}
			} else {
				assert.NoError(t, err, tt.name)
			}
		}
	})
}

// Guards the SSRF-via-header vector from hackerone #3768976.
func TestValidateBaseURLHeader(t *testing.T) {
	const key, apiKey = "X-Openai-Baseurl", "X-Openai-Api-Key"
	ctxWith := func(v string) context.Context {
		return context.WithValue(context.Background(), key, []string{v})
	}
	validate := func(ctx context.Context) error {
		ctx = context.WithValue(ctx, apiKey, []string{"caller"})
		_, err := RequestBaseURL(ctx, key, "", "", apiKey)
		return err
	}

	t.Run("validation enabled", func(t *testing.T) {
		t.Setenv("MODULES_VALIDATE_BASE_URL", "true")

		assert.NoError(t, validate(context.Background())) // absent
		assert.NoError(t, validate(ctxWith("https://8.8.8.8")))
		assert.Error(t, validate(ctxWith("https://169.254.169.254/")))
		assert.Error(t, validate(ctxWith("https://127.0.0.1/")))
		assert.Error(t, validate(ctxWith("https://10.0.0.5/")))
		assert.Error(t, validate(ctxWith("https://localhost/")))
		assert.Error(t, validate(ctxWith("http://169.254.169.254/")))
	})

	t.Run("validation disabled is a no-op even for internal headers", func(t *testing.T) {
		assert.NoError(t, validate(ctxWith("http://169.254.169.254/")))
	})
}

func TestRequestBaseURL(t *testing.T) {
	const (
		baseURLHeader = "X-Openai-Baseurl"
		keyHeader     = "X-Openai-Api-Key"
		configured    = "https://api.openai.com"
		attacker      = "https://attacker.example.com"
	)
	tests := []struct {
		name       string
		headers    map[string]string
		requested  string
		configured string
		validate   bool
		wantURL    string
		wantErr    string
	}{
		{name: "nothing requested", wantURL: configured},
		{name: "requested equals configured", requested: configured, wantURL: configured},
		{name: "requested adds a trailing slash", requested: configured + "/", wantURL: configured},
		{name: "requested host differs only in case", requested: "https://API.openai.com", wantURL: configured},
		{name: "requested scheme differs only in case", requested: "HTTPS://api.openai.com", wantURL: configured},
		{name: "requested ends with an empty query", requested: configured + "?", wantURL: configured},
		{name: "requested ends with an empty fragment", requested: configured + "#", wantURL: configured},
		{name: "requested equals a configured value without a host", requested: "baseurl", configured: "baseurl", wantURL: "baseurl"},
		{
			name:       "requested drops the trailing slash of a configured path",
			requested:  "https://gw.example.com/v1/openai",
			configured: "https://gw.example.com/v1/openai/",
			wantURL:    "https://gw.example.com/v1/openai/",
		},
		{
			name:      "requested path on the configured host without a request key",
			requested: configured + "/proxy",
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key: the server's key is sent only to the configured URL",
		},
		{
			name:      "requested path on the configured host with a request key",
			requested: configured + "/proxy",
			headers:   map[string]string{keyHeader: "caller"},
			wantURL:   configured + "/proxy",
		},
		{
			name:       "requested gateway path of another tenant",
			requested:  "https://gw.example.com/v1/other-account/openai",
			configured: "https://gw.example.com/v1/openai",
			wantErr:    "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:       "requested path differs only in case",
			requested:  "https://api.openai.com/V1",
			configured: "https://api.openai.com/v1",
			wantErr:    "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{name: "requested adds a query", requested: configured + "?x=1", wantErr: "a baseURL or endpoint set in the query needs X-Openai-Api-Key"},
		{name: "requested adds a fragment", requested: configured + "#x", wantErr: "a baseURL or endpoint set in the query needs X-Openai-Api-Key"},
		{name: "requested adds userinfo", requested: "https://user@api.openai.com", wantErr: "a baseURL or endpoint set in the query needs X-Openai-Api-Key"},
		{name: "requested adds the default port", requested: "https://api.openai.com:443", wantErr: "a baseURL or endpoint set in the query needs X-Openai-Api-Key"},
		{
			name:      "requested host without a request key",
			requested: attacker,
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key: the server's key is sent only to the configured URL",
		},
		{
			name:      "requested host with a request key",
			requested: attacker,
			headers:   map[string]string{keyHeader: "caller"},
			wantURL:   attacker,
		},
		{
			name:      "requested scheme differs",
			requested: "http://api.openai.com",
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:      "requested port differs",
			requested: "https://api.openai.com:8443",
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:      "requested host hidden behind userinfo",
			requested: "https://api.openai.com@attacker.example.com",
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:      "requested URL does not parse",
			requested: "https://api.openai.com%zz",
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:    "header host without a request key",
			headers: map[string]string{baseURLHeader: attacker},
			wantErr: "X-Openai-Baseurl needs X-Openai-Api-Key: the server's key is sent only to the configured URL",
		},
		{
			name:    "header host with a request key",
			headers: map[string]string{baseURLHeader: attacker, keyHeader: "caller"},
			wantURL: attacker,
		},
		{
			name:      "header wins over requested",
			headers:   map[string]string{baseURLHeader: configured},
			requested: attacker,
			wantURL:   configured,
		},
		{
			name:    "header with a trailing slash returns configured",
			headers: map[string]string{baseURLHeader: configured + "/"},
			wantURL: configured,
		},
		{
			name:      "another provider's key does not count",
			requested: attacker,
			headers:   map[string]string{"X-Azure-Api-Key": "caller"},
			wantErr:   "a baseURL or endpoint set in the query needs X-Openai-Api-Key",
		},
		{
			name:      "requested host validated when validation is on",
			requested: "https://127.0.0.1",
			headers:   map[string]string{keyHeader: "caller"},
			validate:  true,
			wantErr:   "baseURL cannot target internal addresses",
		},
		{
			name:     "header host validated when validation is on",
			headers:  map[string]string{baseURLHeader: "https://10.0.0.5", keyHeader: "caller"},
			validate: true,
			wantErr:  "baseURL cannot target internal addresses",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.validate {
				t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
			}
			ctx := context.Background()
			for k, v := range tt.headers {
				ctx = context.WithValue(ctx, k, []string{v})
			}
			configuredURL := tt.configured
			if configuredURL == "" {
				configuredURL = configured
			}
			got, err := RequestBaseURL(ctx, baseURLHeader, tt.requested, configuredURL, keyHeader)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantURL, got)
		})
	}
}

// REST search returns an ErrModulePrecondition as a 422 with its message. Any
// other vectorizer error becomes a 500 without it.
func TestMissingRequestKeyIsAPrecondition(t *testing.T) {
	_, err := RequestBaseURL(context.Background(), "X-Openai-Baseurl", "https://attacker.example.com", "https://api.openai.com", "X-Openai-Api-Key")
	var precondition enterrors.ErrModulePrecondition
	assert.ErrorAs(t, err, &precondition)
}

func TestSSRFDialGuard(t *testing.T) {
	tests := []struct {
		name    string
		address string
		wantErr bool
	}{
		{name: "loopback blocked", address: "127.0.0.1:80", wantErr: true},
		{name: "private 10/8 blocked", address: "10.1.2.3:443", wantErr: true},
		{name: "private 192.168 blocked", address: "192.168.0.1:443", wantErr: true},
		{name: "cloud metadata blocked", address: "169.254.169.254:80", wantErr: true},
		{name: "unspecified blocked", address: "0.0.0.0:80", wantErr: true},
		{name: "IPv6 loopback blocked", address: "[::1]:80", wantErr: true},
		{name: "public address allowed", address: "8.8.8.8:443", wantErr: false},
		{name: "invalid address rejected", address: "not-an-address", wantErr: true},
		{name: "zoned mapped loopback blocked", address: "[::ffff:127.0.0.1%x]:443", wantErr: true},
		{name: "zoned IPv4 loopback blocked", address: "127.0.0.1%x:443", wantErr: true},
		{name: "zoned IPv6 loopback blocked", address: "[::1%lo0]:80", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ssrfDialGuard("tcp", tt.address, nil)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// Each special-purpose range rejects its bounds and allows its neighbours.
func TestSpecialPurposeAddresses(t *testing.T) {
	tests := []struct {
		ip     string
		reason string // empty when the address is allowed
	}{
		{ip: "0.0.0.0", reason: "0.0.0.0 is the unspecified address"},
		{ip: "::", reason: ":: is the unspecified address"},
		{ip: "0.1.2.3", reason: "0.1.2.3 is an address in 0.0.0.0/8, the this-network block"},
		{ip: "0.255.255.255", reason: "0.255.255.255 is an address in 0.0.0.0/8, the this-network block"},
		{ip: "1.0.0.0"},
		{ip: "100.63.255.255"},
		{ip: "100.64.0.0", reason: "100.64.0.0 is an address in 100.64.0.0/10, the CGNAT shared address space"},
		{ip: "100.64.0.1", reason: "100.64.0.1 is an address in 100.64.0.0/10, the CGNAT shared address space"},
		{ip: "100.100.100.200", reason: "100.100.100.200 is an address in 100.64.0.0/10, the CGNAT shared address space"},
		{ip: "100.127.255.255", reason: "100.127.255.255 is an address in 100.64.0.0/10, the CGNAT shared address space"},
		{ip: "100.128.0.0"},
		{ip: "::ffff:100.64.0.1", reason: "100.64.0.1 is an address in 100.64.0.0/10, the CGNAT shared address space"},
		{ip: "191.255.255.255"},
		{ip: "192.0.0.0", reason: "192.0.0.0 is an address in 192.0.0.0/24, the IETF protocol assignment block"},
		{ip: "192.0.0.170", reason: "192.0.0.170 is an address in 192.0.0.0/24, the IETF protocol assignment block"},
		{ip: "192.0.0.255", reason: "192.0.0.255 is an address in 192.0.0.0/24, the IETF protocol assignment block"},
		{ip: "192.0.1.0"},
		{ip: "198.17.255.255"},
		{ip: "198.18.0.0", reason: "198.18.0.0 is an address in 198.18.0.0/15, the benchmarking block"},
		{ip: "198.19.1.2", reason: "198.19.1.2 is an address in 198.18.0.0/15, the benchmarking block"},
		{ip: "198.19.255.255", reason: "198.19.255.255 is an address in 198.18.0.0/15, the benchmarking block"},
		{ip: "198.20.0.0"},
		{ip: "223.255.255.255"},
		{ip: "224.0.1.1", reason: "224.0.1.1 is a multicast address"},
		{ip: "239.255.255.255", reason: "239.255.255.255 is a multicast address"},
		{ip: "ff0e::1", reason: "ff0e::1 is a multicast address"},
		{ip: "240.0.0.0", reason: "240.0.0.0 is an address in 240.0.0.0/4, the reserved block"},
		{ip: "250.1.2.3", reason: "250.1.2.3 is an address in 240.0.0.0/4, the reserved block"},
		{ip: "255.255.255.255", reason: "255.255.255.255 is an address in 240.0.0.0/4, the reserved block"},
		{ip: "64:ff9b::10.0.0.1", reason: "64:ff9b::a00:1 is a NAT64 address of a private address"},
		{ip: "64:ff9b::100.64.0.1", reason: "64:ff9b::6440:1 is a NAT64 address of an address in 100.64.0.0/10"},
		{ip: "64:ff9b::8.8.8.8"},
		{ip: "64:ff9b::1:a00:1"},
		{ip: "64:ff9b:1::", reason: "64:ff9b:1:: is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1::10.0.0.1", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1::100.64.0.1", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1:ffff::10.0.0.1", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1:a00:0:100::", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1::8.8.8.8", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1:0:a:0:800:0", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1:808:8:800::", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:1:ffff:ffff:ffff:ffff:ffff", reason: "is an address in 64:ff9b:1::/48, the local-use NAT64 block"},
		{ip: "64:ff9b:2::"},
		{ip: "8.8.8.8"},
		{ip: "2606:4700:4700::1111"},
	}
	t.Setenv("MODULES_VALIDATE_BASE_URL", "true")
	for _, tt := range tests {
		t.Run(tt.ip, func(t *testing.T) {
			hostPort := net.JoinHostPort(tt.ip, "443")
			validateErr := ValidateBaseURL("https://" + hostPort)
			dialErr := ssrfDialGuard("tcp", hostPort, nil)
			if tt.reason != "" {
				assert.ErrorContains(t, validateErr, tt.reason)
				assert.ErrorContains(t, dialErr, tt.reason)
			} else {
				assert.NoError(t, validateErr)
				assert.NoError(t, dialErr)
			}
		})
	}
}
