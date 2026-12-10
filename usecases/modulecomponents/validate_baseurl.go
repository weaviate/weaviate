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
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	entcfg "github.com/weaviate/weaviate/entities/config"
	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// Hostnames and suffixes that are always rejected, independent of DNS.
var (
	blockedHostnames    = []string{"localhost"}
	blockedHostSuffixes = []string{".local", ".internal", ".localdomain"}
)

// BaseURLValidationEnabled reports whether SSRF hardening of module baseURLs is
// on. Gated behind MODULES_VALIDATE_BASE_URL so operators that legitimately
// target HTTP proxies or private-network gateways are not broken by default.
func BaseURLValidationEnabled() bool {
	return entcfg.Enabled(os.Getenv("MODULES_VALIDATE_BASE_URL"))
}

// RequestBaseURL returns the base URL a module request goes to: the value of
// baseURLHeader if the request sets it, else requested (the query option
// baseURL, or endpoint for Databricks), else configured (the class setting or
// module default). A base URL other than configured is used only if the
// request carries its own key in apiKeyHeader, so the server's key is only
// ever sent to the configured base URL. The path counts too: a path on the
// configured host can reach another endpoint, or another tenant of a gateway.
// A value that differs from configured only in the case of the scheme or
// host, or in a trailing slash, returns configured.
func RequestBaseURL(ctx context.Context, baseURLHeader, requested, configured, apiKeyHeader string) (string, error) {
	source, baseURL := "a baseURL or endpoint set in the query", requested
	if headerBaseURL := GetValueFromContext(ctx, baseURLHeader); headerBaseURL != "" {
		source, baseURL = baseURLHeader, headerBaseURL
	}
	if baseURL == "" || baseURL == configured || sameBaseURL(baseURL, configured) {
		return configured, nil
	}
	if err := RequireRequestAPIKey(ctx, source, apiKeyHeader); err != nil {
		return "", err
	}
	if err := ValidateBaseURL(baseURL); err != nil {
		return "", err
	}
	return baseURL, nil
}

// RequireRequestAPIKey returns an ErrModulePrecondition unless the request
// carries a key in apiKeyHeader. source names the request value that changed
// the URL.
func RequireRequestAPIKey(ctx context.Context, source, apiKeyHeader string) error {
	if GetValueFromContext(ctx, apiKeyHeader) != "" {
		return nil
	}
	return enterrors.NewErrModulePrecondition(fmt.Errorf(
		"%s needs %s: the server's key is sent only to the configured URL", source, apiKeyHeader))
}

// sameBaseURL reports whether a and b differ only in the case of the scheme
// and host, or in a trailing slash. A value that does not parse never matches.
func sameBaseURL(a, b string) bool {
	ua, errA := url.Parse(a)
	ub, errB := url.Parse(b)
	if errA != nil || errB != nil || ua.Host == "" {
		return false
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) &&
		strings.EqualFold(ua.Host, ub.Host) &&
		ua.User.String() == ub.User.String() &&
		strings.TrimSuffix(ua.EscapedPath(), "/") == strings.TrimSuffix(ub.EscapedPath(), "/") &&
		ua.RawQuery == ub.RawQuery &&
		ua.EscapedFragment() == ub.EscapedFragment()
}

// disallowedPrefixes holds the special-purpose ranges internalRange refuses
// that no net.IP predicate covers.
var disallowedPrefixes = []struct {
	prefix netip.Prefix
	name   string
}{
	{netip.MustParsePrefix("0.0.0.0/8"), "this-network block"},
	{netip.MustParsePrefix("100.64.0.0/10"), "CGNAT shared address space"},
	{netip.MustParsePrefix("192.0.0.0/24"), "IETF protocol assignment block"},
	{netip.MustParsePrefix("198.18.0.0/15"), "benchmarking block"},
	{netip.MustParsePrefix("240.0.0.0/4"), "reserved block"},
	// The gateway's prefix length decides where the IPv4 address sits, and the
	// address does not carry it, so the target cannot be checked.
	{netip.MustParsePrefix("64:ff9b:1::/48"), "local-use NAT64 block"},
}

// nat64Prefix is the well-known NAT64 prefix. RFC 6052 fixes its length at /96,
// so a gateway translates its addresses to the IPv4 address in the last 4 bytes.
var nat64Prefix = netip.MustParsePrefix("64:ff9b::/96")

// internalRange names the refused range ip is in, such as "a private address",
// or returns "" when ip is allowed. The name carries no address, so it can
// describe a DNS answer without revealing it.
func internalRange(ip net.IP) string {
	switch {
	case ip.IsLoopback():
		return "a loopback address"
	case ip.IsPrivate():
		return "a private address"
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return "a link-local address"
	case ip.IsMulticast():
		return "a multicast address"
	case ip.IsUnspecified():
		return "the unspecified address"
	}
	// Fails only for a malformed IP of neither 4 nor 16 bytes.
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return "a malformed IP address"
	}
	// net.ParseIP returns IPv4 as 16 bytes, which no IPv4 prefix contains.
	addr = addr.Unmap()
	if nat64Prefix.Contains(addr) {
		b := addr.As16()
		if r := internalRange(net.IP(b[12:])); r != "" {
			return "a NAT64 address of " + r
		}
		return ""
	}
	for _, r := range disallowedPrefixes {
		if r.prefix.Contains(addr) {
			return fmt.Sprintf("an address in %s, the %s", r.prefix, r.name)
		}
	}
	return ""
}

// checkIPAllowed is internalRange as an error naming ip. The dial guard also
// calls it on the resolved IP, which defeats DNS rebinding.
func checkIPAllowed(ip net.IP) error {
	if r := internalRange(ip); r != "" {
		return fmt.Errorf("%s is %s", ip, r)
	}
	return nil
}

// ValidateBaseURL validates a URL a module sends requests to (class config, or
// a request URL that RequestBaseURL accepted) against SSRF abuse: https-only,
// non-empty host, and not pointing at
// an internal address (by IP literal, by blocked hostname/suffix, or by DNS
// resolution). It is a no-op unless MODULES_VALIDATE_BASE_URL is enabled; an
// empty baseURL means "use the module default" and is allowed.
func ValidateBaseURL(baseURL string) error {
	if !BaseURLValidationEnabled() || baseURL == "" {
		return nil
	}

	parsed, err := url.Parse(baseURL)
	if err != nil {
		return fmt.Errorf("invalid baseURL: %w", err)
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("baseURL must use HTTPS")
	}
	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("baseURL must have a non-empty host")
	}
	// Refuses a zoned literal here, before LookupHost echoes it back as an answer.
	if strings.Contains(host, "%") {
		return fmt.Errorf("baseURL host %q must not carry an IPv6 zone", host)
	}

	if ip := net.ParseIP(host); ip != nil {
		if err := checkIPAllowed(ip); err != nil {
			return fmt.Errorf("baseURL cannot target internal addresses: %w", err)
		}
		return nil
	}

	lower := strings.ToLower(host)
	for _, blocked := range blockedHostnames {
		if lower == blocked {
			return fmt.Errorf("baseURL cannot target internal addresses")
		}
	}
	for _, suffix := range blockedHostSuffixes {
		if strings.HasSuffix(lower, suffix) {
			return fmt.Errorf("baseURL cannot target internal addresses")
		}
	}

	// Resolve and reject if any resolved IP is internal; a resolvable public
	// host is required. Short timeout so validation can't block.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	addrs, err := (&net.Resolver{}).LookupHost(ctx, host)
	if err != nil {
		return fmt.Errorf("baseURL host could not be resolved: %w", err)
	}
	for _, addr := range addrs {
		// The answer stays out: a query caller must not learn internal addresses.
		ip := net.ParseIP(addr)
		if ip == nil {
			return fmt.Errorf("baseURL cannot target internal addresses: %s resolves to a non-IP answer", host)
		}
		if ipRange := internalRange(ip); ipRange != "" {
			return fmt.Errorf("baseURL cannot target internal addresses: %s resolves to %s", host, ipRange)
		}
	}

	return nil
}
