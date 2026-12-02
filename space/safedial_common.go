package space

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
)

var (
	errBlockedIP     = errors.New("space: blocked private or non-global IP address")
	errInvalidScheme = errors.New("space: endpoint URL must use https scheme")

	blockedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("192.0.0.0/24"),
		netip.MustParsePrefix("192.88.99.0/24"),
		netip.MustParsePrefix("198.18.0.0/15"),
		netip.MustParsePrefix("240.0.0.0/4"),
		netip.MustParsePrefix("64:ff9b::/96"),
		netip.MustParsePrefix("64:ff9b:1::/48"),
		netip.MustParsePrefix("2001::/32"),
		netip.MustParsePrefix("2002::/16"),
		netip.MustParsePrefix("fec0::/10"),
		netip.MustParsePrefix("::/96"),
	}
)

func isBlockedAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() ||
		addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() {
		return true
	}
	for _, p := range blockedPrefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// isNumericOrHexLabel reports whether a hostname label is purely decimal digits
// or a 0x-prefixed hex literal (used by non-canonical IPv4 forms such as
// 2130706433, 127.1, 0177.0.0.1, or 0x7f.1). Valid DNS TLDs are never numeric.
func isNumericOrHexLabel(label string) bool {
	if label == "" {
		return false
	}
	if strings.HasPrefix(label, "0x") || strings.HasPrefix(label, "0X") {
		if len(label) == 2 {
			return false
		}
		for i := 2; i < len(label); i++ {
			c := label[i]
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
				return false
			}
		}
		return true
	}
	for i := range len(label) {
		if label[i] < '0' || label[i] > '9' {
			return false
		}
	}
	return true
}

func validateEndpointURL(rawURL string, allowLoopback bool) error {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return fmt.Errorf("space: invalid endpoint URL %q", rawURL)
	}
	if allowLoopback {
		if u.Scheme != "https" && u.Scheme != "http" {
			return fmt.Errorf("%w: %q", errInvalidScheme, u.Scheme)
		}
		return nil
	}
	if u.Scheme != "https" {
		return fmt.Errorf("%w: %q", errInvalidScheme, u.Scheme)
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return fmt.Errorf("%w: %s", errBlockedIP, u.Hostname())
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if isBlockedAddr(ip) {
			return fmt.Errorf("%w: %s", errBlockedIP, ip)
		}
		return nil
	}
	// Reject non-canonical IPv4 forms (decimal, octal, hex, shorthand) that
	// browser URL parsers accept but netip.ParseAddr does not.
	lastLabel := host
	if idx := strings.LastIndexByte(host, '.'); idx >= 0 {
		lastLabel = host[idx+1:]
	}
	if isNumericOrHexLabel(lastLabel) {
		return fmt.Errorf("%w: %s", errBlockedIP, u.Hostname())
	}
	return nil
}
