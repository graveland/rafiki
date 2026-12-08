// SPDX-License-Identifier: Apache-2.0

// Package mcpoauthconfig validates the operator's MCP OAuth allowlist without
// importing the daemon's OAuth engine.
package mcpoauthconfig

import (
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

// Config is the [mcp_oauth] section of rafikid.toml: the daemon operator's
// opt-in for destinations that are not public HTTPS.
//
// This is daemon configuration and nothing else. A project .mcp.json entry, a
// login flag from an ordinary user or a discovery response naming a new origin
// cannot widen it. Only the daemon config file supplies this allowlist.
type Config struct {
	// AllowHosts are the exact hostnames and IP literals the daemon may reach
	// even when they are not public: 127.0.0.1, "internal.example", 10.0.0.7.
	// No wildcards, no ports, no schemes. Case-insensitive, and an IP's mapped
	// spelling is the same key as its plain one.
	//
	// A HOSTNAME here is a trust in that name's DNS, entirely and deliberately:
	// the waiver covers every address the name answers with, at the pre-flight
	// check and again at dial time, so a name that answers 169.254.169.254 is
	// reachable and the daemon cannot tell that apart from a legitimate internal
	// address. That is the point of the entry: the operator named the host, and
	// the host owns its own answers — but it means this is the widest of the two
	// opt-ins. An operator who wants the daemon reachable only inside a range
	// lists that range in AllowCIDRs (or the IP literal here) instead, which
	// narrows the permission to addresses rather than to a name's DNS.
	AllowHosts []string `toml:"allow_hosts"`

	// AllowCIDRs are netip prefixes (10.0.0.0/8, fd00::/8) whose addresses are
	// permitted when the host is not in AllowHosts. Host bits are masked. An
	// IPv4-mapped entry (::ffff:10.0.0.0/104) is accepted and converted to the
	// IPv4 prefix it denotes, because candidates are unmapped before comparison
	// and the mapped spelling would otherwise be a permission that matches
	// nothing; see allowCIDRPrefix.
	AllowCIDRs []string `toml:"allow_cidrs"`

	// AllowHTTPHosts are the exact hostnames and IP literals that may be
	// reached over cleartext HTTP. It does not permit a non-public address: an
	// http:// URL still needs its address to be public or covered by AllowHosts
	// or AllowCIDRs. An https:// URL never needs an entry here.
	AllowHTTPHosts []string `toml:"allow_http_hosts"`
}

// Allowlist contains the normalized entries used to build a daemon policy.
type Allowlist struct {
	Hosts     map[string]struct{}
	CIDRs     []netip.Prefix
	HTTPHosts map[string]struct{}
}

// Compile validates and normalizes the section, refusing any entry that is not a bare hostname,
// IP literal, prefix or CIDR. Invalid entries are a startup error: a wildcard
// or a URL typed into allow_hosts would otherwise sit there looking like a
// permission that does not exist.
func (c Config) Compile() (*Allowlist, error) {
	p := &Allowlist{
		Hosts:     make(map[string]struct{}, len(c.AllowHosts)),
		HTTPHosts: make(map[string]struct{}, len(c.AllowHTTPHosts)),
	}
	for _, entry := range c.AllowHosts {
		key, err := hostEntryKey(entry)
		if err != nil {
			return nil, fmt.Errorf("mcp_oauth.allow_hosts: %w", err)
		}
		p.Hosts[key] = struct{}{}
	}
	for _, entry := range c.AllowCIDRs {
		if entry != strings.TrimSpace(entry) {
			return nil, fmt.Errorf("mcp_oauth.allow_cidrs: %q has surrounding whitespace", entry)
		}
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			return nil, fmt.Errorf("mcp_oauth.allow_cidrs: %q is not a CIDR: %w", entry, err)
		}
		prefix, err = allowCIDRPrefix(entry, prefix)
		if err != nil {
			return nil, err
		}
		p.CIDRs = append(p.CIDRs, prefix)
	}
	for _, entry := range c.AllowHTTPHosts {
		key, err := hostEntryKey(entry)
		if err != nil {
			return nil, fmt.Errorf("mcp_oauth.allow_http_hosts: %w", err)
		}
		p.HTTPHosts[key] = struct{}{}
	}
	return p, nil
}

// allowCIDRPrefix turns one allow_cidrs entry into the spelling the address
// check compares against.
//
// An IPv4-mapped prefix (::ffff:10.0.0.0/104) is converted to the IPv4 prefix it
// denotes (10.0.0.0/8). Every candidate address is Unmap()ped before it is
// compared, and netip.Prefix.Contains never matches an IPv4 address against an
// IPv6 prefix, so the mapped spelling would parse, pass startup validation and
// then match nothing.
// A mapped prefix shorter than /96 covers more than the IPv4 address it embeds
// and has no IPv4 spelling, so it is refused.
func allowCIDRPrefix(entry string, prefix netip.Prefix) (netip.Prefix, error) {
	if !prefix.Addr().Is4In6() {
		return prefix.Masked(), nil
	}
	bits := prefix.Bits()
	if bits < 96 {
		return netip.Prefix{}, fmt.Errorf("mcp_oauth.allow_cidrs: %q is an IPv4-mapped prefix shorter than /96 and has no IPv4 spelling; write the IPv4 prefix itself", entry)
	}
	return netip.PrefixFrom(prefix.Addr().Unmap(), bits-96).Masked(), nil
}

func parseAddr(s string) (netip.Addr, error) {
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, err
	}
	return addr.Unmap(), nil
}

// hostEntryKey validates one allow_hosts/allow_http_hosts entry and returns the
// comparison key. Entries are exact: a wildcard, a scheme, a port or a path is a
// config error rather than a permission that silently matches nothing.
func hostEntryKey(entry string) (string, error) {
	if entry == "" {
		return "", errors.New("empty entry")
	}
	if entry != strings.TrimSpace(entry) {
		return "", fmt.Errorf("%q has surrounding whitespace", entry)
	}
	if strings.ContainsRune(entry, '*') {
		return "", fmt.Errorf("%q: no wildcards; list each host exactly", entry)
	}
	key := HostKey(entry)
	if key == "" {
		return "", fmt.Errorf("%q: empty host", entry)
	}
	if _, err := parseAddr(key); err == nil {
		return key, nil
	}
	if strings.ContainsAny(key, `/\?#@:[]`) {
		return "", fmt.Errorf("%q: want a bare hostname or IP address, without scheme, port or path", entry)
	}
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
		default:
			return "", fmt.Errorf("%q: %q is not a hostname character", entry, r)
		}
	}
	return key, nil
}

// HostKey normalizes a host for exact, case-insensitive comparison.
//
// IP literals go through netip and are unmapped, so ::ffff:10.0.0.1 and
// 10.0.0.1 are one key, so an allow_hosts entry written in IPv4 spelling must
// not be bypassed by the mapped one. A trailing dot on a DNS name is dropped
// (example.com and example.com. resolve the same), and a bracketed IPv6 literal
// is accepted.
func HostKey(host string) string {
	h := strings.ToLower(host)
	h = strings.TrimSuffix(h, ".")
	if len(h) > 2 && strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	if addr, err := parseAddr(h); err == nil {
		return addr.String()
	}
	return h
}
