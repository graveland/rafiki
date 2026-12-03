// SPDX-License-Identifier: Apache-2.0

package projectctx

import (
	"net/url"
	"strings"
)

// RemoteKey classifies a remote fact. An empty URL means the producer knew the
// remote was unusable but withheld its contents. File URLs, local paths and
// Git remote-helper URLs are neither matching evidence nor errors.
func RemoteKey(remote Remote) (parts []string, malformed bool) {
	if remote.URL == "" {
		return nil, true
	}
	_, parts, malformed = classifyRemoteURL(remote.URL)
	return parts, malformed
}

func classifyRemoteURL(raw string) (clean string, parts []string, malformed bool) {
	if !networkRemote(raw) {
		return "", nil, false
	}
	clean = sanitizeRemoteURL(raw)
	parts, ok := CanonicalRemoteKey(clean)
	if !ok {
		return "", nil, true
	}
	return clean, parts, false
}

// Recognize the supported URL schemes and likely SCP syntax even when their
// host or repository component is invalid. Paths with a slash before the SCP
// separator (and file/drive-letter forms) are deliberately ignored.
func networkRemote(raw string) bool {
	if gitRemoteHelperURL(raw) {
		return false
	}
	if scheme, _, ok := strings.Cut(raw, "://"); ok && !strings.ContainsAny(scheme, ":/\\") {
		switch strings.ToLower(strings.TrimSpace(scheme)) {
		case "ssh", "git", "https", "http":
			return true
		default:
			return false
		}
	}
	if raw == "" || strings.ContainsRune("/.~", rune(raw[0])) {
		return false
	}
	separator := scpSeparator(raw)
	if separator >= 0 && separator < len(raw) && raw[separator] == ':' {
		return separator != 1 && !strings.EqualFold(raw[:separator], "file") && !strings.ContainsRune(raw[:separator], '\\')
	}
	// A broken bracketed host can hide the SCP separator, but a colon
	// after a path separator is not evidence of an SCP remote.
	if separator >= 0 && separator < len(raw) && raw[separator] == '[' {
		first := strings.IndexAny(raw[separator:], ":/\\")
		return first >= 0 && raw[separator+first] == ':'
	}
	return false
}

// Git recognizes <transport>::<address> before URL or SCP syntax. Only
// scheme characters can precede the double colon, and the first byte must be
// alphanumeric. The address is opaque.
func gitRemoteHelperURL(raw string) bool {
	transport, rest, ok := strings.Cut(raw, ":")
	if !ok || transport == "" || !strings.HasPrefix(rest, ":") {
		return false
	}
	for i := 0; i < len(transport); i++ {
		c := transport[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case i > 0 && (c == '+' || c == '-' || c == '.'):
		default:
			return false
		}
	}
	return true
}

func scpSeparator(raw string) int {
	separator := strings.IndexAny(raw, ":/\\[")
	if separator >= 0 && raw[separator] == '[' {
		// Only skip a closing bracket in the same component. A bracket in
		// a later path component must not hide the earlier path separator.
		if end := strings.IndexAny(raw[separator:], "]/\\"); end >= 0 && raw[separator+end] == ']' {
			separator += end + 1
		}
	}
	return separator
}

// CanonicalRemoteKey returns the repository path without host or userinfo.
func CanonicalRemoteKey(raw string) ([]string, bool) {
	if raw == "" || strings.ContainsAny(raw, "\\\x00\r\n\t ") || strings.ContainsRune("/.~", rune(raw[0])) {
		return nil, false
	}
	var path string
	if _, _, ok := strings.Cut(raw, "://"); ok {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" {
			return nil, false
		}
		switch strings.ToLower(u.Scheme) {
		case "ssh", "git", "https", "http":
			path = u.EscapedPath()
		default:
			return nil, false
		}
	} else {
		separator := scpSeparator(raw)
		if separator <= 0 || separator >= len(raw) || raw[separator] != ':' || strings.HasSuffix(raw[:separator], "@") {
			return nil, false
		}
		if (separator == 1 && !strings.Contains(raw[:separator], "@")) || strings.EqualFold(raw[:separator], "file") || strings.ContainsAny(raw[:separator], "?#") {
			return nil, false
		}
		path = raw[separator+1:]
	}
	path = strings.TrimSuffix(strings.TrimRight(strings.ToLower(path), "/"), ".git")
	var parts []string
	for part := range strings.SplitSeq(path, "/") {
		if part == "." || part == ".." || strings.ContainsAny(part, ":@?#") {
			return nil, false
		}
		if part != "" {
			parts = append(parts, part)
		}
	}
	return parts, len(parts) != 0
}

func sanitizeRemoteURL(raw string) string {
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		end := strings.IndexAny(rest, "/?#")
		if end < 0 {
			end = len(rest)
		}
		// A raw @ after the authority is ambiguous: a malformed password may
		// have ended the authority early. Do not forward any part of that URL.
		if strings.ContainsRune(rest[end:], '@') {
			return ""
		}
		if at := strings.LastIndexByte(rest[:end], '@'); at >= 0 {
			raw = scheme + "://" + rest[at+1:]
		}
		if u, err := url.Parse(raw); err != nil || u.Host == "" && !strings.EqualFold(scheme, "file") {
			return ""
		}
		// Matching needs the repository path, not URL metadata that may hold
		// tokens. Keep the escaped path verbatim.
		if end := strings.IndexAny(raw, "?#"); end >= 0 {
			return raw[:end]
		}
	} else if strings.ContainsRune(raw, ':') && strings.ContainsAny(raw, "?#") {
		// SCP paths treat these as literal characters, but they can also hide
		// credentials. Omit ambiguous remotes rather than forwarding a secret.
		return ""
	} else if colon, at := strings.IndexByte(raw, ':'), strings.IndexByte(raw, '@'); colon >= 0 && colon < at &&
		!strings.ContainsRune(raw[:colon], '/') {
		// This can be a password before the host in scp-like syntax. A slash
		// before the last @ makes the host boundary ambiguous.
		lastAt := strings.LastIndexByte(raw, '@')
		if strings.ContainsRune(raw[:lastAt], '/') {
			return ""
		}
		return raw[lastAt+1:]
	}
	return raw
}
