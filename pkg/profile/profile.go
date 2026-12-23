// SPDX-License-Identifier: Apache-2.0

// Package profile binds a rafiki daemon's endpoint to the credential that
// endpoint needs, under a name.
//
// Before profiles the two were independent globals — RAFIKI_URL (or --socket)
// for the endpoint, RAFIKI_TOKEN/~/.config/rafiki/token for the credential —
// so aiming the client at a second daemon meant coordinating them by hand, and
// `rafiki user create` clobbered whichever token file the other daemon's
// client was using. A profile is the pair, named.
//
// Client-side only. Nothing here may import a pgx package: cmd/rafiki links
// this and TestClientDoesNotLinkPostgres enforces that the client opens no
// database connection. pkg/paths must never import this package — the
// dependency runs one way.
package profile

import (
	"fmt"
	"net/url"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// Profile is one named daemon: where it is, and how this client should behave
// against it. Exactly one of Socket or URL is set.
type Profile struct {
	// Name is the key from the [profile.<name>] table. Never decoded from the
	// file body, so it carries no toml tag.
	Name string `toml:"-"`

	// Socket is a local daemon's control-plane unix socket — the one path
	// paths.SocketPath serves. The profile deliberately carries no second
	// socket field: two names for one daemon is two ways to be wrong.
	Socket string `toml:"socket,omitempty"`

	// URL is a remote daemon's control plane, "https://host[:port]". Only
	// https: the shared TLS listener is the only control listener, and a
	// plaintext control port does not exist.
	URL string `toml:"url,omitempty"`

	// Proxy is the LLM proxy face `rafiki claude` points at. Optional.
	Proxy string `toml:"proxy,omitempty"`

	// Spawn defaults. All optional; see the plan's Task 9 for precedence.
	Kind   string `toml:"kind,omitempty"`
	Model  string `toml:"model,omitempty"`
	Preset string `toml:"preset,omitempty"`
	// Secrets is the default secret set `rafiki create` sends, as a comma
	// list of patterns: "all", a definition name, or a glob over names, with
	// "none" for the empty set. Read through ParseSecretSet, the same parser
	// the --secrets flag uses, so the two cannot disagree about what "none"
	// means. It sits BELOW a preset's set and ABOVE the remembered one.
	Secrets string `toml:"secrets,omitempty"`
	// MCPServers is the default MCP server set `rafiki create` sends, as a
	// comma list of names or globs, "all" or "none". Read through
	// ParseMCPServers, the same parser a spawn flag uses.
	MCPServers string            `toml:"mcp_servers,omitempty"`
	Labels     map[string]string `toml:"labels,omitempty"`
	// Keys is the profile's selection of user provider keys: provider name to
	// key name, written as [profile.<name>.keys]. It is sent with a spawn
	// that names no explicit key selection.
	Keys map[string]string `toml:"keys,omitempty"`
}

// Set is the whole parsed manifest.
type Set struct {
	Profiles map[string]Profile
}

// tomlFile is the on-disk shape: a single [profile.<name>] table map.
type tomlFile struct {
	Profile map[string]Profile `toml:"profile"`
}

// Parse decodes and validates profiles.toml content. A nil or empty input is
// a valid, empty Set — that is what a machine with no profiles looks like
// before bootstrap.
func Parse(b []byte) (Set, error) {
	var f tomlFile
	md, err := toml.Decode(string(b), &f)
	if err != nil {
		return Set{}, fmt.Errorf("profiles: parse: %w", err)
	}

	// A typo'd key is silently ignored by every TOML decoder, which here means
	// a profile that quietly behaves as its zero value — and this file decides
	// which machine a destructive verb reaches. Same guard, and same nesting
	// filter, as pkg/providers.Parse: "profile.work.socket" is 2 dots and is a
	// struct key, while "profile.work.labels.env" is 3 and is correctly
	// consumed by the map.
	if und := md.Undecoded(); len(und) > 0 {
		var keys []string
		for _, k := range und {
			if strings.Count(k.String(), ".") > 2 {
				continue
			}
			keys = append(keys, k.String())
		}
		if len(keys) > 0 {
			sort.Strings(keys)
			return Set{}, fmt.Errorf("profiles: unknown key(s): %s", strings.Join(keys, ", "))
		}
	}

	out := Set{Profiles: make(map[string]Profile, len(f.Profile))}
	for name, p := range f.Profile {
		if strings.TrimSpace(name) == "" {
			return Set{}, fmt.Errorf("profiles: a profile name may not be empty")
		}
		if err := ValidName(name); err != nil {
			return Set{}, fmt.Errorf("profiles: %w", err)
		}
		p.Name = name
		if err := Validate(p); err != nil {
			return Set{}, err
		}
		out.Profiles[name] = p
	}
	return out, nil
}

// ValidName rejects a profile name that could reach outside its own directory
// once joined with filepath.Join in Dir. filepath.Join CLEANS its result, so
// Dir("..") resolves to the config directory itself — a profile literally
// named ".." lets `rafiki profile remove ..` delete the whole config tree.
//
// Rejects: empty, ".", "..", any name containing a path separator, and any
// name that filepath.Base does not return unchanged (which also catches
// "a/../../etc"-style traversal segments).
func ValidName(name string) error {
	if name == "" {
		return fmt.Errorf("profile name must not be empty")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("profile name %q is reserved and cannot be used (it would resolve to the config directory itself)", name)
	}
	if strings.ContainsRune(name, '/') || strings.ContainsRune(name, filepath.Separator) {
		return fmt.Errorf("profile name %q must not contain a path separator", name)
	}
	if filepath.Base(name) != name {
		return fmt.Errorf("profile name %q is not a valid single path component", name)
	}
	return nil
}

// Validate enforces the rules a malformed profile would otherwise fail on much
// later, against a real daemon, with a worse message. Exported so callers that
// construct a Profile by hand (e.g. `rafiki profile add`) can validate it
// BEFORE writing it to disk, rather than writing first and finding out on the
// next load.
func Validate(p Profile) error {
	switch {
	case p.Socket != "" && p.URL != "":
		return fmt.Errorf("profiles: %q sets both socket and url; exactly one of them is required", p.Name)
	case p.Socket == "" && p.URL == "":
		return fmt.Errorf("profiles: %q sets neither socket nor url; exactly one of them is required", p.Name)
	}

	if p.URL != "" {
		u, err := url.Parse(p.URL)
		if err != nil {
			return fmt.Errorf("profiles: %q has an unparseable url %q: %w", p.Name, p.URL, err)
		}
		if u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("profiles: %q url must be https://host[:port] (got %q)", p.Name, p.URL)
		}
	}

	switch p.Kind {
	case "", protocol.KindFundi, protocol.KindClaude:
	default:
		return fmt.Errorf("profiles: %q has unknown kind %q (want %q or %q)",
			p.Name, p.Kind, protocol.KindFundi, protocol.KindClaude)
	}

	if _, err := ParseSecretSet(p.Secrets); err != nil {
		return fmt.Errorf("profiles: %q secrets: %w", p.Name, err)
	}
	if _, err := ParseMCPServers(p.MCPServers); err != nil {
		return fmt.Errorf("profiles: %q mcp_servers: %w", p.Name, err)
	}
	for provider, name := range p.Keys {
		if strings.TrimSpace(provider) == "" {
			return fmt.Errorf("profiles: %q keys: a provider name must not be empty", p.Name)
		}
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("profiles: %q keys: the key name for provider %q must not be empty", p.Name, provider)
		}
		if strings.Contains(provider, "/") || strings.Contains(name, "/") {
			return fmt.Errorf("profiles: %q keys: provider %q and key name %q must not contain %q", p.Name, provider, name, "/")
		}
	}
	return nil
}

// ParseSecretSet parses a comma-separated secret set into the patterns a spawn
// sends. It is the ONE client-side reading of that vocabulary, shared by a
// profile's `secrets` key and `rafiki create --secrets`, so the two cannot
// disagree about what `none` means.
//
// "" (unset) returns nil, which leaves the wire field absent so the daemon's
// default applies. "none" alone returns a NON-NIL empty slice: the explicit
// empty set is a different request from an absent field. "all" and globs pass
// through as written; a pattern's syntax is judged by secrets.ValidPattern.
func ParseSecretSet(value string) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var out []string
	none := false
	for _, part := range strings.Split(value, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			return nil, fmt.Errorf("secret set %q has an empty entry", value)
		}
		if p == "none" {
			none = true
			continue
		}
		if err := secrets.ValidPattern(p); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if none {
		if len(out) > 0 {
			return nil, fmt.Errorf("secret set %q combines \"none\" with other entries; \"none\" is the whole set", value)
		}
		return []string{}, nil
	}
	return out, nil
}

// ParseMCPServers parses a comma-separated MCP server set into the patterns a
// spawn sends, returning a tri-state pointer: "" and "all" return nil (the
// field stays absent so the daemon's default, all, applies), "none" returns a
// pointer to a NON-NIL empty slice (the explicit empty set), and a list
// returns a pointer to those patterns. Entries are names or globs; their
// syntax is judged by secrets.ValidPattern, the same grammar the selection
// path matches with.
func ParseMCPServers(value string) (*[]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var out []string
	none := false
	for _, part := range strings.Split(value, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			return nil, fmt.Errorf("mcp_servers %q has an empty entry", value)
		}
		if p == "none" {
			none = true
			continue
		}
		if err := secrets.ValidPattern(p); err != nil {
			return nil, fmt.Errorf("mcp_servers %q: %w", value, err)
		}
		out = append(out, p)
	}
	if none {
		if len(out) > 0 {
			return nil, fmt.Errorf("mcp_servers %q combines \"none\" with other entries; \"none\" is the whole set", value)
		}
		empty := []string{}
		return &empty, nil
	}
	if len(out) == 1 && out[0] == secrets.LiteralPattern {
		return nil, nil
	}
	return &out, nil
}

// Names returns every profile name, sorted, for stable output and errors.
func (s Set) Names() []string {
	out := make([]string, 0, len(s.Profiles))
	for name := range s.Profiles {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Get returns one profile by name.
func (s Set) Get(name string) (Profile, bool) {
	p, ok := s.Profiles[name]
	return p, ok
}
